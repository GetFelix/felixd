//! The archive tier of a workload's snapshots (#76): every Nth snapshot its
//! holder writes is copied whole to `wl.<id>.arch`, where it is kept under
//! its own retention for reading past states after `.snap` is trimmed past
//! it.
//!
//! Resume never reads the archive, so it is best effort, as a rendering is:
//! a copy or a trim that fails is left out with a warning. Each archived
//! snapshot holds every chunk it names, so it stands alone and the stream is
//! trimmed at its head like any other.

use std::collections::{BTreeSet, HashMap, HashSet};

use anyhow::{Context, Result, bail};
use bytes::Bytes;
use felix_client::ConditionalWrite;
use felixd_core::keyed::Secret;
use felixd_core::snapshot::{self, Record, Taken};
use felixd_core::trim::Kept;
use felixd_core::{MAX_WRITE_BYTES, names};
use tokio::task::JoinSet;

use crate::faults;
use crate::felix::Felix;
use crate::lease::Fence;
use crate::module_store;
use crate::runner::LostLease;
use crate::snapshots;

/// How many chunks of a keyed copy are written at once.
const PARALLEL: usize = 4;

/// What a holder knows of its workload's archive.
pub(crate) struct Archive {
    stream: String,
    /// The namespace's chunk secret, read on the first copy: with it, and
    /// every node that is up reading [`snapshot::KEYED_MANIFEST_READS`], a
    /// copy keeps its chunks in the `chunks` cache (#77).
    secret: Option<Option<Secret>>,
    /// The stream's next offset as far as this holder knows; read on first
    /// use.
    tail: Option<u64>,
    /// Snapshots this holder has written since it last archived one.
    since: u32,
}

impl Archive {
    pub(crate) fn new(id: &str) -> Archive {
        Archive {
            stream: names::archive_stream(id),
            secret: None,
            tail: None,
            since: 0,
        }
    }

    pub(crate) fn stream(&self) -> &str {
        &self.stream
    }

    /// Whether the snapshot of `input_offset`, whose last input was
    /// appended at `stamp`, is to be archived: every `every`th snapshot this
    /// holder writes. Its first is archived when the archive is empty, or its
    /// newest snapshot is `every` snapshot intervals behind: `every` times
    /// `snapshot_every` inputs, or with `snapshot_every_ms` that many
    /// intervals of time old by the inputs' append times. So a holder that
    /// takes over neither archives on every claim nor waits a whole round
    /// again, and a workload that snapshots by time and sees few inputs is
    /// still archived.
    pub(crate) async fn due(
        &mut self,
        felix: &Felix,
        every: u32,
        interval: Interval,
        input_offset: u64,
        stamp: Option<u64>,
    ) -> Result<bool> {
        if self.tail.is_none() {
            let tail = felix.tail(&self.stream).await?;
            let newest = read_newest(felix, &self.stream, tail, 1)
                .await
                .map_err(read_error)?
                .into_iter()
                .max_by_key(|a| a.kept.step);
            self.tail = Some(tail);
            if first_is_due(newest.as_ref(), every, interval, input_offset, stamp) {
                self.since = every.saturating_sub(1);
            }
        }
        self.since += 1;
        Ok(self.since >= every)
    }

    /// Copies the snapshot `taken` whole: every one of `chunks`, then its
    /// manifest, `rendering`, if any, and the time its last input was
    /// appended, `stamp`, in the manifest's write when they fit. A write
    /// refused at a moved tail is made again at the new one: chunks already
    /// written stay where they landed.
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn copy(
        &mut self,
        felix: &Felix,
        fence: &Fence,
        taken: Taken,
        abi: Option<&str>,
        chunks: &[Bytes],
        rendering: Option<&str>,
        stamp: Option<u64>,
    ) -> Result<()> {
        self.since = 0;
        if let Some(secret) = self.keyed(felix).await {
            match put_keyed(felix, chunks, &secret).await {
                Ok((refs, addresses)) => {
                    let manifest = snapshot::Manifest {
                        taken,
                        chunks: refs,
                        abi: abi.map(str::to_owned),
                        addresses,
                    };
                    let last = last_records(&manifest, rendering, stamp);
                    self.write(felix, fence, &last).await?;
                    return Ok(());
                }
                // As in a namespace whose node role does not write `chunks`
                // yet: the archive still gets its snapshot, whole. Chunks
                // that were written are collected.
                Err(error) => tracing::warn!(
                    archive = self.stream,
                    error = %format!("{error:#}"),
                    "could not write a snapshot's chunks to cache chunks, so the archive holds them; \
                     if the node may not write that cache, run felixd init again"
                ),
            }
        }
        let mut planner = snapshot::Planner::new(None);
        let mut written_at = Vec::new();
        let mut batch: Vec<Vec<u8>> = Vec::new();
        let mut bytes = 0;
        for chunk in chunks {
            let Some(hash) = planner.add(chunk) else {
                continue;
            };
            let record = snapshot::encode_chunk(taken.epoch, &hash, chunk);
            if !batch.is_empty() && bytes + record.len() > MAX_WRITE_BYTES {
                let at = self.write(felix, fence, &batch).await?;
                written_at.extend(at..at + batch.len() as u64);
                batch.clear();
                bytes = 0;
            }
            bytes += record.len();
            batch.push(record);
        }
        if !batch.is_empty() {
            let at = self.write(felix, fence, &batch).await?;
            written_at.extend(at..at + batch.len() as u64);
        }
        let manifest = planner
            .manifest(taken, abi, &written_at)
            .context("one offset per archived chunk")?;
        self.write(felix, fence, &last_records(&manifest, rendering, stamp))
            .await?;
        Ok(())
    }

    /// The secret to keep a copy's chunks in the `chunks` cache with: the
    /// namespace has one, and every node that is up reads a manifest that
    /// names them there. Otherwise, or when either cannot be read, the copy
    /// holds its chunks on the archive, which every build reads.
    async fn keyed(&mut self, felix: &Felix) -> Option<Secret> {
        if self.secret.is_none() {
            match module_store::chunk_secret(felix).await {
                Ok(secret) => self.secret = Some(secret),
                Err(error) => {
                    tracing::debug!(error = %format!("{error:#}"), "could not read the chunk secret");
                    return None;
                }
            }
        }
        let secret = self.secret.clone().flatten()?;
        let entries = felix.entries(names::NODES).await.ok()?;
        let behind = felixd_core::node::behind(
            entries
                .iter()
                .map(|(id, value)| (id.as_str(), value.as_ref())),
            snapshot::KEYED_MANIFEST_READS,
        );
        behind.is_empty().then_some(secret)
    }

    /// Writes `batch` at the tail, again at the new tail after a refusal,
    /// and returns where it landed.
    async fn write(&mut self, felix: &Felix, fence: &Fence, batch: &[Vec<u8>]) -> Result<u64> {
        loop {
            if !fence.held().await {
                return Err(LostLease.into());
            }
            let tail = match self.tail {
                Some(tail) => tail,
                None => felix.tail(&self.stream).await?,
            };
            match felix.publish_if(&self.stream, batch.to_vec(), tail).await? {
                ConditionalWrite::Written { offset } => {
                    self.tail = Some(offset + batch.len() as u64);
                    return Ok(offset);
                }
                ConditionalWrite::Refused { tail } => self.tail = Some(tail),
            }
        }
    }

    /// Deletes the archive below every archived snapshot of its newest
    /// `keep` inputs, once it holds that many.
    pub(crate) async fn trim(&mut self, felix: &Felix, keep: u32) -> Result<()> {
        let tail = match self.tail {
            Some(tail) => tail,
            None => felix.tail(&self.stream).await?,
        };
        let found = read_newest(felix, &self.stream, tail, keep as usize)
            .await
            .map_err(read_error)?;
        let kept: Vec<Kept> = found.into_iter().map(|a| a.kept).collect();
        if let Some(before) = floor(&kept, keep as usize)
            && before > 0
        {
            felix.trim_before(&self.stream, before, tail).await?;
        }
        Ok(())
    }
}

/// Puts `chunks` in the `chunks` cache under their keyed addresses (#77), a
/// chunk that comes twice once, and returns what a manifest names them by.
pub(crate) async fn put_keyed(
    felix: &Felix,
    chunks: &[Bytes],
    secret: &Secret,
) -> Result<(Vec<snapshot::ChunkRef>, Vec<snapshot::Hash>)> {
    if faults::chunks_refused() {
        bail!("injected: the write was refused");
    }
    let mut addresses = Vec::with_capacity(chunks.len());
    let mut refs = Vec::with_capacity(chunks.len());
    let mut writes = JoinSet::new();
    let mut written = HashSet::new();
    for chunk in chunks {
        let address = secret.address_bytes(chunk);
        addresses.push(address);
        refs.push(snapshot::ChunkRef {
            sha256: snapshot::sha256(chunk),
            offset: 0,
        });
        if !written.insert(address) {
            continue;
        }
        while writes.len() >= PARALLEL {
            if let Some(done) = writes.join_next().await {
                done??;
            }
        }
        let felix = felix.clone();
        let (key, chunk) = (snapshots::hex(&address), chunk.clone());
        writes.spawn(async move { felix.cache_put(names::CHUNKS, &key, chunk).await });
    }
    while let Some(done) = writes.join_next().await {
        done??;
    }
    Ok((refs, addresses))
}

/// The records written last for an archived snapshot, in one write: its
/// manifest, its rendering when it fits, and the time its last input was
/// appended.
fn last_records(
    manifest: &snapshot::Manifest,
    rendering: Option<&str>,
    stamp: Option<u64>,
) -> Vec<Vec<u8>> {
    let taken = manifest.taken;
    let input = taken.header.input_offset;
    let stamp = stamp.map(|micros| snapshot::encode_stamp(taken.epoch, input, micros));
    let mut last = vec![snapshot::encode_manifest(manifest)];
    let stamp_len = stamp.as_ref().map_or(0, Vec::len);
    if let Some(text) = rendering {
        let record = snapshot::encode_rendering(taken.epoch, input, text);
        if last[0].len() + record.len() + stamp_len <= MAX_WRITE_BYTES {
            last.push(record);
        }
    }
    last.extend(stamp);
    last
}

/// How often the workload snapshots, as its spec says.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Interval {
    /// `snapshot_every`: inputs between snapshots.
    pub(crate) inputs: u64,
    /// `snapshot_every_ms`, if set.
    pub(crate) ms: Option<u64>,
}

/// An archived snapshot as read back: where its manifest is and the chunks
/// it names, and when its last input was appended, if a stamp follows it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Archived {
    pub(crate) kept: Kept,
    pub(crate) micros: Option<u64>,
}

/// Whether a holder's first snapshot, of `input_offset` with its last input
/// appended at `stamp`, is archived, with `newest` the newest snapshot on the
/// archive.
fn first_is_due(
    newest: Option<&Archived>,
    every: u32,
    interval: Interval,
    input_offset: u64,
    stamp: Option<u64>,
) -> bool {
    let Some(newest) = newest else {
        return true;
    };
    let behind = u64::from(every).saturating_mul(interval.inputs.max(1));
    if input_offset.saturating_sub(newest.kept.step) >= behind {
        return true;
    }
    match (interval.ms, newest.micros, stamp) {
        (Some(ms), Some(then), Some(now)) => {
            let old = u64::from(every).saturating_mul(ms).saturating_mul(1_000);
            now.saturating_sub(then) >= old
        }
        _ => false,
    }
}

/// Where the archive can be trimmed to keep every archived snapshot of the
/// newest `keep` inputs among `found`: below the lowest offset any of them
/// reads, its manifest or a chunk. A second copy of one snapshot, as a
/// superseded holder can still land, counts as the same input, and its
/// chunks may sit below another's. `None` while `found` covers fewer inputs.
pub(crate) fn floor(found: &[Kept], keep: usize) -> Option<u64> {
    if keep == 0 {
        return None;
    }
    let inputs: BTreeSet<u64> = found.iter().map(|k| k.step).collect();
    let oldest = *inputs.iter().rev().nth(keep - 1)?;
    found
        .iter()
        .filter(|k| k.step >= oldest)
        .flat_map(|k| k.chunks.iter().copied().chain([k.offset]))
        .min()
}

/// The archived snapshots read back from `tail` until they cover `inputs`
/// inputs and one more is seen, or the stream ends, newest first, each with
/// the time from the stamp after it.
pub(crate) async fn read_newest(
    felix: &Felix,
    stream: &str,
    tail: u64,
    inputs: usize,
) -> Result<Vec<Archived>, snapshots::ReadError> {
    let mut found = Vec::new();
    let mut seen = BTreeSet::new();
    let mut stamps: HashMap<(u64, u64), u64> = HashMap::new();
    let mut end = tail;
    let mut window = 16;
    while end > 0 && seen.len() <= inputs {
        let from = end.saturating_sub(window);
        let (records, ended) = felix
            .read_back(stream, from, end)
            .await
            .map_err(snapshots::ReadError::Felix)?;
        for record in records.iter().rev() {
            let at = |e: felixd_core::DecodeError| snapshots::unreadable(stream, record.offset, &e);
            if let Record::Stamp {
                epoch,
                input_offset,
                micros,
            } = snapshot::decode(&record.payload).map_err(at)?
            {
                stamps.insert((epoch, input_offset), micros);
                continue;
            }
            let Some(snapshot) = snapshots::Snapshot::decode(&record.payload).map_err(at)? else {
                continue;
            };
            let taken = snapshot.taken();
            let step = taken.header.input_offset;
            seen.insert(step);
            if seen.len() > inputs {
                break;
            }
            found.push(Archived {
                kept: Kept {
                    offset: record.offset,
                    epoch: taken.epoch,
                    step,
                    chunks: snapshot
                        .manifest()
                        .map(|m| m.chunks.iter().map(|c| c.offset).collect())
                        .unwrap_or_default(),
                },
                micros: stamps.get(&(taken.epoch, step)).copied(),
            });
        }
        if ended {
            break;
        }
        end = from;
        window = window.saturating_mul(8);
    }
    Ok(found)
}

pub(crate) fn read_error(error: snapshots::ReadError) -> anyhow::Error {
    match error {
        snapshots::ReadError::Felix(error) => error,
        snapshots::ReadError::Bad(message) | snapshots::ReadError::Newer(message) => {
            anyhow::anyhow!(message)
        }
    }
}

#[cfg(test)]
mod tests;
