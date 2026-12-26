//! Reading snapshots back from a workload's snapshot stream.

use std::collections::BTreeMap;

use anyhow::{Result, anyhow};
use bytes::Bytes;
use felixd_core::DecodeError;
use felixd_core::names;
use felixd_core::snapshot::{self, Manifest, Pending, Record, SnapshotHeader, Taken};
use felixd_core::trim::Kept;

use crate::felix::Felix;

/// A snapshot as it is on the stream.
#[derive(Clone, Debug)]
pub(crate) enum Snapshot {
    /// Version 1 or 2: the state in one record.
    Whole(Taken, Bytes),
    /// Version 3: chunk records named by a manifest.
    Chunked(Manifest),
}

impl Snapshot {
    pub(crate) fn taken(&self) -> Taken {
        match self {
            Snapshot::Whole(taken, _) => *taken,
            Snapshot::Chunked(manifest) => manifest.taken,
        }
    }

    /// The snapshot `record` holds, `None` for a chunk record.
    pub(crate) fn decode(record: &Bytes) -> Result<Option<Snapshot>, felixd_core::DecodeError> {
        Ok(match snapshot::decode(record)? {
            Record::Whole(taken, state) => Some(Snapshot::Whole(taken, record.slice_ref(state))),
            Record::Chunk { .. }
            | Record::Upgrade(_)
            | Record::Rendering { .. }
            | Record::Stamp { .. } => None,
            Record::Manifest(manifest) => Some(Snapshot::Chunked(manifest)),
        })
    }

    /// Whether the chunks it names are all on the stream from `first_held`,
    /// the first offset Felix still serves. A manifest can survive a trim that
    /// took a chunk it shares with an older snapshot.
    /// A manifest whose chunks are in the `chunks` cache (#77) is
    /// restorable as far as its stream says: a missing chunk is found when it
    /// is read.
    pub(crate) fn restorable(&self, first_held: u64) -> bool {
        self.manifest()
            .is_none_or(|m| m.keyed() || m.chunks.iter().all(|c| c.offset >= first_held))
    }

    /// The manifest, for a chunked snapshot.
    pub(crate) fn manifest(&self) -> Option<&Manifest> {
        match self {
            Snapshot::Whole(..) => None,
            Snapshot::Chunked(manifest) => Some(manifest),
        }
    }
}

/// The end of a snapshot stream: the epoch of its last record written by an
/// owner, the latest snapshot, passing over chunk records, and the upgrade
/// records after it.
pub(crate) struct Latest {
    pub(crate) last_epoch: Option<u64>,
    pub(crate) snapshot: Option<Snapshot>,
    pub(crate) pending: Vec<Pending>,
}

/// Reads back from `tail` for the latest snapshot. A record that does not
/// decode is an error, with its offset.
pub(crate) async fn latest(felix: &Felix, stream: &str, tail: u64) -> Result<Latest, ReadError> {
    let mut latest = Latest {
        last_epoch: None,
        snapshot: None,
        pending: Vec::new(),
    };
    let mut end = tail;
    let mut window = 16;
    while end > 0 {
        let from = end.saturating_sub(window);
        let records = felix
            .read_back(stream, from, end)
            .await
            .map_err(ReadError::Felix)?;
        let (records, ended) = records;
        for record in records.iter().rev() {
            let at = |e: DecodeError| unreadable(stream, record.offset, &e);
            let decoded = snapshot::decode(&record.payload).map_err(at)?;
            if let Record::Upgrade(pending) = decoded {
                latest.pending.push(pending);
                continue;
            }
            latest.last_epoch.get_or_insert(decoded.epoch());
            if let Some(found) = Snapshot::decode(&record.payload).map_err(at)? {
                latest.snapshot = Some(found);
                return Ok(latest);
            }
        }
        if ended {
            break;
        }
        end = from;
        window = window.saturating_mul(8);
    }
    Ok(latest)
}

/// The newest `keep` snapshots on the stream, newest first, as
/// [`felixd_core::trim::plan`] takes them. Fewer when the stream holds fewer.
pub(crate) async fn newest(
    felix: &Felix,
    stream: &str,
    tail: u64,
    keep: usize,
) -> Result<Vec<Kept>, ReadError> {
    let mut found = Vec::new();
    let mut end = tail;
    let mut window = 16;
    while end > 0 && found.len() < keep {
        let from = end.saturating_sub(window);
        let records = felix
            .read_back(stream, from, end)
            .await
            .map_err(ReadError::Felix)?;
        let (records, ended) = records;
        for record in records.iter().rev() {
            let snapshot = Snapshot::decode(&record.payload)
                .map_err(|e| unreadable(stream, record.offset, &e))?;
            if let Some(snapshot) = snapshot {
                let taken = snapshot.taken();
                found.push(Kept {
                    offset: record.offset,
                    epoch: taken.epoch,
                    step: taken.header.input_offset,
                    chunks: snapshot
                        .manifest()
                        .map(|m| m.chunks.iter().map(|c| c.offset).collect())
                        .unwrap_or_default(),
                });
                if found.len() == keep {
                    break;
                }
            }
        }
        if ended {
            break;
        }
        end = from;
        window = window.saturating_mul(8);
    }
    Ok(found)
}

/// The header of the snapshot at `offset`, `None` if the record there is not
/// one.
pub(crate) async fn header_at(
    felix: &Felix,
    stream: &str,
    offset: u64,
) -> Result<Option<SnapshotHeader>> {
    let found = felix.read_range(stream, offset, offset + 1).await?;
    let record = found.first().filter(|r| r.offset == offset);
    let snapshot = record.and_then(|r| Snapshot::decode(&r.payload).ok().flatten());
    Ok(snapshot.map(|s| s.taken().header))
}

/// The snapshots among `records`, a read of the stream from the first offset
/// Felix holds, that can be restored, oldest first. One whose chunks a trim
/// took is left out, for an older or newer one.
pub(crate) fn restorable<'a>(
    stream: &str,
    records: impl IntoIterator<Item = (u64, &'a Bytes)>,
) -> Result<Vec<Snapshot>> {
    let records: Vec<_> = records.into_iter().collect();
    let first_held = records.first().map_or(0, |(offset, _)| *offset);
    let mut found = Vec::with_capacity(records.len());
    for (offset, payload) in records {
        let snapshot =
            Snapshot::decode(payload).map_err(|e| anyhow!("snapshot at {stream}:{offset}: {e}"))?;
        found.extend(snapshot.filter(|s| s.restorable(first_held)));
    }
    Ok(found)
}

/// The state's chunks, in order, each checked against the hash its manifest
/// names. A version 2 snapshot is one chunk.
pub(crate) async fn chunks(
    felix: &Felix,
    stream: &str,
    snapshot: &Snapshot,
) -> Result<Vec<Bytes>, ReadError> {
    let manifest = match snapshot {
        Snapshot::Whole(_, state) => return Ok(vec![state.clone()]),
        Snapshot::Chunked(manifest) if manifest.keyed() => {
            return keyed_chunks(felix, stream, manifest).await;
        }
        Snapshot::Chunked(manifest) => manifest,
    };
    // Chunks written together sit next to each other, so read runs of
    // offsets rather than one record at a time.
    let mut wanted: Vec<u64> = manifest.chunks.iter().map(|c| c.offset).collect();
    wanted.sort_unstable();
    wanted.dedup();
    let mut records: BTreeMap<u64, Bytes> = BTreeMap::new();
    let mut run = 0;
    while run < wanted.len() {
        let mut end = run + 1;
        while end < wanted.len() && wanted[end] == wanted[end - 1] + 1 {
            end += 1;
        }
        let read = felix
            .read_range(stream, wanted[run], wanted[end - 1] + 1)
            .await
            .map_err(ReadError::Felix)?;
        records.extend(read.into_iter().map(|r| (r.offset, r.payload)));
        run = end;
    }
    let mut chunks = Vec::with_capacity(manifest.chunks.len());
    for chunk in &manifest.chunks {
        let record = records.get(&chunk.offset).ok_or_else(|| {
            ReadError::Bad(format!(
                "the snapshot names a chunk at {stream}:{}, which holds no record",
                chunk.offset
            ))
        })?;
        let bytes = snapshot::read_chunk(chunk, record)
            .map_err(|e| ReadError::Bad(format!("snapshot on {stream}: {e}")))?;
        chunks.push(record.slice_ref(bytes));
    }
    Ok(chunks)
}

/// The chunks of a manifest whose chunks are in the `chunks` cache, each
/// checked against the sha256 its manifest names.
async fn keyed_chunks(
    felix: &Felix,
    stream: &str,
    manifest: &snapshot::Manifest,
) -> Result<Vec<Bytes>, ReadError> {
    let mut chunks = Vec::with_capacity(manifest.chunks.len());
    for (chunk, address) in manifest.chunks.iter().zip(&manifest.addresses) {
        let address = hex(address);
        let bytes = felix
            .cache_get(names::CHUNKS, &address)
            .await
            .map_err(ReadError::Felix)?
            .ok_or_else(|| {
                ReadError::Bad(format!(
                    "the snapshot on {stream} names chunk {address}, which is not in {}",
                    names::CHUNKS
                ))
            })?;
        if snapshot::sha256(&bytes) != chunk.sha256 {
            return Err(ReadError::Bad(format!(
                "chunk {address} in {} does not match the hash the snapshot on {stream} names",
                names::CHUNKS
            )));
        }
        chunks.push(bytes);
    }
    Ok(chunks)
}

/// `bytes` in lowercase hex.
pub(crate) fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

/// Why a snapshot could not be read.
pub(crate) enum ReadError {
    /// Felix failed; trying again may work.
    Felix(anyhow::Error),
    /// The stream holds something no node can restore from.
    Bad(String),
    /// The stream holds a record of a version or kind this build does not
    /// know, which a newer build may have written (#65).
    Newer(String),
}

/// The record at `stream`:`offset` does not decode as `error` says.
pub(crate) fn unreadable(stream: &str, offset: u64, error: &DecodeError) -> ReadError {
    let message = format!("snapshot at {stream}:{offset}: {error}");
    match crate::runner::from_newer(error) {
        true => ReadError::Newer(message),
        false => ReadError::Bad(message),
    }
}

impl ReadError {
    /// As an error for a caller that does not tell the two apart.
    pub(crate) fn into_anyhow(self) -> anyhow::Error {
        match self {
            ReadError::Felix(e) => e,
            ReadError::Bad(message) | ReadError::Newer(message) => anyhow!(message),
        }
    }
}

#[cfg(test)]
mod tests;
