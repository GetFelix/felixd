//! The archive tier of a workload's snapshots (#76): every Nth snapshot its
//! holder writes is copied whole to `wl.<id>.arch`, where it is kept under
//! its own retention for reading past states after `.snap` is trimmed past
//! it.
//!
//! Resume never reads the archive, so it is best effort, as a rendering is:
//! a copy or a trim that fails is left out with a warning. Each archived
//! snapshot holds every chunk it names, so it stands alone and the stream is
//! trimmed at its head like any other.

use anyhow::{Context, Result};
use bytes::Bytes;
use felix_client::ConditionalWrite;
use felixd_core::snapshot::{self, Taken};
use felixd_core::{MAX_WRITE_BYTES, names};

use crate::felix::Felix;
use crate::lease::Fence;
use crate::runner::LostLease;
use crate::snapshots;

/// What a holder knows of its workload's archive.
pub(crate) struct Archive {
    stream: String,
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
            tail: None,
            since: 0,
        }
    }

    pub(crate) fn stream(&self) -> &str {
        &self.stream
    }

    /// Whether the snapshot of `input_offset` is to be archived: every
    /// `every`th snapshot this holder writes. Its first is archived when the
    /// archive is empty or its newest snapshot is at least `every` snapshot
    /// intervals of `snapshot_every` inputs behind, so a holder that takes
    /// over neither archives on every claim nor waits a whole round again.
    pub(crate) async fn due(
        &mut self,
        felix: &Felix,
        every: u32,
        snapshot_every: u64,
        input_offset: u64,
    ) -> Result<bool> {
        if self.tail.is_none() {
            let tail = felix.tail(&self.stream).await?;
            let newest = snapshots::latest(felix, &self.stream, tail)
                .await
                .map_err(read_error)?
                .snapshot
                .map(|s| s.taken().header.input_offset);
            self.tail = Some(tail);
            let behind = u64::from(every).saturating_mul(snapshot_every.max(1));
            if newest.is_none_or(|newest| input_offset.saturating_sub(newest) >= behind) {
                self.since = every.saturating_sub(1);
            }
        }
        self.since += 1;
        Ok(self.since >= every)
    }

    /// Copies the snapshot `taken` whole: every one of `chunks`, then its
    /// manifest and `rendering`, if any, in the manifest's write when it
    /// fits. A write refused at a moved tail is made again at the new one:
    /// chunks already written stay where they landed.
    pub(crate) async fn copy(
        &mut self,
        felix: &Felix,
        fence: &Fence,
        taken: Taken,
        abi: Option<&str>,
        chunks: &[Bytes],
        rendering: Option<&str>,
    ) -> Result<()> {
        self.since = 0;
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
        let mut last = vec![snapshot::encode_manifest(&manifest)];
        if let Some(text) = rendering {
            let record = snapshot::encode_rendering(taken.epoch, taken.header.input_offset, text);
            if last[0].len() + record.len() <= MAX_WRITE_BYTES {
                last.push(record);
            }
        }
        self.write(felix, fence, &last).await?;
        Ok(())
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

    /// Deletes the archive below the oldest of its newest `keep` snapshots,
    /// once it holds that many.
    pub(crate) async fn trim(&mut self, felix: &Felix, keep: u32) -> Result<()> {
        let tail = match self.tail {
            Some(tail) => tail,
            None => felix.tail(&self.stream).await?,
        };
        let kept = snapshots::newest(felix, &self.stream, tail, keep as usize)
            .await
            .map_err(read_error)?;
        if kept.len() < keep as usize {
            return Ok(());
        }
        let Some(oldest) = kept.last() else {
            return Ok(());
        };
        let before = oldest
            .chunks
            .iter()
            .copied()
            .min()
            .unwrap_or(oldest.offset)
            .min(oldest.offset);
        if before > 0 {
            felix.trim_before(&self.stream, before, tail).await?;
        }
        Ok(())
    }
}

fn read_error(error: snapshots::ReadError) -> anyhow::Error {
    match error {
        snapshots::ReadError::Felix(error) => error,
        snapshots::ReadError::Bad(message) | snapshots::ReadError::Newer(message) => {
            anyhow::anyhow!(message)
        }
    }
}
