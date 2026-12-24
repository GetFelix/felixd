//! What `felixd at` does: reads a workload's state as of a snapshot from the
//! rendering written beside it (#76), without the module or a runtime.

use anyhow::{Context, Result, bail};
use felixd_core::names;
use felixd_core::snapshot::{self, Record};
use felixd_core::spec::WorkloadSpec;

use crate::as_of;
use crate::felix::Felix;
use crate::input::Feed;
use crate::replay::Target;
use crate::settings::Settings;

/// A snapshot's state as the workload's `inspect` rendered it.
#[derive(Debug, PartialEq, Eq)]
pub struct Rendered {
    /// The last input the state includes.
    pub input: u64,
    /// The stream the snapshot is on: the workload's snapshot stream, or its
    /// archive (#76).
    pub stream: String,
    /// The snapshot's offset on `stream`.
    pub snapshot: u64,
    /// What `inspect` returned.
    pub text: String,
}

/// What reading back from the tail found.
#[derive(Debug, PartialEq, Eq)]
enum Found {
    Rendered(Rendered),
    /// The latest snapshot in range has no rendering beside it.
    Unrendered {
        input: u64,
        snapshot: u64,
    },
}

/// Reads a snapshot stream newest first for the latest snapshot of input
/// `at` or below, or the latest of all when `at` is `None`, and the
/// rendering just after it.
struct Finder {
    at: Option<u64>,
    /// The record after the one being read, the one read before it: a
    /// rendering's offset, input and writer, and its text.
    after: Option<(u64, u64, u64, String)>,
}

impl Finder {
    fn new(at: Option<u64>) -> Finder {
        Finder { at, after: None }
    }

    /// Reads the record at `offset`, `None` while the search goes on.
    fn see(&mut self, offset: u64, payload: &[u8]) -> Result<Option<Found>> {
        let record = match snapshot::decode(payload) {
            Ok(record) => record,
            Err(error) => bail!("the record at {offset} does not decode: {error}"),
        };
        let after = self.after.take();
        if let Record::Rendering {
            epoch,
            input_offset,
            text,
        } = record
        {
            self.after = Some((offset, input_offset, epoch, text.to_owned()));
            return Ok(None);
        }
        let Some(taken) = record.taken() else {
            return Ok(None);
        };
        let input = taken.header.input_offset;
        if self.at.is_some_and(|at| input > at) {
            return Ok(None);
        }
        // The owner that wrote the manifest writes its rendering right
        // after it, in the same write.
        Ok(Some(match after {
            Some((at, rendered, epoch, text))
                if at == offset + 1 && rendered == input && epoch == taken.epoch =>
            {
                Found::Rendered(Rendered {
                    input,
                    stream: String::new(),
                    snapshot: offset,
                    text,
                })
            }
            _ => Found::Unrendered {
                input,
                snapshot: offset,
            },
        }))
    }
}

/// The last input the state `to` asks for includes: the input itself for
/// an offset; for a time, the last one appended before it, on the stream
/// whose offsets number the steps, the one input or the merge log. As a
/// replay to the same time reads them.
async fn last_input(felix: &Felix, id: &str, to: Target) -> Result<u64> {
    let micros = match to {
        Target::Offset(offset) => return Ok(offset),
        Target::Time(micros) => micros,
    };
    let spec = felix
        .cache_get(names::WORKLOADS, id)
        .await?
        .context("no such workload")?;
    let spec = WorkloadSpec::decode(&spec)?;
    let feed = Feed::new(felix, id, &spec);
    let stream = feed.stream();
    as_of::end_before(felix, stream, micros)
        .await?
        .checked_sub(1)
        .with_context(|| format!("{stream} holds no input appended before that time"))
}

/// The state of workload `id` as of its latest snapshot of the input `to`
/// names or below, or its latest snapshot, as rendered beside it. The
/// snapshot is the newer of the latest on the snapshot stream and the latest
/// on the archive, which outlives the snapshot stream's retention (#76).
pub async fn rendering(settings: &Settings, id: &str, to: Option<Target>) -> Result<Rendered> {
    names::validate_id(id)?;
    let felix = Felix::connect(settings).await?;
    let at = match to {
        Some(to) => Some(last_input(&felix, id, to).await?),
        None => None,
    };
    let snapshots = names::snapshot_stream(id);
    let archive = names::archive_stream(id);
    let on_snap = search(&felix, &snapshots, at).await?;
    let on_archive = search(&felix, &archive, at).await?;
    let input = |found: &Option<Found>| match found {
        Some(Found::Rendered(r)) => Some(r.input),
        Some(Found::Unrendered { input, .. }) => Some(*input),
        None => None,
    };
    // The snapshot stream when both hold the same input: it is the one
    // resume reads.
    let (stream, found) = if input(&on_archive) > input(&on_snap) {
        (archive, on_archive)
    } else {
        (snapshots.clone(), on_snap)
    };
    match (found, at, to) {
        (Some(Found::Rendered(rendered)), ..) => Ok(Rendered { stream, ..rendered }),
        (Some(Found::Unrendered { input, snapshot }), ..) => bail!(
            "the snapshot of input {input}, at {stream}:{snapshot}, has no rendering: its spec \
             did not render snapshots then (felixd run --render), or the rendering could not be \
             had or was too long"
        ),
        // A cluster's first offsets are markers, so the input before the
        // first one may be none of the workload's.
        (None, Some(_), Some(Target::Time(_))) => {
            bail!(
                "{snapshots} holds no snapshot of an input appended before that time, nor does its archive"
            )
        }
        (None, Some(at), _) => {
            bail!("{snapshots} holds no snapshot of input {at} or below, nor does its archive")
        }
        (None, None, _) => bail!("{snapshots} holds no snapshot, nor does its archive"),
    }
}

/// The latest snapshot of input `at` or below on `stream`, or its latest
/// when `at` is `None`. `None` when it holds none, or does not exist, as an
/// archive does not for a workload that never archived.
async fn search(felix: &Felix, stream: &str, at: Option<u64>) -> Result<Option<Found>> {
    let mut end = match felix.tail(stream).await {
        Ok(tail) => tail,
        Err(error) if crate::felix::not_found(&error) => return Ok(None),
        Err(error) => return Err(error),
    };
    let mut finder = Finder::new(at);
    let mut window = 16;
    while end > 0 {
        let from = end.saturating_sub(window);
        let (records, ended) = felix.read_back(stream, from, end).await?;
        for record in records.iter().rev() {
            let found = finder
                .see(record.offset, &record.payload)
                .map_err(|e| anyhow::anyhow!("{stream}: {e:#}"))?;
            if found.is_some() {
                return Ok(found);
            }
        }
        if ended {
            break;
        }
        end = from;
        window = window.saturating_mul(8);
    }
    Ok(None)
}

#[cfg(test)]
mod tests;
