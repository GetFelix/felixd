//! What `felixd at` does: reads a workload's state as of a snapshot from the
//! rendering written beside it (#76), without the module or a runtime.

use anyhow::{Context, Result, bail};
use felixd_core::names;
use felixd_core::snapshot::{self, Record};
use felixd_core::spec::WorkloadSpec;

use crate::archive;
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
    /// When the last input the state includes was appended, when the state
    /// was found by the time the archive recorded for it (#76): Felix had
    /// deleted the inputs that would show which were appended before the
    /// time asked for, so later ones before that time may be missing from
    /// it.
    pub appended: Option<u64>,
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
                    appended: None,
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
        Some(to) => match last_input(&felix, id, to).await {
            Ok(at) => Some(at),
            Err(error) => match to {
                Target::Time(micros) if error.is::<as_of::InputsDeleted>() => {
                    return by_archived_time(&felix, id, micros, error).await;
                }
                _ => return Err(error),
            },
        },
        None => None,
    };
    let snapshots = names::snapshot_stream(id);
    let archive = names::archive_stream(id);
    let on_snap = match felix.tail(&snapshots).await {
        Ok(tail) => search(&felix, &snapshots, tail, at).await?,
        Err(error) if crate::felix::not_found(&error) => None,
        Err(error) => return Err(error),
    };
    let on_archive = match felix.tail_if_served(&archive).await? {
        Some(tail) => search(&felix, &archive, tail, at).await?,
        None => None,
    };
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
                "{snapshots} holds no snapshot of an input appended before that time, nor does an archive Felix serves"
            )
        }
        (None, Some(at), _) => {
            bail!(
                "{snapshots} holds no snapshot of input {at} or below, nor does an archive Felix serves"
            )
        }
        (None, None, _) => bail!("{snapshots} holds no snapshot, nor does an archive Felix serves"),
    }
}

/// The state of the latest archived snapshot of workload `id` whose last
/// input was appended before `micros`, by the time the archive recorded
/// beside it, for when Felix has deleted the inputs that would show which
/// were appended before it: `refused` says so.
async fn by_archived_time(
    felix: &Felix,
    id: &str,
    micros: u64,
    refused: anyhow::Error,
) -> Result<Rendered> {
    let stream = names::archive_stream(id);
    let Some(tail) = felix.tail_if_served(&stream).await? else {
        return Err(refused);
    };
    let archived = archive::read_newest(felix, &stream, tail, usize::MAX)
        .await
        .map_err(archive::read_error)?;
    let Some(best) = archived
        .iter()
        .filter(|a| a.micros.is_some_and(|then| then < micros))
        .max_by_key(|a| a.kept.step)
    else {
        return Err(refused.context(format!(
            "{stream} holds no archived snapshot of an input appended before that time either"
        )));
    };
    let input = best.kept.step;
    match search(felix, &stream, tail, Some(input)).await? {
        Some(Found::Rendered(rendered)) if rendered.input == input => Ok(Rendered {
            stream,
            appended: best.micros,
            ..rendered
        }),
        _ => bail!(
            "the archived snapshot of input {input}, at {stream}:{}, has no rendering: its spec \
             did not render snapshots then (felixd run --render), or the rendering could not be \
             had or was too long",
            best.kept.offset
        ),
    }
}

/// The latest snapshot of input `at` or below on `stream`, whose next offset
/// is `tail`, or its latest when `at` is `None`. `None` when it holds none.
async fn search(felix: &Felix, stream: &str, tail: u64, at: Option<u64>) -> Result<Option<Found>> {
    let mut end = tail;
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
