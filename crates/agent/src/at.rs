//! What `felixd at` does: reads a workload's state as of a snapshot from the
//! rendering written beside it (#76), without the module or a runtime.

use anyhow::{Result, bail};
use felixd_core::names;
use felixd_core::snapshot::{self, Record};

use crate::felix::Felix;
use crate::settings::Settings;

/// A snapshot's state as the workload's `inspect` rendered it.
#[derive(Debug, PartialEq, Eq)]
pub struct Rendered {
    /// The last input the state includes.
    pub input: u64,
    /// The snapshot's offset on the workload's snapshot stream.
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

/// The state of workload `id` as of its latest snapshot of input `at` or
/// below, or its latest snapshot, as rendered beside it.
pub async fn rendering(settings: &Settings, id: &str, at: Option<u64>) -> Result<Rendered> {
    names::validate_id(id)?;
    let felix = Felix::connect(settings).await?;
    let stream = names::snapshot_stream(id);
    let mut finder = Finder::new(at);
    let mut end = felix.tail(&stream).await?;
    let mut window = 16;
    while end > 0 {
        let from = end.saturating_sub(window);
        let (records, ended) = felix.read_back(&stream, from, end).await?;
        for record in records.iter().rev() {
            let found = finder
                .see(record.offset, &record.payload)
                .map_err(|e| anyhow::anyhow!("{stream}: {e:#}"))?;
            match found {
                None => {}
                Some(Found::Rendered(rendered)) => return Ok(rendered),
                Some(Found::Unrendered { input, snapshot }) => bail!(
                    "the snapshot of input {input}, at {stream}:{snapshot}, has no rendering: \
                     its spec did not render snapshots then (felixd run --render), or the \
                     rendering could not be had or was too long"
                ),
            }
        }
        if ended {
            break;
        }
        end = from;
        window = window.saturating_mul(8);
    }
    match at {
        Some(at) => bail!("{stream} holds no snapshot of input {at} or below"),
        None => bail!("{stream} holds no snapshot"),
    }
}

#[cfg(test)]
mod tests;
