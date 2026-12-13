//! Deleting what other workloads share with this one: its `.out` and the
//! inputs it reads. Each goes only as far as the lowest floor of every
//! workload that reads it ([`felixd_core::readers`]). `.placed` follows
//! `.out`, to the oldest claim it keeps.

use felixd_core::readers::{self as rule, Known};
use felixd_core::{names, output, placement, trim::Trim};

use super::Steps;
use crate::executor;
use crate::readers;
use crate::retention::{self, Deletion, Kind};
use crate::snapshots;

/// How many `.placed` offsets one trim of `.out` reads to trim `.placed`. One
/// record per claim, so a page is many failovers; the rest waits for the next
/// trim.
const PLACED_PAGE: u64 = 1024;

/// How many offsets after the `.out` floor are read to find its first record.
/// Offsets that hold no record, like a new leader's first, are few.
const OUT_LOOK: u64 = 16;

impl Steps<'_> {
    /// Whether `.out` is up for deleting ([`Trim::cuts_output`]).
    pub(super) fn deletes_output(&self, trim: &Trim) -> bool {
        self.spec.keep_snapshots.is_some()
            && names::output_of(&self.spec.output).is_some_and(|id| trim.cuts_output(id))
    }

    /// Deletes `.out` if `output`, and the `shared` inputs, by position and
    /// this workload's floor, each below the lowest floor of its readers.
    /// A reader that cannot be found out leaves the stream alone.
    pub(super) async fn delete_shared(
        &mut self,
        trim: &Trim,
        id: &str,
        output: bool,
        shared: &[(usize, u64)],
    ) {
        let own = Known {
            inputs: Some(self.spec.sources()),
            floors: Some(trim.input_floors.clone()),
        };
        let mut streams: Vec<&str> = shared
            .iter()
            .map(|&(at, _)| self.spec.inputs[at].as_str())
            .collect();
        if output {
            streams.push(&self.spec.output);
        }
        let known = match readers::known(self.felix, id, own, &streams).await {
            Ok(known) => known,
            Err(error) => {
                tracing::warn!(workload = id, %error, "finding the readers failed, deleting nothing shared");
                return;
            }
        };
        if output && self.delete_output(trim, id, &known).await == Deletion::Unavailable {
            return;
        }
        if shared.is_empty() || !retention::may_delete_shared() {
            return;
        }
        for &(at, _) in shared {
            let stream = self.spec.inputs[at].clone();
            let done = self.deleted_inputs.get(at).copied().unwrap_or(0);
            let Some(before) = rule::lowest_floor(&stream, &known).filter(|&b| b > done) else {
                continue;
            };
            match self.trim_at_tail(&stream, before, Kind::Shared).await {
                Deletion::Done { .. } => {
                    self.deleted_inputs.resize(self.spec.inputs.len(), 0);
                    self.deleted_inputs[at] = before;
                }
                Deletion::Unavailable => return,
                Deletion::Later => {}
            }
        }
    }

    /// Trims `.out` below the lowest of this workload's own need and its
    /// readers' floors. It lands at the tail this owner expects, so a
    /// superseded holder is refused, which a retry would undo. Once it lands,
    /// `.placed` follows ([`Self::delete_placed`]).
    async fn delete_output(&mut self, trim: &Trim, id: &str, known: &[Known]) -> Deletion {
        let Some(need) = self.output_need(trim).await else {
            return Deletion::Later;
        };
        let floor = unanswered_kept(
            rule::output_floor(need, &self.spec.output, known),
            self.answered.as_ref().map(executor::Answered::below),
        );
        if floor <= self.deleted.out_floor {
            return Deletion::Done { landed: None };
        }
        let deletion = retention::trim_stream(
            self.felix,
            &self.spec.output,
            floor,
            self.log.tail(),
            Kind::Owned,
        )
        .await;
        if let Deletion::Done { landed } = deletion {
            if let Some(at) = landed {
                self.log.trim_landed(at);
            }
            self.deleted.out_floor = floor;
            self.delete_placed(id, floor).await;
        }
        deletion
    }

    /// Trims `wl.<id>.placed` now that `.out` holds nothing below `out_floor`.
    /// `.out`'s epochs never go down, so every claim from an epoch below the
    /// first record kept there is gone, and so is the use of its placement
    /// record ([`placement::placed_floor`]). The records of that epoch and
    /// later stay, the holder's own among them, so `ps` and `felixd check`
    /// read what they did. A workload admitted before `.placed` existed has
    /// none. What does not land waits for the next trim of `.out`.
    async fn delete_placed(&mut self, id: &str, out_floor: u64) {
        let Some(kept_epoch) = self.first_kept_epoch(out_floor).await else {
            return;
        };
        let stream = names::placed_stream(id);
        let tail = match self.felix.read_tail_if_exists(&stream).await {
            Ok(Some(tail)) => tail,
            Ok(None) => return,
            Err(error) => {
                tracing::warn!(stream, %error, "reading the tail of .placed failed, keeping it");
                return;
            }
        };
        let from = self.deleted.placed_floor;
        if from >= tail {
            return;
        }
        let end = tail.min(from.saturating_add(PLACED_PAGE));
        let records = match self.felix.read_back(&stream, from, end).await {
            Ok((records, _)) => records,
            Err(error) => {
                tracing::warn!(stream, %error, "reading .placed failed, keeping it");
                return;
            }
        };
        let read = records.iter().map(|r| (r.offset, &r.payload[..]));
        let floor = placement::placed_floor(read, kept_epoch, end);
        if floor <= from {
            return;
        }
        let deletion = retention::trim_stream(self.felix, &stream, floor, tail, Kind::Owned).await;
        if let Deletion::Done { .. } = deletion {
            self.deleted.placed_floor = floor;
        }
    }

    /// The epoch of the first record `.out` keeps at or after `out_floor`,
    /// `None` if none is found close after it.
    async fn first_kept_epoch(&self, out_floor: u64) -> Option<u64> {
        let end = self.log.tail().min(out_floor.saturating_add(OUT_LOOK));
        if out_floor >= end {
            return None;
        }
        match self
            .felix
            .read_range(&self.spec.output, out_floor, end)
            .await
        {
            Ok(records) => records
                .iter()
                .find_map(|r| output::decode(&r.payload).ok())
                .map(|r| r.epoch()),
            Err(error) => {
                tracing::warn!(%error, "reading the first record .out keeps failed, keeping .placed");
                None
            }
        }
    }

    /// The output tail of the oldest kept snapshot `trim` names: a resume or
    /// a check from that snapshot reads `.out` from there.
    async fn output_need(&mut self, trim: &Trim) -> Option<u64> {
        if let Some((snapshot, tail)) = self.out_need
            && snapshot == trim.snapshot
        {
            return Some(tail);
        }
        match snapshots::header_at(self.felix, self.snap_stream, trim.snapshot).await {
            Ok(Some(header)) => {
                self.out_need = Some((trim.snapshot, header.output_tail));
                Some(header.output_tail)
            }
            Ok(None) => {
                tracing::warn!(
                    stream = self.snap_stream,
                    offset = trim.snapshot,
                    "the last trim names a record that is not a snapshot, keeping .out"
                );
                None
            }
            Err(error) => {
                tracing::warn!(%error, "reading the oldest kept snapshot failed, keeping .out");
                None
            }
        }
    }
}

/// `floor`, lowered to `answered`, the offset below which the executor has
/// answered every request on `.out`, when the workload binds effects. A
/// request deleted unanswered would wait for its answer for good: neither
/// this holder's executor nor the next reads below the head.
fn unanswered_kept(floor: u64, answered: Option<u64>) -> u64 {
    answered.map_or(floor, |answered| floor.min(answered))
}

#[cfg(test)]
mod tests;
