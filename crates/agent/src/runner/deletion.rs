//! Deleting what other workloads share with this one: its `.out` and the
//! inputs it reads. Each goes only as far as the lowest floor of every
//! workload that reads it ([`felixd_core::readers`]). `.placed` follows
//! `.out`, to the oldest claim it keeps, and so does `.resp`, to the first
//! record about a request `.out` keeps ([`response::floor`]).

use felixd_core::output::OutputHeader;
use felixd_core::readers::{self as rule, Known};
use felixd_core::{names, output, placement, response, trim::Trim};

use super::Steps;
use crate::executor;
use crate::readers;
use crate::retention::{self, Deletion, Kind};
use crate::snapshots;
use crate::views;

/// How many `.placed` offsets one trim of `.out` reads to trim `.placed`. One
/// record per claim, so a page is many failovers; the rest waits for the next
/// trim.
const PLACED_PAGE: u64 = 1024;

/// How many offsets after the `.out` floor are read to find its first record.
/// Offsets that hold no record, like a new leader's first, are few.
const OUT_LOOK: u64 = 16;

/// How many `.resp` offsets one trim of `.out` reads to trim `.resp`; the
/// rest waits for the next trim.
const RESP_PAGE: u64 = 1024;

/// How many offsets after the `.out` floor are read to find the first
/// output kept there. Trim records and claims between outputs carry none.
const KEPT_LOOK: u64 = 64;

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
        if output {
            if self.delete_output(trim, id, &known).await == Deletion::Unavailable {
                return;
            }
            self.delete_responses(trim, id).await;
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
    /// readers' floors, and of how far its view has folded. It lands at the tail this owner expects, so a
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
        let mut floor = floor;
        let folds = self
            .spec
            .view
            .iter()
            .map(String::as_str)
            .chain(self.spec.answers.map(|_| felixd_core::calls::ANSWER));
        for view in folds {
            match views::folded_to(self.felix, id, view).await {
                Ok(folded) => floor = floor.min(folded),
                Err(error) => {
                    tracing::warn!(workload = id, %error, "finding how far the view has got failed, keeping .out");
                    return Deletion::Later;
                }
            }
        }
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

    /// Trims `wl.<id>.resp` of a workload that binds effects, below the
    /// trim's floor for it, which its resume needs, and below the first
    /// start or response about a request `.out` still keeps
    /// ([`response::floor`]). The next holder's executor reads both streams
    /// from their heads, and `.out` goes first, so it never finds a request
    /// whose answer is deleted. What does not land waits for the next trim.
    async fn delete_responses(&mut self, trim: &Trim, id: &str) {
        if !self.spec.asks() || self.deleted.out_floor == 0 {
            return;
        }
        let Some(&need) = trim.input_floors.get(self.spec.inputs.len()) else {
            return;
        };
        let stream = names::response_stream(id);
        if self.deleted.resp_floor == 0 {
            // A holder that took over finds what an earlier one deleted.
            match self.felix.oldest_held(&stream).await {
                Ok(oldest) => self.deleted.resp_floor = oldest,
                Err(error) => {
                    tracing::warn!(stream, %error, "finding the head of .resp failed, keeping it");
                    return;
                }
            }
        }
        let from = self.deleted.resp_floor;
        if need <= from {
            return;
        }
        let Some(kept) = self.first_kept_header(self.deleted.out_floor).await else {
            return;
        };
        let end = need.min(from.saturating_add(RESP_PAGE));
        let records = match self.felix.read_back(&stream, from, end).await {
            Ok((records, _)) => records,
            Err(error) => {
                tracing::warn!(stream, %error, "reading .resp failed, keeping it");
                return;
            }
        };
        let read = records.iter().map(|r| (r.offset, &r.payload[..]));
        let floor = response::floor(read, kept, end);
        if floor <= from {
            return;
        }
        if let Deletion::Done { .. } = self.trim_at_tail(&stream, floor, Kind::Owned).await {
            self.deleted.resp_floor = floor;
        }
    }

    /// The header of the first output `.out` keeps at or after `out_floor`.
    /// When `.out` holds none from there to its tail, every request is
    /// before the tail, so the greatest header stands for it. `None` when
    /// none is found close after the floor, or `.out` cannot be read.
    async fn first_kept_header(&self, out_floor: u64) -> Option<OutputHeader> {
        let tail = self.log.tail();
        let end = tail.min(out_floor.saturating_add(KEPT_LOOK));
        let records = match self
            .felix
            .read_range(&self.spec.output, out_floor, end)
            .await
        {
            Ok(records) => records,
            Err(error) => {
                tracing::warn!(%error, "reading the first output .out keeps failed, keeping .resp");
                return None;
            }
        };
        let found = records
            .iter()
            .find_map(|r| output::decode(&r.payload).ok().and_then(|r| r.written()))
            .map(|written| written.header);
        match found {
            Some(header) => Some(header),
            None if end == tail => Some(OutputHeader {
                input_offset: u64::MAX,
                index: u32::MAX,
            }),
            None => None,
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
