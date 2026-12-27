//! Stretches of a stream's offsets that hold no record.
//!
//! A shard that Felix forms again after a power cut goes on more than a
//! million offsets above where it was, so that no offset is given out twice.
//! A walk back from the tail, a few offsets at a time, would take hours to
//! cross that. So a read that comes back empty finds the last record below
//! it by halving ([`after_last`](felixd_core::gaps::after_last)), and what lies
//! between is remembered: a walk then crosses it without asking a broker.
//! Offsets below a committed tail never gain a record, so a stretch once seen
//! empty stays so for as long as the stream does. One deleted and made again
//! under its name starts over at 0, which its tail shows.

use std::collections::BTreeMap;
use std::sync::{Mutex, MutexGuard};

/// How many stretches a stream keeps, the highest ones. Each is one more
/// time the shard was formed again.
const KEPT: usize = 64;

/// The empty stretches a client has met, by stream: the end of each to its
/// start.
#[derive(Default)]
pub(super) struct Gaps(Mutex<BTreeMap<String, BTreeMap<u64, u64>>>);

impl Gaps {
    /// Where the empty stretch that reaches up to `end` starts, or `end`
    /// when none is known.
    pub(super) fn below(&self, stream: &str, end: u64) -> u64 {
        let streams = self.lock();
        let Some((_, &start)) = streams.get(stream).and_then(|s| s.range(end..).next()) else {
            return end;
        };
        start.min(end)
    }

    /// `tail` is the stream's next offset. No stretch reaches above it, unless
    /// the stream was made again since: then nothing noted of it holds.
    pub(super) fn seen_tail(&self, stream: &str, tail: u64) {
        let mut streams = self.lock();
        let highest = streams.get(stream).and_then(|s| s.last_key_value());
        if highest.is_some_and(|(&end, _)| end > tail) {
            streams.remove(stream);
        }
    }

    /// `start..end` of `stream` holds no record.
    pub(super) fn note(&self, stream: &str, start: u64, end: u64) {
        if start >= end {
            return;
        }
        let mut streams = self.lock();
        let gaps = streams.entry(stream.to_owned()).or_default();
        // One it holds or touches becomes part of it.
        let within: Vec<u64> = gaps.range(start..=end).map(|(&end, _)| end).collect();
        let start = within
            .into_iter()
            .filter_map(|end| gaps.remove(&end))
            .fold(start, u64::min);
        gaps.insert(end, start);
        while gaps.len() > KEPT {
            gaps.pop_first();
        }
    }

    fn lock(&self) -> MutexGuard<'_, BTreeMap<String, BTreeMap<u64, u64>>> {
        self.0.lock().unwrap_or_else(|e| e.into_inner())
    }
}

#[cfg(test)]
mod tests;
