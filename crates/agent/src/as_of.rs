//! Where a state "as of a time" ends on the stream whose offsets number a
//! workload's steps, for `felixd replay --to <time>` and `felixd at` (#397).
//! `offset_for_time` alone can be wrong at both ends: below the history
//! Felix still holds it answers with the oldest offset held, and past the
//! last committed record it answers with nothing, where the tail also
//! counts records not committed yet.

use anyhow::Result;
use felix_client::StreamRecord;

use crate::felix::{Felix, Trimmed};

/// What finding the end needs to read of a stream.
pub(crate) trait AppendTimes {
    /// The next offset of `stream`.
    async fn tail(&self, stream: &str) -> Result<u64>;
    /// The first offset appended at or after `at_micros`, or `None` when no
    /// committed record is that recent.
    async fn first_at_or_after(&self, stream: &str, at_micros: u64) -> Result<Option<u64>>;
    /// Whether Felix still holds input `offset`: `false` once it is
    /// trimmed. An offset that holds no record is held.
    async fn held(&self, stream: &str, offset: u64) -> Result<bool>;
    /// The records at `from..end` for a reader walking back, and whether
    /// the walk ends there, as [`Felix::read_back`].
    async fn read_back(
        &self,
        stream: &str,
        from: u64,
        end: u64,
    ) -> Result<(Vec<StreamRecord>, bool)>;
}

impl AppendTimes for Felix {
    async fn tail(&self, stream: &str) -> Result<u64> {
        Felix::tail(self, stream).await
    }

    async fn first_at_or_after(&self, stream: &str, at_micros: u64) -> Result<Option<u64>> {
        self.offset_for_time(stream, at_micros).await
    }

    async fn held(&self, stream: &str, offset: u64) -> Result<bool> {
        match self.read_range(stream, offset, offset + 1).await {
            Ok(_) => Ok(true),
            Err(error) if Trimmed::of(&error).is_some() => Ok(false),
            Err(error) => Err(error),
        }
    }

    async fn read_back(
        &self,
        stream: &str,
        from: u64,
        end: u64,
    ) -> Result<(Vec<StreamRecord>, bool)> {
        Felix::read_back(self, stream, from, end).await
    }
}

/// Felix has deleted the inputs that would show which were appended before
/// the time asked for. The archive keeps its own times (#76), so `felixd at`
/// falls back to it on this, and only this, refusal.
#[derive(Debug)]
pub(crate) struct InputsDeleted {
    message: String,
}

impl std::fmt::Display for InputsDeleted {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for InputsDeleted {}

fn deleted(message: String) -> anyhow::Error {
    InputsDeleted { message }.into()
}

/// One past the last input of `stream` appended before `at_micros`: the
/// steps a state as of that time includes are those below it.
///
/// When Felix names a first input at or after the time, the end is that
/// input, unless the one before it is trimmed: then nothing left on the
/// stream shows when the inputs below were appended, and the oldest offset
/// held is no answer. When no committed input is that recent, the end is
/// past the last input read back from the tail whose append time is before
/// the time, so an input that commits meanwhile, appended later, is not
/// counted.
pub(crate) async fn end_before(
    felix: &impl AppendTimes,
    stream: &str,
    at_micros: u64,
) -> Result<u64> {
    let tail = felix.tail(stream).await?;
    if let Some(first) = felix.first_at_or_after(stream, at_micros).await? {
        let end = first.min(tail);
        if end > 0 && !felix.held(stream, end - 1).await? {
            return Err(deleted(format!(
                "{stream} no longer holds the inputs before offset {end}, the first it holds \
                 appended at or after that time, so it cannot show which were appended before it"
            )));
        }
        return Ok(end);
    }
    let mut end = tail;
    let mut window = 16;
    while end > 0 {
        let from = end.saturating_sub(window);
        let (records, ended) = felix.read_back(stream, from, end).await?;
        if let Some(last) = records
            .iter()
            .rev()
            .find(|r| r.timestamp_micros < at_micros)
        {
            return Ok(last.offset + 1);
        }
        if ended {
            break;
        }
        end = from;
        window = window.saturating_mul(8);
    }
    if !felix.held(stream, 0).await? {
        return Err(deleted(format!(
            "{stream} no longer holds its first inputs, and none it holds was appended before \
             that time, so it cannot show which were"
        )));
    }
    Ok(0)
}

#[cfg(test)]
mod tests;
