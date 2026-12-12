//! Appends to a workload's merge log, fenced like its output stream: a claim
//! before anything else, then every append a `publish_if` at the tail.

use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use anyhow::{Result, anyhow, bail};
use felix_client::ConditionalWrite;
use felixd_core::merge::{self, Entry, Reconciled};
use felixd_core::names;

use crate::faults;
use crate::felix::Felix;
use crate::input::merge_unreadable;
use crate::lease::Fence;
use crate::metrics::WorkloadMetrics;
use crate::runner::{LostLease, Superseded, poison};

/// Where a new merge log starts reading `input`. Every input starts at 0, so
/// a workload added after its input was trimmed is left to an operator
/// rather than started in the middle. `sys.facts` is the exception: it holds
/// observations, each node's latest standing for all of its earlier ones,
/// and only the scheduler reads it ([`felixd_core::spec::validate_inputs`]).
/// A scheduler started for the first time reads it from the first fact of
/// the last [`FACTS_SINCE`], or from the oldest Felix holds if that is later
/// (#274). Nodes delete facts only twice that old while no scheduler exists
/// ([`crate::assignments::trim_facts`]), so they never delete what a
/// scheduler that just started reads. The claim records where it started,
/// and replay follows the log's entries, so a replay reads what the holder
/// read.
async fn start_of(felix: &Felix, input: &str) -> Result<u64> {
    if input != names::FACTS {
        return Ok(0);
    }
    let oldest = felix.oldest_held(input).await?;
    let since = micros_ago(facts_since());
    let recent = match felix.offset_for_time(input, since).await? {
        Some(offset) => offset,
        None => felix.read_tail(input).await?,
    };
    Ok(oldest.max(recent))
}

/// How far back a new scheduler reads `sys.facts`. A live node appends a
/// fact every few lease TTLs, and one silent for [`SILENT_INTERVALS`] of its
/// interval is no longer placed on, so a day holds every fact a scheduler
/// starting now acts on for any interval up to eight hours.
///
/// [`SILENT_INTERVALS`]: felixd_core::schedule::SILENT_INTERVALS
pub(crate) const FACTS_SINCE: Duration = Duration::from_secs(24 * 60 * 60);

/// [`FACTS_SINCE`], or what the `facts-since-ms` fault gives in its place.
pub(crate) fn facts_since() -> Duration {
    faults::facts_since_ms().map_or(FACTS_SINCE, Duration::from_millis)
}

/// The time `ago` before now, in microseconds since the Unix epoch.
pub(crate) fn micros_ago(ago: Duration) -> u64 {
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default();
    now.saturating_sub(ago).as_micros() as u64
}

/// Consecutive failed attempts at one write before giving up.
const MAX_ATTEMPTS: u32 = 5;

/// The merge log as this holder writes it.
pub(crate) struct MergeLog<'a> {
    felix: &'a Felix,
    stream: &'a str,
    fence: &'a Fence,
    tail: u64,
    /// Each input's next offset after the last record on the log.
    next: Vec<u64>,
    /// Counts this log's appends when metrics are on.
    pub(crate) metrics: Option<Arc<WorkloadMetrics>>,
}

impl<'a> MergeLog<'a> {
    /// Claims the log for this holder, which already holds the output
    /// stream's claim, and returns it at the tail after the claim.
    ///
    /// The claim goes at the tail just read, after checking the last record
    /// there, so a holder that finds a later epoch stops, and a later holder's
    /// claim landing first refuses this one. Entries an earlier holder
    /// appended before this claim stay: they are the order it chose, and this
    /// holder steps them like its own. Once this claim is on, an earlier
    /// holder's append is refused. A claim of this holder's already last,
    /// from an earlier run under the same lease, is not written again.
    ///
    /// The first claim on an empty log starts every input at 0, except
    /// `sys.facts`, which starts at the oldest record Felix still holds
    /// ([`start_of`]).
    pub(crate) async fn claim(
        felix: &'a Felix,
        stream: &'a str,
        fence: &'a Fence,
        inputs: &[String],
    ) -> Result<MergeLog<'a>> {
        let mut failures = 0;
        loop {
            if !fence.held().await {
                return Err(LostLease.into());
            }
            let tail = felix.tail(stream).await?;
            let last = felix.last_record(stream, tail).await?;
            let decoded = match &last {
                Some(last) => Some(
                    merge::decode(&last.payload)
                        .map_err(|e| merge_unreadable(stream, last.offset, e))?,
                ),
                None => None,
            };
            let mut next = merge::cursor(decoded.as_ref(), inputs.len()).map_err(poison)?;
            if decoded.is_none() {
                for (at, input) in inputs.iter().enumerate() {
                    next[at] = start_of(felix, input).await?;
                }
            }
            let mut log = MergeLog {
                felix,
                stream,
                fence,
                tail,
                next,
                metrics: None,
            };
            if let Some(found) = &decoded {
                if found.epoch() > fence.epoch() {
                    tracing::info!(stream, epoch = found.epoch(), "a later holder merged");
                    return Err(Superseded(found.epoch()).into());
                }
                if found.epoch() == fence.epoch() {
                    return Ok(log);
                }
            }
            faults::before_merge_claim();
            let claim = merge::encode_claim(fence.epoch(), &log.next, fence.node());
            match send(felix, stream, vec![claim], tail, faults::Write::MergeClaim).await {
                Ok(ConditionalWrite::Written { offset }) if offset == tail => {
                    log.tail += 1;
                    return Ok(log);
                }
                Ok(ConditionalWrite::Written { offset }) => {
                    return Err(poison(format!(
                        "{stream} wrote a claim at {offset}, expected {tail}"
                    )));
                }
                // Read the tail again: the records past it decide.
                Ok(ConditionalWrite::Refused { .. }) => {}
                Err(error) => {
                    failures += 1;
                    if failures >= MAX_ATTEMPTS {
                        return Err(error.context(format!("claim {stream}")));
                    }
                    tracing::warn!(stream, %error, "merge claim failed, checking the tail");
                }
            }
        }
    }

    /// The log's next offset, as far as this holder knows.
    pub(crate) fn tail(&self) -> u64 {
        self.tail
    }

    /// Each input's next offset after the last record on the log.
    pub(crate) fn next(&self) -> &[u64] {
        &self.next
    }

    /// The most entries one [`Self::append`] may take.
    pub(crate) fn per_write(&self) -> usize {
        let fits = merge::entries_per_write(self.next.len());
        faults::merge_write_limit()
            .map_or(fits, |k| k.min(fits))
            .max(1)
    }

    /// Appends `entries`, at most [`Self::per_write`] of them, in one write
    /// and returns the offset each landed at, which is the offset of its step.
    /// A refused write, or one whose answer was lost, is settled by
    /// [`merge::reconcile`]: this holder's own records are taken as written,
    /// and a later holder's end the run.
    pub(crate) async fn append(&mut self, entries: &[Entry]) -> Result<Vec<u64>> {
        let mut next = self.next.clone();
        let mut batch: Vec<Vec<u8>> = entries
            .iter()
            .map(|&entry| merge::encode_entry(self.fence.epoch(), entry, &mut next))
            .collect();
        let mut landed = Vec::with_capacity(entries.len());
        let mut failures = 0;
        while !batch.is_empty() {
            if !self.fence.held().await {
                return Err(LostLease.into());
            }
            faults::before_merge();
            let write = faults::Write::Merge;
            let sent = send(self.felix, self.stream, batch.clone(), self.tail, write).await;
            let seen_tail = match sent {
                Ok(ConditionalWrite::Written { offset }) if offset == self.tail => {
                    let count = batch.len() as u64;
                    landed.extend(offset..offset + count);
                    self.tail += count;
                    break;
                }
                Ok(ConditionalWrite::Written { offset }) => {
                    return Err(poison(format!(
                        "{} wrote at {offset}, expected {}",
                        self.stream, self.tail
                    )));
                }
                Ok(ConditionalWrite::Refused { tail }) => tail,
                Err(error) => {
                    failures += 1;
                    if failures >= MAX_ATTEMPTS {
                        return Err(error.context(format!("append to {}", self.stream)));
                    }
                    tracing::warn!(stream = self.stream, %error, "merge append failed, checking the tail");
                    self.felix.tail(self.stream).await?
                }
            };
            if seen_tail < self.tail {
                return Err(poison(format!(
                    "{} ends at {seen_tail}, before the {} already written",
                    self.stream, self.tail
                )));
            }
            let found = self
                .felix
                .read_range(self.stream, self.tail, seen_tail)
                .await?;
            let existing: Vec<&[u8]> = found.iter().map(|r| r.payload.as_ref()).collect();
            match merge::reconcile(self.fence.epoch(), &batch, &existing) {
                Reconciled::Skip(n) => {
                    landed.extend(found[..n].iter().map(|r| r.offset));
                    batch.drain(..n);
                    self.tail = seen_tail;
                }
                Reconciled::Superseded { epoch } => {
                    tracing::info!(stream = self.stream, epoch, "a later holder merged");
                    return Err(Superseded(epoch).into());
                }
                Reconciled::Diverged => {
                    return Err(anyhow!(
                        "{} holds records at {}..{seen_tail} this holder did not write",
                        self.stream,
                        self.tail
                    ));
                }
            }
        }
        self.next = next;
        if let Some(m) = &self.metrics {
            m.merged(entries.len());
        }
        faults::after_merge();
        Ok(landed)
    }
}

/// `publish_if`, or the dropped request, lost answer or refused oversized
/// write a test fault asks for.
async fn send(
    felix: &Felix,
    stream: &str,
    records: Vec<Vec<u8>>,
    at: u64,
    write: faults::Write,
) -> Result<ConditionalWrite> {
    if faults::merge_write_limit().is_some_and(|limit| records.len() > limit) {
        bail!(
            "injected: a write of {} merge records is too large",
            records.len()
        );
    }
    match faults::answer(write) {
        faults::Answer::Sent => felix.publish_if(stream, records, at).await,
        faults::Answer::Dropped => Err(anyhow!("injected: the request was dropped")),
        faults::Answer::Lost => {
            felix.publish_if(stream, records, at).await?;
            Err(anyhow!("injected: the answer was lost"))
        }
    }
}
