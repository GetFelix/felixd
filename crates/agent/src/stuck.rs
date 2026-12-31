//! When a workload that keeps failing on a transient error counts as stuck.
//!
//! A run that fails with an error from Felix is tried again, since the next
//! attempt resumes from what the streams hold. If attempts keep failing with
//! no progress in between, [`retry`] gives up so that the holder can release
//! the lease and let another node try (docs/design.md, "Leases and failure
//! detection").

use std::future::Future;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use anyhow::Result;
use tokio::sync::Notify;
use tokio::time::Instant;

/// Sentinel value in the atomic step cursor indicating no step is reported yet.
pub(crate) const NO_STEP: u64 = u64::MAX;

/// Callback invoked whenever a resumed workload's pending alarm changes (#456).
type AlarmObserver = Arc<dyn Fn(Option<u64>) + Send + Sync>;

/// What the attempts of one holder have got done. An attempt made progress
/// if it stepped an input beyond the furthest any earlier attempt stepped, or
/// appended a record to the output stream. Replaying inputs the stream
/// already covers, or reconnecting, is not progress.
pub(crate) struct Progress {
    made: AtomicU64,
    /// One past the furthest input offset stepped as new work.
    furthest: AtomicU64,
    /// Next input step already processed by the current live run, shared with
    /// lease renewals (`NO_STEP` while resuming).
    step: Arc<AtomicU64>,
    /// Observer notified when the resumed workload's live alarm changes.
    on_alarm: Option<AlarmObserver>,
    /// Whether the holder's claim record is on the output stream.
    claimed: AtomicBool,
    claimed_notify: Notify,
    workers: Mutex<WorkerLosses>,
}

impl Default for Progress {
    fn default() -> Self {
        Self {
            made: AtomicU64::new(0),
            furthest: AtomicU64::new(0),
            step: Arc::new(AtomicU64::new(NO_STEP)),
            on_alarm: None,
            claimed: AtomicBool::new(false),
            claimed_notify: Notify::new(),
            workers: Mutex::new(WorkerLosses::default()),
        }
    }
}

/// The workers lost under one holder's calls (#379).
#[derive(Default)]
struct WorkerLosses {
    /// The step whose call was last lost alone with its worker, and how many
    /// times in a row it was.
    crashed: Option<(u64, u32)>,
    /// Calls that missed their deadline since the holder last made progress.
    hangs: u32,
    /// The furthest step lost with other calls in flight in its worker, to
    /// be stepped again alone.
    alone_through: Option<u64>,
}

impl Progress {
    /// A [`Progress`] that notifies `observer` whenever the workload's live
    /// pending alarm deadline changes after resume (#456).
    pub(crate) fn with_alarm_observer(
        observer: impl Fn(Option<u64>) + Send + Sync + 'static,
    ) -> Self {
        Self {
            on_alarm: Some(Arc::new(observer)),
            ..Self::default()
        }
    }

    /// Reports the workload's live pending alarm deadline once resumed (#456).
    pub(crate) fn set_alarm(&self, due: Option<u64>) {
        if let Some(observer) = &self.on_alarm {
            observer(due);
        }
    }

    /// Shared handle read by lease renewals to stamp the live step onto each
    /// renewal heartbeat.
    pub(crate) fn step_handle(&self) -> Arc<AtomicU64> {
        Arc::clone(&self.step)
    }

    /// Updates the live next-step reported on lease renewals (`None` while
    /// replaying on startup/retry).
    pub(crate) fn set_step(&self, step: Option<u64>) {
        let raw = step.filter(|&s| s < NO_STEP).unwrap_or(NO_STEP);
        self.step.store(raw, Ordering::Relaxed);
    }

    /// The live next-step currently reported, if the holder has resumed.
    pub(crate) fn observed_step(&self) -> Option<u64> {
        match self.step.load(Ordering::Relaxed) {
            NO_STEP => None,
            n => Some(n),
        }
    }

    /// Notes that the holder's claim record is on the output stream.
    pub(crate) fn claim_landed(&self) {
        self.claimed.store(true, Ordering::SeqCst);
        self.claimed_notify.notify_waiters();
    }

    /// Waits until the holder's claim record is on the output stream.
    pub(crate) async fn claim_on_stream(&self) {
        loop {
            let notified = self.claimed_notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if self.claimed.load(Ordering::SeqCst) {
                return;
            }
            notified.await;
        }
    }

    /// Notes a finished step at `offset`. `new` is whether the output stream
    /// did not already cover it, and `wrote` whether it appended records.
    pub(crate) fn stepped(&self, offset: u64, new: bool, wrote: bool) {
        let beyond = new && self.furthest.fetch_max(offset + 1, Ordering::Relaxed) <= offset;
        if beyond || wrote {
            self.made.fetch_add(1, Ordering::Relaxed);
            self.workers().hangs = 0;
        }
    }

    fn count(&self) -> u64 {
        self.made.load(Ordering::Relaxed)
    }

    fn workers(&self) -> std::sync::MutexGuard<'_, WorkerLosses> {
        self.workers
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// Notes that the step at `offset` was the only call in flight in a
    /// worker that was lost. Returns how many times in a row that step has
    /// been.
    pub(crate) fn crashed(&self, offset: u64) -> u32 {
        let mut workers = self.workers();
        let times = match workers.crashed {
            Some((at, times)) if at == offset => times + 1,
            _ => 1,
        };
        workers.crashed = Some((offset, times));
        times
    }

    /// Notes that the step at `offset` was lost with its worker while other
    /// calls were in flight there, so the holder steps it again alone.
    pub(crate) fn lost_with_others(&self, offset: u64) {
        let mut workers = self.workers();
        workers.alone_through = workers.alone_through.max(Some(offset));
    }

    /// The step up to which the holder runs its worker's calls one at a
    /// time, if any.
    pub(crate) fn alone_through(&self) -> Option<u64> {
        self.workers().alone_through
    }

    /// Notes that the holder stepped `offset` alone, which ends the need
    /// once it is the step [`Progress::alone_through`] names.
    pub(crate) fn passed_alone(&self, offset: u64) -> bool {
        let mut workers = self.workers();
        let passed = workers
            .alone_through
            .is_some_and(|through| offset >= through);
        if passed {
            workers.alone_through = None;
        }
        passed
    }

    /// Notes that a call missed its deadline. Returns how many have since
    /// the holder last made progress.
    pub(crate) fn hung(&self) -> u32 {
        let mut workers = self.workers();
        workers.hangs += 1;
        workers.hangs
    }
}

/// The holder's calls missed their deadline [`HANGS_TO_RELEASE`] times in a
/// row, so [`retry`] stops at once and the holder lets the workload go to
/// another node (#379). A hang never fails the workload: whether a call
/// misses its deadline depends on the machine's load.
#[derive(Debug)]
pub(crate) struct Hung(pub(crate) String);

impl std::fmt::Display for Hung {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "its worker's calls missed their deadline {HANGS_TO_RELEASE} times in a row: {}",
            self.0
        )
    }
}

impl std::error::Error for Hung {}

/// Hangs in a row after which a holder lets a workload go.
pub(crate) const HANGS_TO_RELEASE: u32 = 3;

/// Failed attempts with no progress between them. A bound of zero never
/// calls the workload stuck.
struct Streak {
    bound: Duration,
    /// When the first failure of the streak happened.
    since: Option<Instant>,
}

impl Streak {
    /// Notes that an attempt failed at `now` after running for `ran`.
    /// Returns whether the streak has lasted `bound`.
    ///
    /// The streak starts at a failure, not at the attempt before it. An
    /// attempt that made progress ends the streak before this failure, and
    /// so does one that ran for the whole bound: a quiet workload makes no
    /// progress, but time it spent running well is not time it was stuck.
    fn failed(&mut self, now: Instant, ran: Duration, progressed: bool) -> bool {
        if progressed || ran >= self.bound {
            self.since = None;
        }
        let since = *self.since.get_or_insert(now);
        !self.bound.is_zero() && now.saturating_duration_since(since) >= self.bound
    }
}

/// Runs `attempt` until it returns a value, waiting `delay` after each error
/// and passing it to `failed`. `Err` is the last error, once the attempts
/// have failed for `bound` with no progress between them. A `bound` of zero
/// retries for ever.
pub(crate) async fn retry<T, Fut>(
    bound: Duration,
    delay: Duration,
    progress: &Progress,
    mut attempt: impl FnMut() -> Fut,
    mut failed: impl FnMut(&anyhow::Error),
) -> Result<T>
where
    Fut: Future<Output = Result<T>>,
{
    let mut streak = Streak { bound, since: None };
    loop {
        let (started, before) = (Instant::now(), progress.count());
        let error = match attempt().await {
            Ok(value) => return Ok(value),
            Err(error) => error,
        };
        failed(&error);
        if error.downcast_ref::<Hung>().is_some() {
            return Err(error);
        }
        let progressed = progress.count() != before;
        if streak.failed(Instant::now(), started.elapsed(), progressed) {
            return Err(error);
        }
        tokio::time::sleep(delay).await;
    }
}

#[cfg(test)]
mod tests;
