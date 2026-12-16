//! Whether this node can reach Felix. A node that can't reports itself as
//! `degraded` locally (#99): a node state apart from the workload state
//! `felixd ps` shows, since `ps` reads Felix and this node can't write to it.
//! It marks nothing failed. Its holders pause at two thirds of the lease TTL
//! as usual, and it claims again once Felix answers.
//!
//! Every call this node makes that says something about Felix is noted here:
//! reading its drain mark every second, writing its `nodes` entry, renewing a
//! lease, claiming one and appending its facts. The node is degraded once a
//! call has failed and none has been answered for the time a holder runs
//! without a renewal ([`LeaseTiming::stop_after`]), so by then every lease it
//! holds is paused. A read of the drain mark still waiting that long counts
//! as failed, so a node whose calls hang rather than fail is degraded too.
//! Any answer ends it, a refusal included, since a refusal is Felix
//! answering.
//!
//! [`LeaseTiming::stop_after`]: felixd_core::lease::LeaseTiming::stop_after

use std::collections::BTreeMap;
use std::sync::Mutex;
use std::time::Duration;

use tokio::time::Instant;

/// How often a node looks at whether it is degraded.
pub(crate) const CHECK_EVERY: Duration = Duration::from_secs(1);

/// What this node knows of its calls to Felix, shared by every task that
/// makes one.
#[derive(Debug)]
pub(crate) struct Reach {
    state: Mutex<State>,
}

#[derive(Debug)]
struct State {
    /// When a call was last answered, or when the node started.
    answered_at: Instant,
    /// Whether a call failed since then.
    missed: bool,
    /// When each call still waiting for its answer was sent, by a number of
    /// its own.
    waiting: BTreeMap<u64, Instant>,
    next: u64,
    /// When the node last said it was degraded, while it is.
    degraded_since: Option<Instant>,
}

/// A change in whether the node is degraded.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Change {
    /// No call was answered for `silent`, and one failed.
    Degraded { silent: Duration },
    /// A call was answered again, `after` it said it was degraded.
    Back { after: Duration },
}

impl Default for Reach {
    fn default() -> Reach {
        Reach::new(Instant::now())
    }
}

impl Reach {
    pub(crate) fn new(now: Instant) -> Reach {
        Reach {
            state: Mutex::new(State {
                answered_at: now,
                missed: false,
                waiting: BTreeMap::new(),
                next: 0,
                degraded_since: None,
            }),
        }
    }

    fn state(&self) -> std::sync::MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Notes a call Felix answered, now.
    pub(crate) fn answered(&self) {
        self.answered_at(Instant::now());
    }

    pub(crate) fn answered_at(&self, at: Instant) {
        let mut state = self.state();
        state.answered_at = state.answered_at.max(at);
        state.missed = false;
    }

    /// Notes a call that failed: it got no answer, or an error.
    pub(crate) fn missed(&self) {
        self.state().missed = true;
    }

    /// Notes a call sent now, until the guard is dropped. One still waiting
    /// as long as the node may go unanswered counts as failed.
    pub(crate) fn waiting(&self) -> Waiting<'_> {
        self.waiting_from(Instant::now())
    }

    fn waiting_from(&self, at: Instant) -> Waiting<'_> {
        let mut state = self.state();
        let call = state.next;
        state.next += 1;
        state.waiting.insert(call, at);
        Waiting { reach: self, call }
    }

    /// Notes a call's result: an answer or a failure.
    pub(crate) fn note<T, E>(&self, result: &Result<T, E>) {
        match result {
            Ok(_) => self.answered(),
            Err(_) => self.missed(),
        }
    }

    /// Whether the node is degraded as of `now`, for holders that run
    /// `within` without a renewal: a call has failed since the last answer,
    /// or one has waited `within`, and that answer is `within` old or older.
    /// Returns a change from the last time it was asked.
    pub(crate) fn check(&self, now: Instant, within: Duration) -> Option<Change> {
        let mut state = self.state();
        let silent = now.saturating_duration_since(state.answered_at);
        let stuck = (state.waiting.values().min())
            .is_some_and(|&sent| now.saturating_duration_since(sent) >= within);
        let degraded = (state.missed || stuck) && silent >= within;
        match (degraded, state.degraded_since) {
            (true, None) => {
                state.degraded_since = Some(now);
                Some(Change::Degraded { silent })
            }
            (false, Some(since)) => {
                state.degraded_since = None;
                Some(Change::Back {
                    after: now.saturating_duration_since(since),
                })
            }
            _ => None,
        }
    }
}

/// A call still waiting for its answer. See [`Reach::waiting`].
pub(crate) struct Waiting<'a> {
    reach: &'a Reach,
    call: u64,
}

impl Drop for Waiting<'_> {
    fn drop(&mut self) {
        self.reach.state().waiting.remove(&self.call);
    }
}

#[cfg(test)]
mod tests;
