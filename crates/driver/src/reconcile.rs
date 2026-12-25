//! The loop around a plugin's step: one resource, held under a claim,
//! moved toward its desired entry one keyed step at a time (#423,
//! "Reconciling").
//!
//! A plugin gives four things ([`Plugin`]): what it sees of a resource on
//! the host, the status it reports, the next step, which is a pure function
//! of what it is given, and how to take a step, or find whether an earlier
//! one happened. A [`Resource`] does the rest, in each [`Resource::round`]:
//!
//! 1. Once, on the first round: settles this resource's intents the action
//!    log has with no outcome, asking the plugin whether each happened.
//! 2. Sees the resource and reports it in `observed`, at the desired version
//!    last acted on, while the claim is held.
//! 3. Asks the plugin for the next step and, only while the claim is held,
//!    appends its intent, takes it under the intent's key, and appends the
//!    outcome. The step carries the claim's epoch, for a fenced target.
//!
//! Two rules are the loop's, whatever the plugin says. Nothing is taken,
//! reported or released while the claim is in doubt or lost. And nothing is
//! taken for a desired version below the one last acted on, except to stop
//! what is no longer placed here. A claim the observed entry shows a later
//! epoch for is [`Superseded`](crate::observed::Superseded), and ends the
//! loop.
//!
//! The rounds' timing is the caller's: after a desired change, a claim
//! change, or a while, as [`Resource::run`] does.
//!
//! **Which resources.** A host's set of resources can come from an index
//! entry in `desired`, such as `vm-qemu.host.<host>` listing what is placed
//! there, and change while the loops run: [`changes`] gives what to claim and
//! what to let go. A resource taken off the index is not dropped at once: its
//! loop goes on with `placed` false, so the plugin can stop what runs there
//! first, and [`Round::Finished`] says when the plugin has nothing more to do
//! for it ([`Next::Release`]), and its claim can be released. That lets the
//! next host start the resource, so a plugin still waiting for it to stop
//! answers a wait.

use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result};
use tokio::sync::{Mutex, watch};

use crate::actions::{ActionKey, ActionLog, Intent, Log, Verdict};
use crate::claim::{Claim, State};
use crate::desired::{self, Desired, Found};
use crate::observed::{self, Entry, Events, Reporter};

/// What a plugin knows how to do with its resources.
pub trait Plugin: Send + Sync {
    /// What the driver sees of a resource on the host.
    type Seen: Send + Sync;

    /// Sees `resource` on the host now.
    fn see(&self, resource: &str) -> impl Future<Output = Result<Self::Seen>> + Send;

    /// What goes in the resource's observed entry.
    fn status(&self, seen: &Self::Seen) -> serde_json::Value;

    /// What to do next for `resource`. `desired` is `None` until the first
    /// read. `acted_on` is the desired version the driver last acted on: a desired entry below
    /// it is a cache that is behind. `placed` is false once the host's index
    /// no longer lists the resource: the plugin stops what runs here, then
    /// answers [`Next::Release`]. No I/O: every rule is the plugin's to test
    /// on its own.
    fn next(
        &self,
        resource: &str,
        desired: Option<&Desired>,
        seen: &Self::Seen,
        claim: &State,
        acted_on: u64,
        placed: bool,
    ) -> Next;

    /// Takes `step` on `resource` for desired `version`, the entry `next`
    /// was given (`desired`, so a step acts on exactly the version its intent
    /// names), under `epoch`, the claim's fencing token, deduplicated on
    /// `key`.
    fn act(
        &self,
        resource: &str,
        step: &str,
        desired: Option<&Desired>,
        version: u64,
        epoch: u64,
        key: &ActionKey,
    ) -> impl Future<Output = Result<Verdict>> + Send;

    /// Whether `step` can't be taken back, such as powering a VM down for a
    /// deleted entry. Before one, the loop reads the desired entry again and
    /// asks [`Plugin::next`] again, since a cache that is behind can say an
    /// entry is gone, or old, when it is not (#423, "When the cache is
    /// behind"). None is, unless the plugin says so.
    fn destructive(&self, step: &str) -> bool {
        let _ = step;
        false
    }

    /// Whether the step an intent with no outcome named, under `key`,
    /// happened: the target is asked by the key, never told to do it again.
    fn probe(
        &self,
        intent: &Intent,
        key: &ActionKey,
    ) -> impl Future<Output = Result<Verdict>> + Send;
}

/// What a plugin wants next for a resource.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Next {
    /// Take this step.
    Step(String),
    /// Nothing now; look again on the next round.
    Wait,
    /// Nothing for this long, unless something changes first.
    WaitFor(Duration),
    /// The resource is as the desired entry wants it. Its version counts as
    /// acted on, so the controllers see that the driver has it, also when
    /// it asked for nothing new.
    Settled,
    /// Nothing more to do here: release the claim. The loop ends.
    Release,
}

/// What a round did.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Round {
    /// Took `step`, with what came of it.
    Took { step: String, verdict: Verdict },
    /// The plugin had no step, or the claim was not held. With a time, the
    /// plugin asked for no round before it unless something changes.
    Waited(Option<Duration>),
    /// The plugin has nothing more to do for the resource: release its
    /// claim.
    Finished,
}

/// Settles the open intents on the host's action log of resources this host
/// runs no [`Resource`] for, such as a VM that moved away or is no longer
/// listed: `runs` says which it does. A resource's own loop settles its
/// intents on its first held round, so these would otherwise stay open, and
/// [`ActionLog::checkpoint`] could never pass them. The plugin probes each by
/// its key, as for its own; a probe that fails leaves the intent open, to be
/// probed again on the next call, since the target may yet say. Call it
/// after opening the log and after each change to the index, with `runs`
/// covering every resource a loop holds or is about to claim. Returns how
/// many it settled.
pub async fn settle_others<P: Plugin, L: Log>(
    plugin: &P,
    log: &Mutex<ActionLog<L>>,
    runs: impl Fn(&str) -> bool,
) -> Result<usize> {
    let open: Vec<(u64, Intent)> = log
        .lock()
        .await
        .open_intents()
        .filter(|(_, intent)| !runs(&intent.resource))
        .map(|(at, intent)| (at, intent.clone()))
        .collect();
    let mut settled = 0;
    for (at, intent) in &open {
        let key = intent.key(*at);
        let verdict = match plugin.probe(intent, &key).await {
            Ok(verdict) => verdict,
            Err(error) => {
                tracing::warn!(resource = %intent.resource, %key, error = %format!("{error:#}"), "could not find whether a step happened; asking again later");
                continue;
            }
        };
        log.lock()
            .await
            .outcome(
                *at,
                verdict,
                "found on settling, for a resource this host does not run",
            )
            .await?;
        settled += 1;
    }
    Ok(settled)
}

/// What a new index asks of a host's loops: the resources to claim, and
/// those to mark as no longer placed, each in order.
pub fn changes(
    before: &std::collections::BTreeSet<String>,
    after: &std::collections::BTreeSet<String>,
) -> (Vec<String>, Vec<String>) {
    (
        after.difference(before).cloned().collect(),
        before.difference(after).cloned().collect(),
    )
}

/// One resource's loop.
pub struct Resource<P, L, E, V, S> {
    pub plugin: Arc<P>,
    /// Where the desired entry is read again before a destructive step.
    pub source: S,
    /// The host's action log, shared by its resources.
    pub log: Arc<Mutex<ActionLog<L>>>,
    pub entry: E,
    pub reporter: Arc<Reporter<V>>,
    /// The resource claim as last renewed.
    pub claim: Claim,
    /// Where the claim stands.
    pub state: watch::Receiver<State>,
    /// The desired entry as last handed out.
    pub desired: Option<Desired>,
    /// The desired version the driver last acted on, from the observed
    /// entry's floor at first.
    pub acted_on: u64,
    /// Whether the host's index still lists the resource.
    pub placed: bool,
    /// Whether this resource's open intents have their outcomes. False
    /// again while a step's own is open, so one whose outcome could not be
    /// written is settled by the next round.
    settled: bool,
    /// Whether the last read again found the entry as already handed out.
    confirmed: bool,
}

impl<P, L, E, V, S> Resource<P, L, E, V, S>
where
    P: Plugin,
    L: Log,
    E: Entry,
    V: Events,
    S: desired::Source,
{
    /// The loop of `claim`'s resource, starting from what its observed entry
    /// says was acted on.
    pub async fn new(
        plugin: Arc<P>,
        source: S,
        log: Arc<Mutex<ActionLog<L>>>,
        entry: E,
        reporter: Arc<Reporter<V>>,
        claim: Claim,
        state: watch::Receiver<State>,
    ) -> Result<Self> {
        let acted_on = Reporter::<V>::floor(&entry).await?;
        Ok(Resource {
            plugin,
            source,
            log,
            entry,
            reporter,
            claim,
            state,
            desired: None,
            acted_on,
            placed: true,
            settled: false,
            confirmed: false,
        })
    }

    fn key(&self) -> &str {
        &self.claim.key
    }

    fn held(&self) -> bool {
        *self.state.borrow() == State::Held
    }

    /// Reports `seen` at the version last acted on.
    async fn report(&mut self, seen: &P::Seen) -> Result<()> {
        let status = self.plugin.status(seen);
        let reported = self
            .reporter
            .report(&self.entry, &self.claim, self.acted_on, status)
            .await;
        match reported {
            Ok(_) => Ok(()),
            // The entry names a later desired version: this driver
            // restarted from an older floor. Take it, so nothing below it
            // is acted on.
            Err(error) => match error.downcast_ref::<observed::Behind>() {
                Some(behind) => {
                    self.acted_on = self.acted_on.max(behind.floor);
                    Ok(())
                }
                None => Err(error),
            },
        }
    }

    /// One pass: settle, see and report, then at most one step.
    pub async fn round(&mut self) -> Result<Round> {
        if !self.settled && self.held() {
            self.settled = self.settle().await?;
        }
        let seen = self
            .plugin
            .see(self.key())
            .await
            .with_context(|| format!("seeing {}", self.key()))?;
        if self.held() {
            self.report(&seen).await?;
        }
        let state = self.state.borrow().clone();
        let mut next = self.next(&seen, &state);
        if state != State::Held {
            return Ok(Round::Waited(None));
        }
        if let Next::Step(step) = &next
            && self.plugin.destructive(step)
        {
            // Read the entry again, and take the step only if the plugin
            // still wants one on what it reads.
            if !self.read_again().await? {
                return Ok(Round::Waited(None));
            }
            next = self.next(&seen, &state);
            if let Next::Step(step) = &next
                && self.plugin.destructive(step)
                && !self.confirmed
            {
                return Ok(Round::Waited(None));
            }
        }
        let version = match &self.desired {
            Some(Desired::Set { version, .. }) => *version,
            // A step for a deleted or unread entry acts on what was last
            // acted on.
            _ => self.acted_on,
        };
        let behind = version < self.acted_on;
        let step = match next {
            // A cache that is behind. What is no longer placed here is
            // stopped whatever its entry says.
            Next::Step(_) if behind && self.placed => return Ok(Round::Waited(None)),
            // An intent of this resource is still open: whether its step
            // happened is not known, and a new step, under a new key, could
            // do it again. Probe again first.
            Next::Step(_) if !self.settled => return Ok(Round::Waited(None)),
            Next::Step(step) => step,
            Next::Wait => return Ok(Round::Waited(None)),
            Next::WaitFor(wait) => return Ok(Round::Waited(Some(wait))),
            Next::Settled => {
                if version > self.acted_on {
                    self.acted_on = version;
                    self.report(&seen).await?;
                }
                return Ok(Round::Waited(None));
            }
            Next::Release => return Ok(Round::Finished),
        };
        let intent = Intent {
            resource: self.key().to_owned(),
            epoch: self.claim.epoch,
            desired_version: version,
            step: step.clone(),
        };
        self.settled = false;
        let at = self.log.lock().await.intent(intent.clone()).await?;
        let key = intent.key(at);
        // The claim may have gone since `next` was asked: reading again and
        // writing the intent both wait for Felix.
        let verdict = if !self.held() {
            Verdict::Failed
        } else {
            let acted = self
                .plugin
                .act(
                    self.key(),
                    &step,
                    self.desired.as_ref(),
                    version,
                    self.claim.epoch,
                    &key,
                )
                .await;
            match acted {
                Ok(verdict) => verdict,
                // The intent stays open, and the next round probes it by its
                // key before any other step.
                Err(error) => {
                    tracing::warn!(resource = %self.key(), %step, error = %format!("{error:#}"), "a step failed in a way the target could not answer; finding out whether it happened");
                    return Ok(Round::Waited(None));
                }
            }
        };
        self.log
            .lock()
            .await
            .outcome(at, verdict, &format!("{step} for version {version}"))
            .await?;
        self.settled = true;
        if verdict == Verdict::Done {
            self.acted_on = self.acted_on.max(version);
        }
        Ok(Round::Took { step, verdict })
    }

    fn next(&self, seen: &P::Seen, state: &State) -> Next {
        self.plugin.next(
            self.key(),
            self.desired.as_ref(),
            seen,
            state,
            self.acted_on,
            self.placed,
        )
    }

    /// Reads the desired entry again, for a destructive step. False, with
    /// nothing changed, when the read is older than the entry already
    /// handed out, a view has no entry for the resource, or the controller's
    /// own record does not say what the read found ([`desired::Source::vouch`]):
    /// nothing destructive is taken on a cache that is behind or was written
    /// by someone else.
    async fn read_again(&mut self) -> Result<bool> {
        let found = self
            .source
            .get(self.key())
            .await
            .with_context(|| format!("reading {} again", self.key()))?;
        let fresh = match &found {
            Found::Set { version, value } => Desired::Set {
                version: *version,
                value: value.clone(),
            },
            Found::Absent | Found::Deleted { .. } => Desired::Deleted,
            Found::NotYet => return Ok(false),
        };
        let had = match &self.desired {
            Some(Desired::Set { version, .. }) => *version,
            _ => 0,
        };
        if let Desired::Set { version, .. } = &fresh
            && *version < had.max(self.acted_on)
        {
            return Ok(false);
        }
        if !self
            .source
            .vouch(self.key(), &found)
            .await
            .with_context(|| format!("checking {} against its controller's record", self.key()))?
        {
            tracing::warn!(resource = %self.key(), "the desired entry is not what its controller wrote; no step that can't be undone is taken on it");
            return Ok(false);
        }
        self.confirmed = self.desired.as_ref() == Some(&fresh);
        self.desired = Some(fresh);
        Ok(true)
    }

    /// Settles this resource's intents with no outcome: the plugin finds
    /// whether each happened, by its key. False when a probe failed: that
    /// intent stays open, and no step is taken until a later round settles
    /// it.
    async fn settle(&mut self) -> Result<bool> {
        let open: Vec<(u64, Intent)> = self
            .log
            .lock()
            .await
            .open_intents()
            .filter(|(_, intent)| intent.resource == self.claim.key)
            .map(|(at, intent)| (at, intent.clone()))
            .collect();
        let mut all = true;
        for (at, intent) in open {
            let key = intent.key(at);
            let verdict = match self.plugin.probe(&intent, &key).await {
                Ok(verdict) => verdict,
                Err(error) => {
                    tracing::warn!(resource = %self.key(), %key, error = %format!("{error:#}"), "could not find whether a step happened; asking again on the next round");
                    all = false;
                    continue;
                }
            };
            self.log
                .lock()
                .await
                .outcome(at, verdict, "found on settling")
                .await?;
            if verdict == Verdict::Done {
                self.acted_on = self.acted_on.max(intent.desired_version);
            }
        }
        Ok(all)
    }
}

impl<P, L, E, V, S> Resource<P, L, E, V, S>
where
    P: Plugin,
    L: Log,
    E: Entry,
    V: Events,
    S: desired::Source,
{
    /// Runs rounds until the claim is lost, `stop` is set or its sender
    /// dropped, or the resource is finished ([`Round::Finished`]), which it
    /// returns true for: release the claim then. Rounds run after each
    /// desired change, each claim change, each change of `placed`, every
    /// `every` besides, and at once again after a step done.
    ///
    /// After an error, such as Felix out of reach, run it again, with a watch
    /// from a tracker at [`Self::acted_on`].
    pub async fn run(
        &mut self,
        mut watch: desired::Watch,
        every: Duration,
        mut placed: watch::Receiver<bool>,
        mut stop: watch::Receiver<bool>,
    ) -> Result<bool> {
        // The watch runs on a task of its own: a change it has taken is
        // never dropped half read when a round starts for another reason.
        let (send, mut changes) = tokio::sync::mpsc::channel(16);
        let watching = tokio::spawn(async move {
            loop {
                let next = watch.next().await;
                let failed = next.is_err();
                if send.send(next).await.is_err() || failed {
                    return;
                }
            }
        });
        let _stop_watching = AbortOnDrop(watching);
        loop {
            // What came while a round ran, before the next step is chosen.
            while let Ok(desired) = changes.try_recv() {
                self.desired = Some(desired?);
            }
            if *stop.borrow() {
                return Ok(false);
            }
            self.placed = *placed.borrow_and_update();
            let round = self.round().await?;
            if round == Round::Finished {
                return Ok(true);
            }
            if *self.state.borrow() == State::Lost {
                return Ok(false);
            }
            // A step done may have a next one at once; a failed one waits.
            if matches!(
                round,
                Round::Took {
                    verdict: Verdict::Done,
                    ..
                }
            ) {
                continue;
            }
            let wait = match round {
                Round::Waited(Some(wait)) => wait.min(every),
                _ => every,
            };
            tokio::select! {
                desired = changes.recv() => {
                    self.desired = Some(desired.context("the desired watch ended")??);
                }
                changed = self.state.changed() => changed.context("the claim's holder stopped")?,
                // A dropped sender leaves the resource as last placed, and
                // turns this branch off.
                Ok(()) = placed.changed() => {}
                () = tokio::time::sleep(wait) => {}
                _ = stop.wait_for(|stop| *stop) => return Ok(false),
            }
        }
    }
}

struct AbortOnDrop(tokio::task::JoinHandle<()>);

impl Drop for AbortOnDrop {
    fn drop(&mut self) {
        self.0.abort();
    }
}

#[cfg(test)]
mod tests;
