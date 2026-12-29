//! Admission from the agent's side (#114): the gate every spec record passes
//! before a node runs it, the projector that records accepted decisions on
//! `sys.specs`, and submitting a request through `sys.intake`.
//!
//! The decisions themselves are admission's outputs on `wl.admission.out`,
//! written once under its lease and fence like any output. The projector only
//! copies the accepted ones to `sys.specs`. The gate runs a record only if
//! it names an accepting decision for exactly its spec, and no record of the
//! workload names a later one that does. Whoever writes `sys.specs` cannot get
//! past it; a principal that can write `wl.admission.out`, which in v0 is any
//! node, can forge a decision until per-lease tokens (#74). System workloads
//! (`admission`, `scheduler`) are let through by id alone: whoever can write
//! `sys.specs` can run any module under those ids, as before admission.

use std::collections::HashMap;
use std::future::Future;
use std::sync::Mutex as StdMutex;
use std::time::{Duration, Instant};

use anyhow::{Context, Result, anyhow, bail};
use felix_client::ConditionalWrite;
use felixd_core::admission::{self, Decision, Outcome, Reason, Request};
use felixd_core::class::OperatorReason;
use felixd_core::spec::{SpecRecord, WorkloadSpec, WorkloadState};
use felixd_core::{names, output};
use tokio::sync::watch;

use crate::admin::{self, StreamKind};
use crate::felix::{Felix, Lookup, Trimmed};
use crate::module_store::{self, Fetched};
use crate::runner::NeedsOperator;
use crate::settings::Settings;
use crate::specs;

/// How often the projector and a waiting submitter look for new records.
const POLL: Duration = Duration::from_millis(50);

/// How long the projector waits after an error before starting over.
const ERROR_WAIT: Duration = Duration::from_secs(1);

/// Unread records one workload may pile up in the gate before it reads them,
/// which bounds the gate's memory however often a workload changes.
const MAX_UNVERIFIED: usize = 64;

/// What this node has read of `sys.specs` for the gate. Records are never
/// rewritten, so what is folded stays true. The lock is never held across a
/// read, so one slow read does not hold up every other workload's check.
#[derive(Default)]
pub(crate) struct Gate {
    scanned: StdMutex<Scanned>,
    /// Where this namespace's decisions are, when another namespace's
    /// admission decides them (0036).
    elsewhere: Option<Elsewhere>,
}

/// Another namespace's admission, which decides this one's workloads: its
/// handle, and this namespace's name as its decisions give it.
pub(crate) struct Elsewhere {
    pub(crate) felix: Felix,
    pub(crate) namespace: String,
}

/// Where the decisions that records name are read, and the namespace they
/// must name: `None` for admission's own.
#[derive(Clone, Copy)]
struct Decider<'a> {
    felix: &'a Felix,
    namespace: Option<&'a str>,
}

impl<'a> Decider<'a> {
    /// Admission's output stream, as people name it in this namespace.
    fn stream(&self) -> String {
        let stream = names::output_stream(names::ADMISSION);
        match self.namespace {
            Some(_) => format!("{}/{stream}", self.felix.namespace()),
            None => stream,
        }
    }

    fn own(felix: &'a Felix) -> Decider<'a> {
        Decider {
            felix,
            namespace: None,
        }
    }
}

#[derive(Default)]
struct Scanned {
    /// Every record below this has been folded.
    to: u64,
    /// Whether a record is admission's own, `felixd init`'s marker, or does
    /// not decode and so might be.
    admission_runs: bool,
    /// Per workload, the records naming a decision.
    named: HashMap<String, Named>,
}

/// Records naming decisions, as far as they can still change which is the
/// newest decision that verifies: one that accepted exactly its record's
/// spec. A record whose decision does not, such as a forged one, never
/// counts, so it cannot block anything.
#[derive(Debug, Default)]
struct Named {
    /// The newest verified `(decision, record)`.
    verified: Option<(u64, u64)>,
    /// `(decision, record)` of each record naming a later decision than
    /// `verified`, not read yet.
    unverified: Vec<(u64, u64)>,
}

/// What reading a record's decision found.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Verdict {
    /// The decision accepted exactly the record's id and spec.
    Verified,
    /// It did not, and never will: records and decisions are never
    /// rewritten.
    Refused,
    /// The decision is past the tail. It may yet be written, so the record
    /// is read again next time rather than kept as unverified.
    NotYet,
}

impl Named {
    fn note(&mut self, record: u64, decision: u64) {
        if self.verified.is_none_or(|(newest, _)| newest < decision) {
            self.unverified.push((decision, record));
        }
    }

    fn settle(&mut self, (decision, record): (u64, u64), verdict: Verdict) {
        match verdict {
            Verdict::NotYet => {}
            Verdict::Refused => self.unverified.retain(|&found| found != (decision, record)),
            Verdict::Verified => {
                self.unverified.retain(|&found| found != (decision, record));
                if self.verified.is_none_or(|(newest, _)| newest < decision) {
                    self.verified = Some((decision, record));
                    self.unverified.retain(|&(later, _)| later > decision);
                }
            }
        }
    }
}

/// The newest verified `(decision, record)` of the records `with` gives
/// access to, reading candidates newest first with `verify(record, decision)`
/// and stopping at the first that verifies. Only definite verdicts are kept.
/// `with` is called only between reads, so it can take a lock.
async fn newest<V, Fut>(
    mut with: impl FnMut(&mut dyn FnMut(&mut Named)),
    mut verify: V,
) -> Result<Option<(u64, u64)>>
where
    V: FnMut(u64, u64) -> Fut,
    Fut: Future<Output = Result<Verdict>>,
{
    let mut not_yet = Vec::new();
    loop {
        let mut next = Err(None);
        with(&mut |named| {
            next = (named.unverified.iter().copied())
                .filter(|found| !not_yet.contains(found))
                .max()
                .ok_or(named.verified);
        });
        let candidate = match next {
            Ok(candidate) => candidate,
            Err(newest) => return Ok(newest),
        };
        let verdict = verify(candidate.1, candidate.0).await?;
        if verdict == Verdict::NotYet {
            not_yet.push(candidate);
        }
        with(&mut |named| named.settle(candidate, verdict));
    }
}

impl Gate {
    /// A gate that reads this namespace's decisions in `elsewhere`, or in
    /// this namespace's own admission.
    pub(crate) fn new(elsewhere: Option<Elsewhere>) -> Gate {
        Gate {
            scanned: StdMutex::default(),
            elsewhere,
        }
    }

    fn decider<'a>(&'a self, felix: &'a Felix) -> Decider<'a> {
        match &self.elsewhere {
            Some(elsewhere) => Decider {
                felix: &elsewhere.felix,
                namespace: Some(&elsewhere.namespace),
            },
            None => Decider::own(felix),
        }
    }

    fn scanned(&self) -> std::sync::MutexGuard<'_, Scanned> {
        self.scanned
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// Folds `sys.specs` up to `end`. A record that does not decode counts as
    /// admission's, so a newer build's admission record is not missed. Skip
    /// records are not specs and do not count. Nothing here reads `wl.admission.out`, which a namespace without
    /// admission does not have.
    async fn fold(&self, felix: &Felix, end: u64) -> Result<()> {
        loop {
            let from = self.scanned().to;
            if from >= end {
                return Ok(());
            }
            let (page, after) = felix.read_page(names::SPECS, from, end).await?;
            let mut scanned = self.scanned();
            // Another check folded these meanwhile.
            if scanned.to != from {
                continue;
            }
            for record in page {
                match SpecRecord::decode(&record.payload) {
                    Ok(found) => {
                        scanned.admission_runs |= found.id == names::ADMISSION;
                        if let Some(decision) = found.admitted
                            && !found.skipped
                        {
                            let named = scanned.named.entry(found.id).or_default();
                            named.note(record.offset, decision);
                        }
                    }
                    Err(_) => scanned.admission_runs = true,
                }
            }
            scanned.to = after;
        }
    }

    fn admission_runs(&self) -> bool {
        self.scanned().admission_runs
    }

    fn settle(&self, id: &str, candidate: (u64, u64), verdict: Verdict) {
        let mut scanned = self.scanned();
        let named = scanned.named.entry(id.to_owned()).or_default();
        named.settle(candidate, verdict);
    }

    /// The newest verified `(decision, record)` of workload `id`'s records.
    /// Reads only the records naming a later decision than the newest known
    /// to verify, newest first, so usually none.
    async fn newest(&self, felix: &Felix, id: &str) -> Result<Option<(u64, u64)>> {
        let decider = self.decider(felix);
        newest(
            |f| f(self.scanned().named.entry(id.to_owned()).or_default()),
            |record, decision| verifies(felix, decider, Some(id), record, decision),
        )
        .await
    }

    /// Reads the records of each workload with more than [`MAX_UNVERIFIED`]
    /// unread, which leaves at most one of them.
    async fn compact(&self, felix: &Felix) -> Result<()> {
        let crowded: Vec<String> = self
            .scanned()
            .named
            .iter()
            .filter(|(_, named)| named.unverified.len() > MAX_UNVERIFIED)
            .map(|(id, _)| id.clone())
            .collect();
        for id in crowded {
            self.newest(felix, &id).await?;
        }
        Ok(())
    }
}

/// A spec record naming an accepted decision when a later record of the same
/// workload names a later one, as when `workloads` still points at the record
/// before a just-recorded change. Retried: the workload runs once `workloads`
/// catches up, and never runs this record.
#[derive(Debug)]
pub(crate) struct Superseded(String);

impl std::fmt::Display for Superseded {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for Superseded {}

/// Checks that spec record `record`, at `sys.specs` offset `at`, may run:
/// either admission's own record is nowhere on `sys.specs`, or it names a
/// decision on `wl.admission.out` that accepted exactly its spec, and no
/// record of the workload anywhere on `sys.specs` names a later decision that
/// verifies, so an old acceptance cannot run over a later change or stop,
/// whether it is appended again or `workloads` is pointed back at it. A
/// later decision recorded earlier is [`NeedsOperator`] with
/// [`OperatorReason::SpecUnadmitted`], as is any record that is not admitted,
/// including one naming a decision Felix no longer holds; one recorded
/// later is [`Superseded`].
pub(crate) async fn check_admitted(
    felix: &Felix,
    gate: &Gate,
    id: &str,
    at: u64,
    record: &SpecRecord,
) -> Result<()> {
    // A read, not a probe write: nodes may only read sys.specs.
    let specs_tail = felix.read_tail(names::SPECS).await?;
    gate.fold(felix, specs_tail).await?;
    let decider = gate.decider(felix);
    // Where another namespace's admission decides, every workload here is
    // its to decide, whatever this sys.specs holds.
    let runs = gate.admission_runs() || decider.namespace.is_some();
    if !admission::needs_decision(id, runs) {
        return Ok(());
    }
    let unadmitted = |detail: String| NeedsOperator::new(OperatorReason::SpecUnadmitted, detail);
    let Some(decision) = record.admitted else {
        let intake = match decider.namespace {
            Some(_) => format!("{}/{}", decider.felix.namespace(), names::INTAKE),
            None => names::INTAKE.to_owned(),
        };
        return Err(unadmitted(format!(
            "admission runs, and the spec record at {}:{at} names no decision; submit it \
             through {intake}",
            names::SPECS,
        ))
        .into());
    };
    let stream = decider.stream();
    let Some(end) = admission::decision_end(decision, u64::MAX) else {
        return Err(unadmitted(format!("no decision at {stream}:{decision}")).into());
    };
    let found = match decider
        .felix
        .read_range(&names::output_stream(names::ADMISSION), decision, end)
        .await
    {
        Ok(found) => found.into_iter().find(|r| r.offset == decision),
        // Retrying would wait forever on a record that is gone.
        Err(error) if Trimmed::of(&error).is_some() => {
            return Err(unadmitted(format!(
                "the decision at {stream}:{decision} was trimmed: {error:#}"
            ))
            .into());
        }
        Err(error) => return Err(error),
    };
    let Some(found) = found else {
        if decision >= decisions_tail(decider.felix).await? {
            return Err(specs::PastTail(format!(
                "no decision at {stream}:{decision}, past the tail"
            ))
            .into());
        }
        return Err(unadmitted(format!("no decision at {stream}:{decision}")).into());
    };
    admission::admits_in(&found.payload, decider.namespace, id, &record.spec).map_err(|why| {
        unadmitted(format!(
            "the decision at {stream}:{decision} does not admit the spec record at {}:{at}: {why}",
            names::SPECS
        ))
    })?;
    // This record verifies, so only records naming a later decision are read.
    gate.settle(id, (decision, at), Verdict::Verified);
    gate.compact(felix).await?;
    let Some((latest, by)) = gate
        .newest(felix, id)
        .await?
        .filter(|&(latest, _)| latest > decision)
    else {
        return Ok(());
    };
    if by < at {
        return Err(unadmitted(format!(
            "the spec record at {}:{at} names decision {decision}, and the earlier record {by} \
             of workload {id} names the later decision {latest}",
            names::SPECS
        ))
        .into());
    }
    Err(Superseded(format!(
        "the spec record at {}:{at} names decision {decision}, and the later record {by} of \
         workload {id} names the later decision {latest}",
        names::SPECS
    ))
    .into())
}

/// Records each decision admission accepted on `sys.specs`, in order, after
/// creating the workload's streams with `settings`' control plane token, and
/// points `workloads` at it. Runs while this node holds admission's lease and
/// until `stop` is set.
///
/// A decision is recorded at most once however many nodes project: each
/// append is conditional on the tail the projector read, and one that loses
/// reads what landed instead, passing over decisions already recorded.
pub(crate) async fn project(
    felix: &Felix,
    settings: &Settings,
    others: &[String],
    mut stop: watch::Receiver<bool>,
) {
    let mut projector = None;
    loop {
        let step = async {
            let found = match projector.take() {
                Some(found) => found,
                None => Projector::start(felix, settings, others).await?,
            };
            let found = projector.insert(found);
            found.catch_up(felix).await
        };
        let mut wait = POLL;
        if let Err(error) = step.await {
            tracing::warn!(error = %format!("{error:#}"), "admission's projector");
            // Start over from sys.specs, which also points workloads at the
            // last record again if pointing it is what failed. An error such
            // as a refused stream create lasts, so do not retry it at POLL.
            projector = None;
            wait = ERROR_WAIT;
        }
        tokio::select! {
            () = tokio::time::sleep(wait) => {}
            _ = stop.wait_for(|stop| *stop) => return,
        }
    }
}

/// The tail of `wl.admission.out`, 0 while it does not exist, as in a
/// namespace without admission, where no decision verifies.
async fn decisions_tail(felix: &Felix) -> Result<u64> {
    let stream = names::output_stream(names::ADMISSION);
    Ok(felix.read_tail_if_exists(&stream).await?.unwrap_or(0))
}

/// Whether the record at `record`, of workload `id` if one is given, names
/// `decision` and that decision on `wl.admission.out` accepted exactly its id
/// and spec. The tail is read after the record: the projector writes a record
/// only after reading its decision, so an honest record's decision is below
/// it, and one past it is [`Verdict::NotYet`], since it may yet be written.
async fn verifies(
    felix: &Felix,
    decider: Decider<'_>,
    id: Option<&str>,
    record: u64,
    decision: u64,
) -> Result<Verdict> {
    let found = felix
        .read_range(names::SPECS, record, record.saturating_add(1))
        .await?
        .into_iter()
        .find(|r| r.offset == record)
        .with_context(|| format!("the folded record at {}:{record} is gone", names::SPECS))?;
    let Ok(found) = SpecRecord::decode(&found.payload) else {
        return Ok(Verdict::Refused);
    };
    if found.admitted != Some(decision) || id.is_some_and(|id| id != found.id) {
        return Ok(Verdict::Refused);
    }
    let Some(end) = admission::decision_end(decision, decisions_tail(decider.felix).await?) else {
        return Ok(match decision {
            u64::MAX => Verdict::Refused,
            _ => Verdict::NotYet,
        });
    };
    let stream = names::output_stream(names::ADMISSION);
    let decisions = match decider.felix.read_range(&stream, decision, end).await {
        Ok(decisions) => decisions,
        Err(error) if Trimmed::of(&error).is_some() => return Ok(Verdict::Refused),
        Err(error) => return Err(error),
    };
    let admits = decisions.into_iter().any(|r| {
        r.offset == decision
            && admission::admits_in(&r.payload, decider.namespace, &found.id, &found.spec).is_ok()
    });
    Ok(if admits {
        Verdict::Verified
    } else {
        Verdict::Refused
    })
}

/// The records on `sys.specs` naming decisions, as the projector reads them.
#[derive(Default)]
struct Recorded {
    /// Every record, skip records included: the newest verified one is the
    /// projector's progress.
    all: Named,
    /// Spec records alone, per workload, for pointing `workloads` again.
    specs: HashMap<String, Named>,
}

impl Recorded {
    fn note(&mut self, offset: u64, record: &SpecRecord) {
        if let Some(decision) = record.admitted {
            self.all.note(offset, decision);
            if !record.skipped {
                self.specs
                    .entry(record.id.clone())
                    .or_default()
                    .note(offset, decision);
            }
        }
    }
}

/// The newest verified `(decision, record)` among `named`, reading newest
/// first, so usually one record.
async fn newest_of(
    felix: &Felix,
    decider: Decider<'_>,
    named: &mut Named,
) -> Result<Option<(u64, u64)>> {
    newest(
        |f| f(named),
        |record, decision| verifies(felix, decider, None, record, decision),
    )
    .await
}

/// Points `workloads` at the newest verified spec record in `named`, all of
/// one workload. It only moves forward, so it is safe to repeat.
async fn point_at_newest(felix: &Felix, decider: Decider<'_>, named: &mut Named) -> Result<()> {
    let Some((_, at)) = newest_of(felix, decider, named).await? else {
        return Ok(());
    };
    let found = felix
        .read_range(names::SPECS, at, at.saturating_add(1))
        .await?
        .into_iter()
        .find(|r| r.offset == at)
        .with_context(|| format!("the spec record at {}:{at} is gone", names::SPECS))?;
    let record = SpecRecord::decode(&found.payload)?;
    let mut spec = record.spec;
    spec.record = Some(at);
    specs::project(felix, &record.id, &spec).await?;
    Ok(())
}

/// A namespace whose specs the projector writes: admission's own, and each
/// other it decides for (0036), written with admission's credential there.
struct Place {
    felix: Felix,
    settings: Settings,
    /// `None` for admission's own namespace.
    namespace: Option<String>,
    /// The tail of its `sys.specs` as last read.
    specs_tail: u64,
}

impl Place {
    /// Where the decisions this place's records name are read: admission's
    /// own, `decisions`.
    fn decider<'a>(&'a self, decisions: &'a Felix) -> Decider<'a> {
        Decider {
            felix: decisions,
            namespace: self.namespace.as_deref(),
        }
    }

    /// Reads its `sys.specs` from where it last read up to `end`.
    async fn read(&mut self, end: u64) -> Result<Recorded> {
        let mut recorded = Recorded::default();
        while self.specs_tail < end {
            let (page, after) = self
                .felix
                .read_page(names::SPECS, self.specs_tail, end)
                .await?;
            for found in page {
                if let Ok(record) = SpecRecord::decode(&found.payload) {
                    recorded.note(found.offset, &record);
                }
            }
            self.specs_tail = after;
        }
        Ok(recorded)
    }
}

/// What the projector knows of `sys.specs` and `wl.admission.out`.
struct Projector {
    /// Admission's own namespace first, then the others it writes.
    places: Vec<Place>,
    /// The next decision to look at. Every earlier one is recorded, skipped
    /// with a skip record, or rejected. It comes from `sys.specs` alone, the
    /// newest decision a verified record names in any of the places, so a
    /// projector keeps nothing of its own across a restart or a failover and
    /// never records a decision another passed over: decisions are recorded
    /// in order, wherever each goes.
    next: u64,
}

impl Projector {
    /// Resumes after the newest recorded decision and points `workloads` at
    /// each workload's newest spec record again, in case a projector stopped
    /// between the two.
    async fn start(felix: &Felix, settings: &Settings, others: &[String]) -> Result<Projector> {
        let mut places = vec![Place {
            felix: felix.clone(),
            settings: settings.clone(),
            namespace: None,
            specs_tail: 0,
        }];
        for namespace in others {
            let mut there = settings.clone();
            there.namespace.clone_from(namespace);
            places.push(Place {
                felix: felix.beside(namespace)?,
                settings: there,
                namespace: Some(namespace.clone()),
                specs_tail: 0,
            });
        }
        let mut projector = Projector { places, next: 0 };
        for place in &mut projector.places {
            let specs_tail = place
                .felix
                .tail(names::SPECS)
                .await
                .with_context(|| match &place.namespace {
                    Some(namespace) => format!(
                        "namespace {namespace} has no {} yet: `felixd init --admission-for \
                         {namespace}` on admission's namespace makes it",
                        names::SPECS
                    ),
                    None => format!("reading {}", names::SPECS),
                })?;
            let mut recorded = place.read(specs_tail).await?;
            let decider = place.decider(felix);
            if let Some((decision, _)) = newest_of(&place.felix, decider, &mut recorded.all).await?
            {
                projector.next = projector.next.max(decision.saturating_add(1));
            }
            for named in recorded.specs.values_mut() {
                point_at_newest(&place.felix, decider, named).await?;
            }
        }
        Ok(projector)
    }

    /// The place a decision for `namespace` is recorded in.
    fn place(&self, namespace: Option<&str>) -> Result<usize> {
        self.places
            .iter()
            .position(|place| place.namespace.as_deref() == namespace)
            .with_context(|| {
                format!(
                    "admission decided a workload in {}, whose specs this node isn't set to \
                     write (--admission-for)",
                    namespace.unwrap_or_default()
                )
            })
    }

    async fn catch_up(&mut self, felix: &Felix) -> Result<()> {
        let stream = names::output_stream(names::ADMISSION);
        // Admission's credential reads the decisions and does not write them.
        let tail = felix.read_tail(&stream).await?;
        while self.next < tail {
            let (page, after) = felix.read_page(&stream, self.next, tail).await?;
            for found in page {
                if found.offset < self.next {
                    continue;
                }
                let Ok(output::Record::Output(_, addressed)) = output::decode(&found.payload)
                else {
                    self.next = found.offset + 1;
                    continue;
                };
                let decision = Decision::decode(addressed.payload)
                    .with_context(|| format!("the decision at {stream}:{}", found.offset))?;
                self.record(felix, found.offset, decision).await?;
                // Recording may have found another projector further on.
                self.next = self.next.max(found.offset + 1);
            }
            self.next = self.next.max(after);
        }
        Ok(())
    }

    /// Records accepted decision `at` on `sys.specs`, or a skip record if its
    /// module does not match, unless another projector has recorded it or a
    /// later one. Each is a conditional append at the tail last read.
    async fn record(&mut self, decisions: &Felix, at: u64, decision: Decision) -> Result<()> {
        let index = self.place(decision.namespace.as_deref())?;
        let place = &self.places[index];
        let (felix, settings) = (&place.felix.clone(), &place.settings.clone());
        let id = decision.id;
        let (spec, module_bytes, replication_factor) = match decision.outcome {
            Outcome::Accepted {
                spec,
                module_bytes,
                replication_factor,
            } => (spec, Some(module_bytes), replication_factor),
            // A stop names the workload; its spec is the one in force, with
            // state `stopped` (#394).
            Outcome::Stopped { .. } => {
                let Some(current) = felix.cache_get(names::WORKLOADS, &id).await? else {
                    return Ok(());
                };
                let Ok(mut current) = WorkloadSpec::decode(&current) else {
                    return Ok(());
                };
                if current.state != WorkloadState::Running {
                    return Ok(());
                }
                current.state = WorkloadState::Stopped;
                current.record = None;
                current.failure = None;
                (current, None, 1)
            }
            Outcome::Rejected { .. } | Outcome::Granted { .. } => return Ok(()),
        };
        let owned_inputs = decision.owned_inputs;
        let mut record = SpecRecord::new(&id, spec.clone());
        record.admitted = Some(at);
        if decision.namespace.is_some() {
            record.admitted_in = Some(decisions.namespace().to_owned());
        }
        // Admission cannot read the cache, so presence and size are checked
        // here. A spec whose module is wrong is never recorded, so it never
        // runs; the skip record says so for good, so no later projector
        // records it once the module turns up. A stop is recorded as it is:
        // the workload ran on its module, under its owner.
        let Some(module_bytes) = module_bytes else {
            return self
                .append_and_project(decisions, index, at, &id, record, spec)
                .await;
        };
        let refused = match unowned_by_admission(felix, &id, &spec).await? {
            Some(why) => Some(why),
            None => owned_inputs_refused(felix, &id, &spec, &owned_inputs).await?,
        };
        let refused = match refused {
            Some(why) => Some(why),
            None => stop_refused(felix, &id, &spec).await?,
        };
        let refused = match refused {
            Some(why) => Some(why),
            None => module_matches(felix, &spec.module, module_bytes)
                .await?
                .err(),
        };
        if let Some(why) = refused {
            tracing::error!(workload = %id, decision = at, %why, "skipping an accepted spec");
            record.skipped = true;
        } else if spec.state != WorkloadState::Removed {
            let kind = StreamKind { replication_factor };
            // The only input stream made here is the workload's own, which
            // its id names, so a request reaches no other owner's.
            let own = names::input_stream(&id);
            if spec.inputs.contains(&own) {
                admin::ensure_stream(settings, &own, kind).await?;
            }
            admin::ensure_stream(settings, &spec.output, kind).await?;
            admin::ensure_stream(settings, &names::snapshot_stream(&id), kind).await?;
            admin::ensure_stream(settings, &names::placed_stream(&id), kind).await?;
            if spec.merged() {
                admin::ensure_stream(settings, &names::merge_stream(&id), kind).await?;
            }
            if spec.archive_every.is_some() {
                admin::ensure_stream(settings, &names::archive_stream(&id), kind).await?;
            }
            if spec.asks() {
                admin::ensure_stream(settings, &names::response_stream(&id), kind).await?;
            }
            if spec.answers.is_some() {
                admin::ensure_stream(settings, &names::calls_stream(&id), kind).await?;
            }
            // A new workload that starts from another's state is answered
            // `unknown` for what its seed was waiting on, before its spec
            // is recorded, as a submit does: otherwise it waits on them for
            // good. Once `workloads` names it, it isn't new.
            if let Some(seed) = &spec.start_from
                && felix.cache_get(names::WORKLOADS, &id).await?.is_none()
            {
                if !seed.outstanding.is_empty() {
                    admin::ensure_stream(settings, &names::response_stream(&id), kind).await?;
                }
                if let Some(why) = crate::seeds::answer(felix, &id, seed).await? {
                    tracing::error!(workload = %id, decision = at, %why, "skipping an accepted spec");
                    record.skipped = true;
                }
            }
        }
        self.append_and_project(decisions, index, at, &id, record, spec)
            .await
    }

    /// Appends `record`, which names decision `at`, to `sys.specs`, and
    /// points `workloads` at it unless it is a skip record.
    async fn append_and_project(
        &mut self,
        decisions: &Felix,
        index: usize,
        at: u64,
        id: &str,
        record: SpecRecord,
        mut spec: WorkloadSpec,
    ) -> Result<()> {
        let payload = record.encode();
        let place = &mut self.places[index];
        let felix = &place.felix.clone();
        let offset = loop {
            let sent = felix
                .publish_if(names::SPECS, vec![payload.clone()], place.specs_tail)
                .await;
            crate::faults::after_projection_sent();
            match sent? {
                ConditionalWrite::Written { offset } => {
                    place.specs_tail = offset + 1;
                    break offset;
                }
                ConditionalWrite::Refused { tail } => {
                    let mut recorded = place.read(tail).await?;
                    let decider = place.decider(decisions);
                    if let Some((newest, _)) = newest_of(felix, decider, &mut recorded.all).await?
                        && newest >= at
                    {
                        self.next = self.next.max(newest.saturating_add(1));
                        // The projector that landed it may have died before
                        // pointing `workloads`, which would leave the
                        // workload superseded for good.
                        if let Some(named) = recorded.specs.get_mut(id) {
                            point_at_newest(felix, decider, named).await?;
                        }
                        return Ok(());
                    }
                }
            }
        };
        if record.skipped {
            return Ok(());
        }
        spec.record = Some(offset);
        // The record is in; only `workloads` is left, which is safe to retry
        // and is redone by the next projector to start.
        specs::project(felix, id, &spec).await?;
        tracing::info!(workload = %id, decision = at, record = offset, "recorded an admitted spec");
        Ok(())
    }
}

/// Why an accepted spec naming an owner may not replace workload `id`'s
/// current one, if it may not: the current one has no owner and an operator
/// wrote it directly, not admission (#380). Admission learns of a workload
/// only from requests, so it takes the first requester for such a workload
/// as its creator; recording that would hand an operator's workload to
/// whoever asked first. A workload admission created before it recorded
/// owners has a decision, and admission rebuilt its owner from the requests.
async fn unowned_by_admission(
    felix: &Felix,
    id: &str,
    accepted: &WorkloadSpec,
) -> Result<Option<String>> {
    if accepted.owner.is_none() {
        return Ok(None);
    }
    let Some(value) = felix.cache_get(names::WORKLOADS, id).await? else {
        return Ok(None);
    };
    let Ok(current) = WorkloadSpec::decode(&value) else {
        return Ok(None);
    };
    let Some(at) = current.record.filter(|_| current.owner.is_none()) else {
        return Ok(None);
    };
    if records_admission(&specs::read_record(felix, id, at).await?) {
        return Ok(None);
    }
    // An operator's direct change, such as an upgrade, of a workload
    // admission created leaves a record with no decision. Any earlier record
    // of it with one shows admission created it. This reads `sys.specs`
    // through, which only a spec in this rare case costs.
    let tail = felix.read_tail(names::SPECS).await?;
    let mut next = 0;
    while next < tail {
        let (page, after) = felix.read_page(names::SPECS, next, tail).await?;
        let admitted = page.iter().any(|r| {
            SpecRecord::decode(&r.payload).is_ok_and(|r| r.id == id && records_admission(&r))
        });
        if admitted {
            return Ok(None);
        }
        next = after;
    }
    Ok(Some(format!(
        "workload {id} has no owner and an operator wrote every spec of it, the latest at \
         {}:{at}, so admission may not hand it to a requester; an operator changes it directly",
        names::SPECS
    )))
}

/// Whether `record` shows that admission created or changed its workload:
/// it names an accepting decision and was recorded, not skipped. A skip
/// record names a decision too, but nothing of it ran, so it shows only that
/// someone asked.
fn records_admission(record: &SpecRecord) -> bool {
    record.admitted.is_some() && !record.skipped
}

/// Why accepted spec `accepted` of workload `id` may not be recorded for
/// what it reads, if it may not: an input admission allowed because its
/// workload has the spec's owner ([`Decision::owned_inputs`]) belongs to a
/// workload whose recorded spec is not that owner's. Admission learns of
/// workloads only from requests, so it can take a requester for the owner
/// of a workload an operator wrote directly, whose request this projector
/// then skips; reading that workload's streams must not follow from it. A
/// workload admission created before it recorded owners has a decision, and
/// admission rebuilt its owner from the requests, so its owner is trusted.
async fn owned_inputs_refused(
    felix: &Felix,
    id: &str,
    accepted: &WorkloadSpec,
    owned_inputs: &[String],
) -> Result<Option<String>> {
    let Some(owner) = accepted.owner.as_deref() else {
        return Ok(None);
    };
    for input in owned_inputs {
        let Some(upstream) = felixd_core::admission::workload_of_stream(input) else {
            continue;
        };
        if upstream == id {
            continue;
        }
        let current = match felix.cache_get(names::WORKLOADS, upstream).await? {
            Some(value) => WorkloadSpec::decode(&value).ok(),
            None => None,
        };
        let trusted = match current.as_ref().map(|c| c.owner.as_deref()) {
            Some(Some(recorded)) => recorded == owner,
            Some(None) => unowned_by_admission(felix, upstream, accepted)
                .await?
                .is_none(),
            None => false,
        };
        if !trusted {
            return Ok(Some(format!(
                "workload {id} reads {input}, which admission allowed as {owner}'s, but workload \
                 {upstream} is not recorded as {owner}'s on {}",
                names::WORKLOADS
            )));
        }
    }
    Ok(None)
}

/// Why stop or removal `spec` of workload `id` may not be recorded, if it
/// carries upgrades, skips, a start or a change that are not the workload's
/// own (#483), or (for a removal) if the workload does not exist or is still
/// running. A running spec carries none but a new workload's start, which
/// admission has taken from a seeder.
async fn stop_refused(felix: &Felix, id: &str, spec: &WorkloadSpec) -> Result<Option<String>> {
    if !matches!(spec.state, WorkloadState::Stopped | WorkloadState::Removed) {
        return Ok(None);
    }
    let current = match felix.cache_get(names::WORKLOADS, id).await? {
        Some(value) => WorkloadSpec::decode(&value).ok(),
        None => None,
    };
    Ok(check_stop_or_remove(id, current.as_ref(), spec))
}

fn check_stop_or_remove(
    id: &str,
    current: Option<&WorkloadSpec>,
    spec: &WorkloadSpec,
) -> Option<String> {
    if !matches!(spec.state, WorkloadState::Stopped | WorkloadState::Removed) {
        return None;
    }
    if spec.state == WorkloadState::Removed {
        match current {
            None => return Some(format!("workload {id} does not exist")),
            Some(c) if c.state == WorkloadState::Running => {
                return Some(format!("stop workload {id} before removing it"));
            }
            Some(c) if c.state == WorkloadState::Removed => {
                return Some(format!("workload {id} is already removed"));
            }
            Some(_) => {}
        }
    }
    felixd_core::admission::stop_keeps_history(current, spec).err()
}

/// Whether the `modules` cache holds a module hashing to `hash` of exactly
/// `bytes` bytes. The outer error is a failed read.
async fn module_matches(felix: &Felix, hash: &str, bytes: u64) -> Result<Result<(), String>> {
    let found = match module_store::fetch(felix, hash).await? {
        Fetched::Found(found) => found,
        Fetched::Missing(what) => return Ok(Err(format!("{what} is missing"))),
        Fetched::Corrupt(corrupt) => return Ok(Err(corrupt.to_string())),
    };
    if found.len() as u64 != bytes {
        return Ok(Err(format!(
            "module {hash} is {} bytes, and the request says {bytes}",
            found.len()
        )));
    }
    Ok(Ok(()))
}

/// What became of a request.
#[derive(Debug)]
pub enum Submitted {
    /// Accepted and recorded on `sys.specs` at `record`.
    Accepted {
        decision: u64,
        record: u64,
        /// From publishing the request to reading its decision.
        decided_in: Duration,
        /// From publishing the request to reading its spec record.
        recorded_in: Duration,
    },
    Rejected {
        decision: u64,
        reason: Reason,
        detail: String,
    },
}

/// Whether admission runs in this namespace: `workloads` has its entry.
pub async fn runs(felix: &Felix) -> Result<bool> {
    Ok(matches!(
        felix
            .cache_lookup(names::WORKLOADS, names::ADMISSION)
            .await?,
        crate::felix::Lookup::Value(Some(_))
    ))
}

/// Uploads `module` and publishes a request for workload `id` to run `spec`,
/// then waits up to `within` for admission's decision and, if it accepts,
/// for the spec record. Needs put on `modules`, publish on `sys.intake` and
/// read on `wl.admission.out` and `sys.specs`; no control plane rights.
pub async fn request(
    felix: &Felix,
    id: &str,
    module: Vec<u8>,
    spec: WorkloadSpec,
    replication_factor: u32,
    within: Duration,
) -> Result<Submitted> {
    request_of(felix, None, id, module, spec, replication_factor, within).await
}

/// As [`request`], asking `admission`, a handle on another namespace whose
/// admission decides this one's workloads (0036), when it is given: the
/// request goes to its intake and names this namespace, and the decision is
/// read there. The module and the spec record are this namespace's.
#[allow(clippy::too_many_arguments)]
pub async fn request_of(
    felix: &Felix,
    admission: Option<&Felix>,
    id: &str,
    module: Vec<u8>,
    spec: WorkloadSpec,
    replication_factor: u32,
    within: Duration,
) -> Result<Submitted> {
    let elsewhere = admission.is_some();
    let admission = admission.unwrap_or(felix);
    // A spec of another namespace than admission's needs the level that
    // reads a decision's namespace, which admission gives it.
    let floor = |level: u32| match elsewhere {
        true => level.max(felixd_core::admission::NAMESPACE_READS),
        false => level,
    };
    // The spec says the level it needs, so a node that reads a lower one
    // leaves it (#65).
    let mut spec = spec;
    // Admission records the owner (#380); a change built from the current
    // spec carries it, and a request may not.
    spec.owner = None;
    // Admission does not run the module, so whether it takes its settings and
    // names is found here, before anything is asked.
    let contract = crate::submit::configured(&module, spec.limits, &spec.given_at(0))?;
    let secret = module_store::secret_for(felix, &module).await?;
    // A spec stays at the level once a module stored with keyed chunks has
    // run under it, as in `felixd run`.
    let before = felix
        .cache_get(names::WORKLOADS, id)
        .await?
        .and_then(|found| WorkloadSpec::decode(&found).ok());
    let keyed =
        secret.is_some() || before.is_some_and(|b| b.reads >= felixd_core::module::KEYED_READS);
    let needs = crate::submit::needs_for(&spec, &contract, keyed);
    spec.reads = floor(needs.map_or(0, |(level, _)| level));
    let decisions = names::output_stream(names::ADMISSION);
    // Read before the request is published, so its decision and record are
    // after both.
    let decisions_from = admission.read_tail(&decisions).await?;
    let specs_from = felix.read_tail(names::SPECS).await?;
    // A module that reads a lower level would accept the spec without what
    // it does not know, and its projector would record that (#65).
    if let Some((level, field)) = needs
        && let Some(reads) = module_reads(admission, &decisions, decisions_from).await?
        && reads < level
    {
        bail!(
            "admission's module reads records up to level {reads}, below the {level} a spec \
             with {field} needs, so it would accept the spec without them. Upgrade admission's \
             module to this build first"
        );
    }
    // Named always, admission's own too: an admission that decides for
    // another namespace may run a request that names none there (0036).
    let removes = spec.state == WorkloadState::Removed;
    let request = Request::new(id, spec, module.len() as u64, replication_factor)
        .in_namespace(felix.namespace());
    if !removes {
        module_store::put_with(felix, &module, secret.as_ref()).await?;
    }
    let payload = request.encode();
    let mut tail = admission.tail(names::INTAKE).await?;
    let started = Instant::now();
    let asked = loop {
        match admission
            .publish_if_ready(names::INTAKE, vec![payload.clone()], tail)
            .await?
        {
            ConditionalWrite::Written { offset } => break offset,
            ConditionalWrite::Refused { tail: now } => tail = now,
        }
    };
    let deadline = started + within;
    let (decision, decision_at) =
        wait_for(admission, &decisions, decisions_from, deadline, |payload| {
            let Ok(output::Record::Output(_, addressed)) = output::decode(payload) else {
                return None;
            };
            Decision::decode(addressed.payload)
                .ok()
                .filter(|d| d.request == asked)
        })
        .await
        .with_context(|| {
            format!(
                "admission has not decided the request at {}:{asked}; is it running?",
                names::INTAKE
            )
        })?;
    let decided_in = started.elapsed();
    match decision.outcome {
        Outcome::Granted { .. } | Outcome::Stopped { .. } => bail!(
            "admission answered the request at {}:{asked} as something other than a workload \
             request",
            names::INTAKE
        ),
        Outcome::Rejected { reason, detail, .. } => Ok(Submitted::Rejected {
            decision: decision_at,
            reason,
            detail,
        }),
        Outcome::Accepted { spec, .. } => {
            // An admission module older than this build decodes the request
            // without the settings it does not know, such as bound effects
            // (#97), and accepts what it read. Its projector records that.
            // Admission records the owner, and the level that needs, in
            // the spec it accepts (#380); the rest is as asked.
            let mut asked = spec.clone();
            asked.owner = None;
            asked.reads = floor(
                crate::submit::needs_for(&asked, &contract, keyed).map_or(0, |(level, _)| level),
            );
            if asked != request.spec {
                bail!(
                    "admission accepted the request at {decisions}:{decision_at} as a spec that \
                     leaves out settings this one asks for; its module is older than this \
                     build. Upgrade admission's module, then submit again; until then the \
                     workload runs without them"
                );
            }
            let (found, record) = wait_for(felix, names::SPECS, specs_from, deadline, |payload| {
                SpecRecord::decode(payload)
                    .ok()
                    .filter(|r| r.admitted == Some(decision_at))
            })
            .await
            .with_context(|| {
                format!(
                    "admission accepted the request at {decisions}:{decision_at}, and no spec \
                     record names it yet; its module may not match what was uploaded"
                )
            })?;
            if found.skipped {
                bail!(
                    "admission accepted the request at {decisions}:{decision_at}, and its \
                     projector skipped it at {}:{record} for good: the module did not match \
                     what was uploaded, so submit it again; or the workload has no owner and \
                     an operator wrote its spec, so only an operator may change it; or it is a \
                     stop whose upgrades or skips are not the workload's own, so send the \
                     workload's spec as it is, stopped",
                    names::SPECS
                );
            }
            Ok(Submitted::Accepted {
                decision: decision_at,
                record,
                decided_in,
                recorded_in: started.elapsed(),
            })
        }
    }
}

/// The record level admission's module reads, from its latest decision on
/// `decisions` below `tail`. `None` when it has decided nothing since its
/// latest upgrade, or its spec cannot be read: then only the spec it accepts
/// tells.
async fn module_reads(felix: &Felix, decisions: &str, tail: u64) -> Result<Option<u32>> {
    let Lookup::Value(Some(value)) = felix
        .cache_lookup(names::WORKLOADS, names::ADMISSION)
        .await?
    else {
        return Ok(None);
    };
    let Ok(admission) = WorkloadSpec::decode(&value) else {
        return Ok(None);
    };
    let mut window = 16;
    loop {
        let from = tail.saturating_sub(window);
        let (records, ended) = felix.read_back(decisions, from, tail).await?;
        let latest = records
            .iter()
            .rev()
            .find_map(|record| decision_of(&record.payload).ok());
        if let Some(latest) = latest {
            return Ok(latest.module_reads(&admission));
        }
        if ended || from == 0 || window >= MAX_DECISION_WINDOW {
            return Ok(None);
        }
        window *= 8;
    }
}

/// The most records `felixd run` reads back from admission's output for its
/// latest decision. Admission writes little else, so this is plenty.
const MAX_DECISION_WINDOW: u64 = 1024;

/// Reads `stream` from `from` until `find` matches a record, or `deadline`.
pub(crate) async fn wait_for<T>(
    felix: &Felix,
    stream: &str,
    mut from: u64,
    deadline: Instant,
    mut find: impl FnMut(&[u8]) -> Option<T>,
) -> Result<(T, u64)> {
    loop {
        let tail = felix.read_tail(stream).await?;
        while from < tail {
            let (page, after) = felix.read_page(stream, from, tail).await?;
            for record in page {
                if let Some(found) = find(&record.payload) {
                    return Ok((found, record.offset));
                }
            }
            from = after;
        }
        if Instant::now() >= deadline {
            bail!("nothing on {stream} within the wait");
        }
        tokio::time::sleep(POLL).await;
    }
}

/// The spec a request asks for: workload `id` reading `inputs`, its output
/// stream derived from the id.
pub fn running(id: &str, module: &str, inputs: Vec<String>) -> WorkloadSpec {
    WorkloadSpec {
        reads_output: Default::default(),
        start_from: None,
        owner: None,
        module: module.to_owned(),
        inputs,
        output: names::output_stream(id),
        settings: Default::default(),
        names: Default::default(),
        snapshot_every: felixd_core::spec::DEFAULT_SNAPSHOT_EVERY,
        snapshot_every_ms: None,
        snapshot_every_fuel: None,
        keep_snapshots: None,
        archive_every: None,
        keep_archive: None,
        restart_intensity: None,
        change: None,
        upgrades: Vec::new(),
        state: WorkloadState::Running,
        group: None,
        limits: felixd_core::spec::Limits::default(),
        failure: None,
        effects: Default::default(),
        skips: Default::default(),
        reads: 0,
        abi: None,
        on: Default::default(),
        labels: Default::default(),
        render: false,
        record: None,
        view: None,
        answers: None,
    }
}

impl std::fmt::Display for Submitted {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Submitted::Accepted {
                decision,
                record,
                decided_in,
                recorded_in,
            } => write!(
                f,
                "accepted by decision {decision}, spec record {record}; decided in {} ms, \
                 recorded in {} ms",
                decided_in.as_millis(),
                recorded_in.as_millis()
            ),
            Submitted::Rejected {
                decision,
                reason,
                detail,
            } => write!(
                f,
                "rejected by decision {decision}: {reason} (code {}): {detail}",
                reason.code()
            ),
        }
    }
}

/// Fails if `found` is not an admission decision. For tests reading the
/// output stream.
pub fn decision_of(found: &[u8]) -> Result<Decision> {
    let Ok(output::Record::Output(_, addressed)) = output::decode(found) else {
        return Err(anyhow!("not an output"));
    };
    Ok(Decision::decode(addressed.payload)?)
}

#[cfg(test)]
mod tests;
