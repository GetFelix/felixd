use std::collections::{HashMap, VecDeque};
use std::convert::Infallible;
use std::fmt;
use std::future::Future;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Instant;

use anyhow::{Context, Result};
use bytes::Bytes;
use felix_client::{ConditionalWrite, StreamRecord};
use felixd_core::class::{self, OperatorReason};
use felixd_core::merge::{self, Entry};
use felixd_core::output::{self, OutputHeader};
use felixd_core::resume::{self, Found, LastOutput, Resume};
use felixd_core::snapshot::{self, Manifest, SnapshotHeader, Taken};
use felixd_core::spec::{ChangeFact, ChangeFound, NextChange, Upgrade, WorkloadSpec};
use felixd_core::trim::{self, Deleted, Owned, Trim};
use felixd_core::worker::Key;
use felixd_core::{MAX_WRITE_BYTES, names};
use felixd_runtime::{Failure, FailureKind, LoadError, WorkloadError};
use tokio::sync::{OnceCell, mpsc};
use tokio::task::JoinSet;

use crate::archive::{Archive, Interval};
use crate::engine::{CallLost, Chunks, Compiled, Engine, Instance, Lost, TooMuchOutput};
use crate::executor;
use crate::faults;
use crate::felix::{Felix, Trimmed};
use crate::input::{self, Feed, StepInput, merge_unreadable};
use crate::intensity;
use crate::lease::Fence;
use crate::merge::MergeLog;
use crate::metrics::{self, InputMetrics, WorkloadMetrics};
use crate::module_store::{self, Fetched};
use crate::output::OutputLog;
use crate::retention::{self, Deletion, Kind};
use crate::snapshots::{self, ReadError, Snapshot};
use crate::specs;
use crate::stuck::{self, Progress};

/// A node's engine and the modules it has compiled, by hash.
pub(crate) struct Modules {
    engine: Engine,
    compiled: Once<Compiled>,
}

impl Modules {
    pub(crate) fn new(engine: Engine) -> Modules {
        Modules {
            engine,
            compiled: Once::default(),
        }
    }

    /// The module `hash`, compiled for workloads of key `key`. In process it
    /// is compiled once per node however many workloads ask for it at once;
    /// with workers, once in each key's worker. A module built against the
    /// 0.1 contract is a [`NeedsOperator`] error.
    pub(crate) async fn compiled(&self, felix: &Felix, hash: &str, key: &Key) -> Result<Compiled> {
        let load = |bytes: Bytes| async move {
            let compiled = if self.engine.per_key() {
                self.engine.compile_for(key, bytes).await?
            } else {
                self.engine.compile(bytes).await?
            };
            compiled.map_err(|error| match error {
                // A newer felixd may run it: upgrading this node is the fix.
                LoadError::Contract01 | LoadError::UnknownContract(_) => NeedsOperator::new(
                    OperatorReason::ModuleRefused,
                    format!("module {hash}: {error}"),
                )
                .into(),
                error => poison(error),
            })
        };
        if self.engine.per_key() {
            // Each key's worker keeps its compiled module, and lives while a
            // compiled module or an instance in it is held, so nothing is
            // kept here: a key no workload uses has no process.
            return load(fetch(felix, hash).await?).await;
        }
        self.compiled
            .get(hash, || async { load(fetch(felix, hash).await?).await })
            .await
    }
}

/// The module `hash` from the store, checked against its hash.
async fn fetch(felix: &Felix, hash: &str) -> Result<Bytes> {
    match module_store::fetch(felix, hash).await? {
        Fetched::Found(bytes) => Ok(bytes),
        Fetched::Missing(what) => Err(ModuleMissing(what).into()),
        Fetched::Corrupt(corrupt) => Err(poison(corrupt)),
    }
}

/// Values built once per key. Callers that ask while one is being built wait
/// for it; a build that fails is tried again by the next caller.
pub(crate) struct Once<T> {
    cells: Mutex<HashMap<String, Arc<OnceCell<T>>>>,
}

impl<T> Default for Once<T> {
    fn default() -> Self {
        Once {
            cells: Mutex::new(HashMap::new()),
        }
    }
}

impl<T: Clone> Once<T> {
    pub(crate) async fn get<F, Fut>(&self, key: &str, build: F) -> Result<T>
    where
        F: FnOnce() -> Fut,
        Fut: Future<Output = Result<T>>,
    {
        let cell = {
            let mut cells = self.cells.lock().unwrap_or_else(|e| e.into_inner());
            cells.entry(key.to_owned()).or_default().clone()
        };
        cell.get_or_try_init(build).await.cloned()
    }
}

/// How [`run_workload`] ended. It only returns when the workload cannot go on
/// here.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Outcome {
    /// The workload trapped, ran out of fuel or could not be loaded, or what
    /// is on its streams cannot be resumed from. It would fail the same way
    /// anywhere, so it is not retried.
    Failed(String),
    /// As [`Outcome::Failed`], because a replay of the inputs the stream has
    /// outputs for produced something else. The failure is poison all the
    /// same; `divergence` is what a divergence record holds.
    Diverged {
        reason: String,
        divergence: Divergence,
    },
    /// The step at `step` trapped in a way that can depend on the host, a
    /// stack overflow, so another node may get past it (#98). The holder
    /// lets the workload go for one more try elsewhere, or fails it as
    /// poison if this was that try.
    HostTrap { step: u64, reason: String },
    /// This node no longer holds the lease by its own clock.
    Lost,
    /// A record at this epoch was found on the output stream, above the
    /// owner's own: a later owner has written.
    Superseded(u64),
    /// The output stream records that the workload failed under this spec
    /// version, which is the one this node runs or a later one.
    FailedOnStream {
        spec_version: u64,
        failure: class::Failure,
    },
    /// No node of this build can run the workload, and it is not the
    /// workload's fault: an operator has to act. `recorded` if the output
    /// stream already says so for this spec record.
    NeedsOperator {
        problem: NeedsOperator,
        recorded: bool,
    },
    /// A record on one of its streams is of a version or kind this build
    /// does not know, which a newer build may have written (#65). The
    /// holder leaves the workload to a node whose build reads more while
    /// one is up; with none, it ends as `otherwise`.
    Newer {
        reason: String,
        otherwise: Box<Outcome>,
    },
    /// The next input runs under another determinism ABI than this build's
    /// (#62). The holder wrote the snapshot a node of that ABI resumes
    /// from, if it ran up to the switch, and leaves the workload to such a
    /// node.
    OtherAbi(String),
}

/// A workload no node of this build can run, through no fault of its
/// inputs, such as a module built against the 0.1 contract. It is not
/// marked failed; the fix is a spec change.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct NeedsOperator {
    pub(crate) reason: OperatorReason,
    pub(crate) detail: String,
}

impl NeedsOperator {
    pub(crate) fn new(reason: OperatorReason, detail: impl Into<String>) -> Self {
        NeedsOperator {
            reason,
            detail: detail.into(),
        }
    }
}

impl fmt::Display for NeedsOperator {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}: {}", self.reason, self.detail)
    }
}

/// The output stream already records that the spec record this owner runs
/// needs an operator.
#[derive(Debug)]
pub(crate) struct NeedsOperatorOnStream(pub(crate) NeedsOperator);

impl fmt::Display for NeedsOperatorOnStream {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "the output stream records that it needs an operator: {}",
            self.0
        )
    }
}

impl std::error::Error for NeedsOperatorOnStream {}

/// The module, or one of its chunks, is not in the `modules` cache.
/// Transient at first, since a read can be stale; the agent leaves it to an
/// operator once it has lasted.
#[derive(Debug)]
pub(crate) struct ModuleMissing(pub(crate) String);

impl fmt::Display for ModuleMissing {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{} is missing", self.0)
    }
}

impl std::error::Error for ModuleMissing {}

impl std::error::Error for NeedsOperator {}

/// The runner found it no longer holds the lease.
#[derive(Debug)]
pub(crate) struct LostLease;

impl fmt::Display for LostLease {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("the lease is lost")
    }
}

impl std::error::Error for LostLease {}

/// The output stream holds a failure record for the spec the runner runs.
#[derive(Debug)]
pub(crate) struct FailedOnStream {
    pub(crate) spec_version: u64,
    pub(crate) failure: class::Failure,
}

impl fmt::Display for FailedOnStream {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "the output stream records a failure: {}",
            self.failure.detail
        )
    }
}

impl std::error::Error for FailedOnStream {}

/// The output stream holds a record from a later epoch than the runner's.
#[derive(Debug)]
pub(crate) struct Superseded(pub(crate) u64);

impl fmt::Display for Superseded {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "a later owner wrote at epoch {}", self.0)
    }
}

impl std::error::Error for Superseded {}

/// Where a replay and the output stream disagreed, as far as this run knows.
/// The spec record, node, epoch and build come from the holder.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Divergence {
    pub(crate) header: OutputHeader,
    /// The input offset of the snapshot this run restored.
    pub(crate) snapshot: Option<u64>,
    /// The digest of what the stream holds there.
    pub(crate) expected: Option<[u8; 32]>,
    /// The digest of what this run produced.
    pub(crate) actual: Option<[u8; 32]>,
}

impl Divergence {
    /// The finding for `header`, where the stream holds `held` and this run
    /// produced `replayed`. Each digest covers exactly what the comparison
    /// looks at, so an epoch never shows as a difference.
    pub(crate) fn of(
        header: OutputHeader,
        snapshot: Option<u64>,
        (held, replayed): (Option<&[u8]>, Option<&[u8]>),
    ) -> Divergence {
        Divergence {
            header,
            snapshot,
            expected: held.and_then(output::compared_digest),
            actual: replayed.and_then(output::compared_digest),
        }
    }
}

/// A replay produced something the output stream does not hold, so the
/// stream was written by something else or the workload is not
/// deterministic. Poison, like any state no node can get past, but it carries
/// what the holder records about it.
#[derive(Debug)]
pub(crate) struct Diverged {
    message: String,
    divergence: Divergence,
}

impl fmt::Display for Diverged {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for Diverged {}

pub(crate) fn diverged(message: impl fmt::Display, divergence: Divergence) -> anyhow::Error {
    Diverged {
        message: message.to_string(),
        divergence,
    }
    .into()
}

/// A state no node can get past. Retrying would replay the same history into
/// the same failure, so the workload is marked failed instead.
#[derive(Debug)]
pub(crate) struct Poison(String);

impl fmt::Display for Poison {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for Poison {}

pub(crate) fn poison(message: impl fmt::Display) -> anyhow::Error {
    Poison(message.to_string()).into()
}

/// A record of a version or kind this build does not know (#65): a newer
/// build may have written it, and a node of that build may get past it.
/// `otherwise` is what it is to this build alone.
#[derive(Debug)]
pub(crate) struct Newer {
    otherwise: anyhow::Error,
}

impl fmt::Display for Newer {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{:#}", self.otherwise)
    }
}

impl std::error::Error for Newer {}

#[cfg(test)]
impl Newer {
    /// What the record is to this build alone.
    pub(crate) fn otherwise(&self) -> &anyhow::Error {
        &self.otherwise
    }
}

/// `otherwise`, as an error a node whose build reads more may get past.
pub(crate) fn newer(otherwise: anyhow::Error) -> anyhow::Error {
    Newer { otherwise }.into()
}

/// Whether `error` decoding a record says a newer build may have written
/// it: its version or kind is one this build does not know.
pub(crate) fn from_newer(error: &felixd_core::DecodeError) -> bool {
    matches!(
        error,
        felixd_core::DecodeError::UnknownVersion(_) | felixd_core::DecodeError::UnknownKind(_)
    )
}

/// The step at `step` trapped in a way that can depend on the host.
#[derive(Debug)]
pub(crate) struct HostTrap {
    step: u64,
    message: String,
}

impl fmt::Display for HostTrap {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "step {} trapped: {}", self.step, self.message)
    }
}

impl std::error::Error for HostTrap {}

/// The input at `step` runs under determinism ABI `abi`, not this build's
/// `own` (#62): the spec switches to it there, or switched from it before
/// where the workload is. The holder leaves the workload to a node whose
/// build implements it.
#[derive(Debug)]
pub(crate) struct OtherAbi {
    step: u64,
    abi: String,
    own: String,
}

impl fmt::Display for OtherAbi {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "input {} runs under determinism ABI {}, not this build's {}",
            self.step, self.abi, self.own
        )
    }
}

impl std::error::Error for OtherAbi {}

/// [`OtherAbi`], if `spec` runs input `step` under an ABI other than `own`.
fn other_abi_at(spec: &WorkloadSpec, step: u64, own: &str) -> Option<OtherAbi> {
    let abi = spec.abi_at(step).filter(|&abi| abi != own)?;
    Some(OtherAbi {
        step,
        abi: abi.to_owned(),
        own: own.to_owned(),
    })
}

/// A step whose records take `bytes`, more than one write holds: poison,
/// since every node produces as much.
fn too_much_output(offset: u64, bytes: u64) -> anyhow::Error {
    poison(format!(
        "input {offset} produced {bytes} bytes of output, more than the {MAX_WRITE_BYTES} one write may hold"
    ))
}

/// Steps whose worker was lost with them alone, at the same step, before the
/// step is handled as a host trap (#379).
const CRASHES_TO_TRAP: u32 = 2;

/// What `error`, from a step at `offset` that did not run to its end, means
/// for the workload (#379). An answer that broke the protocol stops the
/// workload for an operator. A worker lost twice in a row on this step alone
/// is a host trap: the holder lets another node try it once. A worker lost
/// with other calls in flight is not this step's for certain, so the next
/// attempt steps it alone. Anything else is tried again.
pub(crate) fn lost_step(progress: &Progress, offset: u64, error: anyhow::Error) -> anyhow::Error {
    let Some(lost) = error.downcast_ref::<CallLost>() else {
        return error;
    };
    match lost.why {
        Lost::Broke => NeedsOperator::new(
            OperatorReason::WorkerProtocol,
            format!("the worker's answer to the step at input {offset} broke the protocol: {lost}"),
        )
        .into(),
        Lost::Ended if lost.alone => {
            let times = progress.crashed(offset);
            if times >= CRASHES_TO_TRAP {
                HostTrap {
                    step: offset,
                    message: format!("the step's worker was lost {times} times: {lost}"),
                }
                .into()
            } else {
                error
            }
        }
        Lost::Ended => {
            progress.lost_with_others(offset);
            error
        }
        Lost::Hung => error,
    }
}

/// How the step at `step` failed: a stack overflow is a [`HostTrap`], and
/// anything else as [`failed`] has it.
fn step_failed(step: u64, error: WorkloadError) -> anyhow::Error {
    match error {
        WorkloadError::Failed(Failure {
            kind: FailureKind::StackOverflow,
            message,
        }) => HostTrap { step, message }.into(),
        error => failed(error),
    }
}

/// How a call failed: a host resource failure is transient, retried and
/// in the end released as stuck like any other (#98), and anything else is
/// poison.
fn failed(error: WorkloadError) -> anyhow::Error {
    match error {
        WorkloadError::Failed(Failure {
            kind: FailureKind::Host,
            message,
        }) => anyhow::anyhow!("{message}"),
        WorkloadError::Failed(failure) => poison(failure.message),
        WorkloadError::SnapshotOutOfFuel => poison("a snapshot ran out of fuel"),
    }
}

/// A snapshot ran out of `snapshot_fuel` and was abandoned. The wasm instance
/// cannot be entered again after the trap, so the run ends and resumes from
/// the last snapshot, which is still the one on the stream.
#[derive(Debug)]
struct SnapshotSkipped;

impl fmt::Display for SnapshotSkipped {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("a snapshot ran out of fuel")
    }
}

impl std::error::Error for SnapshotSkipped {}

/// A snapshot write found an upgrade record its spec predates.
#[derive(Debug)]
struct HeldForUpgrade;

impl fmt::Display for HeldForUpgrade {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("an upgrade is being recorded")
    }
}

impl std::error::Error for HeldForUpgrade {}

/// Snapshots abandoned for want of fuel since this process started.
static SNAPSHOTS_SKIPPED: AtomicU64 = AtomicU64::new(0);

fn read_error(error: ReadError) -> anyhow::Error {
    match error {
        ReadError::Felix(error) => error,
        ReadError::Bad(message) => poison(message),
        ReadError::Newer(message) => newer(poison(message)),
    }
}

/// Resumes the workload from Felix and runs it: for each input, `step`, append
/// the outputs, and write a snapshot every `snapshot_every` inputs and at the
/// first input of every `snapshot_every_ms` interval.
///
/// Nothing is written once `fence` stops holding.
///
/// An `Err` is a problem with Felix. Calling this again resumes from what is on
/// the streams. `progress` notes each step it takes.
pub(crate) async fn run_workload(
    felix: &Felix,
    (runtime, mut precompiled): (&Modules, HashMap<String, Compiled>),
    id: &str,
    spec: &WorkloadSpec,
    fence: &Fence,
    claim_from: &mut Option<u64>,
    progress: &Progress,
) -> Result<Outcome> {
    // The first input a snapshot may be tried at again after one ran out of
    // fuel. Without it the run that resumes would retry at its first live
    // input and replay the whole gap each time.
    let mut hold = 0;
    let error = loop {
        let running = run(
            felix,
            (runtime, std::mem::take(&mut precompiled)),
            id,
            spec,
            fence,
            claim_from,
            (&mut hold, progress),
        );
        match faults::scoped(id, running).await {
            Ok(never) => match never {},
            Err(error) if error.is::<SnapshotSkipped>() => continue,
            Err(error) => break error,
        }
    };
    outcome(worker_lost(progress, error))
}

/// What `error` means when it is a call lost with its worker, other than a
/// step's ([`lost_step`] has those), for the workload (#379). An answer that
/// broke the protocol stops the workload for an operator. A call past its
/// deadline is tried again, and the third in a row without progress makes
/// the holder let the workload go ([`stuck::Hung`]).
fn worker_lost(progress: &Progress, error: anyhow::Error) -> anyhow::Error {
    let Some(lost) = error.downcast_ref::<CallLost>() else {
        return error;
    };
    match lost.why {
        Lost::Broke => NeedsOperator::new(
            OperatorReason::WorkerProtocol,
            format!("the worker's answer broke the protocol: {lost}"),
        )
        .into(),
        Lost::Hung if progress.hung() >= stuck::HANGS_TO_RELEASE => {
            stuck::Hung(lost.to_string()).into()
        }
        Lost::Hung | Lost::Ended => error,
    }
}

/// What the error that ended a run means for the workload. `Err` is a
/// problem with Felix.
fn outcome(error: anyhow::Error) -> Result<Outcome> {
    let error = match error.downcast::<Newer>() {
        Ok(Newer { otherwise }) => {
            let reason = format!("{otherwise:#}");
            return Ok(Outcome::Newer {
                reason,
                otherwise: Box::new(outcome(otherwise)?),
            });
        }
        Err(error) => error,
    };
    if let Some(Superseded(epoch)) = error.downcast_ref::<Superseded>() {
        return Ok(Outcome::Superseded(*epoch));
    }
    if let Some(other) = error.downcast_ref::<OtherAbi>() {
        return Ok(Outcome::OtherAbi(other.to_string()));
    }
    if let Some(found) = error.downcast_ref::<FailedOnStream>() {
        return Ok(Outcome::FailedOnStream {
            spec_version: found.spec_version,
            failure: found.failure.clone(),
        });
    }
    // Retention or a trim passed a record this run needed. No node can read
    // it again, so retrying would loop.
    if let Some(trimmed) = Trimmed::of(&error) {
        faults::trimmed_read(trimmed);
        return Ok(Outcome::NeedsOperator {
            problem: NeedsOperator::new(OperatorReason::HistoryTrimmed, trimmed.to_string()),
            recorded: false,
        });
    }
    if let Some(problem) = error.downcast_ref::<NeedsOperator>() {
        return Ok(Outcome::NeedsOperator {
            problem: problem.clone(),
            recorded: false,
        });
    }
    if let Some(NeedsOperatorOnStream(problem)) = error.downcast_ref::<NeedsOperatorOnStream>() {
        return Ok(Outcome::NeedsOperator {
            problem: problem.clone(),
            recorded: true,
        });
    }
    if let Some(HostTrap { step, message }) = error.downcast_ref::<HostTrap>() {
        return Ok(Outcome::HostTrap {
            step: *step,
            reason: format!("step {step} trapped: {message}"),
        });
    }
    if let Some(found) = error.downcast_ref::<Diverged>() {
        Ok(Outcome::Diverged {
            reason: format!("{error:#}"),
            divergence: found.divergence.clone(),
        })
    } else if error.is::<Poison>() {
        Ok(Outcome::Failed(format!("{error:#}")))
    } else if error.is::<LostLease>() {
        Ok(Outcome::Lost)
    } else {
        Err(error)
    }
}

async fn run(
    felix: &Felix,
    (runtime, mut precompiled): (&Modules, HashMap<String, Compiled>),
    id: &str,
    spec: &WorkloadSpec,
    fence: &Fence,
    claim_from: &mut Option<u64>,
    (hold, progress): (&mut u64, &Progress),
) -> Result<Infallible> {
    progress.set_step(None);
    let spec_version = spec_version(felix, id, spec).await?;
    let spec_record = spec.record.context("the spec names no spec record")?;
    let workload_metrics = metrics::workload(id).map(|(w, _)| w);
    // `felixd run` and admission write no such spec. One written past them is
    // refused before a claim, the same on every node.
    if let Some(why) = spec.bindings_problem() {
        return Err(poison(format!("the spec does not hold together: {why}")));
    }
    let positions = workload_metrics
        .as_ref()
        .map(|w| w.inputs())
        .unwrap_or_default();
    // The claim comes first, so that from here on a stale owner's append is
    // refused, whether or not this owner ever writes an output.
    let mut log = OutputLog::claim(
        felix,
        &spec.output,
        fence,
        (spec_version, spec_record),
        claim_from,
    )
    .await?;
    progress.claim_landed();
    let claimed = Instant::now();
    // A new owner carries on from the last trim on the stream, so its floors
    // never go below an earlier owner's, whatever `keep_snapshots` says now.
    let last_trim = match spec.keep_snapshots.is_some() || faults::enforce_trim_floors() {
        true => last_trim(felix, &spec.output, log.tail()).await?,
        false => None,
    };
    if let Some(trim) = &last_trim {
        enforce_floors(felix, spec, trim).await?;
    }
    // The agent looked before the lease claim. Again now: an owner of an
    // older spec may have claimed since, and none can once this claim is on.
    specs::refuse_stale_or_foreign(felix, id, spec, Some(log.tail())).await?;
    // After the claim, so that a node that crashes before recording the
    // verdict leaves its claim for the next one to count. On every attempt,
    // so a retry after a failed read still looks.
    if let Some(limit) = spec.restart_intensity {
        intensity::refuse_over_limit(felix, &spec.output, log.tail(), spec_record, limit).await?;
    }
    log.metrics = workload_metrics.clone();
    let merge_stream = names::merge_stream(id);
    let mut merge = match spec.merged() {
        true => Some(MergeLog::claim(felix, &merge_stream, fence, &spec.sources()).await?),
        false => None,
    };
    if let Some(merge) = &mut merge {
        merge.metrics = workload_metrics.clone();
    }
    // Answers the workload's effect requests while this holder runs (#71),
    // and fires its alarm once the holder has resumed (#456).
    let (alarms, alarms_read) = tokio::sync::watch::channel(executor::Watched::default());
    let _executor = spec.asks().then(|| {
        executor::start(
            felix.clone(),
            id.to_owned(),
            fence.clone(),
            workload_metrics.clone(),
            alarms_read,
        )
    });
    // Copies the calls other workloads ask of it while this holder runs
    // (#457).
    let _calling = spec.answers.is_some().then(|| {
        crate::calling::start(
            felix.clone(),
            id.to_owned(),
            spec.owner.clone(),
            fence.clone(),
        )
    });
    let output_tail = log.tail();
    // Every module the workload will run, so a missing one stops it now
    // and not at the input it takes over. Retain the compiled handles until
    // the active module is instantiated below so a worker-mode key is not
    // dropped and recompiled in between.
    for module in spec.modules_run() {
        if !precompiled.contains_key(module) {
            let compiled = runtime
                .compiled(felix, module, &Key::of(id, spec, module))
                .await?;
            precompiled.insert(module.to_owned(), compiled);
        }
    }

    let snap_stream = names::snapshot_stream(id);
    let snap_tail = felix.tail(&snap_stream).await?;
    let latest = snapshots::latest(felix, &snap_stream, snap_tail)
        .await
        .map_err(read_error)?;
    if let Some(epoch) = latest.last_epoch.filter(|&e| e > fence.epoch()) {
        tracing::info!(workload = id, epoch, "a later owner took a snapshot");
        return Err(Superseded(epoch).into());
    }
    let snapshot = latest.snapshot;
    let held_for_upgrade = latest.pending.iter().any(|p| p.binds(spec.record));
    let last_output = last_output(felix, &spec.output, output_tail).await?;
    if let Some((_, last)) = last_output.filter(|(_, last)| last.epoch > fence.epoch()) {
        tracing::info!(
            workload = id,
            epoch = last.epoch,
            "a later owner has written"
        );
        return Err(Superseded(last.epoch).into());
    }
    let last_output = last_output.map(|(offset, last)| LastOutput {
        offset,
        header: last.header,
    });
    let resume = resume::fold(Found {
        snapshot: snapshot.as_ref().map(|s| s.taken().header),
        last_output,
        output_tail,
    })
    .map_err(poison)?;
    if let Some(refused) = snapshot
        .as_ref()
        .filter(|_| resume.restore)
        .and_then(|s| other_abi(s, spec, &faults::abi(), &resume))
    {
        return Err(refused.into());
    }
    // Where the workload is, its spec may say another ABI runs it: past a
    // switch for a node of the ABI before, or before one for a node of the
    // ABI after (#62).
    if let Some(other) = other_abi_at(spec, resume.next_input, &faults::abi()) {
        return Err(other.into());
    }
    // The snapshot was written by the module that ran its input, and the
    // upgrades after that input are still to come.
    let taken = snapshot
        .as_ref()
        .filter(|_| resume.restore)
        .map(|s| s.taken().header.input_offset);
    let module = spec.module_at(taken.unwrap_or(0));
    let compiled = match precompiled.remove(module) {
        Some(compiled) => compiled,
        None => {
            runtime
                .compiled(felix, module, &Key::of(id, spec, module))
                .await?
        }
    };
    // Drop any other modules' handles so unused upgrade modules keep no idle
    // worker processes while this workload runs.
    drop(precompiled);
    let mut workload = runtime
        .engine
        .instantiate(
            &compiled,
            spec.runs_under(),
            &spec.given_at(taken.unwrap_or(0)),
        )
        .await?
        .map_err(poison)?;
    // A step lost with others in its worker is stepped again with the
    // worker to itself, so a second loss is that step's (#379).
    workload.set_alone(progress.alone_through().is_some());
    let mut upgrades: Vec<Upgrade> = spec.upgrades_after(taken).into_iter().cloned().collect();
    upgrades.reverse();
    match &merge {
        None => not_behind(
            &spec.inputs[0],
            felix.read_tail(&spec.inputs[0]).await?,
            resume.stepped_to(),
        )?,
        Some(merge) => {
            not_behind(&merge_stream, merge.tail(), resume.stepped_to())?;
            for (stream, &next) in spec.sources().iter().zip(merge.next()) {
                not_behind(stream, felix.read_tail(stream).await?, next)?;
            }
        }
    }
    if let Some(snapshot) = snapshot.as_ref().filter(|_| resume.restore) {
        let chunks = snapshots::chunks(felix, &snap_stream, snapshot)
            .await
            .map_err(read_error)?;
        let header = snapshot.taken().header;
        workload.restore(chunks, header.outstanding, header.alarm).await?
        .map_err(|error| match error {
            WorkloadError::Failed(Failure {
                kind: FailureKind::OutOfFuel,
                ..
            }) => NeedsOperator::new(
                OperatorReason::RestoreFuel,
                format!(
                    "restoring the snapshot ran out of snapshot_fuel ({}), raise limits.snapshot_fuel",
                    spec.limits.snapshot_fuel
                ),
            )
            .into(),
            error => failed(error),
        })?;
    } else if spec.start_from.is_some() {
        // No snapshot of its own yet: a copy starts from its seed (#480).
        crate::seeds::restore(felix, spec, (spec.module_at(0), None), &mut workload)
            .await?
            .map_err(failed)?;
    }
    tracing::info!(workload = id, from = resume.next_input, "resumed");
    let input = &spec.inputs[0];
    // Chunks the next snapshot need not write again.
    let previous = snapshot.as_ref().and_then(Snapshot::manifest).cloned();
    // The archive records when each archived snapshot's last input was
    // appended, so it needs the stamp as snapshots by time do.
    let stamped = spec.snapshot_every_ms.or(spec.archive_every.map(|_| 0));
    let previous_stamp = match (stamped, &merge) {
        (None, _) => None,
        (Some(_), None) => last_input_stamp(felix, spec, input, resume.next_input).await?,
        (Some(_), Some(_)) => {
            last_merged_stamp(felix, spec, &merge_stream, resume.next_input).await?
        }
    };

    // What the replay started from, for a divergence record.
    let restored = snapshot
        .as_ref()
        .filter(|_| resume.restore)
        .map(|s| s.taken().header.input_offset);
    log.snapshot = restored;
    let mut steps = Steps {
        felix,
        id,
        modules: runtime,
        spec,
        snap_stream: &snap_stream,
        snap_tail,
        archive: Archive::new(id),
        held_for_upgrade,
        fence,
        workload,
        upgrades,
        resume,
        log,
        previous,
        written: Written {
            felix,
            stream: &spec.output,
            next: resume.output_from,
            end: output_tail,
            cursor: resume.output_from,
            page: VecDeque::new(),
            snapshot: restored,
        },
        since_snapshot: 0,
        fuel_since_snapshot: 0,
        previous_stamp,
        hold,
        last_trim,
        deleted: Deleted::default(),
        deleted_inputs: Vec::new(),
        out_need: None,
        answered: _executor.as_ref().map(executor::Executor::answered),
        alarms,
        metrics: workload_metrics,
        positions,
        progress,
        resuming: Some((claimed, 0)),
    };
    // Nothing on the stream past what the snapshot covers: resumed already.
    if resume.stepped_to() <= resume.next_input {
        steps.resumed();
    }
    match &merge {
        None => steps.position(0, resume.next_input),
        Some(merge) => {
            for (input, &next) in merge.next().iter().enumerate() {
                steps.position(input, next);
            }
        }
    }
    // An earlier holder may have stopped between its trim record and the
    // deletion.
    steps.delete_trimmed().await;
    if let Some(merge) = &mut merge {
        return merged(felix, id, spec, &mut steps, merge, resume.next_input).await;
    }
    let mut events = felix.subscribe_from(input, resume.next_input).await?;
    let mut next_input = resume.next_input;
    loop {
        steps.wait_on_change(next_input).await?;
        let event = events
            .next_event()
            .await?
            .context("the input stream closed")?;
        let offset = event
            .offset
            .ok_or_else(|| poison("the input stream is not durable, so it has no offsets"))?;
        if offset < next_input {
            // A subscription from `next_input` only goes below it if the
            // stream started over.
            not_behind(input, felix.read_tail(input).await?, next_input)?;
            continue;
        }
        if faults::drop_input(offset) {
            continue;
        }
        if offset > next_input {
            // Felix drops records for a slow subscriber by default, and a jump
            // in offsets is all that shows it. Offsets that hold no event jump
            // too, so read the gap back to see which it was.
            for record in felix.read_range(input, next_input, offset).await? {
                if record.offset >= next_input {
                    let at = record.offset;
                    steps.wait_on_change(next_input).await?;
                    steps.read_record(input, record).await?;
                    next_input = at + 1;
                }
            }
        }
        // A read stamps every record; an event without a stamp is from a
        // broker that keeps none, whose reads say 0.
        let stamp = event.timestamp_micros.unwrap_or(0);
        steps
            .read(
                input,
                offset,
                stamp,
                event.publisher.as_deref(),
                event.headers.and_then(|h| h.key),
                event.payload,
            )
            .await?;
        next_input = offset + 1;
        steps.position(0, next_input);
        if faults::restart_input_after(offset) {
            events = felix.subscribe_from(input, 0).await?;
        }
    }
}

/// The most input records merged in one append.
const MERGE_BATCH: usize = 256;

/// How often a holder waiting on a provisional upgrade checks its lease.
const PROVISIONAL_POLL: std::time::Duration = std::time::Duration::from_secs(1);

/// How many of those polls apart a holder waiting on a change says again what
/// it found, for whoever settles it and was not there before.
const CHANGE_SAID_EVERY: u32 = 10;

/// Runs a workload with several inputs. Entries already on the merge log
/// past the last step are stepped first: an earlier holder merged them and
/// stopped before stepping them all, and the order it chose stands. Then the
/// inputs are merged as their records arrive, each batch appended to the
/// merge log before any of it is stepped, so every step is on the log first.
async fn merged(
    felix: &Felix,
    id: &str,
    spec: &WorkloadSpec,
    steps: &mut Steps<'_>,
    merge: &mut MergeLog<'_>,
    next_input: u64,
) -> Result<Infallible> {
    let mut feed = Feed::new(felix, id, spec);
    let mut next = next_input;
    let end = merge.tail();
    while next < end {
        let (page, after) = feed.page(next, end).await?;
        for step in page {
            // A skipped step is passed over unread, so a poison input that
            // does not even decode can be skipped (#98).
            if spec.skips(step.at) {
                continue;
            }
            if let Some(input) = step.input? {
                steps.step(step.at, input).await?;
            }
        }
        next = after;
    }
    // Before anything more is merged, so the change can start at the entry
    // after the last.
    steps.wait_on_change(next).await?;

    let sources = spec.sources();
    let mut cursor = merge.next().to_vec();
    let (sender, mut arrivals) = mpsc::channel(MERGE_BATCH);
    // Dropped with this function, which ends every subscription.
    let mut subscriptions = JoinSet::new();
    for (input, stream) in sources.iter().enumerate() {
        let mut events = felix.subscribe_from(stream, cursor[input]).await?;
        let sender = sender.clone();
        subscriptions.spawn(async move {
            loop {
                let event = events
                    .next_event()
                    .await
                    .and_then(|e| e.context("an input stream closed"));
                let ended = event.is_err();
                if sender.send((input, event)).await.is_err() || ended {
                    return;
                }
            }
        });
    }
    drop(sender);
    loop {
        let first = arrivals
            .recv()
            .await
            .context("every input subscription ended")?;
        let mut arrived = vec![first];
        while arrived.len() < MERGE_BATCH
            && let Ok(more) = arrivals.try_recv()
        {
            arrived.push(more);
        }
        let mut pending = Vec::new();
        for (input, event) in arrived {
            let event = event?;
            let stream = &sources[input];
            let offset = event
                .offset
                .ok_or_else(|| poison(format!("{stream} is not durable, so it has no offsets")))?;
            if offset < cursor[input] {
                not_behind(stream, felix.read_tail(stream).await?, cursor[input])?;
                continue;
            }
            if faults::drop_input(offset) {
                continue;
            }
            // A dropped delivery or offsets holding no event, as for one input.
            // A long gap is read a page at a time and merged in writes that
            // fit, so neither the reply nor the write grows with it.
            let mut from = cursor[input];
            while from < offset {
                let (page, after) = felix.read_page(stream, from, offset).await?;
                for record in page {
                    let found = Arrived {
                        offset: record.offset,
                        timestamp_micros: record.timestamp_micros,
                        publisher: record.publisher,
                        key: ArrivedKey::Raw(record.headers),
                        payload: record.payload,
                    };
                    take(&mut pending, &mut cursor, input, found);
                    if pending.len() >= merge.per_write() {
                        merge_and_step(spec, steps, merge, &mut pending).await?;
                    }
                }
                from = after;
            }
            let stamp = event.timestamp_micros.unwrap_or(0);
            let arrived = Arrived {
                offset,
                timestamp_micros: stamp,
                publisher: event.publisher.as_deref().map(str::to_owned),
                key: ArrivedKey::Decoded(event.headers.and_then(|h| h.key)),
                payload: event.payload,
            };
            take(&mut pending, &mut cursor, input, arrived);
            if pending.len() >= merge.per_write() {
                merge_and_step(spec, steps, merge, &mut pending).await?;
            }
        }
        merge_and_step(spec, steps, merge, &mut pending).await?;
    }
}

/// The external record key carried on an [`Arrived`] record: already decoded
/// for a live subscription event, or raw encoded `RecordHeaders` for a
/// gap-backfill `StreamRecord` (decoded after `spec.skips` is checked).
enum ArrivedKey {
    Decoded(Option<Bytes>),
    Raw(Option<Bytes>),
}

/// A record of one merged input on its way to the merge log and a step. The
/// merge entry holds only where the record is, so the publisher and record key
/// travel here and are read again from the stream on replay.
struct Arrived {
    offset: u64,
    timestamp_micros: u64,
    publisher: Option<String>,
    key: ArrivedKey,
    payload: Bytes,
}

/// Adds `arrived` from input `input` to `pending` and moves that input's
/// cursor past it.
fn take(pending: &mut Vec<(Entry, Arrived)>, cursor: &mut [u64], input: usize, arrived: Arrived) {
    let entry = Entry {
        input: u16::try_from(input).expect("at most MAX_INPUTS inputs"),
        offset: arrived.offset,
        timestamp_micros: arrived.timestamp_micros,
    };
    cursor[input] = arrived.offset + 1;
    pending.push((entry, arrived));
}

/// Appends the `pending` entries to the merge log, then steps each at the
/// offset it landed at.
async fn merge_and_step(
    spec: &WorkloadSpec,
    steps: &mut Steps<'_>,
    merge: &mut MergeLog<'_>,
    pending: &mut Vec<(Entry, Arrived)>,
) -> Result<()> {
    if pending.is_empty() {
        return Ok(());
    }
    let entries: Vec<Entry> = pending.iter().map(|(entry, _)| *entry).collect();
    let landed = merge.append(&entries).await?;
    let sources = spec.sources();
    for ((entry, arrived), at) in pending.drain(..).zip(landed) {
        let stream = &sources[usize::from(entry.input)];
        let input = if spec.skips(at) {
            None
        } else {
            let key = match arrived.key {
                ArrivedKey::Decoded(key) => key,
                ArrivedKey::Raw(headers) => {
                    input::decode_record_key(stream, entry.offset, headers.as_ref())?
                }
            };
            StepInput::read(
                stream,
                spec.output_read(stream),
                entry.offset,
                entry.timestamp_micros,
                arrived.publisher.as_deref(),
                key,
                &arrived.payload,
            )?
        };
        if let Some(input) = input {
            steps.step(at, input).await?;
        }
        steps.position(usize::from(entry.input), entry.offset + 1);
    }
    Ok(())
}

/// Refuses an input stream whose `tail` is below `next_input`, the input
/// after the last one stepped. Stepping on would treat another stream's records as the
/// rest of this one. A recreated stream that has already grown past
/// `next_input` is not caught here; that needs incarnations.
fn not_behind(stream: &str, tail: u64, next_input: u64) -> Result<()> {
    if tail >= next_input {
        return Ok(());
    }
    Err(NeedsOperator::new(
        OperatorReason::InputBehind,
        format!(
            "{stream} ends at {tail} but the workload has stepped inputs up to {next_input}, \
             so it was deleted and created again or lost records"
        ),
    )
    .into())
}

/// The last trim record on `.out` below `tail`, walking back no further
/// than Felix holds.
pub(crate) async fn last_trim(felix: &Felix, stream: &str, tail: u64) -> Result<Option<Trim>> {
    let mut end = tail;
    let mut window = 16;
    while end > 0 {
        let from = end.saturating_sub(window);
        let (records, ended) = felix.read_back(stream, from, end).await?;
        for record in records.iter().rev() {
            let found = output::decode(&record.payload)
                .map_err(|e| poison(format!("output at {stream}:{}: {e}", record.offset)))?;
            if let Some(trim) = found.trim() {
                return Ok(Some(trim));
            }
        }
        if ended {
            break;
        }
        end = from;
        window = window.saturating_mul(8);
    }
    Ok(None)
}

/// Under the `enforce-trim-floors` fault, refuses this workload's reads
/// below `trim`'s floors from now on, as if they were deleted. A resume reads
/// `.out` from the oldest kept snapshot's output tail, so that is its floor.
async fn enforce_floors(felix: &Felix, spec: &WorkloadSpec, trim: &Trim) -> Result<()> {
    if !faults::enforce_trim_floors() {
        return Ok(());
    }
    let Some(id) = names::output_of(&spec.output) else {
        return Ok(());
    };
    let snap_stream = names::snapshot_stream(id);
    let kept = snapshots::header_at(felix, &snap_stream, trim.snapshot)
        .await?
        .with_context(|| {
            format!(
                "the trim names {snap_stream}:{}, not a snapshot",
                trim.snapshot
            )
        })?;
    faults::set_floor(id, &spec.output, kept.output_tail);
    faults::set_floor(id, &snap_stream, trim.snap_floor);
    if spec.merged() {
        faults::set_floor(id, &names::merge_stream(id), trim.merge_floor);
    }
    for (input, &floor) in spec.sources().iter().zip(&trim.input_floors) {
        faults::set_floor(id, input, floor);
    }
    Ok(())
}

/// `found`, or `None` when it failed because the entry lies below the merge
/// floor of `last`, the trim already recorded. Felix trimmed anything
/// further than that without our word, which is an error.
fn below_the_trim(found: Result<Vec<u64>>, last: Option<&Trim>) -> Result<Option<Vec<u64>>> {
    match found {
        Ok(next) => Ok(Some(next)),
        Err(error)
            if Trimmed::of(&error)
                .zip(last)
                .is_some_and(|(t, last)| t.oldest <= last.merge_floor) =>
        {
            Ok(None)
        }
        Err(error) => Err(error),
    }
}

/// The input floors at merge log step `step`: the entry's `next`, where
/// each input carries on, with the entry's own input lowered to its record.
async fn merge_next_at(felix: &Felix, spec: &WorkloadSpec, step: u64) -> Result<Vec<u64>> {
    let id = names::output_of(&spec.output).context("the output is not a workload's")?;
    let stream = names::merge_stream(id);
    let found = felix.read_range(&stream, step, step + 1).await?;
    let record = found.first().filter(|r| r.offset == step).ok_or_else(|| {
        poison(format!(
            "a snapshot names {stream}:{step}, which holds no record"
        ))
    })?;
    let decoded = merge::decode(&record.payload)
        .map_err(|e| poison(format!("merge log at {stream}:{step}: {e}")))?;
    let mut floors = decoded.next().to_vec();
    // A resume reads the stepped record back for its append time.
    if let Some(entry) = decoded.entry()
        && let Some(floor) = floors.get_mut(usize::from(entry.input))
    {
        *floor = (*floor).min(entry.offset);
    }
    Ok(floors)
}

/// Runs inputs through the workload in order, writing what they produce.
/// Why this node, of ABI `own`, may not restore `snapshot` and replay the
/// outputs after it, if it may not: the snapshot was taken under another
/// determinism ABI, and the outputs of inputs after it, which `resume` would
/// replay and check, were written under that ABI, so replaying them here can trip a limit at another input or
/// compute another NaN and fail as a divergence (#62). With no output past it
/// there is nothing to diverge from, so it restores. A snapshot that
/// names no ABI restores as before.
fn other_abi(
    snapshot: &Snapshot,
    spec: &WorkloadSpec,
    own: &str,
    resume: &Resume,
) -> Option<NeedsOperator> {
    let taken = snapshot.manifest()?.abi.as_deref()?;
    let header = snapshot.taken().header;
    // Across a switch the snapshot before it was taken under the ABI the
    // spec names for its input, and the inputs after it run under their
    // own, which only a node of that ABI runs.
    let expected = spec.abi_at(header.input_offset).unwrap_or(own);
    (taken != expected && resume.replaying(header.input_offset)).then(|| {
        NeedsOperator::new(
            OperatorReason::SnapshotAbi,
            format!(
                "the snapshot at input {} was taken under determinism ABI {taken} and outputs \
                 follow it, which this node, of ABI {own}, would replay under its own; pin the \
                 workload back to {taken} with felixd run --abi",
                header.input_offset
            ),
        )
    })
}

struct Steps<'a> {
    felix: &'a Felix,
    id: &'a str,
    modules: &'a Modules,
    spec: &'a WorkloadSpec,
    snap_stream: &'a str,
    /// The snapshot stream's next offset, as far as this owner knows.
    snap_tail: u64,
    /// The archive tier, written when the spec sets `archive_every` (#76).
    archive: Archive,
    /// An upgrade record this owner's spec predates is on the snapshot
    /// stream, so it writes no more snapshots: it may be past the upgrade's
    /// input on the old module. The spec naming the upgrade restarts it.
    held_for_upgrade: bool,
    fence: &'a Fence,
    workload: Instance,
    /// Upgrades not reached yet, the next one last.
    upgrades: Vec<Upgrade>,
    resume: Resume,
    log: OutputLog<'a>,
    /// The last snapshot manifest this owner restored or wrote.
    previous: Option<Manifest>,
    written: Written<'a>,
    since_snapshot: u64,
    /// The fuel stepping has spent since the last snapshot point, for
    /// `snapshot_every_fuel`.
    fuel_since_snapshot: u64,
    /// The append time of the last input stepped, for time-based snapshots.
    previous_stamp: Option<u64>,
    /// No snapshot is taken at an input below this.
    hold: &'a mut u64,
    /// The last trim this owner wrote, or the last on `.out` when it resumed.
    last_trim: Option<Trim>,
    /// The floors this owner has deleted `.snap`, the merge log, `.out` and
    /// `sys.facts` below.
    deleted: Deleted,
    /// Per input, the floor this owner has deleted it below.
    deleted_inputs: Vec<u64>,
    /// The output tail of the oldest kept snapshot the last trim names, with
    /// that snapshot's `.snap` offset.
    out_need: Option<(u64, u64)>,
    /// How far the executor has answered the requests on `.out`, when the
    /// spec binds effects. `.out` is deleted no further.
    answered: Option<executor::Answered>,
    /// Where the executor hears of the workload's alarm.
    alarms: tokio::sync::watch::Sender<executor::Watched>,
    metrics: Option<Arc<WorkloadMetrics>>,
    positions: Vec<Arc<InputMetrics>>,
    progress: &'a Progress,
    /// When this holder's claim landed and the steps it has run again since,
    /// until it has stepped every input the output stream shows an earlier
    /// holder stepped.
    resuming: Option<(Instant, u64)>,
}

impl Steps<'_> {
    /// Notes that the replay is over, once.
    fn resumed(&mut self) {
        if self.progress.observed_step().is_none() {
            self.progress.set_step(Some(self.resume.stepped_to()));
        }
        if let Some((claimed, replayed)) = self.resuming.take() {
            let took = claimed.elapsed();
            metrics::resumed(took, replayed);
            if let Some(m) = &self.metrics {
                m.resumed(took);
            }
        }
        self.tell_alarm();
    }

    /// Tells the executor and node facts the alarm in force, once this holder
    /// has resumed: before, a step it has yet to run again may have replaced
    /// it.
    fn tell_alarm(&self) {
        if self.resuming.is_some() {
            return;
        }
        let alarm = self.workload.alarm();
        let newest = self.previous_stamp.unwrap_or(0);
        self.progress.set_alarm(alarm.map(|a| a.due));
        self.alarms.send_if_modified(|watched| {
            // The append time matters only while an alarm waits on it.
            let next = executor::Watched {
                alarm,
                newest: if alarm.is_some() { newest } else { 0 },
            };
            let changed = *watched != next;
            *watched = next;
            changed
        });
    }

    /// Notes that `input` is stepped up to `next`.
    fn position(&self, input: usize, next: u64) {
        WorkloadMetrics::position(&self.positions, input, next);
    }

    /// Steps the record at `offset` on input `stream`, unless it is passed
    /// over.
    async fn read(
        &mut self,
        stream: &str,
        offset: u64,
        stamp: u64,
        publisher: Option<&str>,
        key: Option<Bytes>,
        record: Bytes,
    ) -> Result<()> {
        if self.spec.skips(offset) {
            return Ok(());
        }
        let name = self.spec.output_read(stream);
        match StepInput::read(stream, name, offset, stamp, publisher, key, &record)? {
            Some(input) => self.step(offset, input).await,
            None => Ok(()),
        }
    }

    /// Steps a [`StreamRecord`] on input `stream`, unless it is skipped or
    /// passed over.
    async fn read_record(&mut self, stream: &str, record: StreamRecord) -> Result<()> {
        if self.spec.skips(record.offset) {
            return Ok(());
        }
        let name = self.spec.output_read(stream);
        match StepInput::read_record(stream, name, &record)? {
            Some(input) => self.step(record.offset, input).await,
            None => Ok(()),
        }
    }

    /// Runs the step at `offset`, the input's offset for a workload with one
    /// input and the merge entry's for one with several.
    async fn step(&mut self, offset: u64, input: StepInput) -> Result<()> {
        if let Some(other) = other_abi_at(self.spec, offset, &faults::abi()) {
            return Err(self.switch_abi(other).await?.into());
        }
        self.wait_on_provisional(offset).await?;
        self.reach_upgrades(offset).await?;
        let stamp = input.timestamp_micros();
        let interval = self
            .spec
            .snapshot_every_ms
            .is_some_and(|ms| snapshot::starts_interval(ms, self.previous_stamp, stamp));
        self.previous_stamp = Some(stamp);
        if faults::host_trap_at(offset) {
            return Err(HostTrap {
                step: offset,
                message: "injected: wasm trap: call stack exhausted".to_owned(),
            }
            .into());
        }
        if let Some(fault) = faults::worker_fault_at(offset) {
            self.workload.inject(fault);
        }
        let started = self.metrics.is_some().then(Instant::now);
        let stepped = match self.workload.step(offset, input).await {
            Err(error) if error.is::<TooMuchOutput>() => {
                let bytes = error.downcast_ref::<TooMuchOutput>().map_or(0, |t| t.bytes);
                return Err(too_much_output(offset, bytes));
            }
            Err(error) => return Err(lost_step(self.progress, offset, error)),
            Ok(stepped) => stepped.map_err(|error| step_failed(offset, error))?,
        };
        if self.progress.passed_alone(offset) {
            self.workload.set_alone(false);
        }
        if let (Some(m), Some(started)) = (&self.metrics, started) {
            m.step(started.elapsed());
        }
        let mut batch = Vec::new();
        for (index, produced) in input::produced(stepped).iter().enumerate() {
            let index = index as u32;
            let header = OutputHeader {
                input_offset: offset,
                index,
            };
            let record = produced
                .encode(header, self.fence.epoch())
                .map_err(poison)?;
            if self.resume.already_written(offset, index) {
                self.written.check(header, &record).await?;
            } else {
                batch.push(record);
            }
        }
        let bytes: usize = batch.iter().map(Vec::len).sum();
        if bytes > MAX_WRITE_BYTES {
            return Err(too_much_output(offset, bytes as u64));
        }
        let wrote = !batch.is_empty();
        self.log.append(batch).await?;
        self.progress
            .stepped(offset, offset >= self.resume.stepped_to(), wrote);
        if let Some((_, replayed)) = &mut self.resuming {
            *replayed += 1;
        }
        if offset + 1 >= self.resume.stepped_to() {
            self.progress.set_step(Some(offset + 1));
            self.resumed();
        }
        // After the step's outputs are on `.out`, so a firing never names a
        // request `.out` does not show yet.
        self.tell_alarm();
        if wrote && faults::fail_after_append() {
            anyhow::bail!("injected: a transient failure after an append");
        }
        if faults::fail_after_first_step(offset) {
            anyhow::bail!("injected: a transient failure after a step");
        }

        self.since_snapshot += 1;
        let fuel = self.workload.step_fuel();
        self.fuel_since_snapshot = self.fuel_since_snapshot.saturating_add(fuel);
        let due = interval
            || self.since_snapshot >= self.spec.snapshot_every
            || self
                .spec
                .snapshot_every_fuel
                .is_some_and(|budget| self.fuel_since_snapshot >= budget);
        if due {
            // Snapshot points are a function of the inputs (count, append
            // stamps and fuel), never of failover or replay history (#62).
            // During replay, `Written` holds the exact output tail after this
            // step, so a snapshot taken here restores cleanly on any takeover.
            if offset >= *self.hold {
                let output_tail = self.snapshot_output_tail(offset);
                self.snapshot(offset, output_tail, true).await?;
            }
            self.since_snapshot = 0;
            self.fuel_since_snapshot = 0;
        }
        Ok(())
    }

    /// The output stream offset immediately after step `offset`'s outputs.
    fn snapshot_output_tail(&self, offset: u64) -> u64 {
        if self.resume.replaying(offset) {
            self.written.output_tail()
        } else {
            self.log.tail()
        }
    }

    /// Writes the snapshot of the state before the step `other` names,
    /// which runs under another ABI, so that a node of that ABI resumes
    /// from it and replays nothing under an ABI that did not first run it
    /// (#62), and returns `other` to end the run. Every step before has
    /// run, so the snapshot is of the input just before. It is not written
    /// again where the last snapshot is that one.
    async fn switch_abi(&mut self, other: OtherAbi) -> Result<OtherAbi> {
        let before = other.step.checked_sub(1);
        let written = self
            .previous
            .as_ref()
            .is_some_and(|m| Some(m.taken.header.input_offset) == before);
        if let Some(before) = before.filter(|_| !written) {
            let output_tail = self.snapshot_output_tail(before);
            match self.snapshot(before, output_tail, false).await {
                Ok(()) => {}
                Err(error) if error.is::<SnapshotSkipped>() => {}
                Err(error) => return Err(error),
            }
        }
        tracing::info!(
            workload = self.snap_stream,
            input = other.step,
            abi = other.abi,
            "the next input runs under another determinism ABI, leaving the workload to a node of it"
        );
        Ok(other)
    }

    /// Steps nothing at or past a provisional upgrade's input (#102): which
    /// module runs it is not decided yet. The spec that confirms or drops the
    /// upgrade restarts the holder; until then it keeps its lease and waits,
    /// and stops once the lease is lost.
    async fn wait_on_provisional(&self, offset: u64) -> Result<()> {
        let Some(upgrade) = self
            .upgrades
            .last()
            .filter(|u| u.provisional && u.at <= offset)
        else {
            return Ok(());
        };
        tracing::warn!(
            workload = self.snap_stream,
            input = upgrade.at,
            module = upgrade.module,
            "waiting on a provisional upgrade before stepping its input"
        );
        loop {
            if !self.fence.held().await {
                return Err(LostLease.into());
            }
            tokio::time::sleep(PROVISIONAL_POLL).await;
        }
    }

    /// Under a spec with a change, steps nothing past the inputs an earlier
    /// holder stepped ([`WorkloadSpec::change`]): it tries the change on the
    /// state before input `next`, says on `sys.facts` that it can start there or
    /// why it cannot, and waits for the spec that settles it, which restarts
    /// the holder. It keeps its lease, and stops once the lease is lost.
    async fn wait_on_change(&mut self, next: u64) -> Result<()> {
        let spec = self.spec;
        let Some(change) = &spec.change else {
            return Ok(());
        };
        if next < self.resume.stepped_to() {
            return Ok(());
        }
        let found = match self.try_change(change, next).await? {
            None => ChangeFound::Ready(next),
            Some(why) => ChangeFound::Refused(why),
        };
        tracing::info!(
            workload = self.id,
            input = next,
            module = change.module,
            ?found,
            "tried the change the spec asks for, waiting for a spec that settles it"
        );
        let fact = ChangeFact {
            workload: self.id.to_owned(),
            record: self.spec.record.context("the spec names no spec record")?,
            epoch: self.fence.epoch(),
            found,
        }
        .encode();
        for poll in 0_u32.. {
            if !self.fence.held().await {
                break;
            }
            if poll.is_multiple_of(CHANGE_SAID_EVERY) {
                self.felix.publish(names::FACTS, fact.clone()).await?;
            }
            tokio::time::sleep(PROVISIONAL_POLL).await;
        }
        Err(LostLease.into())
    }

    /// Why `change` cannot take over before input `next`, if it cannot: its
    /// module does not load, takes neither its settings nor its names, or
    /// cannot restore the state. The workload itself is not touched. An error
    /// is this node's trouble, not the change's.
    async fn try_change(&mut self, change: &NextChange, next: u64) -> Result<Option<String>> {
        if let Some(upgrade) = self.spec.upgrades.last()
            && upgrade.at > next
        {
            return Ok(Some(format!(
                "the upgrade at input {} is still to come",
                upgrade.at
            )));
        }
        // A fault of the change's module, wherever it shows. The worker is that
        // module's own.
        let fault = |error: anyhow::Error| {
            if error.is::<Poison>()
                || error.is::<NeedsOperator>()
                || error.is::<ModuleMissing>()
                || error.is::<CallLost>()
            {
                Ok(Some(format!("{error:#}")))
            } else {
                Err(error)
            }
        };
        let tried = async {
            let key = Key::of(self.id, self.spec, &change.module);
            let compiled = self
                .modules
                .compiled(self.felix, &change.module, &key)
                .await?;
            self.modules
                .engine
                .instantiate(
                    &compiled,
                    self.spec.runs_under(),
                    &self.spec.given_next(change),
                )
                .await?
                .map_err(poison)
        };
        let mut instance = match tried.await {
            Ok(instance) => instance,
            Err(error) => return fault(error),
        };
        // Nothing was stepped, so it begins from its own initial state, or a
        // copy from its seed (#480).
        if next == 0 {
            let module = (change.module.as_str(), None);
            return match crate::seeds::restore(self.felix, self.spec, module, &mut instance).await {
                Ok(Ok(())) => Ok(None),
                Ok(Err(error)) => fault(failed(error).context("restoring the seed")),
                Err(error) => fault(error),
            };
        }
        // One before `next` has not run a step yet where nothing came in since,
        // or only claims did on the merge log. The change takes over from it.
        self.reach_upgrades(next.saturating_sub(1)).await?;
        let chunks = match self.workload.snapshot().await? {
            Ok(chunks) => chunks.all().await?,
            Err(error) => return fault(failed(error).context("taking the state")),
        };
        let restored = async {
            instance
                .restore(chunks, self.workload.outstanding(), self.workload.alarm())
                .await?
                .map_err(failed)
        };
        match restored.await {
            Ok(()) => Ok(None),
            Err(error) => fault(error.context("restoring the state")),
        }
    }

    /// Hands the state to the module of the latest upgrade at or below
    /// `offset`, if one is due, through a snapshot and a restore. Every node
    /// does the same at the same input, so a failure is poison.
    /// Switches to the module, settings and names of each upgrade at or below
    /// `offset` not reached yet, in order: restoring the state of the module before it,
    /// or, for an upgrade from the start, building the state over every step
    /// before it (#380).
    async fn reach_upgrades(&mut self, offset: u64) -> Result<()> {
        while self.upgrades.last().is_some_and(|u| u.at <= offset) {
            let Some(upgrade) = self.upgrades.pop() else {
                break;
            };
            let key = Key::of(self.id, self.spec, &upgrade.module);
            let compiled = self
                .modules
                .compiled(self.felix, &upgrade.module, &key)
                .await?;
            let mut next = self
                .modules
                .engine
                .instantiate(
                    &compiled,
                    self.spec.runs_under(),
                    &self.spec.given_at(upgrade.at),
                )
                .await?
                .map_err(poison)?;
            if upgrade.from_start {
                self.rebuild(&mut next, upgrade.at).await?;
            } else {
                let chunks = self.workload.snapshot().await?.map_err(failed)?;
                next.restore(
                    chunks.all().await?,
                    self.workload.outstanding(),
                    self.workload.alarm(),
                )
                .await?
                .map_err(failed)?;
            }
            tracing::info!(
                workload = self.snap_stream,
                input = offset,
                module = upgrade.module,
                from_start = upgrade.from_start,
                settings = upgrade.settings.is_some(),
                names = upgrade.names.is_some(),
                "switched modules"
            );
            self.workload = next;
        }
        Ok(())
    }

    /// Runs `next`, a fresh instance, over every step before `at` from the
    /// first, a page at a time off the async threads, dropping its outputs.
    /// A step that fails is poison: the module cannot build the state its
    /// upgrade says it starts from, on any node.
    async fn rebuild(&self, next: &mut Instance, at: u64) -> Result<()> {
        let started = Instant::now();
        let mut feed = Feed::new(self.felix, self.id, self.spec);
        let mut position = 0;
        while position < at {
            if !self.fence.held().await {
                return Err(LostLease.into());
            }
            let (page, after) = feed.page(position, at).await?;
            let mut inputs = Vec::with_capacity(page.len());
            for step in page {
                if self.spec.skips(step.at) {
                    continue;
                }
                if let Some(input) = step.input? {
                    inputs.push((step.at, input));
                }
            }
            next.step_all(inputs).await?.map_err(|(step, e)| {
                poison(format!(
                    "an upgrade from the start at input {at}: step {step}: {e}"
                ))
            })?;
            position = after;
        }
        tracing::info!(
            workload = self.snap_stream,
            input = at,
            seconds = started.elapsed().as_secs_f64(),
            "built the new module's state from the start"
        );
        Ok(())
    }

    async fn snapshot(&mut self, input_offset: u64, output_tail: u64, refresh: bool) -> Result<()> {
        if self.held_for_upgrade || faults::skip_snapshot() {
            return Ok(());
        }
        faults::before_snapshot();
        if !self.fence.held().await {
            return Err(LostLease.into());
        }
        let started = Instant::now();
        let mut chunks = match self.workload.snapshot().await? {
            Ok(chunks) => chunks,
            Err(WorkloadError::SnapshotOutOfFuel) => {
                // Nothing has been written, so the previous snapshot is still
                // the latest. Fuel is metered deterministically, so every
                // replica skips the same snapshots.
                metrics::snapshot(None);
                let skipped = SNAPSHOTS_SKIPPED.fetch_add(1, Ordering::Relaxed) + 1;
                tracing::warn!(
                    workload = self.snap_stream,
                    input = input_offset,
                    skipped,
                    "a snapshot ran out of snapshot_fuel and was abandoned"
                );
                *self.hold = input_offset + self.spec.snapshot_every.max(1);
                return Err(SnapshotSkipped.into());
            }
            Err(error) => return Err(failed(error)),
        };
        let taken = Taken {
            header: SnapshotHeader {
                input_offset,
                output_tail,
                outstanding: self.workload.outstanding(),
                alarm: self.workload.alarm(),
            },
            epoch: self.fence.epoch(),
        };
        let archiving = self.archive_due(input_offset).await;
        // Rendering, archiving, and continuing from a fresh restored instance
        // (#62) all need the snapshot chunks whole in memory.
        let whole = if refresh || self.spec.render || archiving {
            let all = chunks.all().await?;
            chunks = Chunks::from(all.clone());
            Some(all)
        } else {
            None
        };
        let rendering = match &whole {
            Some(all) if self.spec.render => self.render(input_offset, all).await?,
            _ => None,
        };
        faults::before_snapshot_write();
        let (manifest, bytes) = match self
            .write_snapshot(taken, &mut chunks, rendering.as_deref())
            .await
        {
            Ok(written) => written,
            Err(error) if error.is::<HeldForUpgrade>() => {
                tracing::info!(
                    workload = self.snap_stream,
                    input = input_offset,
                    "an upgrade is being recorded; no more snapshots under this spec"
                );
                self.held_for_upgrade = true;
                return Ok(());
            }
            Err(error) => return Err(error),
        };
        metrics::snapshot(Some(started.elapsed()));
        if let Some(m) = &self.metrics {
            m.snapshot_size(bytes);
        }
        self.previous = Some(manifest);
        if let Some(all) = whole.as_deref().filter(|_| archiving) {
            self.archive(taken, all, rendering.as_deref()).await?;
        }
        faults::after_snapshot();
        if refresh && let Some(all) = whole {
            self.refresh_from_snapshot(
                input_offset,
                all,
                taken.header.outstanding,
                taken.header.alarm,
            )
            .await?;
        }
        if !self.resume.replaying(input_offset) {
            self.trim().await?;
            self.delete_trimmed().await;
        }
        Ok(())
    }

    /// Replaces the running instance with a fresh one restored from the
    /// snapshot just taken, so instance age (allocator fragmentation or
    /// un-snapshotted heap growth) never shifts where limits trip (#62).
    async fn refresh_from_snapshot(
        &mut self,
        input_offset: u64,
        chunks: Vec<Bytes>,
        outstanding: u64,
        alarm: Option<felixd_core::alarm::Alarm>,
    ) -> Result<()> {
        let module = self.spec.module_at(input_offset);
        let key = Key::of(self.id, self.spec, module);
        let compiled = self.modules.compiled(self.felix, module, &key).await?;
        let mut next = self
            .modules
            .engine
            .instantiate(
                &compiled,
                self.spec.runs_under(),
                &self.spec.given_at(input_offset),
            )
            .await?
            .map_err(poison)?;
        next.set_alone(self.progress.alone_through().is_some());
        next.restore(chunks, outstanding, alarm)
            .await?
            .map_err(|error| match error {
                WorkloadError::Failed(Failure {
                    kind: FailureKind::OutOfFuel,
                    ..
                }) => NeedsOperator::new(
                    OperatorReason::RestoreFuel,
                    format!(
                        "restoring the snapshot ran out of snapshot_fuel ({}), raise limits.snapshot_fuel",
                        self.spec.limits.snapshot_fuel
                    ),
                )
                .into(),
                error => failed(error),
            })?;
        self.workload = next;
        Ok(())
    }

    /// Whether the snapshot of `input_offset` goes to the archive too. A
    /// failure to read the archive archives nothing this time.
    async fn archive_due(&mut self, input_offset: u64) -> bool {
        let Some(every) = self.spec.archive_every else {
            return false;
        };
        match self
            .archive
            .due(
                self.felix,
                every,
                Interval {
                    inputs: self.spec.snapshot_every,
                    ms: self.spec.snapshot_every_ms,
                },
                input_offset,
                self.previous_stamp,
            )
            .await
        {
            Ok(due) => due,
            Err(error) => {
                tracing::warn!(
                    workload = self.snap_stream,
                    input = input_offset,
                    error = %format!("{error:#}"),
                    "could not read the archive, so this snapshot is not archived"
                );
                false
            }
        }
    }

    /// Copies the snapshot just written to the archive whole, then trims the
    /// archive to `keep_archive`. Resume never reads the archive, so a
    /// failure is a warning, unless the lease is lost.
    async fn archive(
        &mut self,
        taken: Taken,
        all: &[Bytes],
        rendering: Option<&str>,
    ) -> Result<()> {
        let input = taken.header.input_offset;
        let abi = self.spec.abi_at(input);
        let copied = self
            .archive
            .copy(
                self.felix,
                self.fence,
                taken,
                abi,
                all,
                rendering,
                self.previous_stamp,
            )
            .await;
        if let Err(error) = copied {
            if error.is::<LostLease>() {
                return Err(error);
            }
            tracing::warn!(
                workload = self.archive.stream(),
                input,
                error = %format!("{error:#}"),
                "a snapshot was not archived"
            );
            return Ok(());
        }
        if let Some(keep) = self.spec.keep_archive
            && let Err(error) = self.archive.trim(self.felix, keep).await
        {
            tracing::warn!(
                workload = self.archive.stream(),
                error = %format!("{error:#}"),
                "the archive was not trimmed"
            );
        }
        Ok(())
    }

    /// With `keep_snapshots` set, records on `.out` the floors below the
    /// oldest kept snapshot that this workload's resume no longer reads. It goes
    /// on `.out` with `publish_if` at the tail, so a stale holder's is
    /// refused like its outputs. [`Self::delete_trimmed`] acts on it.
    async fn trim(&mut self) -> Result<()> {
        let Some(keep) = self.spec.keep_snapshots else {
            return Ok(());
        };
        let keep = keep as usize;
        let newest = snapshots::newest(self.felix, self.snap_stream, self.snap_tail, keep)
            .await
            .map_err(read_error)?;
        // Plan refuses these too; checking first spares the merge log read.
        if newest.len() < keep.max(1) || newest[0].epoch != self.fence.epoch() {
            return Ok(());
        }
        let merge_next = match self.spec.merged() {
            true => {
                let oldest = newest.iter().take(keep).map(|k| k.step).min();
                match oldest {
                    Some(step) => {
                        let found = merge_next_at(self.felix, self.spec, step).await;
                        match below_the_trim(found, self.last_trim.as_ref())? {
                            Some(next) => Some(next),
                            None => {
                                // After `keep_snapshots` is raised, a kept
                                // snapshot can sit below the last trim, and
                                // Felix no longer holds its entry. As for a
                                // floor that would go back.
                                tracing::info!(
                                    workload = self.snap_stream,
                                    "a kept snapshot is below the last trim; keeping it"
                                );
                                return Ok(());
                            }
                        }
                    }
                    None => None,
                }
            }
            false => None,
        };
        let planned = trim::plan(
            self.fence.epoch(),
            keep,
            &newest,
            |_| merge_next,
            self.last_trim.as_ref(),
        );
        let mut planned = match planned {
            Ok(planned) => planned,
            Err(trim::Skip::Regressed) => {
                // As after `keep_snapshots` is raised: the earlier trim
                // stands until the kept snapshots pass it.
                tracing::info!(
                    workload = self.snap_stream,
                    "a trim floor would go back; keeping the last trim"
                );
                return Ok(());
            }
            Err(_) => return Ok(()),
        };
        // What a head cut off `.out` would take with it. The first spec is
        // read once and copied from trim to trim after that.
        if planned.first_spec.is_none() {
            planned.first_spec =
                specs::written_record_below(self.felix, &self.spec.output, self.log.tail()).await?;
        }
        // Read from the stream, not carried from this owner's claim: a
        // needs-operator record from a node without the lease can land after
        // the claim and raise the floor. The walk ends at the last trim or
        // claim, so it covers one snapshot interval.
        planned.claimed =
            specs::claim_floor(self.felix, &self.spec.output, self.log.tail()).await?;
        if self.last_trim.as_ref() == Some(&planned) {
            return Ok(());
        }
        let record = output::encode_trim(self.fence.epoch(), &planned);
        self.log.append_trim(record).await?;
        enforce_floors(self.felix, self.spec, &planned).await?;
        self.last_trim = Some(planned);
        Ok(())
    }

    /// Deletes below the last trim record's floors, as far as this owner has
    /// not already: `.snap` and the merge log, for the scheduler `sys.facts`,
    /// then `.out` and the inputs shared with other workloads, which also
    /// wait for every other reader ([`felixd_core::readers`]). Only a record
    /// that has landed on `.out` is acted on, so a crash leaves less deleted
    /// than recorded and the next holder finishes. Never fails the workload:
    /// whatever Felix refuses is asked again at the next snapshot.
    ///
    /// A trim is a record of its own at the stream's tail. For `.snap` and
    /// `.out` that moves the tail on, so the next write is not refused for it.
    /// The merge log's own append finds its tail moved and carries on from
    /// where Felix says, since a trim record holds no entry. Streams that
    /// others append to, `sys.facts` and the inputs, are asked again at the
    /// tail Felix names.
    async fn delete_trimmed(&mut self) {
        let Some(trim) = self.last_trim.clone() else {
            return;
        };
        let todo = trim.deletions(self.spec.merged(), self.deleted);
        let Some(id) = names::output_of(&self.spec.output) else {
            return;
        };
        let facts = trim.facts_floor(id, &self.spec.inputs, self.deleted);
        let keep_shared = faults::skip_shared_deletion();
        let output = !keep_shared && self.deletes_output(&trim);
        let shared = match keep_shared || self.spec.keep_snapshots.is_none() {
            true => Vec::new(),
            false => trim.shared_inputs(&self.spec.inputs, &self.deleted_inputs),
        };
        if (todo.is_empty() && facts.is_none() && !output && shared.is_empty())
            || faults::skip_deletion()
            || !retention::may_delete()
            || !self.fence.holds()
        {
            return;
        }
        for (owned, before) in todo {
            let deletion = match owned {
                Owned::Snapshots => {
                    let deletion = retention::trim_stream(
                        self.felix,
                        self.snap_stream,
                        before,
                        self.snap_tail,
                        Kind::Owned,
                    )
                    .await;
                    // On Felix 0.8 a trim past the shard's offset-rule
                    // marker takes no offset, so the next snapshot lands at
                    // `at`. One before the marker takes `at`; the next write
                    // is then refused past it, finds no record and moves on.
                    if let Deletion::Done { landed: Some(at) } = deletion {
                        self.snap_tail = self.snap_tail.max(at);
                    }
                    deletion
                }
                Owned::MergeLog => {
                    let stream = names::merge_stream(id);
                    self.trim_at_tail(&stream, before, Kind::Owned).await
                }
            };
            match (deletion, owned) {
                (Deletion::Done { .. }, Owned::Snapshots) => self.deleted.snap_floor = before,
                (Deletion::Done { .. }, Owned::MergeLog) => self.deleted.merge_floor = before,
                (Deletion::Unavailable, _) => return,
                (Deletion::Later, _) => {}
            }
        }
        if let Some(before) = facts.filter(|_| retention::may_delete_facts()) {
            let deletion = self.trim_at_tail(names::FACTS, before, Kind::Facts).await;
            if let Deletion::Done { .. } = deletion {
                self.deleted.facts_floor = before;
            }
        }
        if output || !shared.is_empty() {
            self.delete_shared(&trim, id, output, &shared).await;
        }
    }

    /// Trims `stream` below `before` at the tail Felix reports now.
    async fn trim_at_tail(&self, stream: &str, before: u64, kind: Kind) -> Deletion {
        match self.felix.read_tail(stream).await {
            Ok(tail) => retention::trim_stream(self.felix, stream, before, tail, kind).await,
            Err(error) => {
                tracing::warn!(stream, %error, "reading the tail to trim at failed");
                Deletion::Later
            }
        }
    }

    /// What the workload's `inspect` returns for the state `chunks` hold,
    /// for a spec that renders its snapshots (#76). It
    /// runs in a fresh instance restored from them, so the instance that
    /// steps never calls `inspect` and every node steps the same however it
    /// renders. A rendering that cannot be had, or is longer than
    /// [`snapshot::MAX_RENDERING_BYTES`], is left out with a warning: it is
    /// for reading the state, and the snapshot is whole without it.
    async fn render(&self, input_offset: u64, chunks: &[Bytes]) -> Result<Option<String>> {
        let compiled = self
            .modules
            .compiled(
                self.felix,
                self.spec.module_at(input_offset),
                &Key::of(self.id, self.spec, self.spec.module_at(input_offset)),
            )
            .await?;
        let mut fresh = match self
            .modules
            .engine
            .instantiate(
                &compiled,
                self.spec.runs_under(),
                &self.spec.given_at(input_offset),
            )
            .await?
        {
            Ok(fresh) => fresh,
            Err(error) => {
                tracing::warn!(workload = self.snap_stream, input = input_offset, %error, "could not render a snapshot");
                return Ok(None);
            }
        };
        let rendered = fresh.restore_and_inspect(chunks.to_vec()).await?;
        let rendering = match rendered {
            Ok(text) if text.len() <= snapshot::MAX_RENDERING_BYTES => Some(text),
            Ok(text) => {
                tracing::warn!(
                    workload = self.snap_stream,
                    input = input_offset,
                    bytes = text.len(),
                    "a snapshot's rendering is longer than {} bytes and was left out",
                    snapshot::MAX_RENDERING_BYTES
                );
                None
            }
            Err(error) => {
                tracing::warn!(workload = self.snap_stream, input = input_offset, %error, "could not render a snapshot");
                None
            }
        };
        Ok(rendering)
    }

    /// Writes the chunks the previous manifest does not hold, then the
    /// manifest, which is what makes them a snapshot, with `rendering` right
    /// after it in the same write when it fits there. Chunks are taken from
    /// `chunks` one at a time and written in batches as they fill, so this
    /// holds about two writes' worth of the snapshot and a chunk at most,
    /// however many chunks it has: each attempt at a write takes a copy of
    /// its batch. Returns the manifest and the bytes the chunks held.
    ///
    /// Each write is a `publish_if` at the snapshot stream's tail, so a
    /// stale owner cannot write after a later owner's records. Records found
    /// at the tail from epochs up to this owner's are a stale owner's that
    /// landed first, which determinism makes correct, so it writes after
    /// them. One from a later epoch means this owner is superseded. Chunks
    /// that land without their manifest are inert.
    async fn write_snapshot(
        &mut self,
        taken: Taken,
        chunks: &mut Chunks,
        rendering: Option<&str>,
    ) -> Result<(Manifest, u64)> {
        let mut planner = snapshot::Planner::new(self.previous.as_ref());
        let mut written_at = Vec::new();
        let mut batch: Vec<Vec<u8>> = Vec::new();
        let mut bytes = 0;
        let mut total = 0;
        while let Some(chunk) = chunks.next().await? {
            total += chunk.len() as u64;
            let Some(hash) = planner.add(&chunk) else {
                continue;
            };
            let record = snapshot::encode_chunk(taken.epoch, &hash, &chunk);
            drop(chunk);
            if !batch.is_empty() && bytes + record.len() > MAX_WRITE_BYTES {
                let at = self.write_chunks(&batch).await?;
                written_at.extend(at..at + batch.len() as u64);
                batch.clear();
                bytes = 0;
                faults::after_snapshot_batch();
            }
            bytes += record.len();
            batch.push(record);
        }
        let abi = self.spec.abi_at(taken.header.input_offset);
        loop {
            // The manifest goes in the same write as the last chunks when it
            // fits, at the offsets they land at if the write succeeds.
            let at: Vec<u64> = written_at
                .iter()
                .copied()
                .chain((0..batch.len() as u64).map(|i| self.snap_tail + i))
                .collect();
            let manifest = planner
                .manifest(taken, abi, &at)
                .expect("one offset per chunk written");
            let record = snapshot::encode_manifest(&manifest);
            if !batch.is_empty() && bytes + record.len() > MAX_WRITE_BYTES {
                let at = self.write_chunks(&batch).await?;
                written_at.extend(at..at + batch.len() as u64);
                batch.clear();
                bytes = 0;
                faults::after_snapshot_batch();
                continue;
            }
            let chunks_written = batch.len() as u64;
            let mut last = batch.clone();
            let with_manifest = bytes + record.len();
            last.push(record);
            if let Some(text) = rendering {
                let record =
                    snapshot::encode_rendering(taken.epoch, taken.header.input_offset, text);
                if with_manifest + record.len() <= MAX_WRITE_BYTES {
                    last.push(record);
                } else {
                    tracing::warn!(
                        workload = self.snap_stream,
                        input = taken.header.input_offset,
                        "a snapshot's rendering did not fit in its manifest's write and was left out"
                    );
                }
            }
            // A write refused at a moved tail is made again with the manifest
            // built for the new offsets.
            if let Some(offset) = self.try_write(last).await? {
                written_at.extend(offset..offset + chunks_written);
                return Ok((manifest, total));
            }
        }
    }

    /// Writes chunk records at the tail, again after each refusal that
    /// leaves this owner free to write, and returns where they landed.
    async fn write_chunks(&mut self, batch: &[Vec<u8>]) -> Result<u64> {
        loop {
            if let Some(offset) = self.try_write(batch.to_vec()).await? {
                return Ok(offset);
            }
        }
    }

    /// One `publish_if` of `batch` at the snapshot stream's tail: where it
    /// landed, or `None` when a record of an earlier or the same epoch moved
    /// the tail first, after which the caller writes again.
    async fn try_write(&mut self, batch: Vec<Vec<u8>>) -> Result<Option<u64>> {
        if !self.fence.held().await {
            return Err(LostLease.into());
        }
        let count = batch.len() as u64;
        match self
            .felix
            .publish_if(self.snap_stream, batch, self.snap_tail)
            .await?
        {
            ConditionalWrite::Written { offset } => {
                if offset != self.snap_tail {
                    return Err(poison(format!(
                        "{} wrote at {offset}, expected {}",
                        self.snap_stream, self.snap_tail
                    )));
                }
                self.snap_tail = offset + count;
                Ok(Some(offset))
            }
            ConditionalWrite::Refused { tail } => {
                let found = self
                    .felix
                    .read_range(self.snap_stream, self.snap_tail, tail)
                    .await?;
                for found in &found {
                    let decoded = snapshot::decode(&found.payload);
                    if let Ok(snapshot::Record::Upgrade(pending)) = decoded
                        && pending.binds(self.spec.record)
                    {
                        return Err(HeldForUpgrade.into());
                    }
                    let epoch = decoded.map_or(0, |r| r.epoch());
                    if epoch > self.fence.epoch() {
                        return Err(Superseded(epoch).into());
                    }
                }
                self.snap_tail = tail.max(self.snap_tail);
                Ok(None)
            }
        }
    }
}

/// The cache version of `spec`, which a failure record names. A different
/// spec in the cache means this task is about to be restarted under it.
async fn spec_version(felix: &Felix, id: &str, spec: &WorkloadSpec) -> Result<u64> {
    let found = felix
        .cache_get_versioned(names::WORKLOADS, id)
        .await?
        .context("the spec is gone")?;
    let current = WorkloadSpec::decode(&found.value).map_err(|e| anyhow::anyhow!("{e}"))?;
    anyhow::ensure!(current == *spec, "the spec has changed");
    Ok(found.version)
}

/// The append time of the last input below `next`, passing over claims and
/// outputs of other names when the input is another workload's output, so a resumed owner decides time
/// snapshot points from the same previous input as an uninterrupted one.
async fn last_input_stamp(
    felix: &Felix,
    spec: &WorkloadSpec,
    stream: &str,
    next: u64,
) -> Result<Option<u64>> {
    let mut end = next;
    let mut window = 16;
    while end > 0 {
        let from = end.saturating_sub(window);
        let (records, ended) = felix.read_back(stream, from, end).await?;
        for record in records.iter().rev() {
            if !passed_over(spec, stream, &record.payload) {
                return Ok(Some(record.timestamp_micros));
            }
        }
        if ended {
            break;
        }
        end = from;
        window = window.saturating_mul(8);
    }
    Ok(None)
}

/// Whether a workload of `spec` steps nothing for `record` on its input
/// `stream`: another workload's marker, or an output of a name it doesn't read.
fn passed_over(spec: &WorkloadSpec, stream: &str, record: &[u8]) -> bool {
    names::is_output_stream(stream) && output::passed_over(record, spec.output_read(stream))
}

/// As [`last_input_stamp`], for a workload with several inputs: the append
/// time the last merge entry below step `next` that is stepped records.
async fn last_merged_stamp(
    felix: &Felix,
    spec: &WorkloadSpec,
    stream: &str,
    next: u64,
) -> Result<Option<u64>> {
    let inputs = spec.sources();
    let mut end = next;
    let mut window = 16;
    while end > 0 {
        let from = end.saturating_sub(window);
        let (records, ended) = felix.read_back(stream, from, end).await?;
        for record in records.iter().rev() {
            let decoded = merge::decode(&record.payload)
                .map_err(|e| merge_unreadable(stream, record.offset, e))?;
            let Some(entry) = decoded.entry() else {
                continue;
            };
            let input = inputs
                .get(usize::from(entry.input))
                .ok_or_else(|| poison(format!("{stream}:{} names {entry}", record.offset)))?;
            if names::is_output_stream(input) {
                let found = felix
                    .read_range(input, entry.offset, entry.offset + 1)
                    .await?;
                if found
                    .first()
                    .is_none_or(|r| passed_over(spec, input, &r.payload))
                {
                    continue;
                }
            }
            return Ok(Some(entry.timestamp_micros));
        }
        if ended {
            break;
        }
        end = from;
        window = window.saturating_mul(8);
    }
    Ok(None)
}

/// The last output or rejection below `tail` and where it is, passing over
/// claims and failures.
pub(crate) async fn last_output(
    felix: &Felix,
    stream: &str,
    tail: u64,
) -> Result<Option<(u64, output::Written)>> {
    let mut end = tail;
    let mut window = 16;
    while end > 0 {
        let from = end.saturating_sub(window);
        let (records, ended) = felix.read_back(stream, from, end).await?;
        for record in records.iter().rev() {
            let found = output::decode(&record.payload)
                .map_err(|e| poison(format!("output at {stream}:{}: {e}", record.offset)))?;
            if let Some(written) = found.written() {
                return Ok(Some((record.offset, written)));
            }
        }
        if ended {
            break;
        }
        end = from;
        window = window.saturating_mul(8);
    }
    Ok(None)
}

/// The output records a resuming owner skips, read a page at a time so each
/// can be checked against what the owner produced in its place. Claims are
/// passed over.
struct Written<'a> {
    felix: &'a Felix,
    stream: &'a str,
    next: u64,
    end: u64,
    /// The output stream offset immediately after the last checked output
    /// record (or `resume.output_from` before any record is checked), used as
    /// `SnapshotHeader::output_tail` for snapshots taken while replaying (#62).
    cursor: u64,
    page: VecDeque<StreamRecord>,
    /// The input offset of the snapshot the run restored, for a divergence.
    snapshot: Option<u64>,
}

impl Written<'_> {
    /// The output stream offset immediately after the last checked output.
    fn output_tail(&self) -> u64 {
        self.cursor
    }

    /// Checks `replayed`, the record for `header` this run produced, against
    /// the next record the stream holds.
    async fn check(&mut self, header: OutputHeader, replayed: &[u8]) -> Result<()> {
        while self.page.is_empty() && self.next < self.end {
            let (records, after) = self
                .felix
                .read_page(self.stream, self.next, self.end)
                .await?;
            self.page.extend(
                records
                    .into_iter()
                    .filter(|r| !output::is_marker(&r.payload)),
            );
            self.next = after;
        }
        let found = self.page.pop_front();
        let offset = found.as_ref().map_or(self.end, |r| r.offset);
        let held = found.as_ref().map(|r| r.payload.as_ref());
        resume::check_skipped(offset, replayed, held).map_err(|error| {
            let divergence = Divergence::of(header, self.snapshot, (held, Some(replayed)));
            diverged(error, divergence)
        })?;
        if found.is_some() {
            self.cursor = offset + 1;
        }
        Ok(())
    }
}

mod deletion;

#[cfg(test)]
mod tests;
