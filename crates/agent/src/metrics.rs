//! Prometheus metrics for one node, off unless `felixd agent --metrics-bind`
//! is given.
//!
//! Counters and gauges are atomics read when `/metrics` is scraped, and
//! nothing here is read back by the node, so it cannot change what a node
//! does. With metrics off, every call below is one failed `OnceLock` read.
//!
//! The series are per node: each node reports what it holds and does, and
//! Prometheus adds the instance. Series labelled by workload are bounded by
//! `--metrics-max-workloads` (default [`DEFAULT_MAX_WORKLOADS`]). A node that
//! meets more workloads than that reports the rest together as
//! `workload="_other"`, without input lag or snapshot size. A workload that
//! is no longer held is dropped to make room for a new one. Everything else has a fixed label
//! set. See docs/metrics.md.

mod render;
mod serve;

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;

use felixd_core::class::{ErrorClass, OperatorReason};
use felixd_core::response::Outcome;

use crate::executor;

pub use serve::start;

/// The most workloads that get series of their own unless told otherwise.
pub const DEFAULT_MAX_WORKLOADS: usize = 100;

/// The workload label of everything past the limit.
pub(crate) const OTHER: &str = "_other";

/// Unknown tail of an input, before the first sample.
const UNKNOWN: u64 = u64::MAX;

/// How long a workload's input tails go between reads, so lag is at most
/// this stale when an input is quiet.
pub(crate) const SAMPLE_TAILS_EVERY: Duration = Duration::from_secs(5);

/// Failed tail reads in a row after which an input's lag is dropped.
pub(crate) const FORGET_TAIL_AFTER: u32 = 3;

/// `SAMPLE_TAILS_EVERY` plus up to a second, so the workloads of a node do
/// not all read at once.
pub(crate) fn sample_wait() -> Duration {
    let jitter = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.subsec_millis());
    SAMPLE_TAILS_EVERY + Duration::from_millis(u64::from(jitter))
}

/// Step latencies, in seconds.
const STEP_BUCKETS: &[f64] = &[0.0001, 0.0005, 0.001, 0.005, 0.01, 0.05, 0.1, 0.5, 1.0, 5.0];

/// Snapshot times, in seconds.
const SNAPSHOT_BUCKETS: &[f64] = &[0.005, 0.025, 0.1, 0.5, 1.0, 5.0, 30.0, 120.0];

/// Resume times, from a holder's claim landing to the end of its replay, in
/// seconds.
const RESUME_BUCKETS: &[f64] = &[0.01, 0.05, 0.25, 1.0, 5.0, 30.0, 120.0, 600.0];

/// Effect times, from its start on the response stream to its response, in
/// seconds.
const EFFECT_BUCKETS: &[f64] = &[0.001, 0.005, 0.025, 0.1, 0.5, 1.0, 5.0, 30.0, 120.0];

/// The `kind` label of an effect kind no executor on the node performs. A
/// request's kind is bound by its spec, so it is not used as a label
/// itself: that would let workloads add series.
pub(crate) const OTHER_KIND: &str = "other";

/// One slot per kind this build serves, and one for every other kind.
const EFFECT_KINDS: usize = executor::SERVED.len() + 1;

/// Every outcome label, in the order its series are written.
const OUTCOMES: [&str; 7] = [
    "ok",
    "error",
    "timeout",
    "unknown",
    "backpressure",
    "held",
    "fired",
];

fn outcome_index(outcome: &Outcome) -> usize {
    match outcome {
        Outcome::Ok(_) => 0,
        Outcome::Error { .. } => 1,
        Outcome::Timeout => 2,
        Outcome::Unknown => 3,
        Outcome::Backpressure => 4,
        Outcome::Held => 5,
        Outcome::Fired { .. } => 6,
    }
}

/// The slot of effect kind `kind`: its place among the kinds served, or
/// the last for any other.
fn kind_index(kind: &str) -> usize {
    executor::SERVED
        .iter()
        .position(|&served| served == kind)
        .unwrap_or(executor::SERVED.len())
}

/// The `kind` label of each slot.
fn kind_label(at: usize) -> &'static str {
    executor::SERVED.get(at).copied().unwrap_or(OTHER_KIND)
}

static METRICS: OnceLock<Metrics> = OnceLock::new();

/// Every operator reason, in the order its series are written.
const REASONS: [OperatorReason; 13] = [
    OperatorReason::ModuleRefused,
    OperatorReason::ModuleMissing,
    OperatorReason::SpecUnrecorded,
    OperatorReason::SpecConflict,
    OperatorReason::SpecStale,
    OperatorReason::RestoreFuel,
    OperatorReason::InputUnreadable,
    OperatorReason::InputBehind,
    OperatorReason::HistoryTrimmed,
    OperatorReason::SpecUnadmitted,
    OperatorReason::RestartIntensity,
    OperatorReason::SnapshotAbi,
    OperatorReason::WorkerProtocol,
];

fn reason_label(reason: OperatorReason) -> &'static str {
    match reason {
        OperatorReason::ModuleRefused => "module_refused",
        OperatorReason::ModuleMissing => "module_missing",
        OperatorReason::SpecUnrecorded => "spec_unrecorded",
        OperatorReason::SpecConflict => "spec_conflict",
        OperatorReason::SpecStale => "spec_stale",
        OperatorReason::RestoreFuel => "restore_fuel",
        OperatorReason::InputUnreadable => "input_unreadable",
        OperatorReason::InputBehind => "input_behind",
        OperatorReason::HistoryTrimmed => "history_trimmed",
        OperatorReason::SpecUnadmitted => "spec_unadmitted",
        OperatorReason::RestartIntensity => "restart_intensity",
        OperatorReason::SnapshotAbi => "snapshot_abi",
        OperatorReason::WorkerProtocol => "worker_protocol",
    }
}

/// Every error class, in the order its series are written.
const CLASSES: [ErrorClass; 3] = [
    ErrorClass::Transient,
    ErrorClass::NeedsOperator,
    ErrorClass::Poison,
];

fn class_label(class: ErrorClass) -> &'static str {
    match class {
        ErrorClass::Transient => "transient",
        ErrorClass::NeedsOperator => "needs_operator",
        ErrorClass::Poison => "poison",
    }
}

/// How a lease claim ended.
#[derive(Clone, Copy)]
pub(crate) enum Claim {
    Won,
    /// Another node's lease was there.
    Contended,
    Error,
}

/// Why a node let go of a lease it held, with another node expected to take
/// the workload over.
#[derive(Clone, Copy)]
pub(crate) enum Handoff {
    /// The node was drained.
    Drained,
    /// The lease was lost: not renewed in time, or taken.
    Lost,
    /// The workload stayed stuck on an error, so the node let it go.
    Degraded,
    /// The scheduler sent the workload back to a node that drained meaning
    /// to come back (#82).
    Returned,
    /// A record on one of its streams is of a version or kind this build
    /// does not know, so the node left it to a node whose build reads more
    /// (#65).
    Newer,
    /// The workload's next input runs under another determinism ABI than
    /// this build's, after or before a switch its spec records (#62).
    Abi,
}

/// The token a holder wrote its workload's streams with (#74).
#[derive(Clone, Copy)]
pub(crate) enum HolderToken {
    /// The lease token minted for the claim.
    Lease,
    /// The node's own: no lease token was minted, or it could not be used.
    Node,
}

/// A histogram with fixed buckets.
pub(crate) struct Histogram {
    bounds: &'static [f64],
    /// Observations in each bucket, the last for those above every bound.
    buckets: Vec<AtomicU64>,
    sum_nanos: AtomicU64,
}

impl Histogram {
    fn new(bounds: &'static [f64]) -> Histogram {
        Histogram {
            bounds,
            buckets: (0..=bounds.len()).map(|_| AtomicU64::new(0)).collect(),
            sum_nanos: AtomicU64::new(0),
        }
    }

    pub(crate) fn observe(&self, took: Duration) {
        let seconds = took.as_secs_f64();
        let at = self.bounds.partition_point(|&b| b < seconds);
        self.buckets[at].fetch_add(1, Ordering::Relaxed);
        let nanos = u64::try_from(took.as_nanos()).unwrap_or(u64::MAX);
        self.sum_nanos.fetch_add(nanos, Ordering::Relaxed);
    }
}

/// One input of a workload this node has run.
pub(crate) struct InputMetrics {
    pub(crate) stream: String,
    /// The next offset the workload steps on this input.
    next: AtomicU64,
    /// The input's tail as last read.
    tail: AtomicU64,
}

impl InputMetrics {
    fn lag(&self) -> Option<u64> {
        match self.tail.load(Ordering::Relaxed) {
            UNKNOWN => None,
            tail => Some(tail.saturating_sub(self.next.load(Ordering::Relaxed))),
        }
    }
}

/// What this node counts for one workload.
pub(crate) struct WorkloadMetrics {
    held: AtomicI64,
    steps: AtomicU64,
    step_seconds: Histogram,
    output_records: AtomicU64,
    /// Refused appends: reconciled, then fenced.
    output_refused: [AtomicU64; 2],
    merge_entries: AtomicU64,
    restarts: AtomicU64,
    snapshot_bytes: AtomicU64,
    /// How long its last resume here took, in microseconds, or [`UNKNOWN`]
    /// before the first.
    resume_micros: AtomicU64,
    inputs: Mutex<Vec<Arc<InputMetrics>>>,
    /// Responses this node's executor appended for the workload.
    effect_responses: AtomicU64,
    /// The next output stream offset the workload's executor here reads,
    /// and the stream's tail as last read, for its queue.
    effect_next: AtomicU64,
    effect_tail: AtomicU64,
}

impl WorkloadMetrics {
    fn new() -> WorkloadMetrics {
        WorkloadMetrics {
            held: AtomicI64::new(0),
            steps: AtomicU64::new(0),
            step_seconds: Histogram::new(STEP_BUCKETS),
            output_records: AtomicU64::new(0),
            output_refused: Default::default(),
            merge_entries: AtomicU64::new(0),
            restarts: AtomicU64::new(0),
            snapshot_bytes: AtomicU64::new(0),
            resume_micros: AtomicU64::new(UNKNOWN),
            inputs: Mutex::new(Vec::new()),
            effect_responses: AtomicU64::new(0),
            effect_next: AtomicU64::new(0),
            effect_tail: AtomicU64::new(UNKNOWN),
        }
    }

    /// Names the inputs a run reads, in the spec's order. The workload past
    /// the label limit has none.
    pub(crate) fn set_inputs(&self, streams: &[String], shared: bool) {
        let inputs: Vec<Arc<InputMetrics>> = if shared {
            Vec::new()
        } else {
            streams
                .iter()
                .map(|stream| {
                    Arc::new(InputMetrics {
                        stream: stream.clone(),
                        next: AtomicU64::new(0),
                        tail: AtomicU64::new(UNKNOWN),
                    })
                })
                .collect()
        };
        *self.inputs.lock().unwrap_or_else(|e| e.into_inner()) = inputs;
    }

    pub(crate) fn inputs(&self) -> Vec<Arc<InputMetrics>> {
        self.inputs
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
    }

    pub(crate) fn step(&self, took: Duration) {
        self.steps.fetch_add(1, Ordering::Relaxed);
        self.step_seconds.observe(took);
    }

    pub(crate) fn output_written(&self, records: usize) {
        self.output_records
            .fetch_add(records as u64, Ordering::Relaxed);
    }

    /// An append the output stream refused because its tail had moved,
    /// and whether what was found there fenced this holder.
    pub(crate) fn output_refused(&self, fenced: bool) {
        self.output_refused[usize::from(fenced)].fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn merged(&self, entries: usize) {
        self.merge_entries
            .fetch_add(entries as u64, Ordering::Relaxed);
    }

    pub(crate) fn restarted(&self) {
        self.restarts.fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn snapshot_size(&self, bytes: u64) {
        self.snapshot_bytes.store(bytes, Ordering::Relaxed);
    }

    /// The last resume here took `took`.
    pub(crate) fn resumed(&self, took: Duration) {
        let micros = u64::try_from(took.as_micros()).map_or(UNKNOWN - 1, |m| m.min(UNKNOWN - 1));
        self.resume_micros.store(micros, Ordering::Relaxed);
    }

    /// Where `input` is, as the offset it steps next.
    pub(crate) fn position(inputs: &[Arc<InputMetrics>], input: usize, next: u64) {
        if let Some(input) = inputs.get(input) {
            input.next.store(next, Ordering::Relaxed);
            // A tail below what was stepped is stale. An unknown one stays
            // unknown, as it is the largest value.
            input.tail.fetch_max(next, Ordering::Relaxed);
        }
    }

    /// Records the tail read for `input`. Tails do not shrink, so a lower
    /// one is a stale read.
    pub(crate) fn tail(inputs: &[Arc<InputMetrics>], input: usize, tail: u64) {
        if let Some(input) = inputs.get(input) {
            let _ = input
                .tail
                .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |now| {
                    Some(if now == UNKNOWN { tail } else { now.max(tail) })
                });
        }
    }

    /// A response the workload's executor appended.
    pub(crate) fn effect_answered(&self) {
        self.effect_responses.fetch_add(1, Ordering::Relaxed);
    }

    /// Where the workload's executor is, as the output stream offset it
    /// reads next.
    pub(crate) fn effect_read(&self, next: u64) {
        self.effect_next.store(next, Ordering::Relaxed);
        self.effect_tail.fetch_max(next, Ordering::Relaxed);
    }

    /// Records the output stream's tail, read for the executor's queue.
    /// Like an input's, it does not shrink.
    pub(crate) fn effect_tail(&self, tail: u64) {
        let _ = self
            .effect_tail
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |now| {
                Some(if now == UNKNOWN { tail } else { now.max(tail) })
            });
    }

    /// Drops the executor's queue until the tail is read again.
    pub(crate) fn forget_effect_tail(&self) {
        self.effect_tail.store(UNKNOWN, Ordering::Relaxed);
    }

    /// Records on the output stream past the next one the executor reads,
    /// once the tail has been read.
    fn effect_queue(&self) -> Option<u64> {
        match self.effect_tail.load(Ordering::Relaxed) {
            UNKNOWN => None,
            tail => Some(tail.saturating_sub(self.effect_next.load(Ordering::Relaxed))),
        }
    }

    /// Drops the lag of `input` until a tail is read again.
    pub(crate) fn forget_tail(inputs: &[Arc<InputMetrics>], input: usize) {
        if let Some(input) = inputs.get(input) {
            input.tail.store(UNKNOWN, Ordering::Relaxed);
        }
    }
}

/// Everything one node reports.
pub(crate) struct Metrics {
    node: String,
    max_workloads: usize,
    draining: AtomicBool,
    workers: AtomicU64,
    /// Worker processes lost, by [`LOSSES`].
    worker_losses: [AtomicU64; LOSSES.len()],
    /// Bytes of frames, sent and received.
    worker_bytes: [AtomicU64; 2],
    /// Whether this node copies Felix's revocations: 1 or 0 while it holds
    /// admission's lease, [`UNKNOWN`] otherwise.
    revocations_followed: AtomicU64,
    /// Whether this node can't reach Felix ([`crate::reach`]), and how many
    /// times it has found it couldn't.
    node_degraded: AtomicBool,
    node_degraded_times: AtomicU64,
    leases_held: AtomicI64,
    claims: [AtomicU64; 3],
    handoffs: [AtomicU64; 6],
    holds: [AtomicU64; 2],
    needs_operator: [AtomicU64; REASONS.len()],
    degraded: [AtomicU64; CLASSES.len()],
    divergences: AtomicU64,
    failures: AtomicU64,
    snapshots_written: AtomicU64,
    snapshots_skipped: AtomicU64,
    snapshot_seconds: Histogram,
    resume_seconds: Histogram,
    /// Steps holders here ran again to resume, as their output stream showed
    /// an earlier holder had stepped them.
    replayed_steps: AtomicU64,
    /// When the node token expires, in seconds since the epoch, or
    /// [`NO_EXPIRY`] when unknown.
    token_expires_at: AtomicI64,
    /// Node token refreshes: ok, failed.
    token_refreshes: [AtomicU64; 2],
    /// Responses this node's executors appended, by kind slot and outcome.
    effects: [[AtomicU64; OUTCOMES.len()]; EFFECT_KINDS],
    /// From start to response, by kind slot.
    effect_seconds: [Histogram; EFFECT_KINDS],
    workloads: Mutex<BTreeMap<String, Arc<WorkloadMetrics>>>,
}

/// No node token expiry known: felixd does not refresh it, or it does not say.
pub(crate) const NO_EXPIRY: i64 = i64::MIN;

/// Turns metrics on for this process, for the node `node`. Does nothing if
/// they are on already.
pub(crate) fn enable(node: &str, max_workloads: usize) -> &'static Metrics {
    METRICS.get_or_init(|| Metrics {
        node: node.to_owned(),
        max_workloads,
        draining: AtomicBool::new(false),
        workers: AtomicU64::new(0),
        worker_losses: Default::default(),
        worker_bytes: Default::default(),
        revocations_followed: AtomicU64::new(UNKNOWN),
        node_degraded: AtomicBool::new(false),
        node_degraded_times: AtomicU64::new(0),
        leases_held: AtomicI64::new(0),
        claims: Default::default(),
        handoffs: Default::default(),
        holds: Default::default(),
        needs_operator: Default::default(),
        degraded: Default::default(),
        divergences: AtomicU64::new(0),
        failures: AtomicU64::new(0),
        snapshots_written: AtomicU64::new(0),
        snapshots_skipped: AtomicU64::new(0),
        snapshot_seconds: Histogram::new(SNAPSHOT_BUCKETS),
        resume_seconds: Histogram::new(RESUME_BUCKETS),
        replayed_steps: AtomicU64::new(0),
        token_expires_at: AtomicI64::new(NO_EXPIRY),
        token_refreshes: Default::default(),
        effects: Default::default(),
        effect_seconds: std::array::from_fn(|_| Histogram::new(EFFECT_BUCKETS)),
        workloads: Mutex::new(BTreeMap::new()),
    })
}

fn get() -> Option<&'static Metrics> {
    METRICS.get()
}

/// The counters for `id`, or `None` with metrics off. The workloads past the
/// limit share one entry.
pub(crate) fn workload(id: &str) -> Option<(Arc<WorkloadMetrics>, bool)> {
    get().map(|m| m.workload(id))
}

pub(crate) fn claim(result: Claim) {
    if let Some(m) = get() {
        m.claims[result as usize].fetch_add(1, Ordering::Relaxed);
    }
}

pub(crate) fn handoff(reason: Handoff) {
    if let Some(m) = get() {
        m.handoffs[reason as usize].fetch_add(1, Ordering::Relaxed);
    }
}

pub(crate) fn hold(token: HolderToken) {
    if let Some(m) = get() {
        m.holds[token as usize].fetch_add(1, Ordering::Relaxed);
    }
}

pub(crate) fn needs_operator(reason: OperatorReason) {
    if let Some(m) = get() {
        let at = REASONS.iter().position(|&r| r == reason).unwrap_or(0);
        m.needs_operator[at].fetch_add(1, Ordering::Relaxed);
    }
}

pub(crate) fn degraded(class: ErrorClass) {
    if let Some(m) = get() {
        let at = CLASSES.iter().position(|&c| c == class).unwrap_or(0);
        m.degraded[at].fetch_add(1, Ordering::Relaxed);
    }
}

pub(crate) fn diverged() {
    if let Some(m) = get() {
        m.divergences.fetch_add(1, Ordering::Relaxed);
    }
}

pub(crate) fn failed() {
    if let Some(m) = get() {
        m.failures.fetch_add(1, Ordering::Relaxed);
    }
}

/// Why a worker process was lost, as `felixd_worker_restarts_total` labels
/// it.
pub(crate) const LOSSES: [(crate::engine::Lost, &str); 3] = [
    (crate::engine::Lost::Ended, "crash"),
    (crate::engine::Lost::Hung, "hang"),
    (crate::engine::Lost::Broke, "protocol"),
];

/// Notes a worker lost for `cause`; the pool replaces it at its key's next
/// compile.
pub(crate) fn worker_lost(cause: crate::engine::Lost) {
    if let Some(m) = get() {
        let at = LOSSES.iter().position(|(l, _)| *l == cause).unwrap_or(0);
        m.worker_losses[at].fetch_add(1, Ordering::Relaxed);
    }
}

/// Which way frame bytes went between the agent and its workers.
#[derive(Clone, Copy)]
pub(crate) enum Direction {
    Sent,
    Received,
}

/// Notes `bytes` of frames gone `direction`.
pub(crate) fn worker_bytes(direction: Direction, bytes: usize) {
    if let Some(m) = get() {
        m.worker_bytes[direction as usize].fetch_add(bytes as u64, Ordering::Relaxed);
    }
}

/// The worker processes this node runs now, one per key (#379).
pub(crate) fn workers(count: usize) {
    if let Some(m) = get() {
        m.workers.store(count as u64, Ordering::Relaxed);
    }
}

/// Whether this node, holding admission's lease, could last read and copy
/// Felix's revocations (#394). `None` once it holds the lease no more.
pub(crate) fn revocations_followed(followed: Option<bool>) {
    if let Some(m) = get() {
        let value = followed.map_or(UNKNOWN, u64::from);
        m.revocations_followed.store(value, Ordering::Relaxed);
    }
}

pub(crate) fn draining(draining: bool) {
    if let Some(m) = get() {
        m.draining.store(draining, Ordering::Relaxed);
    }
}

/// Whether this node can't reach Felix. Counted each time it becomes so.
pub(crate) fn node_degraded(degraded: bool) {
    if let Some(m) = get() {
        m.set_node_degraded(degraded);
    }
}

impl Metrics {
    fn set_node_degraded(&self, degraded: bool) {
        if !self.node_degraded.swap(degraded, Ordering::Relaxed) && degraded {
            self.node_degraded_times.fetch_add(1, Ordering::Relaxed);
        }
    }
}

/// When the node token expires, in seconds since the epoch, if known.
pub(crate) fn token_expires_at(at: Option<i64>) {
    if let Some(m) = get() {
        m.token_expires_at
            .store(at.unwrap_or(NO_EXPIRY), Ordering::Relaxed);
    }
}

/// A node token refresh, done or failed.
pub(crate) fn token_refreshed(ok: bool) {
    if let Some(m) = get() {
        m.token_refreshes[usize::from(!ok)].fetch_add(1, Ordering::Relaxed);
    }
}

/// A holder resumed a workload: from its claim landing to the end of its
/// replay took `took`, and it ran `replayed` steps again on the way.
pub(crate) fn resumed(took: Duration, replayed: u64) {
    if let Some(m) = get() {
        m.resume_seconds.observe(took);
        m.replayed_steps.fetch_add(replayed, Ordering::Relaxed);
    }
}

/// A snapshot written, with its size and how long it took, or abandoned.
pub(crate) fn snapshot(written: Option<Duration>) {
    if let Some(m) = get() {
        match written {
            Some(took) => {
                m.snapshots_written.fetch_add(1, Ordering::Relaxed);
                m.snapshot_seconds.observe(took);
            }
            None => {
                m.snapshots_skipped.fetch_add(1, Ordering::Relaxed);
            }
        }
    }
}

/// A response an executor on this node appended to a request of kind
/// `kind`, and how long it took from the request's start, when it was
/// performed here. An `unknown` answering a request a lost executor started
/// is not timed.
pub(crate) fn effect(kind: &str, outcome: &Outcome, took: Option<Duration>) {
    if let Some(m) = get() {
        m.effect(kind, outcome, took);
    }
}

/// Counts a lease held until dropped.
pub(crate) struct Holding(Option<Arc<WorkloadMetrics>>);

impl Holding {
    pub(crate) fn start(workload: &Option<(Arc<WorkloadMetrics>, bool)>) -> Holding {
        if let Some(m) = get() {
            m.leases_held.fetch_add(1, Ordering::Relaxed);
        }
        let workload = workload.as_ref().map(|(w, _)| w.clone());
        if let Some(w) = &workload {
            w.held.fetch_add(1, Ordering::Relaxed);
        }
        Holding(workload)
    }
}

impl Drop for Holding {
    fn drop(&mut self) {
        if let Some(m) = get() {
            m.leases_held.fetch_sub(1, Ordering::Relaxed);
        }
        if let Some(w) = &self.0 {
            w.held.fetch_sub(1, Ordering::Relaxed);
            // What it was behind is no longer this node's to report.
            w.inputs.lock().unwrap_or_else(|e| e.into_inner()).clear();
            w.forget_effect_tail();
        }
    }
}

impl Metrics {
    fn effect(&self, kind: &str, outcome: &Outcome, took: Option<Duration>) {
        let at = kind_index(kind);
        self.effects[at][outcome_index(outcome)].fetch_add(1, Ordering::Relaxed);
        if let Some(took) = took {
            self.effect_seconds[at].observe(took);
        }
    }

    fn workload(&self, id: &str) -> (Arc<WorkloadMetrics>, bool) {
        let mut workloads = self.workloads.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(found) = workloads.get(id) {
            return (found.clone(), false);
        }
        // `_other` is not a valid workload id, so it never collides.
        let named = |w: &BTreeMap<String, Arc<WorkloadMetrics>>| {
            w.len() - usize::from(w.contains_key(OTHER))
        };
        if named(&workloads) >= self.max_workloads {
            // Make room by dropping one that is neither held nor in use. Its
            // counters start over if it returns, which a rate absorbs.
            let idle = workloads
                .iter()
                .find(|(key, w)| {
                    key.as_str() != OTHER
                        && w.held.load(Ordering::Relaxed) <= 0
                        && Arc::strong_count(w) == 1
                })
                .map(|(key, _)| key.clone());
            if let Some(idle) = idle {
                workloads.remove(&idle);
            }
        }
        let key = if named(&workloads) >= self.max_workloads {
            OTHER
        } else {
            id
        };
        let entry = workloads
            .entry(key.to_owned())
            .or_insert_with(|| Arc::new(WorkloadMetrics::new()))
            .clone();
        (entry, key == OTHER)
    }
}

#[cfg(test)]
mod tests;
