//! Faults the integration tests inject through `FELIXD_FAULTS`, a comma
//! separated list such as `crash-before-snapshot=3,drop-input=17`:
//!
//! - `crash-before-snapshot=N`: abort the process just before its Nth snapshot.
//! - `crash-after-snapshot=N`: abort it just after its Nth snapshot is written.
//! - `crash-after-snapshot-batch=N`: abort once the Nth write of a snapshot's
//!   chunks that carries no manifest has landed, counted over the process.
//!   The snapshot it belongs to is then left without its manifest.
//! - `freeze-after-snapshot-batch=N`: stop the process with `SIGSTOP` there
//!   instead. It carries on at `SIGCONT`.
//! - `crash-after-trim-sent=N`: abort once the Nth trim record has been
//!   sent, before its answer is acted on. The record may have landed.
//! - `freeze-before-trim=N`: stop the process with `SIGSTOP` just before its
//!   Nth trim record is sent. It carries on at `SIGCONT`.
//! - `enforce-trim-floors=1`: refuse a workload's reads and subscriptions
//!   below the floors of its last trim record, read when a run starts and
//!   updated as trims land, with the error Felix gives for trimmed history,
//!   as if they were deleted. One that reaches the run aborts the process.
//! - `skip-deletion=1`: write trim records but delete nothing, for a test
//!   that reads a whole `.snap` or merge log.
//! - `skip-shared-deletion=1`: delete `.snap`, the merge log and `sys.facts`
//!   as usual but leave `.out` and the inputs, for a test that reads a whole
//!   output or input stream.
//! - `refuse-chunks=1`: every write to cache `chunks` is refused, as for a
//!   node whose role was written before it had that grant.
//! - `skip-snapshots=K`: write none of the first K snapshots that are due, so
//!   a later owner has more than `snapshot_every` inputs to replay.
//! - `stop-after-upgrade-record=1`: `felixd run --upgrade-at` writes its
//!   upgrade record and then fails before the spec record, so the old spec
//!   keeps running with the record on its snapshot stream.
//! - `crash-after-projection-sent=N`: abort once admission's projector has
//!   sent its Nth spec record to `sys.specs`, before its answer is acted on
//!   and before `workloads` names it. The record may have landed.
//! - `crash-after-effect-started=N`: abort once the executor's Nth start
//!   record has landed, before it performs the request.
//! - `freeze-after-effect-started=N`: stop the process with `SIGSTOP` once
//!   the executor's Nth start record has landed, before it performs the
//!   request. It carries on at `SIGCONT`, as a holder out of a long pause
//!   would, and performs it.
//! - `test-target=1`: the executor also performs
//!   [`TEST_ACTUATE`](crate::executor::fencing::TEST_ACTUATE) against the
//!   fenced test target the nodes of the namespace share
//!   ([`TestTarget::for_namespace`](crate::executor::fencing::TestTarget::for_namespace)),
//!   and the node says it does.
//! - `crash-after-effect-performed=N`: abort once the executor has performed
//!   its Nth request, before it appends the response.
//! - `hold-effect=N`: the executor never starts the Nth request it would
//!   perform, as one stuck on a slow effect would not finish it.
//! - `abi-revision=N`: the node implements, and says it implements, the
//!   determinism ABI a build at revision N would, so a test can run nodes of
//!   two ABIs from one build (#62).
//! - `serve-no-effects=1`: the node says its executor performs no effect
//!   kind, so it claims no workload that binds one and no other node waits
//!   on it for one (#71).
//! - `claim-any-effects=1`: the node claims a workload whatever effect kinds
//!   it binds, as a build from before nodes said what they perform did, and
//!   its executor answers a request of a kind it does not perform as not
//!   served.
//! - `crash-after-append-sent=N`: abort once the Nth output append has been
//!   sent, before its answer is acted on. The write may have landed.
//! - `append-prefix=N`: send only the first half (at least one record) of the
//!   Nth output append when it holds more than one, and answer it with an
//!   error, as when a `Quorum` leader keeps part of a batch through a
//!   failover. With `crash-after-append-sent=N` the process aborts instead.
//! - `freeze-after-append-sent=N`: stop the process with `SIGSTOP` once the
//!   Nth output append has been answered, before the answer is acted on. It
//!   carries on at `SIGCONT`.
//! - `drop-append=N`, `drop-claim=N`, `drop-failure=N`: the Nth output
//!   append, claim or failure record never reaches Felix, and the caller
//!   gets an error.
//! - `lose-append-answer=N`, `lose-claim-answer=N`, `lose-failure-answer=N`:
//!   the Nth one lands, and the caller gets an error instead of the answer.
//! - `drop-input=K`: ignore the subscription's delivery of input offset `K`, as
//!   if Felix had dropped it.
//! - `restart-input-after=K`: once input offset `K` is stepped, subscribe to
//!   the input again from offset 0, so the subscription goes below the
//!   workload's position as one on a stream that started over would.
//! - `freeze-before-snapshot-write=N`: stop the process with `SIGSTOP` once
//!   its Nth snapshot is taken, after the lease was checked and before it is
//!   written. It carries on at `SIGCONT`.
//! - `freeze-before-append=N`: stop the whole process with `SIGSTOP` just before
//!   its Nth output append, after the lease was checked. Retries of a batch
//!   after a failed write are not counted. It carries on when
//!   the test sends `SIGCONT`, as a node out of a long GC pause would.
//! - `freeze-before-merge=N`: stop the process with `SIGSTOP` just before its
//!   Nth merge log append, after the lease was checked. It carries on at
//!   `SIGCONT`.
//! - `crash-after-merge=N`: abort once the Nth merge log append has landed,
//!   before any of its entries is stepped.
//! - `freeze-before-merge-claim=N`: stop the process with `SIGSTOP` just
//!   before its Nth merge log claim is sent, after the tail was read. It
//!   carries on at `SIGCONT`.
//! - `drop-merge=N`, `drop-merge-claim=N`, `lose-merge-answer=N`,
//!   `lose-merge-claim-answer=N`: as for output appends and claims, for the
//!   Nth merge log append or claim.
//! - `merge-write-limit=K`: refuse, with an error, any merge log write of
//!   more than K records (0 counts as 1), as Felix refuses a write too large for a frame, and
//!   write at most K entries at a time.
//! - `freeze-before-claim=N`: stop the process with `SIGSTOP` just before its
//!   Nth claim append, after the lease was checked. It carries on at `SIGCONT`.
//! - `delay-failure-record=MS`: wait MS milliseconds between reading a failed
//!   workload's spec and confirming the lease to record the failure, or that
//!   it needs an operator, as a slow broker would.
//! - `freeze-before-failure-record=N`: stop the process with `SIGSTOP` at the
//!   same point, the Nth time it is reached. It carries on at `SIGCONT`.
//! - `freeze-before-failure-append=1`: stop the process with `SIGSTOP` after
//!   the lease was confirmed and the output tail read, just before the failure
//!   record is appended. It carries on at `SIGCONT`.
//! - `fail-workload=1`: fail every workload this node claims, as a trap would,
//!   but only on this node.
//! - `fail-after-append=1`: every append of output records, once it has
//!   landed, fails with an error that is retried. The workload gets one
//!   step further on each attempt.
//! - `fail-after-first-step=1`: the first time each input is stepped, the
//!   attempt fails with an error that is retried, whether or not the step
//!   wrote anything. Later attempts replay it and go one input further.
//! - `host-trap-at=K`: the first time this process steps input offset `K`,
//!   the step traps as a stack overflow would, a trap that can depend on the
//!   host, before the module runs it.
//! - `worker-crash-at=K`: with workers on, the first time this process
//!   steps input offset `K`, the worker is killed with the step in flight,
//!   as a crash in wasmtime would end it (#379).
//! - `worker-hang-at=K`: the same, but the worker is stopped with `SIGSTOP`,
//!   so the step misses its deadline and the agent kills it.
//! - `worker-garbage-at=K`: the same, but the step's answer is taken as one
//!   that breaks the protocol.
//! - `worker-fault-times=N`: each `worker-*-at` fault does what it does the
//!   first N times instead of once.
//! - `sandbox-probe=N`: `felixd worker` puts itself in the worker's sandbox
//!   and then tries what case N of [`crate::probe`] names, instead of
//!   serving the agent, for a test that checks the sandbox stops it.
//! - `fail-transient=1`: every attempt to run a workload on this node fails
//!   with an error that is retried, as when Felix cannot be reached, so the
//!   workload is stuck here and only here.
//! - `drop-watch=MS`: when the key `drop-watch` is written to the workloads
//!   cache, end the workloads watch and wait MS milliseconds before opening a
//!   new one.
//! - `slow-compile=MS`: block the thread compiling a module for MS
//!   milliseconds, as a slow machine would.
//! - `ignore-lease-deletes=1`: ignore every delete the leases watch delivers,
//!   including the broker's expiry events, so takeover has to go by the
//!   lease's expiry time alone.
//! - `miss-drain-marks=1`: the agent's regular read of its drain mark never
//!   finds one, as when that read has not come round yet, so only the read
//!   before each claim sees it.
//! - `drains-gone-after-mark=1`: once a read has found this node's drain
//!   mark, every later read is answered as if the broker did not know the
//!   `drains` cache, as during a broker restart.
//! - `drain-read-error=1`: every read of the drain mark fails.
//! - `delay-claim-after-drain-read=MS`: wait MS milliseconds between a
//!   claim's read of the drain mark and the claim itself.
//! - `no-facts=1`: never append this node's facts to `sys.facts`, so the
//!   scheduler never hears of it.
//! - `facts-since-ms=MS`: a scheduler started for the first time reads
//!   `sys.facts` from its facts of the last MS milliseconds rather than the
//!   last day, and a node with no scheduler deletes facts older than twice
//!   that, looking every MS/24 milliseconds.
//! - `facts-switch=1`: while the workloads cache holds the key `stop-facts`
//!   with this node's id as its value, this node's facts never reach
//!   `sys.facts` and the append fails, as when a node is cut off from that
//!   stream alone. Deleting the key lets them land again.
//!
//! Only a build with the `faults` feature reads the variable. The felixd
//! crate turns it on for its own tests through a dev-dependency, so a binary
//! built with `cargo build` or `cargo install` ignores `FELIXD_FAULTS`.

use std::collections::BTreeSet;
#[cfg(feature = "faults")]
use std::sync::OnceLock;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

static SNAPSHOTS: AtomicU64 = AtomicU64::new(0);
static SNAPSHOT_BATCHES: AtomicU64 = AtomicU64::new(0);
static APPENDS: AtomicU64 = AtomicU64::new(0);
static SKIPPED: AtomicU64 = AtomicU64::new(0);
static CLAIMS: AtomicU64 = AtomicU64::new(0);
static FAILURES: AtomicU64 = AtomicU64::new(0);
static FAILURE_RECORDS: AtomicU64 = AtomicU64::new(0);
static MERGES: AtomicU64 = AtomicU64::new(0);
static MERGE_CLAIMS: AtomicU64 = AtomicU64::new(0);
static TRIMS: AtomicU64 = AtomicU64::new(0);
static PROJECTIONS: AtomicU64 = AtomicU64::new(0);
static EFFECTS_STARTED: AtomicU64 = AtomicU64::new(0);
static CALL_COPIES: AtomicU64 = AtomicU64::new(0);
static EFFECTS: AtomicU64 = AtomicU64::new(0);
static EFFECTS_PERFORMED: AtomicU64 = AtomicU64::new(0);

/// A conditional write the answer faults count.
#[derive(Clone, Copy, Debug)]
pub(crate) enum Write {
    Append,
    Claim,
    Failure,
    Merge,
    MergeClaim,
}

/// What the answer faults do to the current write of a kind.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Answer {
    Sent,
    /// The request never reaches Felix.
    Dropped,
    /// The request lands and its answer is lost.
    Lost,
}

#[cfg(not(feature = "faults"))]
fn fault(_name: &str) -> Option<u64> {
    None
}

#[cfg(feature = "faults")]
fn fault(name: &str) -> Option<u64> {
    static FAULTS: OnceLock<Vec<(String, u64)>> = OnceLock::new();
    FAULTS
        .get_or_init(|| {
            std::env::var("FELIXD_FAULTS")
                .unwrap_or_default()
                .split(',')
                .filter_map(|f| {
                    let (name, value) = f.trim().split_once('=')?;
                    Some((name.to_owned(), value.parse().ok()?))
                })
                .collect()
        })
        .iter()
        .find(|(n, _)| n == name)
        .map(|(_, value)| *value)
}

fn crash(name: &str) -> ! {
    tracing::error!(fault = name, "injected crash");
    std::process::abort()
}

pub(crate) fn before_snapshot() {
    let n = SNAPSHOTS.fetch_add(1, Ordering::Relaxed) + 1;
    if fault("crash-before-snapshot") == Some(n) {
        crash("crash-before-snapshot");
    }
}

pub(crate) fn chunks_refused() -> bool {
    fault("refuse-chunks").is_some_and(|on| on != 0)
}

pub(crate) fn before_snapshot_write() {
    if fault("freeze-before-snapshot-write") == Some(SNAPSHOTS.load(Ordering::Relaxed)) {
        freeze();
    }
}

/// After a write of a snapshot's chunks without its manifest has landed.
pub(crate) fn after_snapshot_batch() {
    let n = SNAPSHOT_BATCHES.fetch_add(1, Ordering::Relaxed) + 1;
    if fault("crash-after-snapshot-batch") == Some(n) {
        crash("crash-after-snapshot-batch");
    }
    if fault("freeze-after-snapshot-batch") == Some(n) {
        freeze();
    }
}

pub(crate) fn after_snapshot() {
    if fault("crash-after-snapshot") == Some(SNAPSHOTS.load(Ordering::Relaxed)) {
        crash("crash-after-snapshot");
    }
}

/// Whether `felixd run` stops between the upgrade record and the spec.
pub(crate) fn stop_after_upgrade_record() -> bool {
    fault("stop-after-upgrade-record").is_some()
}

/// Whether to leave out this snapshot.
pub(crate) fn skip_snapshot() -> bool {
    let skip = fault("skip-snapshots").unwrap_or(0);
    SKIPPED
        .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |n| {
            (n < skip).then_some(n + 1)
        })
        .is_ok()
}

/// Floors below which reads are refused under `enforce-trim-floors`, as
/// `(workload, stream, floor)`.
static FLOORS: std::sync::Mutex<Vec<(String, String, u64)>> = std::sync::Mutex::new(Vec::new());

tokio::task_local! {
    /// The workload a run belongs to, so its floors apply to its reads only.
    static WORKLOAD: String;
}

/// Runs `run` as workload `id`'s, for [`trimmed_below`].
pub(crate) async fn scoped<F: std::future::Future>(id: &str, run: F) -> F::Output {
    WORKLOAD.scope(id.to_owned(), run).await
}

/// Whether to act as if history below each trim floor were deleted.
pub(crate) fn enforce_trim_floors() -> bool {
    fault("enforce-trim-floors") == Some(1)
}

/// Whether to leave the history a trim record names where it is.
pub(crate) fn skip_deletion() -> bool {
    fault("skip-deletion") == Some(1)
}

/// Whether to leave `.out` and the inputs shared with other workloads alone.
pub(crate) fn skip_shared_deletion() -> bool {
    fault("skip-shared-deletion") == Some(1)
}

/// Refuses workload `id`'s reads of `stream` below `floor` from now on.
pub(crate) fn set_floor(id: &str, stream: &str, floor: u64) {
    let mut floors = FLOORS.lock().unwrap_or_else(|e| e.into_inner());
    floors.retain(|(w, s, _)| !(w == id && s == stream));
    floors.push((id.to_owned(), stream.to_owned(), floor));
}

/// The oldest offset `stream` holds for the running workload, if a read
/// from `from` is below it.
pub(crate) fn trimmed_below(stream: &str, from: u64) -> Option<u64> {
    WORKLOAD
        .try_with(|id| {
            let floors = FLOORS.lock().unwrap_or_else(|e| e.into_inner());
            floors
                .iter()
                .find(|(w, s, floor)| w == id && s == stream && from < *floor)
                .map(|(_, _, floor)| *floor)
        })
        .ok()
        .flatten()
}

/// A read below a trim floor reached the run. Under `enforce-trim-floors`
/// that is the bug the fault exists to find, so the process aborts.
pub(crate) fn trimmed_read(trimmed: &impl std::fmt::Display) {
    if enforce_trim_floors() {
        tracing::error!(%trimmed, "a run read below a trim floor");
        crash("enforce-trim-floors");
    }
}

pub(crate) fn before_trim() {
    let n = TRIMS.fetch_add(1, Ordering::Relaxed) + 1;
    if fault("freeze-before-trim") == Some(n) {
        freeze();
    }
}

pub(crate) fn after_projection_sent() {
    let n = PROJECTIONS.fetch_add(1, Ordering::Relaxed) + 1;
    if fault("crash-after-projection-sent") == Some(n) {
        crash("crash-after-projection-sent");
    }
}

/// The determinism ABI this node implements: its build's, or with
/// `abi-revision=N` the one a build at revision N would.
pub(crate) fn abi() -> String {
    let own = felixd_runtime::abi();
    match fault("abi-revision") {
        Some(revision) => own.replacen(
            &format!("felixd-{}/", felixd_runtime::DETERMINISM_REVISION),
            &format!("felixd-{revision}/"),
            1,
        ),
        None => own,
    }
}

/// The effect kinds this node says its executor performs: its build's,
/// its executor services', and the test target's with `test-target=1`, or
/// none with `serve-no-effects=1`.
pub(crate) fn serves() -> BTreeSet<String> {
    if fault("serve-no-effects").is_some_and(|on| on != 0) {
        return BTreeSet::new();
    }
    let mut kinds: BTreeSet<String> = crate::executor::SERVED
        .iter()
        .map(|kind| (*kind).to_owned())
        .collect();
    if test_target() {
        kinds.insert(crate::executor::fencing::TEST_ACTUATE.to_owned());
    }
    if let Some(services) = crate::executor::services::configured() {
        kinds.extend(services.kinds());
    }
    kinds
}

fn test_target() -> bool {
    fault("test-target").is_some_and(|on| on != 0)
}

/// The fenced targets the executor of a workload in `namespace` acts on:
/// the namespace's test target with `test-target=1`, and none otherwise.
pub(crate) fn targets(namespace: &str) -> crate::executor::fencing::Targets {
    use crate::executor::fencing::{Targets, TestTarget};
    if test_target() {
        Targets::with_test(TestTarget::for_namespace(namespace))
    } else {
        Targets::none()
    }
}

/// Whether the node claims a workload whatever effect kinds it binds
/// (`claim-any-effects=1`).
pub(crate) fn claims_any_effects() -> bool {
    fault("claim-any-effects").is_some_and(|on| on != 0)
}

pub(crate) async fn before_effect() {
    let n = EFFECTS.fetch_add(1, Ordering::Relaxed) + 1;
    if fault("hold-effect").is_some_and(|at| n >= at) {
        std::future::pending::<()>().await;
    }
}

pub(crate) fn after_effect_started() {
    let n = EFFECTS_STARTED.fetch_add(1, Ordering::Relaxed) + 1;
    if fault("crash-after-effect-started") == Some(n) {
        crash("crash-after-effect-started");
    }
    if fault("freeze-after-effect-started") == Some(n) {
        freeze();
    }
}

pub(crate) fn after_effect_performed() {
    let n = EFFECTS_PERFORMED.fetch_add(1, Ordering::Relaxed) + 1;
    if fault("crash-after-effect-performed") == Some(n) {
        crash("crash-after-effect-performed");
    }
}

pub(crate) fn after_call_copy() {
    let n = CALL_COPIES.fetch_add(1, Ordering::Relaxed) + 1;
    if fault("crash-after-call-copy") == Some(n) {
        crash("crash-after-call-copy");
    }
}

pub(crate) fn after_trim_sent() {
    if fault("crash-after-trim-sent") == Some(TRIMS.load(Ordering::Relaxed)) {
        crash("crash-after-trim-sent");
    }
}

pub(crate) fn after_append_sent() {
    let n = APPENDS.load(Ordering::Relaxed);
    if fault("crash-after-append-sent") == Some(n) {
        crash("crash-after-append-sent");
    }
    if fault("freeze-after-append-sent") == Some(n) {
        freeze();
    }
}

/// What happens to the current `write`, counted by the `before_*` hook
/// called just before it.
pub(crate) fn answer(write: Write) -> Answer {
    let (n, dropped, lost) = match write {
        Write::Append => (&APPENDS, "drop-append", "lose-append-answer"),
        Write::Claim => (&CLAIMS, "drop-claim", "lose-claim-answer"),
        Write::Failure => (&FAILURES, "drop-failure", "lose-failure-answer"),
        Write::Merge => (&MERGES, "drop-merge", "lose-merge-answer"),
        Write::MergeClaim => (&MERGE_CLAIMS, "drop-merge-claim", "lose-merge-claim-answer"),
    };
    let n = n.load(Ordering::Relaxed);
    if fault(dropped) == Some(n) {
        tracing::warn!(?write, "injected dropped request");
        Answer::Dropped
    } else if fault(lost) == Some(n) {
        tracing::warn!(?write, "injected lost answer");
        Answer::Lost
    } else {
        Answer::Sent
    }
}

/// The part of `batch` the Nth append sends, when `append-prefix=N` cuts it.
pub(crate) fn append_prefix(batch: &[Vec<u8>]) -> Option<Vec<Vec<u8>>> {
    if batch.len() < 2 || fault("append-prefix") != Some(APPENDS.load(Ordering::Relaxed)) {
        return None;
    }
    tracing::warn!("injected partial append");
    Some(batch[..batch.len() / 2].to_vec())
}

pub(crate) fn drop_input(offset: u64) -> bool {
    fault("drop-input") == Some(offset)
}

pub(crate) fn restart_input_after(offset: u64) -> bool {
    fault("restart-input-after") == Some(offset)
}

pub(crate) fn before_append() {
    let n = APPENDS.fetch_add(1, Ordering::Relaxed) + 1;
    if fault("freeze-before-append") == Some(n) {
        freeze();
    }
}

pub(crate) fn before_merge() {
    let n = MERGES.fetch_add(1, Ordering::Relaxed) + 1;
    if fault("freeze-before-merge") == Some(n) {
        freeze();
    }
}

pub(crate) fn before_merge_claim() {
    let n = MERGE_CLAIMS.fetch_add(1, Ordering::Relaxed) + 1;
    if fault("freeze-before-merge-claim") == Some(n) {
        freeze();
    }
}

/// The most records one merge log write may hold, under `merge-write-limit`.
pub(crate) fn merge_write_limit() -> Option<usize> {
    // Every write holds at least one record, so 0 means 1.
    fault("merge-write-limit").map(|k| usize::try_from(k).unwrap_or(usize::MAX).max(1))
}

pub(crate) fn after_merge() {
    if fault("crash-after-merge") == Some(MERGES.load(Ordering::Relaxed)) {
        crash("crash-after-merge");
    }
}

pub(crate) fn before_claim() {
    let n = CLAIMS.fetch_add(1, Ordering::Relaxed) + 1;
    if fault("freeze-before-claim") == Some(n) {
        freeze();
    }
}

/// Stops the whole process, renewals included, and returns once it is
/// continued.
fn freeze() {
    tracing::warn!("injected freeze");
    until_continued(|| {
        let _ = std::process::Command::new("kill")
            .args(["-STOP", &std::process::id().to_string()])
            .status();
    });
}

/// Runs `stop`, then blocks until `SIGCONT`. `kill -STOP` is aimed at the
/// process, so the kernel may hand it to another thread, and this one can
/// return from `stop` and run on until that thread stops the group. That is
/// long enough to send the write the freeze was meant to hold back. It
/// blocks rather than awaits so the task cannot be dropped in between, as by
/// a select on the renewals, and the frozen write is still sent on waking.
fn until_continued(stop: impl FnOnce()) {
    use tokio::signal::unix::{SignalKind, signal};
    let mut continued = signal(SignalKind::from_raw(libc::SIGCONT)).expect("listen for SIGCONT");
    stop();
    tokio::task::block_in_place(|| {
        tokio::runtime::Handle::current().block_on(continued.recv());
    });
}

pub(crate) async fn before_failure_record() {
    if let Some(ms) = fault("delay-failure-record") {
        tokio::time::sleep(std::time::Duration::from_millis(ms)).await;
    }
    let n = FAILURE_RECORDS.fetch_add(1, Ordering::Relaxed) + 1;
    if fault("freeze-before-failure-record") == Some(n) {
        freeze();
    }
}

pub(crate) fn before_failure_append() {
    FAILURES.fetch_add(1, Ordering::Relaxed);
    if fault("freeze-before-failure-append") == Some(1) {
        freeze();
    }
}

pub(crate) fn fail_workload() -> bool {
    fault("fail-workload") == Some(1)
}

/// Whether to fail after stepping the input at `offset`, which it does the
/// first time each input is stepped and never again.
pub(crate) fn fail_after_first_step(offset: u64) -> bool {
    static FAILED_THROUGH: AtomicU64 = AtomicU64::new(0);
    fault("fail-after-first-step") == Some(1)
        && FAILED_THROUGH.fetch_max(offset + 1, Ordering::Relaxed) <= offset
}

/// The sandbox probe case `felixd worker` runs instead of serving the agent.
pub(crate) fn sandbox_probe() -> Option<u64> {
    fault("sandbox-probe")
}

/// The fault to inject into the worker of the step at `offset`, the first
/// `worker-fault-times` times this process steps it (#379).
pub(crate) fn worker_fault_at(offset: u64) -> Option<crate::engine::Injected> {
    use crate::engine::Injected;
    static INJECTED: AtomicU64 = AtomicU64::new(0);
    let injected = [
        ("worker-crash-at", Injected::Crash),
        ("worker-hang-at", Injected::Hang),
        ("worker-garbage-at", Injected::Garbage),
    ]
    .into_iter()
    .find_map(|(name, injected)| (fault(name) == Some(offset)).then_some(injected))?;
    let times = fault("worker-fault-times").unwrap_or(1);
    (INJECTED.fetch_add(1, Ordering::Relaxed) < times).then_some(injected)
}

/// Whether the step at `offset` traps as if its stack overflowed on this
/// node, which it does the first time this process steps it.
pub(crate) fn host_trap_at(offset: u64) -> bool {
    static TRAPPED: AtomicBool = AtomicBool::new(false);
    fault("host-trap-at") == Some(offset) && !TRAPPED.swap(true, Ordering::Relaxed)
}

pub(crate) fn fail_after_append() -> bool {
    fault("fail-after-append") == Some(1)
}

pub(crate) fn fail_transient() -> bool {
    fault("fail-transient") == Some(1)
}

/// How long to stay without a watch, if the change to `key` should end it.
pub(crate) fn drop_watch(key: &str, written: bool) -> Option<std::time::Duration> {
    if key != "drop-watch" || !written {
        return None;
    }
    fault("drop-watch").map(std::time::Duration::from_millis)
}

pub(crate) fn ignore_lease_delete() -> bool {
    fault("ignore-lease-deletes") == Some(1)
}

pub(crate) fn drain_read_error() -> bool {
    fault("drain-read-error") == Some(1)
}

/// What a read of the drain mark returns, given what Felix answered.
pub(crate) fn drain_lookup(found: crate::felix::Lookup) -> crate::felix::Lookup {
    use crate::felix::Lookup;
    static MARK_FOUND: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);
    if fault("drains-gone-after-mark") != Some(1) {
        return found;
    }
    if MARK_FOUND.load(Ordering::SeqCst) {
        return Lookup::NoCache;
    }
    if matches!(found, Lookup::Value(Some(_))) {
        MARK_FOUND.store(true, Ordering::SeqCst);
    }
    found
}

/// Waits between a claim's read of the drain mark and the claim.
pub(crate) async fn after_drain_read() {
    if let Some(ms) = fault("delay-claim-after-drain-read") {
        tokio::time::sleep(std::time::Duration::from_millis(ms)).await;
    }
}

static FACTS_STOPPED: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);

pub(crate) fn facts_since_ms() -> Option<u64> {
    fault("facts-since-ms")
}

pub(crate) fn no_facts() -> bool {
    fault("no-facts") == Some(1)
}

/// Whether this node's fact appends fail, for `facts-switch`.
pub(crate) fn facts_stopped() -> bool {
    FACTS_STOPPED.load(Ordering::SeqCst)
}

/// Whether the workloads cache change to `key` is the `facts-switch` key,
/// which is then not a workload. Its value names the node whose facts stop.
pub(crate) fn facts_switch(node_id: &str, key: &str, value: Option<&[u8]>) -> bool {
    if key != "stop-facts" || fault("facts-switch") != Some(1) {
        return false;
    }
    let stopped = value == Some(node_id.as_bytes());
    if FACTS_STOPPED.swap(stopped, Ordering::SeqCst) != stopped {
        tracing::warn!(stopped, "injected: this node's facts stop landing");
    }
    true
}

pub(crate) fn miss_drain_marks() -> bool {
    fault("miss-drain-marks") == Some(1)
}

pub(crate) fn during_compile() {
    if let Some(ms) = fault("slow-compile") {
        std::thread::sleep(std::time::Duration::from_millis(ms));
    }
}

#[cfg(test)]
mod tests;
