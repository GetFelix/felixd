//! The node loop: reading workloads, feeding input, writing output and
//! snapshots.
//!
//! - [`settings`] and [`felix`]: how to reach Felix, and the calls felixd makes.
//! - [`admin`]: the control plane's REST API, used to create streams and caches.
//! - [`submit`]: what `felixd run` does.
//! - [`module_store`]: modules in the `modules` cache, whole or in chunks.
//! - [`check`]: what `felixd check` does.
//! - [`replay`]: what `felixd replay` does.
//! - [`ps`]: what `felixd ps` does.
//! - [`at`]: what `felixd at` does.
//! - [`metrics`]: the Prometheus endpoint and what feeds it.
//! - [`drain`]: drain marks, which make a node give up its leases.
//! - [`assignments`]: the scheduler's assignments as a node follows them, and
//!   the node facts it writes for the scheduler.
//! - [`agent`]: watches the workloads and leases caches and runs what it claims.
//! - [`lease`]: claims, renews and releases a workload's lease.
//! - [`reach`]: whether this node can reach Felix, and its local `degraded`
//!   state when it can't.
//! - [`engine`]: the one place a workload's module is compiled and called.
//! - [`runner`]: runs one workload: resume, then step, append and snapshot.
//! - [`output`]: appends a step's outputs exactly once.
//! - [`merge`]: appends to the merge log of a workload with several inputs.
//! - [`input`]: what a step is given and what it produced, the same for every
//!   caller.
//! - [`intensity`]: counts a workload's takeovers against its restart
//!   intensity.
//! - [`stuck`]: when a workload failing on transient errors counts as stuck.
//! - [`snapshots`]: reads snapshots and their chunks back.
//! - [`retention`]: deletes history below a trim record's floors.
//! - [`readers`]: the workloads that read a stream, for deleting it.
//! - [`admission`]: the gate a spec record passes before it runs, the
//!   projector of admission's decisions, and requests on `sys.intake`.
//! - [`specs`]: spec records on `sys.specs` and their projection into
//!   `workloads`.
//! - [`resources`]: the cores and memory a node finds it may use.
//! - [`faults`]: crashes and dropped inputs the integration tests inject.

pub mod admin;
pub mod admission;
pub mod agent;
pub mod assignments;
pub mod at;
pub mod call;
pub mod check;
pub mod drain;
pub mod executor;
pub mod felix;
pub mod gc;
pub mod metrics;
pub mod module_store;
pub mod ps;
pub mod refresh;
pub mod replay;
pub mod settings;
pub mod submit;
pub mod tls;

/// The worker loop: [`felixd_runtime::worker`].
pub use felixd_runtime::worker;

/// What `felixd worker` runs: the worker loop on stdin, or, in a build
/// with the `faults` feature, the sandbox probe `sandbox-probe` names.
pub fn worker_main() -> anyhow::Result<()> {
    if let Some(case) = faults::sandbox_probe() {
        return probe::run(case);
    }
    worker::serve_stdin()
}

/// Sets where `felixd check` and `felixd replay` run the modules they
/// replay: in this process, by default, or in worker processes as an agent
/// does (#379). Call it once, before either runs.
pub fn commands_run_wasm(workers: agent::Workers) {
    engine::commands_run_wasm(workers);
}

mod archive;
mod as_of;
mod calling;
mod engine;
mod faults;
mod input;
mod intensity;
mod lease;
mod merge;
mod output;
mod placement;
mod probe;
mod reach;
mod readers;
mod resources;
mod retention;
mod revocations;
mod runner;
mod seeds;
mod skip;
mod snapshots;
mod specs;
mod stuck;
mod upgrade;
mod views;
