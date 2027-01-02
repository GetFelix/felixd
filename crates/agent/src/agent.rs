//! The node loop. It watches the `workloads` and `leases` caches and writes
//! this node to `nodes`. For every workload whose state is `running` it waits
//! until the lease looks free and the placement policy lets it, then tries to
//! claim it. It runs a workload only while it holds the lease. While the node
//! is marked in `drains` it gives up what it holds and claims nothing.
//! While a scheduler runs, it follows the scheduler's assignments and appends
//! this node's facts for it.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use anyhow::{Context, Result};
use bytes::Bytes;
use felix_client::{CacheChange, CacheWatchItem, ClusterCacheWatch};
use felixd_core::class::{ErrorClass, Failure, OperatorReason};
use felixd_core::labels::{self, Labels};
use felixd_core::lease::{LeaseTiming, MIN_TTL};
use felixd_core::node::{self, Claims, Needs, NodeInfo, Resources};
use felixd_core::output::Abi;
use felixd_core::placement::{
    Assigned, AssignedTo, Assignee, Authority, FirstClaimWins, GroupHold, GroupPlaced, Placement,
    PlacementRecord, Scheduled, Turn,
};
use felixd_core::schedule::{FORGET_INTERVALS, HeldClaim, NodeFact};
use felixd_core::seed::Seed;
use felixd_core::spec::{Group, WorkloadSpec, WorkloadState};
use felixd_core::{names, output, snapshot, status};
use tokio::sync::futures::Notified;
use tokio::sync::{Notify, Semaphore, SemaphorePermit, oneshot, watch};
use tokio::task::JoinHandle;

use crate::admission::{self, Elsewhere, Gate};
use crate::assignments::{self, Assignments};
use crate::drain;
use crate::engine::{Compiled, Engine};
use crate::faults;
use crate::felix::Felix;
use crate::lease::{self, Confirmer, Fence, Held, Losses, Strain};
use crate::metrics::{self, Claim, Handoff, HolderToken};
use crate::output::{self as output_log, Recorded, record_failure};
use crate::placement;
use crate::reach::{self, Reach};
use crate::resources;
use crate::revocations;
use crate::runner::{
    Divergence, LostLease, ModuleMissing, Modules, NeedsOperator, Outcome, run_workload,
};
use crate::settings::{Settings, TokenSource};
use crate::snapshots;
use crate::specs;
use crate::stuck::{self, Progress};
use crate::views;

const RETRY_DELAY: Duration = Duration::from_secs(1);
/// How long an agent retries its initial broker connection on startup before
/// exiting so its supervisor can restart it (for example, with an updated
/// broker list). Covers local broker startup on storage nodes without
/// escalating supervisor crash-loop backoff.
const STARTUP_CONNECT_WAIT: Duration = Duration::from_secs(15);
/// How often a node that left a failed workload alone looks whether its
/// spec was written again. A changed spec restarts the task anyway; this
/// catches a rewrite of the same value, which only the cache version shows.
const FAILED_LOOK_EVERY: Duration = Duration::from_secs(30);

/// How long a workload may keep failing on a transient error, with no
/// progress in between, before its holder lets it go.
pub const DEFAULT_STUCK_AFTER: Duration = Duration::from_secs(60);

/// How long a node that let a workload go for being stuck waits before it
/// claims that workload again.
pub const DEFAULT_DEGRADED_BACKOFF: Duration = Duration::from_secs(120);

/// How long opening a watch may take. Right after a broker dies, a client
/// whose routing still names it can wait on it with no error.
const OPEN_WATCH_WITHIN: Duration = Duration::from_secs(10);

/// How often the brokers serving the watches are asked whether they are
/// still there, and how long they have to answer.
const PROBE_WATCHES_EVERY: Duration = Duration::from_secs(5);

/// How long a spec record past the tail of `sys.specs` is waited for before
/// the workload is left to an operator.
const RECORD_WAIT: Duration = Duration::from_secs(30);

/// How often a node reads its drain mark. Not tied to the lease TTL, so a
/// drain takes about this long to start whatever the TTL.
const READ_DRAIN_EVERY: Duration = Duration::from_secs(1);

/// How long shutdown waits for workloads to release their leases.
const RELEASE_WITHIN: Duration = Duration::from_secs(2);

/// How many times a holder tries to write a degraded record before it
/// releases the lease without one.
const RECORD_DEGRADED_TRIES: u32 = 3;

/// How many times a holder tries to write a divergence record before it
/// fails the workload without one.
const RECORD_DIVERGENCE_TRIES: u32 = 3;

/// How often a node leaving a workload to its assignee checks that the
/// assignee is still up.
const CHECK_ASSIGNEE_EVERY: Duration = Duration::from_secs(1);

/// How many claims a node makes at once. When many leases lapse together,
/// the rest queue instead of all hitting Felix at once while it is slow.
const CLAIMS_AT_ONCE: usize = 8;

/// How many of its fact intervals a node keeps its group members with none
/// of its facts landing. The scheduler forgets a
/// node after [`FORGET_INTERVALS`] of that and may then move its groups, so
/// a live node stops them well before (#251).
const FENCE_INTERVALS: u32 = 10;
const _: () = assert!(2 * FENCE_INTERVALS as u64 <= FORGET_INTERVALS);

/// How often a node checks whether to fence itself.
const CHECK_FENCE_EVERY: Duration = Duration::from_secs(1);

/// Who this node is and how it holds and claims leases.
#[derive(Clone, Debug)]
pub struct AgentConfig {
    /// This node's name in the leases it writes and in `nodes`. Each running
    /// agent needs its own.
    pub node_id: String,
    pub lease: LeaseTiming,
    /// How it claims when no assignment says otherwise.
    pub placement: FirstClaimWins,
    /// The longest a free workload is left to the node it is assigned to
    /// while a scheduler runs.
    pub assignment_bound: Duration,
    /// The longest a free workload waits for a healthy scheduler to read its
    /// spec and assign it.
    pub assignment_grace: Duration,
    /// The longest a group member is left unclaimed for its group's
    /// placement, from when this node saw the whole group admitted.
    pub group_bound: Duration,
    /// How often this node appends its facts for the scheduler when they
    /// have not changed.
    pub facts_every: Duration,
    /// How long a held workload may keep failing on a transient error, with
    /// no progress in between, before the node records it as degraded and
    /// releases the lease. At least the lease TTL, or zero for never.
    pub stuck_after: Duration,
    /// How long the node leaves a workload it released that way to other
    /// nodes before it claims it again.
    pub degraded_backoff: Duration,
    /// The broker token of admission's credential, which admission's
    /// projector writes `sys.specs` with. The node's own token when left
    /// out. A node runs admission only with a control plane token too.
    pub admission_token: Option<TokenSource>,
    /// The namespace whose admission decides this node's workloads, where it
    /// isn't this namespace's own (NineLives' decision 0036): every spec
    /// here then runs only if a decision there accepted exactly it for this
    /// namespace.
    pub admission_namespace: Option<String>,
    /// The other namespaces whose specs this node's projector writes, when it
    /// holds admission and admission decides for them too (0036), with
    /// admission's credential.
    pub admission_for: Vec<String>,
    /// The labels an operator gives this node, such as its failure domain
    /// (#100). The node adds its instruction set as `arch`.
    pub labels: Labels,
    /// Which workloads it claims (#395): with `system`, only admission and
    /// the scheduler, whatever an assignment says.
    pub claims: Claims,
    /// Where Wasm runs (#379).
    pub workers: Workers,
}

/// Where a node runs Wasm (#379).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Workers {
    /// In the agent's process.
    #[default]
    Off,
    /// In a worker process that holds no credentials: the `felixd` binary
    /// the agent runs, as `felixd worker`. Not sandboxed yet.
    On {
        /// The bound on nanoseconds per unit of fuel that a call's deadline
        /// assumes: a call that may spend `f` fuel is given `4 × f ×
        /// ns_per_fuel`, and at least 5 s.
        ns_per_fuel: u64,
        /// Whether the node refuses to start, and refuses a worker, unless
        /// the worker applies `no_new_privs`, seccomp and Landlock
        /// (`--workers required`).
        required: bool,
    },
}

/// The engine of a node that runs Wasm in workers. It starts one worker
/// first, to say what of the sandbox this machine gives, or with
/// `required`, to refuse to start without all of it.
async fn workers(ns_per_fuel: u64, required: bool) -> Result<Engine> {
    let exe = std::env::current_exe().context("finding this binary to run workers")?;
    let engine = Engine::pooled(&exe, ns_per_fuel, required);
    let sandbox = engine
        .try_worker()
        .await
        .context("starting a worker to check its sandbox")?
        .unwrap_or_default();
    let missing = sandbox.missing();
    if missing.is_empty() {
        tracing::info!("workloads run in sandboxed worker processes, one per key");
    } else {
        tracing::warn!(
            ?missing,
            "workloads run in worker processes, one per key, without all of the sandbox; \
             --workers required refuses to start without it"
        );
    }
    Ok(engine)
}

/// The bound on nanoseconds per unit of fuel a node assumes when none is set.
pub const DEFAULT_WORKER_NS_PER_FUEL: u64 = crate::engine::DEFAULT_NS_PER_FUEL;

/// Admission's credential on a node that holds it: what admission's
/// projector writes `sys.specs` and `workloads` and creates streams with.
struct AdmissionCredential {
    settings: Settings,
    felix: Felix,
    /// The other namespaces whose specs the projector writes (0036).
    others: Vec<String>,
}

struct Node {
    felix: Felix,
    /// Where admission was bootstrapped on `sys.specs`, as found.
    gate: Gate,
    /// Admission's credential, on a node that has a control plane token. A
    /// node without one leaves admission to the others.
    projector: Option<Arc<AdmissionCredential>>,
    modules: Modules,
    node_id: String,
    timing: LeaseTiming,
    max_workloads: usize,
    placement: Box<dyn Placement>,
    /// Workloads this node holds or is claiming.
    held: AtomicUsize,
    /// Notified when a workload ends here, so a full node looks again.
    room: Notify,
    random: AtomicU64,
    mark_reads: drain::MarkReads,
    /// One permit per claim under way; see [`CLAIMS_AT_ONCE`].
    claims: Semaphore,
    /// How this node's renewals are doing. New claims wait while they are slow.
    strain: Strain,
    /// Whether this node can reach Felix (#99).
    reach: Reach,
    standing: Standing,
    assignments: Assignments,
    facts_every: Duration,
    stuck_after: Duration,
    degraded_backoff: Duration,
    /// What this node last read of each assignee's `nodes` entry.
    entries: std::sync::Mutex<HashMap<String, Entry>>,
    /// For each workload this node let go for a return, the
    /// `wl.scheduler.out` offset of the record it let go for. It lets go once
    /// per record, so a node that is sent a workload back and does not claim
    /// it costs one move, not a move every time another node claims it.
    let_go: std::sync::Mutex<HashMap<String, u64>>,
    /// The determinism ABI this node implements (#62). It runs no workload
    /// pinned to another.
    abi: String,
    /// Its labels, its instruction set among them (#100). It runs no
    /// workload whose spec lists a label it lacks.
    labels: Labels,
    /// Which workloads it claims (#395). It runs no other.
    claimable: Claims,
    /// The cores and memory it found when it started.
    resources: Resources,
    /// The machine it runs on, from the kernel's boot id (#82).
    machine: Option<String>,
}

/// What this node says about itself in its facts and `nodes` entry.
struct Standing {
    /// Whether this node is marked in `drains`, as last read.
    draining: watch::Sender<bool>,
    /// Whether that mark means the node to come back (#82). Set before
    /// `draining`, so the first draining fact says so.
    returning: AtomicBool,
    /// Tasks between their read of the drain mark and the end of their
    /// lease claim. A claim that read the mark before it was written can
    /// still land, so the node says it is draining only when this is 0.
    claiming: AtomicUsize,
    /// The workloads this node holds.
    holding: std::sync::Mutex<BTreeSet<String>>,
    /// The workloads this node let go while marked, since the mark was set:
    /// what its facts say it is to be given back when the mark means it to
    /// come back (#82). A workload is added before it leaves `holding`, so
    /// a fact that reads `holding` first finds it in one or the other.
    drained: std::sync::Mutex<BTreeSet<String>>,
    /// What the claim of each held workload names, once it is on the
    /// output stream. Set after the workload is in `holding` and taken out
    /// before it leaves.
    held_at: std::sync::Mutex<BTreeMap<String, HeldClaim>>,
    /// Pending alarm deadlines for workloads this node holds, once each has
    /// resumed, in microseconds since the Unix epoch (#456).
    alarms: std::sync::Mutex<BTreeMap<String, u64>>,
    /// The workloads this node met a record on that its build cannot read,
    /// while a node whose build reads more was up (#65): its facts say it
    /// leaves them, so the scheduler gives them to another node.
    leaves: std::sync::Mutex<BTreeSet<String>>,
    /// How many group members this node holds or waits to claim. While any
    /// is, it appends facts whether or not a scheduler is wanted (#271), so
    /// a fence lifts only on a fact that landed.
    group_members: watch::Sender<usize>,
    /// It cannot read its drain mark, so it claims nothing.
    blocked: AtomicBool,
    /// Notified when what this node writes to `nodes` should change now.
    announce_now: Notify,
    /// Notified when a held workload's pending alarm changed; throttled in
    /// `announce` so rapid alarm resets do not hammer the `nodes` cache.
    alarm_changed: Notify,
    /// The nonce this node's facts carry until the scheduler answers it, or
    /// 0 once it has. Set at start and on every lift of a drain: until then
    /// the scheduler's last fact of this node may say it is draining, and a
    /// group move made on that fact may be missing from this node's view.
    relist: AtomicU64,
    /// The next nonce. It starts from the clock so a restarted agent does
    /// not reuse one an earlier run left on `wl.scheduler.out`.
    next_relist: AtomicU64,
    /// Bumped on every change of `draining` or `fenced`, so a claim decided
    /// before a drain and lift, or a fence and its end, is not made on that
    /// decision.
    drain_changes: AtomicU64,
    /// No fact of this node has landed for [`FENCE_INTERVALS`]: it runs and
    /// claims no group member.
    fenced: watch::Sender<bool>,
    /// When a fact of this node last landed.
    facts_from: std::sync::Mutex<tokio::time::Instant>,
}

impl Standing {
    fn new() -> Standing {
        let seed = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos() as u64
            | 1;
        Standing {
            draining: watch::channel(false).0,
            returning: AtomicBool::new(false),
            claiming: AtomicUsize::new(0),
            holding: std::sync::Mutex::new(BTreeSet::new()),
            drained: std::sync::Mutex::new(BTreeSet::new()),
            held_at: std::sync::Mutex::new(BTreeMap::new()),
            alarms: std::sync::Mutex::new(BTreeMap::new()),
            leaves: std::sync::Mutex::new(BTreeSet::new()),
            group_members: watch::channel(0).0,
            blocked: AtomicBool::new(false),
            announce_now: Notify::new(),
            alarm_changed: Notify::new(),
            relist: AtomicU64::new(seed),
            next_relist: AtomicU64::new(seed.wrapping_add(1).max(1)),
            drain_changes: AtomicU64::new(0),
            fenced: watch::channel(false).0,
            facts_from: std::sync::Mutex::new(tokio::time::Instant::now()),
        }
    }

    /// Updates the pending alarm deadline reported for held workload `id` and
    /// wakes `announce` if it changed (#456).
    fn set_alarm(&self, id: &str, due: Option<u64>) {
        let mut alarms = self.alarms.lock().unwrap_or_else(|e| e.into_inner());
        let changed = match due {
            Some(due) => alarms.insert(id.to_owned(), due) != Some(due),
            None => alarms.remove(id).is_some(),
        };
        drop(alarms);
        if changed {
            self.alarm_changed.notify_one();
        }
    }

    /// Pending alarm deadlines for workloads this node currently holds (#456).
    fn alarms(&self) -> BTreeMap<String, u64> {
        let mut alarms = self
            .alarms
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone();
        let holding = self.holding.lock().unwrap_or_else(|e| e.into_inner());
        alarms.retain(|id, _| holding.contains(id));
        alarms
    }

    /// Notes that a fact of this node landed at `at`.
    fn facts_due_from(&self, at: tokio::time::Instant) {
        let mut from = self.facts_from.lock().unwrap_or_else(|e| e.into_inner());
        *from = (*from).max(at);
    }

    /// Fences this node once no fact of it has landed for `bound`
    /// as of `now`, and ends the fence once one has. A fence takes a new
    /// relist nonce: the scheduler may forget this node meanwhile and move
    /// its groups, so a record that places a member here is trusted again
    /// only once the scheduler has answered a fact sent after it. Returns
    /// whether it changed.
    fn check_fence(&self, now: tokio::time::Instant, bound: Duration) -> bool {
        let from = *self.facts_from.lock().unwrap_or_else(|e| e.into_inner());
        let fence = now.saturating_duration_since(from) > bound;
        self.fenced.send_if_modified(|now| {
            if *now == fence {
                return false;
            }
            if fence {
                let next = self.next_relist.fetch_add(1, Ordering::SeqCst).max(1);
                self.relist.store(next, Ordering::SeqCst);
            }
            self.drain_changes.fetch_add(1, Ordering::SeqCst);
            *now = fence;
            true
        })
    }

    /// Sets `draining`. Lifting a drain takes a new relist nonce before
    /// anything can see the lift. Returns whether it changed.
    fn set_draining(&self, marked: bool) -> bool {
        // Held across the change, so a workload let go as it happens is
        // counted for the mark it was let go under.
        let mut drained = self.drained.lock().unwrap_or_else(|e| e.into_inner());
        self.draining.send_if_modified(|now| {
            if *now == marked {
                return false;
            }
            drained.clear();
            if !marked {
                let next = self.next_relist.fetch_add(1, Ordering::SeqCst).max(1);
                self.relist.store(next, Ordering::SeqCst);
            }
            self.drain_changes.fetch_add(1, Ordering::SeqCst);
            *now = marked;
            true
        })
    }

    /// How often `draining` has changed, for [`Standing::drained_since`].
    fn drain_changes(&self) -> u64 {
        self.drain_changes.load(Ordering::SeqCst)
    }

    /// Whether `draining` has changed since [`Standing::drain_changes`]
    /// said `decided`.
    fn drained_since(&self, decided: u64) -> bool {
        self.drain_changes() != decided
    }

    /// Whether this node has been relisted: `holds` says whether its view
    /// holds the scheduler's answer to the nonce. Clears the nonce once it
    /// has, unless a new lift replaced it meanwhile.
    fn relisted(&self, holds: impl FnOnce(u64) -> bool) -> bool {
        let relist = self.relist.load(Ordering::SeqCst);
        relist == 0
            || (holds(relist)
                && self
                    .relist
                    .compare_exchange(relist, 0, Ordering::SeqCst, Ordering::SeqCst)
                    .is_ok())
    }

    /// The scheduler takes a draining fact as proof that the node claims
    /// nothing it does not list. So, as in `announce`, draining is read
    /// before the claims under way and said only when there are none, and
    /// what it holds is read last: a won claim is named before it ends.
    ///
    /// Every held name is listed: the scheduler ends its hold on a member a
    /// fact omits. A `Holds` is only made under a `Slot`, so the names stay
    /// within `max_workloads`, which `check_fact_fits` sizes the record for.
    fn fact(
        &self,
        node_id: &str,
        facts_every: Duration,
        max_workloads: usize,
        held: &AtomicUsize,
    ) -> NodeFact {
        let marked = *self.draining.borrow();
        let draining = marked && self.claiming.load(Ordering::SeqCst) == 0;
        // Read after the mark: a lift takes its nonce before it shows.
        let relist = match marked {
            true => 0,
            false => self.relist.load(Ordering::SeqCst),
        };
        // Read before `holding`, so every claim named is of a held workload.
        let mut held_at = self
            .held_at
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone();
        let holding: BTreeSet<String> = self
            .holding
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .iter()
            .cloned()
            .collect();
        held_at.retain(|id, _| holding.contains(id));
        let returning = draining && self.returning.load(Ordering::SeqCst);
        // Read after `holding`. Within `max_workloads` with what it holds:
        // nothing is claimed while marked, so the two are at most what it
        // held when the mark was set.
        let drained: BTreeSet<String> = match returning {
            true => self
                .drained
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .iter()
                .filter(|id| !holding.contains(*id))
                .take(max_workloads.saturating_sub(holding.len()))
                .cloned()
                .collect(),
            false => BTreeSet::new(),
        };
        // Within `max_workloads` with the two above. A workload this node
        // leaves holds none of its places, so the set can be larger; the
        // rest are left to the scheduler's next look and to the bound on
        // how long other nodes wait for an assignee.
        let room = max_workloads.saturating_sub(holding.len() + drained.len());
        let leaves: BTreeSet<String> = self
            .leaves
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .iter()
            .filter(|id| !holding.contains(*id))
            .take(room)
            .cloned()
            .collect();
        NodeFact {
            node: node_id.to_owned(),
            every_ms: u64::try_from(facts_every.as_millis()).unwrap_or(u64::MAX),
            max_workloads,
            held: held.load(Ordering::SeqCst),
            holding,
            draining,
            blocked: self.blocked.load(Ordering::SeqCst),
            relist,
            assignments: None,
            held_at,
            returning,
            reads: Some(node::READS),
            drained,
            leaves,
            abi: Some(faults::abi()),
            serves: faults::serves(),
            // Set by the caller, which knows the node's labels and resources.
            labels: Labels::new(),
            claims: Claims::All,
            resources: Resources::default(),
            machine: None,
        }
    }
}

/// A held workload's claim, named in this node's facts while this lives.
struct HeldAt<'a>(&'a Standing, String);

impl<'a> HeldAt<'a> {
    fn start(standing: &'a Standing, id: &str, claim: HeldClaim) -> HeldAt<'a> {
        let mut held_at = standing.held_at.lock().unwrap_or_else(|e| e.into_inner());
        held_at.insert(id.to_owned(), claim);
        HeldAt(standing, id.to_owned())
    }
}

impl Drop for HeldAt<'_> {
    fn drop(&mut self) {
        let mut held_at = self.0.held_at.lock().unwrap_or_else(|e| e.into_inner());
        held_at.remove(&self.1);
    }
}

/// A `nodes` entry as read: its version, when that version was first read,
/// and when it was last read.
struct Entry {
    version: u64,
    since: tokio::time::Instant,
    read: tokio::time::Instant,
}

/// A workload this node holds, named in its facts while this lives.
struct Holds<'a>(&'a Standing, String);

impl<'a> Holds<'a> {
    fn start(standing: &'a Standing, id: &str) -> Holds<'a> {
        let mut holding = standing.holding.lock().unwrap_or_else(|e| e.into_inner());
        holding.insert(id.to_owned());
        Holds(standing, id.to_owned())
    }
}

impl Drop for Holds<'_> {
    fn drop(&mut self) {
        {
            let mut drained = self.0.drained.lock().unwrap_or_else(|e| e.into_inner());
            if *self.0.draining.borrow() {
                drained.insert(self.1.clone());
            }
        }
        let mut holding = self.0.holding.lock().unwrap_or_else(|e| e.into_inner());
        holding.remove(&self.1);
    }
}

/// A workload this node leaves to a node whose build reads more, named in
/// its facts while this lives.
struct Leaves<'a>(&'a Standing, String);

impl<'a> Leaves<'a> {
    fn start(standing: &'a Standing, id: &str) -> Leaves<'a> {
        let mut leaves = standing.leaves.lock().unwrap_or_else(|e| e.into_inner());
        leaves.insert(id.to_owned());
        Leaves(standing, id.to_owned())
    }
}

impl Drop for Leaves<'_> {
    fn drop(&mut self) {
        let mut leaves = self.0.leaves.lock().unwrap_or_else(|e| e.into_inner());
        leaves.remove(&self.1);
    }
}

/// A group member's task, counted in [`Standing::group_members`] from before
/// its first claim until it ends, holding or not.
struct GroupMember<'a>(&'a Standing);

impl<'a> GroupMember<'a> {
    fn start(standing: &'a Standing) -> GroupMember<'a> {
        standing.group_members.send_modify(|n| *n += 1);
        GroupMember(standing)
    }
}

impl Drop for GroupMember<'_> {
    fn drop(&mut self) {
        self.0.group_members.send_modify(|n| *n -= 1);
    }
}

/// What the leases watch last said about one workload's lease.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Seen {
    Unknown,
    /// Deleted.
    Free,
    /// Written, expiring at this broker time (0 is never).
    Held {
        expires_at_millis: u64,
    },
}

/// A workload this agent is trying to claim or running.
struct Task {
    stop: watch::Sender<bool>,
    handle: JoinHandle<()>,
    spec: WorkloadSpec,
}

/// Refuses a configuration the node cannot run with.
fn check(config: &AgentConfig) -> Result<()> {
    labels::validate_given(&config.labels)?;
    // With no label of its own to be placed on, the node would claim every
    // workload, which is not what an operator keeping it for one tenant
    // means (ninelives#348).
    anyhow::ensure!(
        config.claims != Claims::Labelled || !config.labels.is_empty(),
        "--claims labelled needs at least one --label: the node claims only workloads placed on its labels"
    );
    let discovered = resources::discover();
    felixd_core::schedule::check_fact_fits_with_resources(
        &config.node_id,
        config.placement.max_workloads,
        &faults::serves(),
        &labels::of_node(&config.labels),
        &discovered,
    )?;
    anyhow::ensure!(
        config.lease.ttl >= MIN_TTL,
        "the lease TTL must be at least {} ms",
        MIN_TTL.as_millis()
    );
    // A workload failing for less than a lease TTL may only be waiting out
    // a broker that is changing leader. Zero turns the bound off.
    anyhow::ensure!(
        config.stuck_after.is_zero() || config.stuck_after >= config.lease.ttl,
        "--stuck-after-ms ({} ms) must be 0 or at least the lease TTL ({} ms)",
        config.stuck_after.as_millis(),
        config.lease.ttl.as_millis()
    );
    Ok(())
}

async fn connect_with_retry<T, F, Fut>(
    mut shutdown: Pin<&mut impl Future<Output = ()>>,
    budget: Duration,
    delay: Duration,
    mut connect: F,
) -> Result<Option<T>>
where
    F: FnMut() -> Fut,
    Fut: Future<Output = Result<T>>,
{
    let deadline = tokio::time::Instant::now() + budget;
    let mut attempt = 0u32;
    loop {
        attempt += 1;
        let Some(outcome) = unless(shutdown.as_mut(), connect()).await else {
            return Ok(None);
        };
        match outcome {
            Ok(client) => return Ok(Some(client)),
            Err(error) => {
                let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
                if remaining.is_zero() {
                    return Err(error);
                }
                tracing::warn!(attempt, %error, "cannot reach Felix yet, retrying startup connect");
                let wait = delay.min(remaining);
                if unless(shutdown.as_mut(), tokio::time::sleep(wait))
                    .await
                    .is_none()
                {
                    return Ok(None);
                }
            }
        }
    }
}

/// Runs until `shutdown` completes, then releases the leases it holds.
pub async fn run(
    settings: &Settings,
    config: AgentConfig,
    shutdown: impl Future<Output = ()>,
) -> Result<()> {
    check(&config)?;
    if config.lease.ttl < lease::TOKENS_FROM_TTL {
        tracing::warn!(
            ttl_ms = config.lease.ttl.as_millis(),
            "leases this short carry no lease token, so holders write a workload's streams with the node's own token, which a namespace set up by `felixd init` without --grant-wide-publish does not allow"
        );
    }
    let seed = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos() as u64
        ^ (u64::from(std::process::id()) << 32);
    tokio::pin!(shutdown);
    let projector = match &settings.controlplane_token {
        Some(_) => {
            let mut settings = settings.clone();
            if let Some(token) = config.admission_token {
                settings.token = token;
            }
            let Some(felix) =
                connect_with_retry(shutdown.as_mut(), STARTUP_CONNECT_WAIT, RETRY_DELAY, || {
                    Felix::connect(&settings)
                })
                .await?
            else {
                return Ok(());
            };
            let others = config.admission_for.clone();
            Some(Arc::new(AdmissionCredential {
                settings,
                felix,
                others,
            }))
        }
        None => None,
    };
    let Some(felix) =
        connect_with_retry(shutdown.as_mut(), STARTUP_CONNECT_WAIT, RETRY_DELAY, || {
            Felix::connect(settings)
        })
        .await?
    else {
        return Ok(());
    };
    // Another namespace's admission decides this one's workloads (0036).
    let elsewhere = match &config.admission_namespace {
        Some(namespace) => Some(Elsewhere {
            felix: felix.beside(namespace)?,
            namespace: settings.namespace.clone(),
        }),
        None => None,
    };
    let engine = match config.workers {
        Workers::Off => Engine::new()?,
        Workers::On {
            ns_per_fuel,
            required,
        } => workers(ns_per_fuel, required).await?,
    };
    let node = Arc::new(Node {
        felix,
        gate: Gate::new(elsewhere),
        projector,
        modules: Modules::new(engine),
        node_id: config.node_id,
        timing: config.lease,
        max_workloads: config.placement.max_workloads,
        placement: Box::new(Scheduled {
            fallback: config.placement,
            bound: config.assignment_bound,
            grace: config.assignment_grace,
            group_bound: config.group_bound,
        }),
        held: AtomicUsize::new(0),
        room: Notify::new(),
        random: AtomicU64::new(seed | 1),
        mark_reads: drain::MarkReads::default(),
        claims: Semaphore::new(CLAIMS_AT_ONCE),
        strain: Strain::default(),
        reach: Reach::default(),
        standing: Standing::new(),
        assignments: Assignments::new(),
        facts_every: config.facts_every,
        stuck_after: config.stuck_after,
        degraded_backoff: config.degraded_backoff,
        entries: std::sync::Mutex::new(HashMap::new()),
        let_go: std::sync::Mutex::new(HashMap::new()),
        abi: faults::abi(),
        labels: labels::of_node(&config.labels),
        claimable: config.claims,
        resources: resources::discover(),
        machine: resources::machine(),
    });
    if let Some(services) = crate::executor::services::configured() {
        crate::executor::families::start(services);
    }
    tracing::info!(
        node = %node.node_id,
        abi = %node.abi,
        serves = ?node.serves(),
        labels = ?node.labels,
        cores = ?node.resources.cores,
        memory_bytes = ?node.resources.memory_bytes,
        numa_nodes = ?node.resources.numa_nodes,
        accelerators = ?node.resources.accelerators,
        machine = ?node.machine,
        "agent started"
    );
    let presence = tokio::spawn({
        let node = node.clone();
        async move {
            tokio::join!(
                announce(node.clone()),
                follow_drain(node.clone()),
                assignments::follow(&node.felix, &node.assignments),
                write_facts(node.clone()),
                fence_self(node.clone()),
                watch_reach(node.clone()),
            );
        }
    });
    let mut tasks: HashMap<String, Task> = HashMap::new();
    let mut seen: HashMap<String, watch::Sender<Seen>> = HashMap::new();
    // The caches may not exist yet on a new cluster; `felixd run` creates them.
    let opened = async {
        let leases = reopen(&node, names::LEASES, Duration::ZERO).await;
        (
            leases,
            reopen(&node, names::WORKLOADS, Duration::ZERO).await,
        )
    };
    let Some((mut leases, mut watch)) = unless(shutdown.as_mut(), opened).await else {
        return shut_down(&node, presence, tasks).await;
    };
    // Set while a new watch is redelivering the current workloads.
    let mut redelivery: Option<Redelivery> = None;
    let mut probe = tokio::time::interval(PROBE_WATCHES_EVERY);
    probe.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    // A family's kinds changing (#382) reads every workload again, so one
    // whose kind appeared is claimed and one whose kind went is let go.
    let mut kinds = crate::executor::families::changes();
    loop {
        let mut kinds_changed = false;
        let item = tokio::select! {
            // A lease change waiting to be read comes before a workload, so a
            // new task starts from the lease as it is.
            biased;
            () = &mut shutdown => return shut_down(&node, presence, tasks).await,
            item = leases.recv() => {
                match item {
                    Some(CacheWatchItem::Change(change)) => {
                        if change.value.is_some() || !faults::ignore_lease_delete() {
                            note_lease(&node, &mut seen, change);
                        }
                    }
                    // A new watch redelivers every live lease.
                    _ => match unless(shutdown.as_mut(), reopen(&node, names::LEASES, RETRY_DELAY)).await {
                        Some(opened) => leases = opened,
                        None => return shut_down(&node, presence, tasks).await,
                    },
                }
                continue;
            }
            item = watch.recv() => item,
            _ = kinds.changed() => {
                kinds.mark_unchanged();
                kinds_changed = true;
                None
            }
            _ = probe.tick() => {
                if !node.felix.watch_answers(&leases, names::LEASES, PROBE_WATCHES_EVERY).await {
                    tracing::warn!(cache = names::LEASES, "the watched broker does not answer, watching again");
                    match unless(shutdown.as_mut(), reopen(&node, names::LEASES, Duration::ZERO)).await {
                        Some(opened) => leases = opened,
                        None => return shut_down(&node, presence, tasks).await,
                    }
                }
                if node.felix.watch_answers(&watch, names::WORKLOADS, PROBE_WATCHES_EVERY).await {
                    continue;
                }
                tracing::warn!(cache = names::WORKLOADS, "the watched broker does not answer, watching again");
                None
            }
        };
        let reopen_after = match item {
            Some(CacheWatchItem::Change(change)) => {
                match faults::drop_watch(&change.key, change.value.is_some()) {
                    Some(gap) => gap,
                    None => {
                        let (id, offset) = (change.key.clone(), change.offset);
                        let switch = change.value.as_deref();
                        if !faults::facts_switch(&node.node_id, &change.key, switch) {
                            apply(&node, &mut tasks, &mut seen, change.key, change.value);
                        }
                        if let Some(r) = redelivery.as_mut()
                            && r.note(&id, offset)
                        {
                            prune(&node, &mut tasks, &r.seen);
                            redelivery = None;
                        }
                        continue;
                    }
                }
            }
            // The watch ended; open a new one, which delivers every current
            // workload again.
            None if kinds_changed => FAMILY_WRITES,
            Some(CacheWatchItem::Lagged { .. } | CacheWatchItem::ShardMoved(_)) | None => {
                RETRY_DELAY
            }
        };
        drop(watch);
        match unless(
            shutdown.as_mut(),
            reopen(&node, names::WORKLOADS, reopen_after),
        )
        .await
        {
            Some(opened) => watch = opened,
            None => return shut_down(&node, presence, tasks).await,
        }
        redelivery = match watch.retained_count() {
            Some(count) => Some(Redelivery::new(count, watch.resume_offset())),
            None => {
                tracing::warn!("the new watch did not say how many workloads it redelivers");
                None
            }
        };
        if let Some(r) = redelivery.as_ref().filter(|r| r.done()) {
            prune(&node, &mut tasks, &r.seen);
            redelivery = None;
        }
    }
}

/// Runs `work` unless `shutdown` completes first.
async fn unless<T>(
    shutdown: Pin<&mut impl Future<Output = ()>>,
    work: impl Future<Output = T>,
) -> Option<T> {
    tokio::select! {
        biased;
        () = shutdown => None,
        done = work => Some(done),
    }
}

async fn shut_down(
    node: &Node,
    presence: JoinHandle<()>,
    tasks: HashMap<String, Task>,
) -> Result<()> {
    presence.abort();
    stop_all(tasks).await;
    // Bounded: on a new cluster `nodes` may not exist, and the delete would
    // wait for it.
    let delete = node.felix.cache_delete(names::NODES, &node.node_id);
    let _ = tokio::time::timeout(RELEASE_WITHIN, delete).await;
    Ok(())
}

async fn reopen(node: &Node, cache: &str, delay: Duration) -> ClusterCacheWatch {
    tokio::time::sleep(delay).await;
    loop {
        match tokio::time::timeout(OPEN_WATCH_WITHIN, node.felix.watch_retained(cache)).await {
            Ok(Ok(watch)) => return watch,
            Ok(Err(error)) => tracing::warn!(cache, %error, "could not watch, retrying"),
            Err(_) => tracing::warn!(cache, "opening a watch timed out, retrying"),
        }
        tokio::time::sleep(RETRY_DELAY).await;
    }
}

fn note_lease(node: &Node, seen: &mut HashMap<String, watch::Sender<Seen>>, change: CacheChange) {
    if change.key == names::SCHEDULER {
        let expires = change.value.is_some().then_some(change.expires_at_millis);
        node.assignments.set_holder(expires);
    }
    let now = match change.value {
        Some(_) => Seen::Held {
            expires_at_millis: change.expires_at_millis,
        },
        None => Seen::Free,
    };
    seen_for(seen, &change.key).send_replace(now);
}

fn seen_for<'a>(
    seen: &'a mut HashMap<String, watch::Sender<Seen>>,
    id: &str,
) -> &'a watch::Sender<Seen> {
    seen.entry(id.to_owned())
        .or_insert_with(|| watch::channel(Seen::Unknown).0)
}

/// Writes this node to `nodes` every TTL/3 with a TTL, so the entry goes
/// away soon after the node does.
async fn announce(node: Arc<Node>) {
    let mut checked_machine = false;
    let mut kinds = crate::executor::families::changes();
    loop {
        // Draining is read before the claims under way, so a claim that
        // starts after both reads finds the mark itself.
        let draining = *node.standing.draining.borrow();
        let info = NodeInfo {
            machine: node.machine.clone(),
            version: env!("CARGO_PKG_VERSION").to_owned(),
            max_workloads: node.max_workloads,
            held: node.held.load(Ordering::Relaxed),
            draining: (draining && node.standing.claiming.load(Ordering::SeqCst) == 0)
                .then(|| node.mark_reads.nonce())
                .flatten(),
            blocked: node.standing.blocked.load(Ordering::SeqCst),
            assignments: node.assignments.read_to(),
            abi: Some(node.abi.clone()),
            serves: node.serves(),
            labels: node.labels.clone(),
            claims: node.claimable,
            reads: node::READS,
            resources: node.resources.clone(),
            alarms: node.standing.alarms(),
        };
        let put = node
            .felix
            .cache_put_ttl(
                names::NODES,
                &node.node_id,
                Bytes::from(info.encode()),
                node.timing.ttl_millis(),
            )
            .await;
        node.reach.note(&put);
        match put {
            Err(error) => tracing::warn!(%error, "could not write this node to nodes"),
            Ok(_) if !checked_machine => {
                checked_machine = true;
                warn_of_shared_machine(&node).await;
            }
            Ok(_) => {}
        }
        tokio::select! {
            () = tokio::time::sleep(node.timing.renew_after()) => {}
            () = node.standing.announce_now.notified() => {}
            // A held workload's alarm changed (#456): written soon, and at
            // most a few times a second while alarms keep moving.
            () = node.standing.alarm_changed.notified() => {
                tokio::time::sleep(ALARM_WRITES).await;
            }
            // A family's kinds changed (#382): written now, and at most once
            // a second while they keep changing.
            _ = kinds.changed() => {
                kinds.mark_unchanged();
                tokio::time::sleep(FAMILY_WRITES).await;
            }
        }
    }
}

/// The least time between two writes of a node's entry for a change of a
/// family's kinds.
const FAMILY_WRITES: Duration = Duration::from_secs(1);
/// The least time between two writes of a node's entry for a change of a held
/// workload's pending alarm (#456).
const ALARM_WRITES: Duration = Duration::from_millis(250);

/// Warns, once its own entry is written, of any other node up on this
/// machine (#82): one machine is one failure domain, however many agents it
/// runs, so the operator runs one agent on it. It only warns: a node
/// restarted under a new id finds its old entry up until it expires, and
/// that must not stop it.
async fn warn_of_shared_machine(node: &Node) {
    if node.machine.is_none() {
        return;
    }
    let entries = match node.felix.entries(names::NODES).await {
        Ok(entries) => entries,
        Err(error) => {
            tracing::debug!(%error, "could not read nodes to look for another agent on this machine");
            return;
        }
    };
    let others: Vec<String> = entries
        .iter()
        .filter(|(id, _)| *id != node.node_id)
        .filter_map(|(id, value)| Some((id, NodeInfo::decode(value).ok()?)))
        .filter(|(_, info)| info.machine == node.machine)
        .map(|(id, _)| id.clone())
        .collect();
    if !others.is_empty() {
        tracing::warn!(
            others = ?others,
            "another node is up on this machine: agents on one machine are one failure domain, so run one agent per machine"
        );
    }
}

/// Reads this node's drain mark every [`READ_DRAIN_EVERY`]. The tasks of the
/// workloads it holds stop and release their leases when it is set, and
/// nothing is claimed until it is lifted.
async fn follow_drain(node: Arc<Node>) {
    let mut failing = false;
    loop {
        let read = {
            let _waiting = node.reach.waiting();
            node.mark_reads.marked(&node.felix, &node.node_id).await
        };
        match read {
            Ok(marked) => {
                node.reach.answered();
                failing = false;
                let returning = marked && node.mark_reads.returning();
                node.standing.returning.store(returning, Ordering::SeqCst);
                note_drain(&node, marked && !faults::miss_drain_marks());
            }
            // Keeps what it last read. Logged once per run of failures.
            Err(error) if !std::mem::replace(&mut failing, true) => {
                node.reach.missed();
                tracing::warn!(error = %format!("{error:#}"), "{CANNOT_READ_MARK}");
            }
            Err(_) => node.reach.missed(),
        }
        // A claim reads the mark too, so a node that cannot read it says it
        // takes no work, and nobody waits for it.
        if node.standing.blocked.swap(failing, Ordering::SeqCst) != failing {
            node.standing.announce_now.notify_one();
        }
        tokio::time::sleep(READ_DRAIN_EVERY).await;
    }
}

/// Appends this node's facts for the scheduler while one runs or this node
/// has a group member to hold or claim: every `facts_every`, and soon after what it holds
/// or whether it can take work changes.
async fn write_facts(node: Arc<Node>) {
    let fact = || {
        // So a node relisted with no group member to claim stops asking.
        node.relisted();
        let mut fact = node.standing.fact(
            &node.node_id,
            node.facts_every,
            node.max_workloads,
            &node.held,
        );
        fact.assignments = node.assignments.read_to();
        fact.labels = node.labels.clone();
        fact.claims = node.claimable;
        fact.resources = node.resources.clone();
        fact.machine = node.machine.clone();
        fact
    };
    let landed = || {
        node.reach.answered();
        node.standing.facts_due_from(tokio::time::Instant::now());
    };
    assignments::write_facts(
        &node.felix,
        &node.assignments,
        node.standing.group_members.subscribe(),
        node.facts_every,
        fact,
        landed,
    )
    .await;
}

/// Fences this node while none of its facts land (see [`FENCE_INTERVALS`]):
/// the tasks of its group members stop and release their leases, and it
/// claims no group member until a fact lands. The clock never pauses, not
/// even for a scheduler stop: a node with a member appends facts through
/// a stop, so only a node whose facts do not land can be forgotten while it
/// runs one, and that node has fenced first (#271).
async fn fence_self(node: Arc<Node>) {
    let bound = fence_bound(node.facts_every);
    loop {
        let now = tokio::time::Instant::now();
        if node.standing.check_fence(now, bound) {
            let members = *node.standing.group_members.borrow();
            match *node.standing.fenced.borrow() {
                true if members > 0 => tracing::warn!(
                    ?bound,
                    "no fact of this node has landed: releasing its group members"
                ),
                true => tracing::debug!(?bound, "no fact of this node has landed: fenced"),
                false => tracing::info!("a fact of this node landed again"),
            }
        }
        tokio::time::sleep(CHECK_FENCE_EVERY).await;
    }
}

/// Says when this node can't reach Felix and when it can again: a local
/// node state, on its metrics and in its log, since it can't write it to
/// Felix (#99). Its holders pause on their own clocks, and it claims again
/// once Felix answers, so this marks nothing failed.
async fn watch_reach(node: Arc<Node>) {
    let within = node.timing.stop_after();
    let every = reach::CHECK_EVERY.min(within / 4);
    loop {
        match node.reach.check(tokio::time::Instant::now(), within) {
            Some(reach::Change::Degraded { silent }) => {
                metrics::node_degraded(true);
                tracing::warn!(
                    ?silent,
                    "degraded: this node can't reach Felix, so the workloads it holds are \
                     paused; it claims again once Felix answers"
                );
            }
            Some(reach::Change::Back { after }) => {
                metrics::node_degraded(false);
                tracing::info!(?after, "Felix answers this node again: no longer degraded");
            }
            None => {}
        }
        tokio::time::sleep(every).await;
    }
}

/// How long a node runs its group members with no fact landing: at least
/// [`FENCE_INTERVALS`], and one slow append more where that is shorter, but
/// never past half the forget window.
fn fence_bound(every: Duration) -> Duration {
    let floor = assignments::WITHIN + CHECK_FENCE_EVERY;
    let most = every.saturating_mul((FORGET_INTERVALS / 2) as u32);
    floor.clamp(every.saturating_mul(FENCE_INTERVALS), most)
}

const CANNOT_READ_MARK: &str = "could not read this node's drain mark, claiming nothing \
                                until it can (a node needs read on the drains cache)";

fn note_drain(node: &Node, marked: bool) {
    if node.standing.set_draining(marked) {
        match marked {
            true => tracing::info!("draining: releasing every lease and claiming nothing"),
            false => tracing::info!("no longer draining"),
        }
        node.standing.announce_now.notify_one();
    }
    metrics::draining(marked);
}

/// A task between its read of the drain mark and the end of its claim.
struct ClaimUnderWay<'a>(&'a Standing);

impl<'a> ClaimUnderWay<'a> {
    fn start(standing: &'a Standing) -> ClaimUnderWay<'a> {
        standing.claiming.fetch_add(1, Ordering::SeqCst);
        ClaimUnderWay(standing)
    }
}

impl Drop for ClaimUnderWay<'_> {
    fn drop(&mut self) {
        if self.0.claiming.fetch_sub(1, Ordering::SeqCst) == 1 && *self.0.draining.borrow() {
            self.0.announce_now.notify_one();
        }
    }
}

/// What a new watch has redelivered. Its retained values come before any
/// live change and it says how many there are, so once they are all in, a
/// workload with a task that is not among them was deleted or stopped while
/// no watch was open.
#[derive(Debug)]
pub(crate) struct Redelivery {
    remaining: u64,
    live_from: u64,
    seen: HashSet<String>,
}

impl Redelivery {
    pub(crate) fn new(retained: u64, live_from: u64) -> Redelivery {
        Redelivery {
            remaining: retained,
            live_from,
            seen: HashSet::new(),
        }
    }

    /// Notes a change at cache offset `offset`. Returns whether every
    /// retained value is now in.
    pub(crate) fn note(&mut self, key: &str, offset: u64) -> bool {
        self.seen.insert(key.to_owned());
        if offset < self.live_from {
            self.remaining = self.remaining.saturating_sub(1);
        }
        // A live change also means the retained ones are done.
        self.done() || offset >= self.live_from
    }

    pub(crate) fn done(&self) -> bool {
        self.remaining == 0
    }
}

/// Stops the tasks of workloads not in `current`.
fn prune(node: &Node, tasks: &mut HashMap<String, Task>, current: &HashSet<String>) {
    if !current.contains(names::SCHEDULER) {
        node.assignments.set_scheduler(false);
    }
    tasks.retain(|id, task| {
        let keep = current.contains(id);
        if !keep {
            node.assignments.set_declared(id, None);
            tracing::info!(workload = %id, "gone while the watch was closed, stopping");
            let _ = task.stop.send(true);
        }
        keep
    });
}

async fn stop_all(tasks: HashMap<String, Task>) {
    let mut handles = Vec::new();
    for (_, task) in tasks {
        let _ = task.stop.send(true);
        handles.push(task.handle);
    }
    for mut handle in handles {
        if tokio::time::timeout(RELEASE_WITHIN, &mut handle)
            .await
            .is_err()
        {
            handle.abort();
        }
    }
}

fn apply(
    node: &Arc<Node>,
    tasks: &mut HashMap<String, Task>,
    seen: &mut HashMap<String, watch::Sender<Seen>>,
    id: String,
    value: Option<Bytes>,
) {
    let spec = value.map(|v| WorkloadSpec::decode(&v));
    let wanted = match spec {
        Some(Ok(spec)) if spec.state == WorkloadState::Running => Some(spec),
        Some(Err(error)) => {
            tracing::error!(workload = %id, %error, "ignoring an unreadable spec");
            None
        }
        _ => None,
    };
    if id == names::SCHEDULER {
        node.assignments.set_scheduler(wanted.is_some());
    }
    // Admission's decisions reach sys.specs only through a node that can
    // create the streams they name.
    let wanted = wanted.filter(|_| {
        let able = id != names::ADMISSION || node.projector.is_some();
        if !able {
            tracing::info!("leaving admission to nodes with a control plane token");
        }
        able
    });
    node.assignments
        .set_declared(&id, wanted.as_ref().and_then(|s| s.group.clone()));
    // After the group is declared: a member pinned to another determinism
    // ABI still counts toward its group, though this node never runs it
    // (#62).
    let wanted = wanted.filter(|spec| {
        let runs = spec.runs_on(&node.abi);
        if !runs {
            tracing::info!(
                workload = %id,
                pinned = spec.abi.as_deref().unwrap_or_default(),
                abi = %node.abi,
                "leaving a workload pinned to another determinism ABI to nodes that implement it"
            );
        }
        runs
    });
    // Nor does it run one that binds an effect kind its executor does not
    // perform: a request of that kind would be answered that no executor
    // performs it, and the workload's history would keep the answer (#71).
    let wanted = wanted.filter(|spec| {
        let served = spec.served_by(&node.serves()) || faults::claims_any_effects();
        if !served {
            tracing::info!(
                workload = %id,
                bound = ?spec.bound_kinds(),
                serves = ?node.serves(),
                "leaving a workload that binds an effect kind this node does not perform \
                 to nodes that perform it"
            );
        }
        served
    });
    // Nor one whose spec lists a label this node lacks: the operator placed
    // it on nodes that have them (#100).
    let wanted = wanted.filter(|spec| {
        let placed = spec.placed_on(&node.labels);
        if !placed {
            tracing::info!(
                workload = %id,
                on = ?spec.on,
                labels = ?node.labels,
                "leaving a workload placed on labels this node lacks to nodes that have them"
            );
        }
        placed
    });
    // Nor a user workload on a node that claims system workloads only: the
    // operator keeps this machine for the control plane (#395). Nor, on a
    // node that claims what is placed on its labels, a workload placed
    // elsewhere: the operator keeps this machine for one tenant (ninelives#348).
    let wanted = wanted.filter(|spec| {
        let takes = node.claimable.takes(&id, Some(&spec.on), &node.labels);
        if !takes {
            tracing::debug!(
                workload = %id,
                claims = node.claimable.name(),
                "leaving a workload to other nodes: this node does not claim it"
            );
        }
        takes
    });
    // Nor one whose spec needs a record level its build does not read: it
    // would ignore what the spec asks for, or refuse records the workload
    // writes (#65).
    let wanted = wanted.filter(|spec| {
        let read = spec.read_by(node::READS);
        if !read {
            tracing::info!(
                workload = %id,
                needs = spec.reads,
                reads = node::READS,
                "leaving a workload whose spec needs a record level this build does not read \
                 to nodes that read it"
            );
        }
        read
    });
    if let Some(task) = tasks.get(&id) {
        // A changed spec restarts the task, which resumes under it.
        if !task.handle.is_finished() && wanted.as_ref() == Some(&task.spec) {
            return;
        }
        let _ = task.stop.send(true);
        tasks.remove(&id);
    }
    if let Some(spec) = wanted {
        let (stop, stopped) = watch::channel(false);
        let lease = seen_for(seen, &id).subscribe();
        let handle = tokio::spawn(own(node.clone(), id.clone(), spec.clone(), lease, stopped));
        tasks.insert(id, Task { stop, handle, spec });
    }
}

/// Claims the workload whenever its lease is free and runs it while the claim
/// holds, until `stop` is set or the workload fails or needs an operator.
async fn own(
    node: Arc<Node>,
    id: String,
    spec: WorkloadSpec,
    mut lease: watch::Receiver<Seen>,
    mut stop: watch::Receiver<bool>,
) {
    // Before anything that can claim: a member waiting on a fence needs a
    // fact to land to lift it, and its node writes facts only while counted.
    let _member = spec
        .group
        .is_some()
        .then(|| GroupMember::start(&node.standing));
    // What is found before the lease claim. It is recorded under a claim, so
    // that the record is fenced like a failure and the other nodes skip the
    // workload instead of finding the same thing.
    let Some(mut pending) = before_claim(&node, &id, &spec, &mut stop).await else {
        return;
    };
    // Until when this node leaves the workload alone after releasing it for
    // being stuck. Kept here, so a new spec record, which restarts the task,
    // gives the workload a fresh start.
    let mut backoff: Option<tokio::time::Instant> = None;
    let mut losses = Losses::default();
    loop {
        if let Some(until) = backoff.take() {
            tokio::select! {
                () = tokio::time::sleep_until(until) => {}
                _ = stop.wait_for(|stop| *stop) => return,
            }
        }
        let Some((authority, decided)) = node
            .wait_for_chance(
                &id,
                spec.record,
                spec.group.as_ref(),
                Needs::of(&id, &spec),
                &mut lease,
                &mut stop,
            )
            .await
        else {
            return;
        };
        match recorded_end(&node.felix, &id, &spec).await {
            Ok(Some(OnStream::NeedsOperator(reason))) => {
                tracing::error!(workload = %id, %reason, "the output stream records that the workload needs an operator, not running it");
                let _ = stop.wait_for(|stop| *stop).await;
                return;
            }
            Ok(Some(OnStream::Failed(failure))) => {
                tracing::error!(workload = %id, reason = %failure.detail, "the output stream records that the workload failed, not running it");
                if !while_failed(&node.felix, &id, &spec, &mut stop).await {
                    return;
                }
                continue;
            }
            Ok(None) => {}
            Err(error) => {
                tracing::warn!(workload = %id, error = %format!("{error:#}"), "could not read the output stream");
                if !pause(&mut stop).await {
                    return;
                }
                continue;
            }
        }
        // Before the lease claim, so a spec every node refuses does not
        // take an epoch on each of them. The runner looks again after its
        // claim is on the stream. A node with a problem to record looks too:
        // a stale one must not record over a later spec.
        match specs::refuse_stale_or_foreign(&node.felix, &id, &spec, None).await {
            Ok(()) => {}
            Err(error) => {
                if let Some(problem) = error.downcast_ref::<NeedsOperator>() {
                    if !recordable(&spec, problem) {
                        needs_operator(&id, problem, &mut stop).await;
                        return;
                    }
                    pending.get_or_insert_with(|| problem.clone());
                } else {
                    tracing::warn!(workload = %id, error = %format!("{error:#}"), "could not read the output stream");
                    if !pause(&mut stop).await {
                        return;
                    }
                    continue;
                }
            }
        }
        let precompiled = if pending.is_none() {
            match check_modules(&node, &id, &spec, &mut stop).await {
                None => return,
                Some(Ok(compiled)) => compiled,
                Some(Err(problem)) => {
                    if !recordable(&spec, &problem) {
                        needs_operator(&id, &problem, &mut stop).await;
                        return;
                    }
                    pending = Some(problem);
                    HashMap::new()
                }
            }
        } else {
            HashMap::new()
        };
        // The streams are read before a permit is taken: a read can wait
        // out READY_WITHIN on a stream that is not served yet (a failover),
        // and a few of those must not starve every other claim. The floor
        // is read again once the claim has won, which is fast by then.
        let probed_tail = std::sync::Mutex::new(None);
        let probe = written_epoch(&node.felix, &id, &spec.output, &probed_tail);
        let ready = tokio::select! {
            ready = after_ready(&node.claims, probe) => ready,
            _ = stop.wait_for(|stop| *stop) => return,
        };
        let permit = match ready {
            (Ok(_), permit) => node.calm_claim(permit).await,
            (Err(error), _) => {
                tracing::warn!(workload = %id, error = %format!("{error:#}"), "could not read the output stream");
                if !pause(&mut stop).await {
                    return;
                }
                continue;
            }
        };
        // Someone may have claimed it while this node waited.
        if lease.has_changed().unwrap_or(false) {
            continue;
        }
        let slot = Slot::take(&node);
        if slot.is_none() {
            continue;
        }
        // Read again here: the last regular read can be a second old, or
        // much older in a process that was stopped.
        let under_way = ClaimUnderWay::start(&node.standing);
        match node.mark_reads.marked(&node.felix, &node.node_id).await {
            // A drain and lift since the decision: the scheduler may have
            // moved the workload's group on the draining fact (#256, #257).
            Ok(false) if node.standing.drained_since(decided) => {
                continue;
            }
            Ok(false) if spec.group.is_some() && *node.standing.fenced.borrow() => {
                continue;
            }
            Ok(false) => {}
            Ok(true) => {
                note_drain(&node, true);
                continue;
            }
            Err(error) => {
                tracing::debug!(workload = %id, error = %format!("{error:#}"), "{CANNOT_READ_MARK}");
                drop(under_way);
                drop(slot);
                drop(permit);
                if !pause(&mut stop).await {
                    return;
                }
                continue;
            }
        }
        faults::after_drain_read().await;
        let output_tail = std::sync::Mutex::new(None);
        // A copy's epochs are above those of its seed's requests (#480).
        let seeded = spec.start_from.as_ref().map_or(0, Seed::epoch_floor);
        let floor = async {
            written_epoch(&node.felix, &id, &spec.output, &output_tail)
                .await
                .map(|epoch| epoch.max(seeded))
        };
        let tokens = node.timing.ttl >= lease::TOKENS_FROM_TTL;
        let claimed =
            lease::claim(&node.felix, &node.node_id, &id, node.timing, tokens, floor).await;
        node.reach.note(&claimed);
        let mut failed = false;
        let mut newer = false;
        let mut other_abi = false;
        // A lease it won is in the cache, and named in its facts, before the
        // node can say it is draining.
        let named = matches!(claimed, Ok(Some(_))).then(|| Holds::start(&node.standing, &id));
        drop(under_way);
        drop(permit);
        match claimed {
            Ok(Some(mut held)) => {
                metrics::claim(Claim::Won);
                let won_at = tokio::time::Instant::now();
                let holding = metrics::Holding::start(&metrics::workload(&id));
                let _named = named;
                tracing::info!(workload = %id, epoch = held.epoch, "claimed");
                let claim_from = output_tail.lock().unwrap_or_else(|e| e.into_inner()).take();
                let run = Run {
                    spec: &spec,
                    claim_from,
                    pending: pending.as_ref(),
                    authority,
                    precompiled,
                };
                let projecting = (id == names::ADMISSION)
                    .then(|| node.projector.clone())
                    .flatten()
                    .map(|credential| {
                        let (stop_projecting, stopped) = watch::channel(false);
                        let task = tokio::spawn(async move {
                            let AdmissionCredential {
                                settings,
                                felix,
                                others,
                            } = &*credential;
                            // And the copy of Felix's revocations that
                            // admission reads beside its requests (#394).
                            tokio::join!(
                                admission::project(felix, settings, others, stopped.clone()),
                                revocations::copy(felix, settings, stopped),
                            );
                        });
                        (stop_projecting, task)
                    });
                let ended = run_held(&node, &id, run, &mut held, &mut stop).await;
                losses.held(won_at.elapsed(), node.timing);
                if let Some((stop_projecting, task)) = projecting {
                    let _ = stop_projecting.send(true);
                    let _ = task.await;
                }
                drop(holding);
                match ended {
                    Ended::Stopped => {
                        lease::release(&node.felix, &held).await;
                        return;
                    }
                    // The failure is on the output stream, which is all
                    // that keeps it: the spec stays `running` (#238). So the
                    // task waits below rather than ending, until the spec
                    // changes or goes.
                    Ended::Failed => {
                        metrics::failed();
                        lease::release(&node.felix, &held).await;
                        tracing::info!(workload = %id, "failed, not running it until its spec changes");
                        failed = true;
                    }
                    Ended::NeedsOperator(problem) => {
                        lease::release(&node.felix, &held).await;
                        needs_operator(&id, &problem, &mut stop).await;
                        return;
                    }
                    // Released at once rather than left to expire, so the
                    // next node need not wait out the TTL.
                    Ended::Drained => {
                        metrics::handoff(Handoff::Drained);
                        lease::release(&node.felix, &held).await;
                        tracing::info!(workload = %id, "released for the drain");
                    }
                    // The node it goes back to claims it at once, and this
                    // node leaves it to that node as to any assignee that
                    // takes work.
                    Ended::Returned { offset } => {
                        metrics::handoff(Handoff::Returned);
                        lease::release(&node.felix, &held).await;
                        node.let_go
                            .lock()
                            .unwrap_or_else(|e| e.into_inner())
                            .insert(id.clone(), offset);
                        tracing::info!(workload = %id, "released: the scheduler sent it back to the node it was drained from");
                    }
                    Ended::Fenced => {
                        metrics::handoff(Handoff::Lost);
                        lease::release(&node.felix, &held).await;
                        tracing::warn!(workload = %id, "released: this node's facts are not landing");
                    }
                    Ended::Degraded { class } => {
                        metrics::degraded(class);
                        metrics::handoff(Handoff::Degraded);
                        lease::release(&node.felix, &held).await;
                        tracing::warn!(workload = %id, %class, backoff = ?node.degraded_backoff, "released after being stuck, leaving it to other nodes");
                        backoff = Some(tokio::time::Instant::now() + node.degraded_backoff);
                    }
                    Ended::Lost => {
                        metrics::handoff(Handoff::Lost);
                        backoff = Some(node.after_loss(&mut losses));
                    }
                    Ended::Newer { reason, ahead } => {
                        metrics::handoff(Handoff::Newer);
                        lease::release(&node.felix, &held).await;
                        tracing::warn!(workload = %id, %reason, ahead = %listed(&ahead), "released: a newer build wrote a record this build does not read, leaving it to a node that reads more");
                        newer = true;
                    }
                    Ended::OtherAbi { reason } => {
                        metrics::handoff(Handoff::Abi);
                        lease::release(&node.felix, &held).await;
                        tracing::info!(workload = %id, %reason, "released: leaving it to a node of that ABI");
                        other_abi = true;
                    }
                }
            }
            Ok(None) => metrics::claim(Claim::Contended),
            Err(error) => {
                metrics::claim(Claim::Error);
                tracing::warn!(workload = %id, error = %format!("{error:#}"), "claim failed");
                backoff = Some(node.after_loss(&mut losses));
            }
        }
        drop(slot);
        // Without its slot, so the wait takes none of this node's room.
        if newer {
            let _leaves = Leaves::start(&node.standing, &id);
            if !while_ahead(&node.felix, &id, node.timing.ttl, &mut stop).await {
                return;
            }
            continue;
        }
        if other_abi {
            let _leaves = Leaves::start(&node.standing, &id);
            let own = faults::abi();
            if !while_other_abi(&node.felix, &id, &spec, &own, node.timing.ttl, &mut stop).await {
                return;
            }
            continue;
        }
        if failed {
            if !while_failed(&node.felix, &id, &spec, &mut stop).await {
                return;
            }
            continue;
        }
        // Gives the watch time to deliver the lease that refused us.
        tokio::select! {
            () = tokio::time::sleep(RETRY_DELAY.min(node.timing.renew_after())) => {}
            _ = stop.wait_for(|stop| *stop) => return,
        }
    }
}

/// The check before any claim: the spec record. `None` means stop;
/// `Some(problem)` is a problem to record under a claim, if any.
async fn before_claim(
    node: &Node,
    id: &str,
    spec: &WorkloadSpec,
    stop: &mut watch::Receiver<bool>,
) -> Option<Option<NeedsOperator>> {
    let found = async {
        // The spec record first, so a spec admission did not accept costs no
        // module fetch or compile. Only a spec in the history runs, so check
        // and replay see what ran.
        let past_tail_until = tokio::time::Instant::now() + RECORD_WAIT;
        loop {
            let Err(error) = specs::check_record(&node.felix, &node.gate, id, spec).await else {
                return Some(None);
            };
            if let Some(problem) = error.downcast_ref::<NeedsOperator>() {
                return Some(Some(problem.clone()));
            }
            if let Some(past) = error.downcast_ref::<specs::PastTail>()
                && tokio::time::Instant::now() >= past_tail_until
            {
                let problem = NeedsOperator::new(OperatorReason::SpecUnrecorded, past.to_string());
                return Some(Some(problem));
            }
            tracing::warn!(workload = %id, error = %format!("{error:#}"), "could not read the spec record");
            if !pause(stop).await {
                return None;
            }
        }
    };
    match found.await? {
        Some(problem) if !recordable(spec, &problem) => {
            needs_operator(id, &problem, stop).await;
            None
        }
        found => Some(found),
    }
}

/// Checks and compiles every module `spec` will run right before claiming it,
/// returning the live handles so the claim that wins reuses the worker process
/// instead of dropping and recompiling it. `None` means stop.
async fn check_modules(
    node: &Node,
    id: &str,
    spec: &WorkloadSpec,
    stop: &mut watch::Receiver<bool>,
) -> Option<Result<HashMap<String, Compiled>, NeedsOperator>> {
    // A module missing for this long is not a stale read.
    let missing_until = tokio::time::Instant::now() + RECORD_WAIT;
    loop {
        let mut compiled = HashMap::new();
        let mut missing = None;
        // A module it should change to is the change's problem, not its own.
        for module in spec.modules_run() {
            if compiled.contains_key(module) {
                continue;
            }
            let key = felixd_core::worker::Key::of(id, spec, module);
            match node.modules.compiled(&node.felix, module, &key).await {
                Ok(found) => {
                    compiled.insert(module.to_owned(), found);
                }
                Err(error) => {
                    missing = Some(error);
                    break;
                }
            }
        }
        let Some(error) = missing else {
            return Some(Ok(compiled));
        };
        if let Some(problem) = error.downcast_ref::<NeedsOperator>() {
            return Some(Err(problem.clone()));
        }
        // The runner fails the workload for a module it cannot load.
        if !error.is::<ModuleMissing>() {
            return Some(Ok(HashMap::new()));
        }
        if tokio::time::Instant::now() >= missing_until {
            let problem = NeedsOperator::new(OperatorReason::ModuleMissing, error.to_string());
            return Some(Err(problem));
        }
        tracing::warn!(workload = %id, %error, "waiting for the module");
        if !pause(stop).await {
            return None;
        }
    }
}

/// Whether `problem` is written to the output stream. A record names the
/// spec record, so a spec with none cannot have one. A stale spec is this
/// node's alone, and its watch restarts it once it catches up.
fn recordable(spec: &WorkloadSpec, problem: &NeedsOperator) -> bool {
    // An unadmitted spec is not recorded either: recording takes a claim on
    // the output stream, and a spec admission did not accept must not leave
    // a claim that check, replay and later specs would read as its lineage.
    spec.record.is_some()
        && problem.reason != OperatorReason::SpecStale
        && problem.reason != OperatorReason::SpecUnadmitted
}

/// What the last record on the output stream ends for this spec, which no
/// node runs again until the spec changes.
enum OnStream {
    /// Why the spec record this spec comes from needs an operator.
    NeedsOperator(String),
    /// Why the workload failed under this spec's cache version.
    Failed(Failure),
}

/// Whether the last record on the output stream says that the spec record
/// this spec comes from needs an operator, or that the workload failed under
/// this spec. Only a spec change, which is a new spec record and a new cache
/// version, or removing the workload clears either, except that a record
/// that an input was unreadable is passed over once
/// ([`output_log::passes_over`]).
async fn recorded_end(felix: &Felix, id: &str, spec: &WorkloadSpec) -> Result<Option<OnStream>> {
    let Some(record) = spec.record else {
        return Ok(None);
    };
    let tail = felix.tail(&spec.output).await?;
    let Some(last) = felix.last_record(&spec.output, tail).await? else {
        return Ok(None);
    };
    if let Some(parked) = status::parked(&last.payload, record) {
        // A build that reads more may get past an input an earlier one
        // could not read: run it once more (#65).
        if output_log::passes_over(felix, &spec.output, &last, record).await? {
            return Ok(None);
        }
        return Ok(Some(OnStream::NeedsOperator(parked.reason)));
    }
    let failed = crate::ps::failure_in(felix, id, spec, &last.payload).await?;
    Ok(failed.map(OnStream::Failed))
}

/// The nodes that are up and whose build reads above this one's level, as
/// id and version (#65).
async fn ahead(felix: &Felix) -> Result<Vec<(String, String)>> {
    let entries = felix.entries(names::NODES).await?;
    Ok(node::ahead(
        entries
            .iter()
            .map(|(id, value)| (id.as_str(), value.as_ref())),
        node::READS,
    ))
}

/// The nodes `nodes`, as id and version, for a log line.
fn listed(nodes: &[(String, String)]) -> String {
    let named: Vec<String> = nodes
        .iter()
        .map(|(node, version)| format!("{node} ({version})"))
        .collect();
    named.join(", ")
}

/// Waits, checking every `every`, while a node whose build reads more than
/// this one's is up, for the workload `id` this node leaves to such a node.
/// Returns `false` to stop, `true` once none is: the node then claims the
/// workload again and ends it as its own build would. A read of `nodes`
/// that fails counts as one still up.
async fn while_ahead(
    felix: &Felix,
    id: &str,
    every: Duration,
    stop: &mut watch::Receiver<bool>,
) -> bool {
    loop {
        tokio::select! {
            () = tokio::time::sleep(every) => {}
            _ = stop.wait_for(|stop| *stop) => return false,
        }
        match ahead(felix).await {
            Ok(ahead) if ahead.is_empty() => {
                tracing::info!(workload = %id, "no node that reads more is up, taking the workload back");
                return true;
            }
            Ok(_) => {}
            Err(error) => {
                tracing::warn!(workload = %id, error = %format!("{error:#}"), "could not read nodes to find one that reads more");
            }
        }
    }
}

/// Waits, checking every `every`, while the input the workload `id` resumes
/// at runs under another determinism ABI than `own`, this build's (#62).
/// That is the input after its latest snapshot, which across a switch a
/// holder of the ABI before writes just before the switch. Returns `false`
/// to stop, `true` once it runs under `own`, or under none: the node then
/// claims the workload again. A read that fails counts as no change.
async fn while_other_abi(
    felix: &Felix,
    id: &str,
    spec: &WorkloadSpec,
    own: &str,
    every: Duration,
    stop: &mut watch::Receiver<bool>,
) -> bool {
    let stream = names::snapshot_stream(id);
    loop {
        tokio::select! {
            () = tokio::time::sleep(every) => {}
            _ = stop.wait_for(|stop| *stop) => return false,
        }
        let latest = async {
            let tail = felix.tail(&stream).await?;
            snapshots::latest(felix, &stream, tail)
                .await
                .map_err(snapshots::ReadError::into_anyhow)
        };
        match latest.await {
            Ok(latest) => {
                let next = latest
                    .snapshot
                    .map_or(0, |s| s.taken().header.input_offset + 1);
                if spec.runs_at(next, own) {
                    tracing::info!(workload = %id, input = next, "the workload resumes under this build's ABI, taking it back");
                    return true;
                }
            }
            Err(error) => {
                tracing::debug!(workload = %id, error = %format!("{error:#}"), "could not read the snapshot stream");
            }
        }
    }
}

/// Waits while the output stream records that the workload failed under
/// `spec`. Returns `false` to stop, `true` once the failure no longer holds:
/// the spec was written again, with the same value, at a later version.
async fn while_failed(
    felix: &Felix,
    id: &str,
    spec: &WorkloadSpec,
    stop: &mut watch::Receiver<bool>,
) -> bool {
    loop {
        tokio::select! {
            () = tokio::time::sleep(FAILED_LOOK_EVERY) => {}
            _ = stop.wait_for(|stop| *stop) => return false,
        }
        match recorded_end(felix, id, spec).await {
            Ok(Some(OnStream::Failed(_))) => {}
            Ok(_) => return true,
            Err(error) => {
                tracing::debug!(workload = %id, error = %format!("{error:#}"), "could not read the output stream");
            }
        }
    }
}

/// Waits a moment before trying again. `false` means stop.
async fn pause(stop: &mut watch::Receiver<bool>) -> bool {
    tokio::select! {
        () = tokio::time::sleep(RETRY_DELAY) => true,
        _ = stop.wait_for(|stop| *stop) => false,
    }
}

/// Logs that the workload needs an operator and waits for its spec to
/// change or go, which restarts or stops the task.
async fn needs_operator(id: &str, problem: &NeedsOperator, stop: &mut watch::Receiver<bool>) {
    metrics::needs_operator(problem.reason);
    tracing::error!(workload = %id, reason = %problem, "the workload needs an operator, not running it");
    let _ = stop.wait_for(|stop| *stop).await;
}

/// One of this node's `max_workloads` places, given back when dropped.
struct Slot<'a>(&'a Node);

impl<'a> Slot<'a> {
    fn take(node: &'a Node) -> Option<Slot<'a>> {
        node.held
            .fetch_update(Ordering::SeqCst, Ordering::SeqCst, |held| {
                node.placement.has_room(held).then_some(held + 1)
            })
            .ok()
            .map(|_| Slot(node))
    }
}

impl Drop for Slot<'_> {
    fn drop(&mut self) {
        self.0.held.fetch_sub(1, Ordering::SeqCst);
        self.0.room.notify_waiters();
    }
}

/// How a [`wait_or_change`] ended.
#[derive(Debug, PartialEq, Eq)]
enum Paused {
    Elapsed,
    /// The lease or the assignments changed: someone may have claimed the
    /// workload, or an assignment landed that changes who should.
    Changed,
    Stop,
}

async fn wait_or_change(
    delay: Duration,
    lease: &mut watch::Receiver<Seen>,
    assignments: &mut watch::Receiver<u64>,
    stop: &mut watch::Receiver<bool>,
) -> Paused {
    tokio::select! {
        () = tokio::time::sleep(delay) => Paused::Elapsed,
        _ = lease.changed() => Paused::Changed,
        _ = assignments.changed() => Paused::Changed,
        _ = stop.wait_for(|stop| *stop) => Paused::Stop,
    }
}

/// The placement record for a claim won at `epoch` under `authority`.
fn placement_record(epoch: u64, authority: Authority) -> PlacementRecord {
    PlacementRecord { epoch, authority }
}

impl Node {
    /// The effect kinds its executor performs now: those it started with,
    /// and those each family's service says it performs (#382).
    /// It runs no workload that binds another kind.
    fn serves(&self) -> BTreeSet<String> {
        faults::serves()
    }

    /// Waits until the lease looks free, this node has room and the placement
    /// policy lets it claim, and returns the authority it claims under and
    /// the drain changes counted before the decision. `None` means stop.
    async fn wait_for_chance(
        &self,
        id: &str,
        record: Option<u64>,
        group: Option<&Group>,
        needs: Needs<'_>,
        lease: &mut watch::Receiver<Seen>,
        stop: &mut watch::Receiver<bool>,
    ) -> Option<(Authority, u64)> {
        let mut draining = self.standing.draining.subscribe();
        let mut fenced = self.standing.fenced.subscribe();
        let mut assignments = self.assignments.changes();
        // When this node first saw the workload free, whatever its
        // assignment, so assignments that keep changing cannot defer it for
        // longer than the bound.
        let mut free_since: Option<tokio::time::Instant> = None;
        // When the group of a member became complete in this node's view.
        let mut group_since: Option<tokio::time::Instant> = None;
        loop {
            if *draining.borrow_and_update() {
                tokio::select! {
                    _ = draining.wait_for(|draining| !*draining) => continue,
                    _ = stop.wait_for(|stop| *stop) => return None,
                }
            }
            if group.is_some() && *fenced.borrow_and_update() {
                tokio::select! {
                    _ = fenced.wait_for(|fenced| !*fenced) => continue,
                    _ = stop.wait_for(|stop| *stop) => return None,
                }
            }
            let wait = match *lease.borrow_and_update() {
                Seen::Unknown | Seen::Free => Duration::ZERO,
                Seen::Held { expires_at_millis } => {
                    self.timing.claim_wait(expires_at_millis, now_millis())
                }
            };
            if !wait.is_zero() {
                free_since = None;
                group_since = None;
                tokio::select! {
                    () = tokio::time::sleep(wait) => {}
                    _ = lease.changed() => continue,
                    _ = stop.wait_for(|stop| *stop) => return None,
                }
            }
            if let Some(freed) = freed_unless(&self.room, || {
                self.placement.has_room(self.held.load(Ordering::SeqCst))
            }) {
                tokio::select! {
                    () = freed => {}
                    () = tokio::time::sleep(self.timing.ttl) => {}
                    _ = stop.wait_for(|stop| *stop) => return None,
                }
                continue;
            }
            assignments.mark_unchanged();
            let since = *free_since.get_or_insert_with(tokio::time::Instant::now);
            // The group bound runs from the whole group admitted. While some
            // member is not, it runs from when this member was first seen
            // free, so a group that never completes is still released.
            let held = group.map(|group| {
                if self.assignments.complete(group) {
                    group_since.get_or_insert_with(tokio::time::Instant::now);
                } else {
                    group_since = None;
                }
                group_since.unwrap_or(since).elapsed()
            });
            let decided = self.standing.drain_changes();
            let assigned = self
                .assigned(id, record, group.zip(held), needs, since)
                .await;
            match self.placement.turn(id, &assigned, self.random()) {
                Turn::Claim(delay, authority) => {
                    match wait_or_change(delay, lease, &mut assignments, stop).await {
                        Paused::Elapsed => return Some((authority, decided)),
                        Paused::Changed => {}
                        Paused::Stop => return None,
                    }
                }
                Turn::Defer(left) => {
                    match wait_or_change(
                        left.min(CHECK_ASSIGNEE_EVERY),
                        lease,
                        &mut assignments,
                        stop,
                    )
                    .await
                    {
                        Paused::Stop => return None,
                        Paused::Elapsed | Paused::Changed => {}
                    }
                }
            }
        }
    }

    /// What this node knows of the free workload `id`'s assignment. `record`
    /// is the `sys.specs` offset of its spec, `needs` the ABI it is pinned
    /// to and the effect kinds it binds, and `since` when this node first
    /// saw it free.
    async fn assigned(
        &self,
        id: &str,
        record: Option<u64>,
        group: Option<(&Group, Duration)>,
        needs: Needs<'_>,
        since: tokio::time::Instant,
    ) -> Assigned {
        // A group member follows its group's record whatever the scheduler's
        // health, so the group does not split when the scheduler stops.
        let group = group.map(|(group, held)| GroupHold {
            placed: group_placed(&self.assignments, &self.standing, &self.node_id, id, group),
            held,
        });
        if !self.assignments.healthy(&self.timing, now_millis()) {
            return Assigned {
                group,
                ..Assigned::NONE
            };
        }
        let (placed, specs) = self.assignments.get(id);
        let to = match placed {
            None => AssignedTo::Nobody {
                decided: record.is_none_or(|record| specs > record),
            },
            Some(p) if p.node == self.node_id => AssignedTo::ThisNode {
                assignment: p.offset,
                scheduler_epoch: p.epoch,
            },
            Some(p) => AssignedTo::Elsewhere {
                assignee: self.assignee(&p.node, needs).await,
            },
        };
        Assigned {
            scheduler: true,
            to,
            waited: since.elapsed(),
            group,
        }
    }

    /// Whether this node's view holds the scheduler's answer to its relist
    /// nonce, so it holds every group move made on a fact of this node from
    /// before its last start or lift.
    fn relisted(&self) -> bool {
        relisted(&self.assignments, &self.standing, &self.node_id)
    }

    /// Whether `node`'s entry in `nodes` says it would claim one more
    /// workload with `needs`, and was rewritten lately: one whose build
    /// implements another ABI (#62), or whose executor does not perform a
    /// kind it binds (#71), never claims it, so nothing waits on it. A read does not give the entry's
    /// expiry, so freshness comes from its version: a node rewrites its
    /// entry every renewal interval, and one whose version has not changed
    /// for [`LeaseTiming::renewed_within`] since this node first read it
    /// counts as gone, well before its entry expires. Anything but
    /// [`Assignee::Coming`] means nothing waits on a node that may not come.
    async fn assignee(&self, node: &str, needs: Needs<'_>) -> Assignee {
        let read = self.felix.cache_get_versioned(names::NODES, node);
        let found = tokio::time::timeout(CHECK_ASSIGNEE_EVERY, read).await;
        let now = tokio::time::Instant::now();
        let mut entries = self.entries.lock().unwrap_or_else(|e| e.into_inner());
        // Nodes no assignment has named for a while are not kept.
        let forget = self.timing.ttl * 10;
        entries.retain(|_, e| now.duration_since(e.read) <= forget);
        let Ok(Ok(found)) = found else {
            return Assignee::Unreadable;
        };
        let Some(found) = found else {
            entries.remove(node);
            return Assignee::Unavailable;
        };
        let entry = entries.entry(node.to_owned()).or_insert(Entry {
            version: found.version,
            since: now,
            read: now,
        });
        if entry.version != found.version {
            entry.version = found.version;
            entry.since = now;
        }
        entry.read = now;
        if now.duration_since(entry.since) > self.timing.renewed_within() {
            return Assignee::Unavailable;
        }
        match NodeInfo::decode(&found.value) {
            Ok(info) if info.takes(needs) => Assignee::Coming,
            Ok(_) => Assignee::Unavailable,
            Err(_) => Assignee::Unreadable,
        }
    }

    /// Waits until the scheduler sends `id`, which this node holds, back to
    /// another node that drained meaning to come back (#82), or moves it to
    /// another node at a tick to even out load (#100), and returns the
    /// offset of the record that does. Only while the scheduler is healthy,
    /// that node's `nodes` entry says it takes work, of the workload's ABI
    /// where it is pinned to one (#62), performing the effect kinds it
    /// binds (#71) and with every label its spec lists (#100), and this node has not
    /// let the workload go for that record already. A group member is never
    /// sent back: a group moves only whole.
    async fn sent_back(&self, id: &str, needs: Needs<'_>) -> u64 {
        let mut changes = self.assignments.changes();
        loop {
            if self.assignments.healthy(&self.timing, now_millis()) {
                let (placed, _) = self.assignments.get(id);
                let to = placed.filter(|p| {
                    p.returning
                        && p.node != self.node_id
                        && self
                            .let_go
                            .lock()
                            .unwrap_or_else(|e| e.into_inner())
                            .get(id)
                            != Some(&p.offset)
                });
                if let Some(to) = to
                    && self.assignee(&to.node, needs).await == Assignee::Coming
                {
                    return to.offset;
                }
            }
            tokio::select! {
                changed = changes.changed() => {
                    if changed.is_err() {
                        tokio::time::sleep(CHECK_ASSIGNEE_EVERY).await;
                    }
                }
                () = tokio::time::sleep(CHECK_ASSIGNEE_EVERY) => {}
            }
        }
    }

    /// Waits for renewals that are not slow, or a renewal interval of
    /// waiting on them. A node keeps the leases it holds before it takes on
    /// more.
    async fn calm_claim<'a>(&self, permit: SemaphorePermit<'a>) -> SemaphorePermit<'a> {
        self.strain.calm(self.timing.renew_after()).await;
        permit
    }

    /// Counts one more loss, and says when to try again.
    fn after_loss(&self, losses: &mut Losses) -> tokio::time::Instant {
        tokio::time::Instant::now() + losses.lost(self.timing, self.random())
    }

    /// Uniform in `[0, 1)`, from an xorshift. It only spreads claims.
    fn random(&self) -> f64 {
        let mut x = self.random.load(Ordering::Relaxed);
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        self.random.store(x, Ordering::Relaxed);
        (x >> 11) as f64 / (1u64 << 53) as f64
    }
}

fn relisted(assignments: &Assignments, standing: &Standing, node_id: &str) -> bool {
    standing.relisted(|relist| assignments.relisted(node_id, relist))
}

/// Where the `group` record in this node's view places `member`. This is
/// the only place a group member is placed on this node.
fn group_placed(
    assignments: &Assignments,
    standing: &Standing,
    node_id: &str,
    member: &str,
    group: &Group,
) -> GroupPlaced {
    // The record and the relist answer come from one view: from two, an
    // old record placing the member here could pass on a newer view's
    // answer while that view moves the member away.
    let (placed, relisted) =
        assignments.group_placed(member, group, node_id, |holds| standing.relisted(holds));
    match placed {
        // Until relisted, a record placing the member here may be replaced
        // by one this view lacks, so it places nothing and the member waits
        // for the group bound at most (#256, #257).
        Some(p) if p.node == node_id && !relisted => GroupPlaced::Unplaced,
        Some(p) if p.node == node_id => GroupPlaced::ThisNode {
            assignment: p.offset,
            scheduler_epoch: p.epoch,
        },
        Some(_) => GroupPlaced::Elsewhere,
        None => GroupPlaced::Unplaced,
    }
}

/// Completes when a slot is freed, or `None` if `has_room`. It is registered
/// before `has_room` is asked, so a slot freed in between is not missed.
fn freed_unless(room: &Notify, has_room: impl FnOnce() -> bool) -> Option<Pin<Box<Notified<'_>>>> {
    let mut freed = Box::pin(room.notified());
    freed.as_mut().enable();
    (!has_room()).then_some(freed)
}

fn now_millis() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| u64::try_from(d.as_millis()).unwrap_or(u64::MAX))
}

/// Waits for `ready`, then for a free claim permit. The permit is taken
/// last so that a wait inside `ready` never holds one.
async fn after_ready<R>(
    claims: &Semaphore,
    ready: impl Future<Output = R>,
) -> (R, SemaphorePermit<'_>) {
    let ready = ready.await;
    let permit = claims
        .acquire()
        .await
        .expect("the claim semaphore is never closed");
    (ready, permit)
}

/// The larger epoch of the last records on the output and snapshot streams,
/// claims included, or 0 if they have none. A record that does not decode
/// counts as 0: the runner fails the workload for it, which only a holder may
/// do. The output stream's tail it read goes in `output_tail`, where the
/// holder writes its claim.
async fn written_epoch(
    felix: &Felix,
    id: &str,
    output: &str,
    output_tail: &std::sync::Mutex<Option<u64>>,
) -> Result<u64> {
    let last = async |stream: &str| -> Result<(u64, Option<Bytes>)> {
        let tail = felix.tail(stream).await?;
        Ok((
            tail,
            felix.last_record(stream, tail).await?.map(|r| r.payload),
        ))
    };
    let (tail, output) = last(output).await?;
    *output_tail.lock().unwrap_or_else(|e| e.into_inner()) = Some(tail);
    let output = output.map_or(0, |r| output::decode(&r).map_or(0, |r| r.epoch()));
    let snapshot = last(&names::snapshot_stream(id))
        .await?
        .1
        .map_or(0, |r| snapshot::decode(&r).map_or(0, |r| r.epoch()));
    Ok(output.max(snapshot))
}

enum Ended {
    Failed,
    Stopped,
    /// This node is draining. The workload stopped and the lease is to be
    /// released.
    Drained,
    /// This node is fenced and the workload is a group member. It stopped
    /// and the lease is to be released.
    Fenced,
    Lost,
    NeedsOperator(NeedsOperator),
    /// The workload stayed stuck on an error of this class. The lease is to
    /// be released, and the node leaves the workload alone for a while.
    Degraded {
        class: ErrorClass,
    },
    /// The scheduler sent the workload back to a node that drained meaning
    /// to come back, by its output at `offset`, and that node takes work.
    /// The workload stopped and the lease is to be released.
    Returned {
        offset: u64,
    },
    /// A record on one of its streams is of a version or kind this build
    /// does not know, and the nodes `ahead`, as id and version, read more.
    /// The lease is to be released, and the node leaves the workload to
    /// them while one is up.
    Newer {
        reason: String,
        ahead: Vec<(String, String)>,
    },
    /// The workload's next input runs under another determinism ABI than
    /// this build's (#62). The lease is to be released, and the node leaves
    /// the workload until its next input runs under its own.
    OtherAbi {
        reason: String,
    },
}

/// Runs the workload, and records its failure if it fails, while renewing the
/// lease, until `stop` is set. Renewing goes on until the failure is
/// recorded, so a slow write does not let the lease lapse with the workload
/// still `running`. It runs in its own task so that nothing the workload
/// does can delay it. `held` comes back with the version the last renewal
/// wrote, which a release needs.
async fn run_held(
    node: &Arc<Node>,
    id: &str,
    run: Run<'_>,
    held: &mut Held,
    stop: &mut watch::Receiver<bool>,
) -> Ended {
    let Run {
        spec,
        claim_from,
        pending,
        authority,
        precompiled,
    } = run;
    let holding = match &held.minted {
        Some(minted) => match node.felix.holding(id, minted.clone()).await {
            Ok(felix) => Some(felix),
            Err(error) => {
                tracing::warn!(workload = %id, error = %format!("{error:#}"), "could not write with the lease token; writing with the node's own token");
                None
            }
        },
        None => None,
    };
    metrics::hold(match holding {
        Some(_) => HolderToken::Lease,
        None => HolderToken::Node,
    });
    // The holder's writes to its own streams go with the lease token, when
    // it has one. Reads, and every other write, are the node's.
    let felix = holding.as_ref().unwrap_or(&node.felix);
    struct ClearAlarm<'a>(&'a Standing, String);
    impl Drop for ClearAlarm<'_> {
        fn drop(&mut self) {
            self.0.set_alarm(&self.1, None);
        }
    }
    let _clear_alarm = ClearAlarm(&node.standing, id.to_owned());
    let progress = Progress::with_alarm_observer({
        let node = node.clone();
        let id = id.to_owned();
        move |due| node.standing.set_alarm(&id, due)
    });
    held.step = Some(progress.step_handle());
    let (deadline, fence) = held.fence();
    let (confirmer, mut asks) = Confirmer::new();
    let (end_renewals, ended) = oneshot::channel::<()>();
    let mut renewals = AbortOnDrop(tokio::spawn({
        let (node, mut held) = (node.clone(), held.clone());
        async move {
            let lost = tokio::select! {
                lost = lease::hold(&node.felix, &mut held, &deadline, &mut asks, &node.strain, &node.reach) => Some(lost),
                _ = ended => None,
            };
            (held, lost)
        }
    }));
    let epoch = held.epoch;
    let mut draining = node.standing.draining.subscribe();
    let mut fenced = node.standing.fenced.subscribe();
    let workload_metrics = metrics::workload(id);
    let _sampler = workload_metrics.as_ref().map(|(w, shared)| {
        w.set_inputs(&spec.sources(), *shared);
        AbortOnDrop(tokio::spawn(sample_tails(node.clone(), w.clone())))
    });
    // Beside the work, with the node's own token: Felix grants a lease token
    // no cache's keys by prefix ([`views`]).
    let _view = spec.view.as_ref().map(|view| {
        AbortOnDrop(tokio::spawn(views::fold(
            node.felix.clone(),
            id.to_owned(),
            view.clone(),
            spec.output.clone(),
            None,
        )))
    });
    // Answers, each kept for the spec's `keep_s` (#457).
    let _answers = spec.answers.map(|answers| {
        AbortOnDrop(tokio::spawn(views::fold(
            node.felix.clone(),
            id.to_owned(),
            felixd_core::calls::ANSWER.to_owned(),
            spec.output.clone(),
            Some(answers.ttl_ms()),
        )))
    });
    // Beside the work, never before it: placement decides no output. Once
    // the claim is on the output stream, the node's facts name it too.
    let placing = async {
        progress.claim_on_stream().await;
        let _named = spec
            .record
            .map(|spec| HeldAt::start(&node.standing, id, HeldClaim { spec, epoch }));
        placement::record(
            felix,
            id,
            placement_record(epoch, authority),
            &fence,
            &progress,
        )
        .await
    };
    let work = async {
        if let Some(problem) = pending {
            drop(precompiled);
            return record_needs_operator(node, felix, id, spec, problem, &fence, &confirmer).await;
        }
        let retried = {
            // The claim record's tail is read once, so it is handed to each
            // attempt and taken back after, whatever the attempt returns.
            let claim_cell = std::sync::Mutex::new(claim_from);
            let precompiled_cell = std::sync::Mutex::new(precompiled);
            let (claim_from, precompiled_cell, fence, progress) =
                (&claim_cell, &precompiled_cell, &fence, &progress);
            let attempt = || async move {
                if faults::fail_workload() {
                    return Ok(Outcome::Failed("injected failure".to_owned()));
                }
                if faults::fail_transient() {
                    anyhow::bail!("injected: a transient failure");
                }
                let mut from = *claim_from.lock().unwrap_or_else(|e| e.into_inner());
                let precompiled = std::mem::take(
                    &mut *precompiled_cell.lock().unwrap_or_else(|e| e.into_inner()),
                );
                let ran = run_workload(
                    felix,
                    (&node.modules, precompiled),
                    id,
                    spec,
                    fence,
                    &mut from,
                    progress,
                )
                .await;
                *claim_from.lock().unwrap_or_else(|e| e.into_inner()) = from;
                ran
            };
            let retrying = |error: &anyhow::Error| {
                tracing::warn!(workload = %id, error = %format!("{error:#}"), "retrying");
                if let Some((w, _)) = &workload_metrics {
                    w.restarted();
                }
            };
            stuck::retry(node.stuck_after, RETRY_DELAY, progress, attempt, retrying).await
        };
        let outcome = match retried {
            Ok(outcome) => outcome,
            Err(error) => {
                let stuck = Release::Stuck(&error);
                return record_degraded(node, felix, id, spec, stuck, &fence, &confirmer).await;
            }
        };
        // The failure record's epoch. It is the later epoch found when epochs
        // went backwards, so it stays above every record before it and below
        // any claim taken after.
        let mut at_epoch = epoch;
        let mut class = ErrorClass::Poison;
        // A record a newer build may have written is left to a node whose
        // build reads more while one is up, rather than failed or stopped
        // for an operator on what that node may run (#65).
        let outcome = match outcome {
            Outcome::Newer { reason, otherwise } => match ahead(felix).await {
                Ok(ahead) if !ahead.is_empty() => return Ended::Newer { reason, ahead },
                Ok(_) => *otherwise,
                Err(error) => {
                    tracing::warn!(workload = %id, error = %format!("{error:#}"), "could not read nodes to find one that reads more");
                    return Ended::Lost;
                }
            },
            outcome => outcome,
        };
        let reason = match outcome {
            Outcome::Failed(message) => message,
            // Taken apart above. One inside another is never made.
            Outcome::Newer { reason, .. } => reason,
            Outcome::OtherAbi(reason) => return Ended::OtherAbi { reason },
            Outcome::Diverged { reason, divergence } => {
                let recorded = record_divergence(
                    node,
                    felix,
                    id,
                    spec,
                    (&divergence, &reason),
                    &fence,
                    &confirmer,
                );
                if let Some(ended) = recorded.await {
                    return ended;
                }
                reason
            }
            Outcome::HostTrap { step, reason } => {
                let retried =
                    retry_host_trap(node, felix, id, spec, (step, &reason), &fence, &confirmer);
                match retried.await {
                    Ok(ended) => return ended,
                    Err(reason) => reason,
                }
            }
            Outcome::Lost => return Ended::Lost,
            Outcome::NeedsOperator {
                problem,
                recorded: true,
            } => return Ended::NeedsOperator(problem),
            Outcome::NeedsOperator { problem, .. } if !recordable(spec, &problem) => {
                return Ended::NeedsOperator(problem);
            }
            Outcome::NeedsOperator { problem, .. } => {
                return record_needs_operator(node, felix, id, spec, &problem, &fence, &confirmer)
                    .await;
            }
            Outcome::FailedOnStream { failure, .. } => {
                tracing::error!(workload = %id, reason = %failure.detail, "the output stream records a failure");
                return Ended::Failed;
            }
            Outcome::Superseded(found) => {
                // A later owner means this lease is gone. If a renewal at the
                // held version is still applied, epochs went backwards, which
                // nothing here can repair. A read of the lease would not do:
                // it can be stale.
                if !confirmer.confirm().await {
                    tracing::warn!(workload = %id, "a later owner has taken over");
                    return Ended::Lost;
                }
                at_epoch = found;
                class = ErrorClass::NeedsOperator;
                format!(
                    "epoch {found} on the output stream is above this holder's {epoch} \
                     while it still holds the lease, so lease epochs went backwards"
                )
            }
        };
        tracing::error!(workload = %id, %reason, "workload failed");
        let failing = Failing {
            spec,
            failure: Failure {
                class,
                detail: reason.lines().next().unwrap_or_default().to_owned(),
            },
            epoch: at_epoch,
        };
        if mark_failed(felix, id, &failing, &fence, &confirmer).await {
            Ended::Failed
        } else {
            // Not recorded: claim again, fail again and retry.
            Ended::Lost
        }
    };
    let ended = tokio::select! {
        renewed = &mut renewals.0 => {
            if let Ok((renewed, lost)) = renewed {
                tracing::warn!(workload = %id, ?lost, "lost the lease");
                *held = renewed;
            }
            return Ended::Lost;
        }
        ended = work => ended,
        never = placing => match never {},
        _ = stop.wait_for(|stop| *stop) => Ended::Stopped,
        _ = draining.wait_for(|draining| *draining) => Ended::Drained,
        _ = fenced.wait_for(|fenced| *fenced), if spec.group.is_some() => Ended::Fenced,
        offset = node.sent_back(id, Needs::of(id, spec)), if spec.group.is_none() => Ended::Returned { offset },
    };
    let _ = end_renewals.send(());
    if let Ok((renewed, _)) = (&mut renewals.0).await {
        *held = renewed;
    }
    ended
}

/// Reads the tail of each input of the workload now and then, for the lag
/// metric. A few failed reads in a row drop the lag until one succeeds.
async fn sample_tails(node: Arc<Node>, workload: Arc<metrics::WorkloadMetrics>) {
    let mut failed = 0u32;
    loop {
        let inputs = workload.inputs();
        let mut all_read = true;
        for (at, input) in inputs.iter().enumerate() {
            match node.felix.read_tail(&input.stream).await {
                Ok(tail) => metrics::WorkloadMetrics::tail(&inputs, at, tail),
                Err(_) => all_read = false,
            }
        }
        failed = if all_read { 0 } else { failed + 1 };
        if failed >= metrics::FORGET_TAIL_AFTER {
            for at in 0..inputs.len() {
                metrics::WorkloadMetrics::forget_tail(&inputs, at);
            }
        }
        tokio::time::sleep(metrics::sample_wait()).await;
    }
}

/// Aborts the task when dropped, so renewals end with the workload's task.
struct AbortOnDrop<T>(JoinHandle<T>);

impl<T> Drop for AbortOnDrop<T> {
    fn drop(&mut self) {
        self.0.abort();
    }
}

/// A failure to record: the spec that ran, why, and the failure record's epoch.
struct Failing<'a> {
    spec: &'a WorkloadSpec,
    failure: Failure,
    epoch: u64,
}

/// What a claim that won runs: the spec, from the output stream tail read
/// with the epoch, or only the needs-operator record for `pending`.
struct Run<'a> {
    spec: &'a WorkloadSpec,
    claim_from: Option<u64>,
    pending: Option<&'a NeedsOperator>,
    /// Who placed the claim, recorded on `wl.<id>.placed` once it lands.
    authority: Authority,
    /// Modules compiled before claiming, kept alive until instantiated so
    /// worker-mode claims do not drop and recompile the worker process.
    precompiled: HashMap<String, Compiled>,
}

/// Records that the spec record `spec` comes from needs an operator, as a
/// holder: it renews through `confirmer` first, then appends the record
/// behind everything of earlier epochs, like a failure. A holder that claimed
/// only to record it writes no claim, so this is no takeover. It is not a
/// failure: the spec stays `running`, and the other nodes find the record
/// and leave the workload alone.
async fn record_needs_operator(
    node: &Node,
    felix: &Felix,
    id: &str,
    spec: &WorkloadSpec,
    problem: &NeedsOperator,
    fence: &Fence,
    confirmer: &Confirmer,
) -> Ended {
    let Some(record) = spec.record else {
        return Ended::NeedsOperator(problem.clone());
    };
    while fence.holds() {
        // The cache version, which a failure already on the stream is compared with.
        let version = match node.felix.cache_get_versioned(names::WORKLOADS, id).await {
            Ok(Some(found)) if WorkloadSpec::decode(&found.value).as_ref() == Ok(spec) => {
                found.version
            }
            // Stopped, edited, or a stale read: the watch restarts or stops
            // the task, which decides again.
            Ok(_) => return Ended::Lost,
            Err(error) => {
                tracing::warn!(workload = %id, %error, "could not read the spec, retrying");
                tokio::time::sleep(RETRY_DELAY).await;
                continue;
            }
        };
        faults::before_failure_record().await;
        if !confirmer.confirm().await || !fence.holds() {
            tracing::warn!(workload = %id, "the lease is lost, not recording that it needs an operator");
            return Ended::Lost;
        }
        let recorded = output_log::record_needs_operator(
            felix,
            &spec.output,
            fence,
            fence.epoch(),
            (version, record),
            problem,
        )
        .await;
        match recorded {
            Ok(Recorded::NeedsOperator) => return Ended::NeedsOperator(problem.clone()),
            // Only the writer of a degraded or divergence record gets these.
            Ok(Recorded::Degraded | Recorded::Diverged) => return Ended::Lost,
            Ok(Recorded::Superseded(epoch)) => {
                tracing::warn!(workload = %id, epoch, "a later owner has written, not recording");
                return Ended::Lost;
            }
            Ok(Recorded::Failed { failure, .. }) => {
                tracing::error!(workload = %id, reason = %failure.detail, "the output stream records a failure");
                return Ended::Failed;
            }
            Err(error) if error.is::<LostLease>() => return Ended::Lost,
            Err(error) => {
                tracing::warn!(workload = %id, %error, "could not record that it needs an operator, retrying");
                tokio::time::sleep(RETRY_DELAY).await;
            }
        }
    }
    Ended::Lost
}

/// Records that the holder is letting go of a workload that stayed stuck on
/// `error`: a degraded record on its output stream, fenced like a failure, so
/// it lands behind everything of earlier epochs and before any later owner's
/// claim. It is an observation, not spec state, and does not stop another
/// node from claiming. Best effort: a record that cannot be written is
/// logged, and the lease is released all the same. Only a lost lease, or a
/// later owner, which means there is nothing to release, ends it as
/// [`Ended::Lost`].
async fn record_degraded(
    node: &Node,
    felix: &Felix,
    id: &str,
    spec: &WorkloadSpec,
    release: Release<'_>,
    fence: &Fence,
    confirmer: &Confirmer,
) -> Ended {
    let (class, detail) = match release {
        Release::Stuck(error) => (ErrorClass::Transient, format!("{error:#}")),
        Release::HostTrap { reason, .. } => (ErrorClass::Poison, reason.to_owned()),
    };
    let detail = detail.lines().next().unwrap_or_default();
    let (epoch, node_id) = (fence.epoch(), fence.node());
    match release {
        Release::Stuck(_) => {
            tracing::warn!(workload = %id, epoch, node = node_id, %class, %detail, "stuck, recording it and releasing the lease");
        }
        Release::HostTrap { step, .. } => {
            tracing::warn!(workload = %id, epoch, node = node_id, step, %detail, "trapped in a way that can depend on the host, releasing the lease for another node to try again");
        }
    }
    let released = Ended::Degraded { class };
    let Some(record) = spec.record else {
        tracing::warn!(workload = %id, "the spec names no spec record, not recording that it is stuck");
        return released;
    };
    for _ in 0..RECORD_DEGRADED_TRIES {
        if !fence.holds() {
            return Ended::Lost;
        }
        let version = match node.felix.cache_get_versioned(names::WORKLOADS, id).await {
            Ok(Some(found)) if WorkloadSpec::decode(&found.value).as_ref() == Ok(spec) => {
                found.version
            }
            // Stopped, edited, or a stale read: the watch restarts or stops
            // the task, which decides again.
            Ok(_) => return Ended::Lost,
            Err(error) => {
                tracing::warn!(workload = %id, %error, "could not read the spec, retrying");
                tokio::time::sleep(RETRY_DELAY).await;
                continue;
            }
        };
        if !confirmer.confirm().await || !fence.holds() {
            tracing::warn!(workload = %id, "the lease is lost, not recording that it is stuck");
            return Ended::Lost;
        }
        let recorded = match release {
            Release::Stuck(_) => {
                output_log::record_degraded(
                    felix,
                    &spec.output,
                    fence,
                    fence.epoch(),
                    (version, record),
                    (class, detail),
                )
                .await
            }
            Release::HostTrap { step, .. } => {
                output_log::record_host_trap(
                    felix,
                    &spec.output,
                    fence,
                    (version, record),
                    (step, detail),
                )
                .await
            }
        };
        match recorded {
            Ok(Recorded::Degraded) => return released,
            Ok(Recorded::Superseded(epoch)) => {
                tracing::warn!(workload = %id, epoch, "a later owner has written, not recording that it is stuck");
                return Ended::Lost;
            }
            Ok(Recorded::Failed { failure, .. }) => {
                tracing::error!(workload = %id, reason = %failure.detail, "the output stream records a failure");
                return Ended::Failed;
            }
            // Parked by an operator record already, which the next claimer
            // finds. Nothing to add.
            Ok(Recorded::NeedsOperator | Recorded::Diverged) => return Ended::Lost,
            Err(error) if error.is::<LostLease>() => return Ended::Lost,
            Err(error) => {
                tracing::warn!(workload = %id, %error, "could not record that it is stuck, retrying");
                tokio::time::sleep(RETRY_DELAY).await;
            }
        }
    }
    tracing::warn!(workload = %id, "could not record that it is stuck, releasing the lease anyway");
    released
}

/// Why a holder lets go of a workload for another node to take.
#[derive(Clone, Copy)]
enum Release<'a> {
    /// It stayed stuck on an error for the stuck bound.
    Stuck(&'a anyhow::Error),
    /// The step at `step` trapped in a way that can depend on the host.
    HostTrap { step: u64, reason: &'a str },
}

/// Handles a step that trapped in a way that can depend on the host (#98).
/// The first time a holder of the spec record traps at that step, it
/// records the trap and lets the workload go, and leaves it alone for
/// `--degraded-backoff-ms`, so another node tries the step once more.
/// `Err` is the failure reason when that try was made already, or the spec
/// names no spec record to count it under: the workload fails as poison.
async fn retry_host_trap(
    node: &Node,
    felix: &Felix,
    id: &str,
    spec: &WorkloadSpec,
    (step, reason): (u64, &str),
    fence: &Fence,
    confirmer: &Confirmer,
) -> Result<Ended, String> {
    let Some(record) = spec.record else {
        return Err(reason.to_owned());
    };
    let earlier = async {
        let tail = felix.tail(&spec.output).await?;
        output_log::earlier_host_trap(felix, &spec.output, tail, (record, step)).await
    };
    match earlier.await {
        Ok(Some(earlier)) => {
            return Err(format!(
                "{reason}, as it did on {earlier}, so it does not depend on the host"
            ));
        }
        Ok(None) => {}
        Err(error) => {
            tracing::warn!(workload = %id, error = %format!("{error:#}"), "could not read the output stream to count a host trap");
            return Ok(Ended::Lost);
        }
    }
    // A node that is up and may be from before kind 11 refuses the record, and
    // a workload reading the stream there stops for an operator, so while
    // one is up the trap fails the workload as it did before the retry.
    let behind = async {
        let entries = felix.entries(names::NODES).await?;
        anyhow::Ok(node::behind(
            entries
                .iter()
                .map(|(id, value)| (id.as_str(), value.as_ref())),
            output::HOST_TRAP_READS,
        ))
    };
    match behind.await {
        Ok(behind) if !behind.is_empty() => Err(trap_held_back(reason, &behind)),
        Ok(_) => {
            let release = Release::HostTrap { step, reason };
            Ok(record_degraded(node, felix, id, spec, release, fence, confirmer).await)
        }
        Err(error) => {
            tracing::warn!(workload = %id, error = %format!("{error:#}"), "could not read nodes to count a host trap");
            Ok(Ended::Lost)
        }
    }
}

/// The failure reason for a host trap that is not retried because the nodes
/// `behind`, as id and version, read records below
/// [`output::HOST_TRAP_READS`].
fn trap_held_back(reason: &str, behind: &[(String, String)]) -> String {
    let named: Vec<String> = behind
        .iter()
        .map(|(node, version)| format!("{node} ({version})"))
        .collect();
    format!(
        "{reason}, and it is not tried on another node while {} below record level {}: upgrade {} to retry a host trap",
        if named.len() == 1 {
            format!("node {} reads", named[0])
        } else {
            format!("nodes {} read", named.join(", "))
        },
        output::HOST_TRAP_READS,
        if named.len() == 1 { "it" } else { "them" }
    )
}

/// Records where the holder's replay and the output stream disagreed, before
/// the failure that follows: a divergence record behind everything of earlier
/// epochs, fenced like a failure. Best effort, since the workload fails
/// poison whether or not it lands: `None` means go on to the failure, and
/// `Some` that the lease is lost, a later owner has written, or the stream
/// already says what comes next.
async fn record_divergence(
    node: &Node,
    felix: &Felix,
    id: &str,
    spec: &WorkloadSpec,
    (divergence, reason): (&Divergence, &str),
    fence: &Fence,
    confirmer: &Confirmer,
) -> Option<Ended> {
    let record = spec.record?;
    let detail = reason.lines().next().unwrap_or_default();
    // Compiled already, since the workload ran. An empty name is a module the
    // node can no longer read, which the record still describes.
    let key = felixd_core::worker::Key::of(id, spec, &spec.module);
    let contract = match node.modules.compiled(&node.felix, &spec.module, &key).await {
        Ok(compiled) => compiled.contract().to_owned(),
        Err(_) => String::new(),
    };
    let abi = Abi {
        contract: contract.as_bytes(),
        wasmtime: felixd_runtime::WASMTIME_VERSION.as_bytes(),
        felixd: env!("CARGO_PKG_VERSION").as_bytes(),
    };
    for _ in 0..RECORD_DIVERGENCE_TRIES {
        if !fence.holds() {
            return Some(Ended::Lost);
        }
        let version = match node.felix.cache_get_versioned(names::WORKLOADS, id).await {
            Ok(Some(found)) if WorkloadSpec::decode(&found.value).as_ref() == Ok(spec) => {
                found.version
            }
            // Stopped, edited, or a stale read: the watch restarts or stops
            // the task, which decides again.
            Ok(_) => return Some(Ended::Lost),
            Err(error) => {
                tracing::warn!(workload = %id, %error, "could not read the spec, retrying");
                tokio::time::sleep(RETRY_DELAY).await;
                continue;
            }
        };
        if !confirmer.confirm().await || !fence.holds() {
            tracing::warn!(workload = %id, "the lease is lost, not recording the divergence");
            return Some(Ended::Lost);
        }
        let recorded = output_log::record_divergence(
            felix,
            &spec.output,
            fence,
            (version, record),
            (divergence, detail),
            abi,
        )
        .await;
        match recorded {
            Ok(Recorded::Diverged) => {
                metrics::diverged();
                return None;
            }
            Ok(Recorded::Superseded(epoch)) => {
                tracing::warn!(workload = %id, epoch, "a later owner has written, not recording the divergence");
                return Some(Ended::Lost);
            }
            Ok(Recorded::Failed { failure, .. }) => {
                tracing::error!(workload = %id, reason = %failure.detail, "the output stream records a failure");
                return Some(Ended::Failed);
            }
            // Parked already, which the next claimer finds.
            Ok(Recorded::NeedsOperator | Recorded::Degraded) => return Some(Ended::Lost),
            Err(error) if error.is::<LostLease>() => return Some(Ended::Lost),
            Err(error) => {
                tracing::warn!(workload = %id, %error, "could not record the divergence, retrying");
                tokio::time::sleep(RETRY_DELAY).await;
            }
        }
    }
    tracing::warn!(workload = %id, "could not record the divergence, failing the workload without it");
    None
}

/// Records that the workload failed: a failure record on its output stream,
/// which is where the failure stays. Nothing goes into the spec, which only
/// admission writes (#238): `ps` reads the failure from the stream, and every
/// owner of this spec finds it and stops. Only a holder does this. Right
/// before the record it renews its lease through `confirmer`, and gives up if
/// that is refused. The record is what fences the failure: it is appended
/// with `publish_if` behind the holder's claim, so a node that was frozen
/// while another took over cannot fail the workload the other now runs, even
/// if it is frozen after the renewal. Returns whether the failure was recorded.
async fn mark_failed(
    felix: &Felix,
    id: &str,
    failing: &Failing<'_>,
    fence: &Fence,
    confirmer: &Confirmer,
) -> bool {
    let running = failing.spec;
    let failure = &failing.failure;
    while fence.holds() {
        let attempt = async {
            let Some(found) = felix.cache_get_versioned(names::WORKLOADS, id).await? else {
                return Ok(Err(true));
            };
            let spec = WorkloadSpec::decode(&found.value)?;
            if spec != *running {
                // Stopped, edited, or a stale read: the watch restarts or
                // stops the task, which decides again.
                return Ok(Err(false));
            }
            faults::before_failure_record().await;
            if !confirmer.confirm().await || !fence.holds() {
                tracing::warn!(workload = %id, "the lease is lost, not recording the failure");
                return Ok(Err(false));
            }
            let recorded = record_failure(
                felix,
                &spec.output,
                fence,
                failing.epoch,
                found.version,
                failure,
            )
            .await?;
            anyhow::Ok(Ok(recorded))
        };
        match attempt.await {
            Ok(Ok(Recorded::Failed { .. })) => return true,
            Ok(Ok(Recorded::NeedsOperator | Recorded::Degraded | Recorded::Diverged)) => {
                return false;
            }
            Ok(Ok(Recorded::Superseded(epoch))) => {
                tracing::warn!(workload = %id, epoch, "a later owner has written, not failing");
                return false;
            }
            Ok(Err(done)) => return done,
            Err(error) => {
                tracing::warn!(workload = %id, %error, "could not record the failure, retrying");
                tokio::time::sleep(RETRY_DELAY).await;
            }
        }
    }
    false
}

#[cfg(test)]
mod tests;
