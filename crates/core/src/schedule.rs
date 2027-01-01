//! The scheduler: a workload that reads spec records and node facts and
//! writes which node each workload should run on (#60).
//!
//! It is an ordinary felixd workload with two inputs, [`names::SPECS`] and
//! [`names::FACTS`], so its assignments fail over, are written exactly once
//! and replay like any output. Its clocks are the append times of the inputs
//! it has stepped, never a wall clock, so a replay assigns the same way.
//! Agents claim what is assigned to them, still through the lease, and fall
//! back to first claim wins whenever the scheduler or the assignee is not
//! able to act ([`crate::placement`]). An assignment can delay work but
//! never decides whether output is correct.

use std::collections::{BTreeMap, BTreeSet};

use serde::{Deserialize, Serialize};

use crate::labels::Labels;
use crate::node::{Claims, Resources};
use crate::spec::{ChangeFact, DEFAULT_MAX_MEMORY_BYTES, Group, SpecRecord, WorkloadState};
use crate::{DecodeError, codec, names};

/// The `sys.facts` record format this build writes and reads.
const FACT_FORMAT: u32 = 1;
/// The scheduler's output format.
const RECORD_FORMAT: u32 = 1;

/// How many of its own fact intervals a node may stay silent before the
/// scheduler counts it as gone.
pub const SILENT_INTERVALS: u64 = 3;
/// How many of its own fact intervals a node may stay silent before the
/// scheduler forgets it.
pub const FORGET_INTERVALS: u64 = 30;
/// The tick period: the scheduler writes its whole table again at the first
/// `sys.facts` record past each multiple of it, so a reader can start from
/// the latest table and older output can be trimmed.
pub const TABLE_EVERY_MICROS: u64 = 10 * 60 * 1_000_000;
/// The most running workloads the scheduler moves at one tick to even out
/// load (#100). Each move restarts a workload on another node from its
/// snapshot, so a cluster that is far out of balance evens out over several
/// ticks rather than restarting much of its work at once.
pub const MOVES_PER_TICK: usize = 4;

/// A record on `sys.facts`: what a node says about itself. Agents append one
/// every `every_ms` while a scheduler runs, and soon after a field changes.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct NodeFact {
    pub node: String,
    /// How often the node appends a fact when nothing changes, in
    /// milliseconds. After [`SILENT_INTERVALS`] of these with none, the
    /// scheduler counts it as gone.
    pub every_ms: u64,
    /// The most workloads it holds.
    pub max_workloads: usize,
    /// How many it holds, however it claimed them.
    #[serde(default)]
    pub held: usize,
    /// The ids of the workloads it holds, all of them. A node claims only
    /// within `max_workloads`, so there are at most that many.
    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    pub holding: BTreeSet<String>,
    /// It is draining and takes no work.
    #[serde(default)]
    pub draining: bool,
    /// It is draining under a mark that means it to come back (#82): once
    /// it takes work again, the scheduler sends back what it held. Only
    /// with `draining`; left out when false.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub returning: bool,
    /// It cannot claim now, such as when it cannot read its drain mark.
    #[serde(default)]
    pub blocked: bool,
    /// Nonzero while the node waits to be relisted after it started or
    /// stopped draining: the scheduler answers a fact that is not draining
    /// with a [`Change::Relisted`] carrying it, after the rest of that
    /// step's output.
    #[serde(default, skip_serializing_if = "is_zero")]
    pub relist: u64,
    /// The next `wl.scheduler.out` offset this node has not read: it has
    /// read every assignment below it. `None` until it has read the
    /// scheduler's output once. It never goes down within one agent process;
    /// a restarted agent reads again from the latest table. Reading an
    /// assignment does not make the node append a fact, so this is as of the
    /// fact's own time.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub assignments: Option<u64>,
    /// Each held workload whose claim is on its output stream, with the spec
    /// record and the epoch that claim names. A workload in `holding` whose
    /// claim has not landed yet is not here.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub held_at: BTreeMap<String, HeldClaim>,
    /// The determinism ABI the node's build implements (#62). A fact from a
    /// build before it names none, and that node is given no workload
    /// pinned to an ABI.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub abi: Option<String>,
    /// The effect kinds the node's executor performs (#71). A fact from a
    /// build before it names none, and that node, like one whose executor
    /// performs none, is given no workload that binds an effect kind.
    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    pub serves: BTreeSet<String>,
    /// The node's labels, its instruction set among them (#100). A fact
    /// from a build before them names none, and that node is given no
    /// workload whose spec lists labels.
    #[serde(default, skip_serializing_if = "Labels::is_empty")]
    pub labels: Labels,
    /// The record level its build reads ([`crate::node::READS`], #65): it is
    /// given no workload whose spec needs a higher one. A fact from a build
    /// before it names none, and that node is held back from no workload.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reads: Option<u32>,
    /// The cores and memory it found it has. The scheduler does not read
    /// them yet. Left out by a build before them.
    #[serde(default, skip_serializing_if = "Resources::is_empty")]
    pub resources: Resources,
    /// What a node draining to come back let go since its mark was set and
    /// no longer holds (#82). The scheduler gives these back with what its
    /// facts said it held, so a workload claimed just before the mark is
    /// given back even when no fact named it as held. Within
    /// `max_workloads` together with `holding`, and empty unless
    /// `returning`.
    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    pub drained: BTreeSet<String>,
    /// Workloads it met a record on whose version or kind its build does
    /// not know, while a node whose build reads more was up (#65). It leaves
    /// them to such a node and is given none of them. Within
    /// `max_workloads` together with `holding` and `drained`. Left out when
    /// empty, and by a build before it.
    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    pub leaves: BTreeSet<String>,
    /// The machine it runs on, as its `nodes` entry says it
    /// ([`crate::node::machine_id`], #82). The scheduler spreads a group's
    /// members over machines by it. Left out by a build before it, or a
    /// node that cannot read its boot id, and such a node shares a machine
    /// with none.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub machine: Option<String>,
    /// Which workloads it claims (#395): with `system`, the scheduler gives
    /// it no other and does not count its room for them. Left out when
    /// all, and by a build before it.
    #[serde(default, skip_serializing_if = "Claims::is_all")]
    pub claims: Claims,
}

/// What a node's claim on a workload names: the `sys.specs` offset of the
/// spec record it runs, and its epoch.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct HeldClaim {
    pub spec: u64,
    pub epoch: u64,
}

fn is_zero(n: &u64) -> bool {
    *n == 0
}

/// The most bytes the fact of node `node` can take while it holds
/// `max_workloads` workloads with the longest ids. Ids are `a-z`, `0-9` and
/// `-`, so each costs its length, two quotes and a comma in `holding`, and
/// as much again with a colon and the largest [`HeldClaim`] in `held_at`.
/// `serves` is the effect kinds the node's executor performs and `labels`
/// its labels.
pub fn worst_fact_bytes(
    node: &str,
    max_workloads: usize,
    serves: &BTreeSet<String>,
    labels: &Labels,
) -> usize {
    worst_fact_bytes_with_resources(node, max_workloads, serves, labels, &Resources::default())
}

/// As [`worst_fact_bytes`], accounting for the node's discovered hardware
/// topology (`resources.accelerators`, #82) in addition to worst-case cores,
/// memory, and NUMA node count.
pub fn worst_fact_bytes_with_resources(
    node: &str,
    max_workloads: usize,
    serves: &BTreeSet<String>,
    labels: &Labels,
    resources: &Resources,
) -> usize {
    let bare = NodeFact {
        // The largest a node can say.
        resources: Resources {
            cores: Some(u32::MAX),
            memory_bytes: Some(u64::MAX),
            numa_nodes: Some(u32::MAX),
            accelerators: resources.accelerators.clone(),
        },
        drained: Default::default(),
        leaves: Default::default(),
        machine: Some(crate::node::machine_id("")),
        claims: Claims::System,
        node: node.to_owned(),
        every_ms: u64::MAX,
        max_workloads,
        held: max_workloads,
        holding: BTreeSet::new(),
        draining: true,
        returning: true,
        blocked: true,
        relist: u64::MAX,
        assignments: Some(u64::MAX),
        held_at: BTreeMap::new(),
        abi: Some("x".repeat(crate::spec::MAX_ABI_LEN)),
        serves: serves.clone(),
        labels: labels.clone(),
        reads: Some(u32::MAX),
    };
    let claim = HeldClaim {
        spec: u64::MAX,
        epoch: u64::MAX,
    };
    let claim_bytes = serde_json::to_vec(&claim).map_or(0, |c| c.len());
    let per_workload = (names::MAX_ID_LEN + 3) + (names::MAX_ID_LEN + 4 + claim_bytes);
    // A name in `drained` or `leaves` is one `holding` does not have, and
    // costs less than a held one, which `held_at` names too.
    (bare.encode().len() + r#","holding":[],"held_at":{},"drained":[],"leaves":[]"#.len())
        .saturating_add(max_workloads.saturating_mul(per_workload))
}

/// Checks that a node's fact always fits in one record, so a node is never
/// left unheard because of what it holds.
pub fn check_fact_fits(
    node: &str,
    max_workloads: usize,
    serves: &BTreeSet<String>,
    labels: &Labels,
) -> Result<(), FactTooLarge> {
    check_fact_fits_with_resources(node, max_workloads, serves, labels, &Resources::default())
}

/// As [`check_fact_fits`], accounting for discovered hardware resources (#82).
pub fn check_fact_fits_with_resources(
    node: &str,
    max_workloads: usize,
    serves: &BTreeSet<String>,
    labels: &Labels,
    resources: &Resources,
) -> Result<(), FactTooLarge> {
    let worst = worst_fact_bytes_with_resources(node, max_workloads, serves, labels, resources);
    if worst > crate::MAX_WRITE_BYTES {
        return Err(FactTooLarge { worst });
    }
    Ok(())
}

#[derive(Debug, PartialEq, Eq, thiserror::Error)]
#[error(
    "a node holding this many workloads would write facts of up to {worst} bytes, over the \
     {max} a record may take; lower --max-workloads",
    max = crate::MAX_WRITE_BYTES
)]
pub struct FactTooLarge {
    pub worst: usize,
}

impl NodeFact {
    pub fn encode(&self) -> Vec<u8> {
        codec::encode_json(FACT_FORMAT, self)
    }

    pub fn decode(bytes: &[u8]) -> Result<NodeFact, DecodeError> {
        codec::decode_json(FACT_FORMAT, bytes)
    }
}

/// One output of the scheduler.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Record {
    /// The next `sys.specs` offset the scheduler has not stepped. A running
    /// workload whose spec record is below it and has no assignment was left
    /// unassigned on purpose.
    pub specs: u64,
    #[serde(flatten)]
    pub change: Change,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "lowercase")]
pub enum Change {
    /// The node `workload` should run on, or none once it no longer runs.
    Assign {
        workload: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        node: Option<String>,
    },
    /// Every assignment in force. It replaces everything before it.
    Table {
        assignments: BTreeMap<String, String>,
        /// The workloads in `assignments` being sent back to a node that
        /// drained to come back, or moved at a tick, as [`Change::Return`]
        /// says.
        #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
        returning: BTreeSet<String>,
        /// Every group placement in force, by group name.
        #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
        groups: BTreeMap<String, BTreeMap<String, String>>,
    },
    /// The node of every member of the group `group`, all in one record so
    /// no reader sees part of a group. No members withdraws the group's
    /// placement. An older agent cannot decode it and passes over it.
    Group {
        group: String,
        #[serde(default)]
        members: BTreeMap<String, String>,
    },
    /// `workload` should run on `node`, which drained meaning to come back
    /// and held it then (#82), or which the scheduler moves it to at a tick
    /// to even out load (#100). Unlike an assignment, it asks whoever holds
    /// the workload elsewhere to let it go, once `node` takes work. It stands
    /// until a later record about the workload replaces it, an assignment to
    /// the same node once `node` holds it. An older agent cannot decode it
    /// and passes over it, so it neither follows nor lets go.
    Return { workload: String, node: String },
    /// A spec record that changed no assignment.
    Progress,
    /// `node`'s fact carrying `relist` has been stepped. It is the last
    /// output of that step, so a reader that has it has every output of
    /// every step up to that fact. An older agent cannot decode it and
    /// passes over it.
    Relisted { node: String, relist: u64 },
}

impl Record {
    /// The key the record is written under: the workload, for an assignment.
    pub fn key(&self) -> Option<&str> {
        match &self.change {
            Change::Assign { workload, .. } | Change::Return { workload, .. } => Some(workload),
            _ => None,
        }
    }

    pub fn encode(&self) -> Vec<u8> {
        codec::encode_json(RECORD_FORMAT, self)
    }

    pub fn decode(bytes: &[u8]) -> Result<Record, DecodeError> {
        codec::decode_json(RECORD_FORMAT, bytes)
    }
}

/// An input the scheduler cannot use. It rejects it and carries on.
#[derive(Debug, PartialEq, Eq, thiserror::Error)]
pub enum Refused {
    #[error("not a spec record this build reads: {0}")]
    Spec(DecodeError),
    #[error("not a node fact this build reads: {0}")]
    Fact(DecodeError),
    #[error("the scheduler does not read {0}")]
    Stream(String),
}

/// The scheduler's state: the nodes it has heard from, the workloads that
/// should run and where each is assigned. Every field defaults, so a snapshot
/// from a build with fewer fields restores.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct Scheduler {
    /// The latest append time stepped from `sys.facts`. Silence is measured
    /// on it alone, so all of it is timed by the one shard's leader. It is
    /// also the tick clock ([`Scheduler::ticks`]).
    facts_micros: u64,
    /// Whether any fact has been stepped, so the first one ticks. A snapshot
    /// from a build before ticks restores as `false` and ticks once more.
    facts_seen: bool,
    /// The next `sys.specs` offset not stepped.
    specs: u64,
    nodes: BTreeMap<String, Heard>,
    /// Workloads whose last spec record says `running`.
    wanted: BTreeSet<String>,
    assigned: BTreeMap<String, String>,
    /// The group each wanted group member's spec declares. Members are
    /// placed only through [`Change::Group`], never one by one.
    declared: BTreeMap<String, Group>,
    /// The group placements in force, by group name: member to node.
    groups: BTreeMap<String, BTreeMap<String, String>>,
    /// The determinism ABI each wanted workload is pinned to, for those
    /// pinned to one (#62). Such a workload goes only to a node whose facts
    /// say its build implements it. Left out of a snapshot when empty, so
    /// a scheduler that has stepped no pin snapshots as it did before.
    #[serde(skip_serializing_if = "BTreeMap::is_empty")]
    pinned: BTreeMap<String, String>,
    /// The ABIs each wanted pinned workload switches to at a recorded input
    /// (#62), for those that switch. It goes to a node whose build
    /// implements its pin or any of these, and a node that cannot run where
    /// the workload is leaves it. Left out of a snapshot when empty, as
    /// `pinned` is.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    switches: BTreeMap<String, BTreeSet<String>>,
    /// The effect kinds each wanted workload binds, for those that bind
    /// any (#71). Such a workload goes only to a node whose facts say its
    /// executor performs every one. Left out of a snapshot when empty, as
    /// `pinned` is.
    #[serde(skip_serializing_if = "BTreeMap::is_empty")]
    bound: BTreeMap<String, BTreeSet<String>>,
    /// The labels each wanted workload's spec lists, for those that list
    /// any (#100). Such a workload goes only to a node whose facts carry
    /// every one. Left out of a snapshot when empty, as `pinned` is.
    #[serde(skip_serializing_if = "BTreeMap::is_empty")]
    on: BTreeMap<String, Labels>,
    /// The record level each wanted workload's spec says it needs, for
    /// those that need one (#65). Such a workload goes only to a node whose
    /// facts say its build reads that level, or say no level. Left out of
    /// a snapshot when empty, as `pinned` is.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    reads: BTreeMap<String, u32>,
    /// The memory cap each wanted workload's spec sets, for those that set
    /// another than [`DEFAULT_MAX_MEMORY_BYTES`]. A node that says how much
    /// memory it may use is given work only while the caps of what it holds
    /// and is assigned fit in it. Left out of a snapshot when empty, as
    /// `pinned` is.
    #[serde(skip_serializing_if = "BTreeMap::is_empty")]
    memory: BTreeMap<String, u64>,
    /// By node, what it held when it drained meaning to come back, and has
    /// not been given back yet (#82). Left out of a snapshot when empty, as
    /// `returning` is, so a scheduler with no return under way snapshots as
    /// it did before.
    #[serde(skip_serializing_if = "BTreeMap::is_empty")]
    give_back: BTreeMap<String, BTreeSet<String>>,
    /// The workloads whose assignment in force is a [`Change::Return`].
    #[serde(skip_serializing_if = "BTreeSet::is_empty")]
    returning: BTreeSet<String>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
struct Heard {
    at_micros: u64,
    every_ms: u64,
    max_workloads: usize,
    holding: BTreeSet<String>,
    draining: bool,
    blocked: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    abi: Option<String>,
    #[serde(skip_serializing_if = "BTreeSet::is_empty")]
    serves: BTreeSet<String>,
    #[serde(skip_serializing_if = "Labels::is_empty")]
    labels: Labels,
    /// The record level its build reads, if it says.
    #[serde(skip_serializing_if = "Option::is_none")]
    reads: Option<u32>,
    /// The workloads it leaves to a node whose build reads more.
    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    leaves: BTreeSet<String>,
    /// The memory it says it may use, if it says.
    #[serde(skip_serializing_if = "Option::is_none")]
    memory_bytes: Option<u64>,
    /// The machine it runs on, if it says.
    #[serde(skip_serializing_if = "Option::is_none")]
    machine: Option<String>,
    /// Which workloads it claims. Left out when all, so a scheduler state
    /// from before it reads the same.
    #[serde(default, skip_serializing_if = "Claims::is_all")]
    claims: Claims,
}

/// A node that takes work, how much, what it holds already, the
/// determinism ABI it implements, the effect kinds it performs, its
/// labels and the memory it may use, if it says.
#[derive(Clone, Debug, PartialEq, Eq)]
struct Taker {
    max_workloads: usize,
    holding: BTreeSet<String>,
    abi: Option<String>,
    serves: BTreeSet<String>,
    labels: Labels,
    /// The record level its build reads, if its facts say.
    reads: Option<u32>,
    /// The workloads it leaves to a node whose build reads more.
    leaves: BTreeSet<String>,
    memory_bytes: Option<u64>,
    machine: Option<String>,
    claims: Claims,
}

/// What workload `id`'s spec asks of the node that runs it, from the
/// scheduler `s`. A macro, not a method, so it borrows only the fields it
/// reads.
macro_rules! needs {
    ($s:expr, $id:expr) => {
        Needs {
            id: $id,
            pin: $s.pinned.get($id),
            switches: $s.switches.get($id),
            bound: $s.bound.get($id),
            on: $s.on.get($id),
            reads: $s.reads.get($id).copied().unwrap_or(0),
        }
    };
}

/// What workload `id`'s spec asks of the node that runs it: the
/// determinism ABI it is pinned to, the effect kinds it binds and the labels
/// it lists, each if any, and the record level it needs, 0 if none.
struct Needs<'a> {
    id: &'a str,
    pin: Option<&'a String>,
    switches: Option<&'a BTreeSet<String>>,
    bound: Option<&'a BTreeSet<String>>,
    on: Option<&'a Labels>,
    reads: u32,
}

/// What a taker is given: how many workloads, and the sum of their memory
/// caps.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct Load {
    count: usize,
    memory: u64,
}

impl Load {
    fn add(&mut self, memory: u64) {
        self.count = self.count.saturating_add(1);
        self.memory = self.memory.saturating_add(memory);
    }

    fn take(&mut self, memory: u64) {
        self.count = self.count.saturating_sub(1);
        self.memory = self.memory.saturating_sub(memory);
    }
}

impl Taker {
    /// Whether it may run a workload that needs `needs`: its build
    /// implements the pin, its executor performs every kind, it has every
    /// label and its build reads the level, and it does not leave the
    /// workload to a node whose build reads more, and it claims the workload
    /// at all ([`Claims`]). A node whose facts name no
    /// level is held back from none: its build is from before facts named
    /// one, and `felixd run` checks the levels of nodes that are up before
    /// it writes a spec.
    fn runs(&self, needs: &Needs) -> bool {
        needs.pin.is_none_or(|pin| {
            self.abi.as_ref() == Some(pin)
                || self
                    .abi
                    .as_ref()
                    .is_some_and(|abi| needs.switches.is_some_and(|s| s.contains(abi)))
        }) && needs
            .bound
            .is_none_or(|kinds| kinds.is_subset(&self.serves))
            && needs
                .on
                .is_none_or(|on| crate::labels::matches(&self.labels, on))
            && self.reads.is_none_or(|reads| needs.reads <= reads)
            && !self.leaves.contains(needs.id)
            && self.claims.takes(needs.id, needs.on, &self.labels)
    }

    /// Whether, given `load`, it has room for one more workload whose
    /// memory cap is `memory`: below its `max_workloads`, and, if it says
    /// how much memory it may use, with the caps still fitting in it.
    fn has_room(&self, load: Load, memory: u64) -> bool {
        load.count < self.max_workloads
            && self
                .memory_bytes
                .is_none_or(|may| load.memory.saturating_add(memory) <= may)
    }
}

/// The memory cap of `workload`, as `memory` records it.
fn cap(memory: &BTreeMap<String, u64>, workload: &str) -> u64 {
    memory
        .get(workload)
        .copied()
        .unwrap_or(DEFAULT_MAX_MEMORY_BYTES)
}

impl Scheduler {
    /// Steps the record `payload` at `offset` on `stream`, appended at
    /// `timestamp_micros`, and returns what to output.
    pub fn step(
        &mut self,
        stream: &str,
        offset: u64,
        timestamp_micros: u64,
        payload: &[u8],
    ) -> Result<Vec<Record>, Refused> {
        // Before the clock moves: time passing alone can make a node silent.
        let before = self.takers();
        let running_before = self.groups_running();
        let mut wanted_changed = false;
        let mut spec_step = false;
        let mut tick = false;
        let mut relisted = None;
        match stream {
            names::SPECS => {
                self.specs = self.specs.max(offset.saturating_add(1));
                spec_step = true;
                let record = SpecRecord::decode(payload).map_err(Refused::Spec)?;
                // The scheduler is placed by first claim wins, never by itself.
                // A skip record is not a spec.
                if record.id != names::SCHEDULER && !record.skipped {
                    let running = record.spec.state == WorkloadState::Running;
                    let kinds = record.spec.bound_kinds();
                    let group = record.spec.group.filter(|_| running);
                    let declared = match group {
                        Some(group) => self.declared.insert(record.id.clone(), group.clone()),
                        None => self.declared.remove(&record.id),
                    };
                    let now = self.declared.get(&record.id);
                    wanted_changed = declared.as_ref() != now;
                    let pin = record.spec.abi.clone().filter(|_| running);
                    let pinned = match pin {
                        Some(pin) => self.pinned.insert(record.id.clone(), pin),
                        None => self.pinned.remove(&record.id),
                    };
                    wanted_changed |= pinned.as_ref() != self.pinned.get(&record.id);
                    let switches: BTreeSet<String> = record
                        .spec
                        .upgrades
                        .iter()
                        .filter_map(|u| u.abi.clone())
                        .filter(|_| running && record.spec.abi.is_some())
                        .collect();
                    let switched = if switches.is_empty() {
                        self.switches.remove(&record.id)
                    } else {
                        self.switches.insert(record.id.clone(), switches)
                    };
                    wanted_changed |= switched.as_ref() != self.switches.get(&record.id);
                    let kinds = Some(kinds).filter(|kinds| running && !kinds.is_empty());
                    let bound = match kinds {
                        Some(kinds) => self.bound.insert(record.id.clone(), kinds),
                        None => self.bound.remove(&record.id),
                    };
                    wanted_changed |= bound.as_ref() != self.bound.get(&record.id);
                    let on = Some(record.spec.on).filter(|on| running && !on.is_empty());
                    let placed = match on {
                        Some(on) => self.on.insert(record.id.clone(), on),
                        None => self.on.remove(&record.id),
                    };
                    wanted_changed |= placed.as_ref() != self.on.get(&record.id);
                    let level = Some(record.spec.reads).filter(|r| running && *r != 0);
                    let levelled = match level {
                        Some(level) => self.reads.insert(record.id.clone(), level),
                        None => self.reads.remove(&record.id),
                    };
                    wanted_changed |= levelled.as_ref() != self.reads.get(&record.id);
                    let memory = Some(record.spec.limits.max_memory_bytes)
                        .filter(|m| running && *m != DEFAULT_MAX_MEMORY_BYTES);
                    let capped = match memory {
                        Some(memory) => self.memory.insert(record.id.clone(), memory),
                        None => self.memory.remove(&record.id),
                    };
                    wanted_changed |= capped.as_ref() != self.memory.get(&record.id);
                    wanted_changed |= if running {
                        self.wanted.insert(record.id)
                    } else {
                        self.wanted.remove(&record.id)
                    };
                }
            }
            // What a workload's holder says about a change places nothing.
            names::FACTS if ChangeFact::decode(payload).is_ok() => return Ok(Vec::new()),
            names::FACTS => {
                let fact = NodeFact::decode(payload).map_err(Refused::Fact)?;
                if fact.relist != 0 && !fact.draining {
                    relisted = Some(Change::Relisted {
                        node: fact.node.clone(),
                        relist: fact.relist,
                    });
                }
                tick = self.ticks(timestamp_micros);
                self.pause_over_gap(timestamp_micros);
                self.facts_seen = true;
                self.facts_micros = self.facts_micros.max(timestamp_micros);
                self.note_return(&fact);
                let heard = Heard {
                    at_micros: timestamp_micros,
                    every_ms: fact.every_ms,
                    max_workloads: fact.max_workloads,
                    holding: fact.holding,
                    draining: fact.draining,
                    blocked: fact.blocked,
                    abi: fact.abi,
                    serves: fact.serves,
                    labels: fact.labels,
                    reads: fact.reads,
                    leaves: fact.leaves,
                    memory_bytes: fact.resources.memory_bytes,
                    machine: fact.machine,
                    claims: fact.claims,
                };
                self.nodes.insert(fact.node, heard);
                self.forget_silent();
            }
            other => return Err(Refused::Stream(other.to_owned())),
        }
        let takers = self.takers();
        let mut changes =
            if wanted_changed || takers != before || self.groups_running() != running_before {
                self.reconcile(&takers)
            } else {
                Vec::new()
            };
        if tick {
            changes.extend(self.rebalance(&takers));
        }
        let specs = self.specs;
        let record = |change| Record { specs, change };
        let mut out: Vec<Record> = if tick {
            // The table holds every change of this step too.
            let assignments = self.assigned.clone();
            let groups = self.groups.clone();
            let returning = self.returning.clone();
            vec![record(Change::Table {
                assignments,
                returning,
                groups,
            })]
        } else if changes.is_empty() && spec_step {
            vec![record(Change::Progress)]
        } else {
            changes.into_iter().map(record).collect()
        };
        // Last, so it follows every output a reader must hold before it
        // acts on its view (#257).
        out.extend(relisted.map(record));
        Ok(out)
    }

    /// Whether a fact appended at `at_micros` is a tick: the first fact, or
    /// one past a multiple of [`TABLE_EVERY_MICROS`] that the largest fact
    /// time so far is not. That time only grows, so a broker clock that
    /// steps back does not tick twice, and it is in the snapshot, so a
    /// replay ticks at the same records. `sys.specs` never ticks.
    fn ticks(&self, at_micros: u64) -> bool {
        !self.facts_seen || at_micros / TABLE_EVERY_MICROS > self.facts_micros / TABLE_EVERY_MICROS
    }

    /// The node each workload is assigned to.
    pub fn assignments(&self) -> &BTreeMap<String, String> {
        &self.assigned
    }

    /// The group placements in force: group name to member to node.
    pub fn groups(&self) -> &BTreeMap<String, BTreeMap<String, String>> {
        &self.groups
    }

    /// The workloads whose assignment in force sends them back to a node
    /// that drained meaning to come back, or moves them at a tick.
    pub fn returning(&self) -> &BTreeSet<String> {
        &self.returning
    }

    /// What each node that drained meaning to come back is still to be
    /// given back.
    pub fn to_give_back(&self) -> &BTreeMap<String, BTreeSet<String>> {
        &self.give_back
    }

    /// Notes what `fact`'s node is to be given back, before the fact
    /// replaces the node's last one. A draining fact meaning to come back
    /// adds what the node held in its last fact, holds in this one, and
    /// says in `drained` it let go for the mark. An agent says it is
    /// draining only once no claim is under way, and counts what it lets go
    /// from the mark on, so these cover what it held when it began to
    /// drain: even a workload claimed too shortly before the mark for any
    /// fact to name it. A fact from a build before `drained` relies on its
    /// last fact alone, which an agent appends soon after any change. A
    /// draining fact that does not mean to come back drops the lot: the
    /// operator's latest mark wins.
    fn note_return(&mut self, fact: &NodeFact) {
        if !fact.draining {
            return;
        }
        if !fact.returning {
            self.give_back.remove(&fact.node);
            return;
        }
        let before = self
            .nodes
            .get(&fact.node)
            .map(|h| h.holding.iter())
            .into_iter()
            .flatten();
        let held: Vec<String> = before
            .chain(&fact.holding)
            .chain(&fact.drained)
            .cloned()
            .collect();
        let to = self.give_back.entry(fact.node.clone()).or_default();
        to.extend(held);
        // The scheduler is placed by first claim wins, never by itself.
        to.remove(names::SCHEDULER);
    }

    /// Whether the scheduler still remembers `node`.
    pub fn knows(&self, node: &str) -> bool {
        self.nodes.contains_key(node)
    }

    fn after(every_ms: u64, intervals: u64) -> u64 {
        every_ms.saturating_mul(intervals.saturating_mul(1000))
    }

    /// Forgets nodes silent for [`FORGET_INTERVALS`], so the map does not
    /// keep every node id ever seen.
    fn forget_silent(&mut self) {
        let now = self.facts_micros;
        self.nodes.retain(|_, h| {
            now.saturating_sub(h.at_micros) <= Self::after(h.every_ms, FORGET_INTERVALS)
        });
        // A node forgotten does not come back to anything.
        let nodes = &self.nodes;
        self.give_back.retain(|node, _| nodes.contains_key(node));
    }

    /// After a gap in which no fact of any node landed for longer than a
    /// node's silent window, such as while no scheduler was wanted, that
    /// node counts as silent but the gap does not count toward forgetting
    /// it. Each node goes by its own window, so a node with a long interval
    /// does not turn the pause off for the rest. Agents fence themselves on
    /// time with no fact of their own landing while others' do, so only
    /// that may forget a node that is alive (#251).
    fn pause_over_gap(&mut self, at_micros: u64) {
        if !self.facts_seen {
            return;
        }
        let gap = at_micros.saturating_sub(self.facts_micros);
        for h in self.nodes.values_mut() {
            let window = Self::after(h.every_ms, SILENT_INTERVALS);
            if gap > window {
                let edge = at_micros.saturating_sub(window).saturating_sub(1);
                h.at_micros = h.at_micros.max(edge);
            }
        }
    }

    /// Whether `heard` is past [`SILENT_INTERVALS`] of its interval, by
    /// `sys.facts` time.
    fn silent(&self, heard: &Heard) -> bool {
        self.facts_micros.saturating_sub(heard.at_micros)
            > Self::after(heard.every_ms, SILENT_INTERVALS)
    }

    /// The nodes that take work now: heard from within [`SILENT_INTERVALS`] of
    /// their interval, by `sys.facts` time, and neither draining nor blocked.
    fn takers(&self) -> BTreeMap<String, Taker> {
        self.nodes
            .iter()
            .filter(|(_, h)| !h.draining && !h.blocked && !self.silent(h))
            .map(|(node, h)| {
                let taker = Taker {
                    max_workloads: h.max_workloads,
                    holding: h.holding.clone(),
                    abi: h.abi.clone(),
                    serves: h.serves.clone(),
                    labels: h.labels.clone(),
                    reads: h.reads,
                    leaves: h.leaves.clone(),
                    memory_bytes: h.memory_bytes,
                    machine: h.machine.clone(),
                    claims: h.claims,
                };
                (node.clone(), taker)
            })
            .collect()
    }

    /// Drops the assignments of workloads that no longer run, and assigns each
    /// workload with none, or with a node that takes no work, to the least
    /// loaded taker with room, the lowest id first. A workload pinned to a
    /// determinism ABI counts only takers that implement it, and one that
    /// binds effect kinds only takers that perform every one, and one whose
    /// spec lists labels only takers that have every one; each loses an
    /// assignment to a taker that does not. A node's load is every
    /// workload assigned to it or held by it, so workloads it took by first
    /// claim wins count. A node over its room loses assignments it does not
    /// hold, the highest ids first, until it fits. Nothing else is moved off a
    /// node that still takes work. A workload with nowhere to go keeps its
    /// assignment if its node is gone, which agents pass over, and is
    /// unassigned if it was moved off a full node.
    fn reconcile(&mut self, takers: &BTreeMap<String, Taker>) -> Vec<Change> {
        let mut changed = Vec::new();
        let wanted = &self.wanted;
        let declared = &self.declared;
        // A group member is placed with its group, never on its own.
        self.assigned.retain(|workload, _| {
            let keep = wanted.contains(workload) && !declared.contains_key(workload);
            if !keep {
                changed.push((workload.clone(), None));
            }
            keep
        });
        let memory = &self.memory;
        let mut load: BTreeMap<&str, Load> = takers
            .iter()
            .map(|(node, t)| {
                let load = Load {
                    count: t.holding.len(),
                    memory: t.holding.iter().map(|w| cap(memory, w)).sum(),
                };
                (node.as_str(), load)
            })
            .collect();
        for members in self.groups.values() {
            add_load(&mut load, takers, members, memory, true);
        }
        let mut over: Vec<String> = Vec::new();
        for (node, taker) in takers {
            let extra: Vec<&String> = self
                .assigned
                .iter()
                .filter(|(w, n)| *n == node && !taker.holding.contains(*w))
                .map(|(w, _)| w)
                .collect();
            let room = taker.max_workloads.saturating_sub(taker.holding.len());
            over.extend(extra.iter().skip(room).map(|w| (*w).clone()));
            let l = load.get_mut(node.as_str()).expect("every taker");
            for w in extra.iter().take(room) {
                l.add(cap(memory, w));
            }
        }
        for workload in &over {
            self.assigned.remove(workload);
        }
        // A move ends once the node it is sent to holds it: a plain
        // assignment says so, and no node lets it go again.
        let arrived: Vec<(String, String)> = self
            .returning
            .iter()
            .filter_map(|w| {
                let node = self.assigned.get(w)?;
                let held = takers.get(node)?.holding.contains(w);
                held.then(|| (w.clone(), node.clone()))
            })
            .collect();
        for (workload, node) in arrived {
            self.returning.remove(&workload);
            changed.push((workload, Some(node)));
        }
        let returned = self.give_back(takers, &mut load);
        for workload in &self.wanted {
            if self.declared.contains_key(workload) {
                continue;
            }
            let needs = needs!(self, workload);
            let current = self.assigned.get(workload);
            if current.is_some_and(|node| takers.get(node).is_some_and(|t| t.runs(&needs))) {
                continue;
            }
            // On a taker of another ABI, or whose executor lacks a kind it
            // binds, which never claims it.
            let misplaced = current.is_some_and(|node| takers.contains_key(node));
            if misplaced
                && let Some(node) = self.assigned.remove(workload)
                && let Some(l) = load.get_mut(node.as_str())
                && !takers[&node].holding.contains(workload)
            {
                l.take(cap(&self.memory, workload));
            }
            // What it holds is counted already.
            let need = |node: &str| match takers[node].holding.contains(workload) {
                true => 0,
                false => cap(&self.memory, workload),
            };
            let pick = load
                .iter()
                .filter(|&(&node, &l)| {
                    takers[node].has_room(l, need(node)) && takers[node].runs(&needs)
                })
                .min_by_key(|&(&node, &l)| (l.count, node))
                .map(|(&node, _)| node);
            let Some(node) = pick else {
                if misplaced || over.contains(workload) {
                    changed.push((workload.clone(), None));
                }
                continue;
            };
            if !takers[node].holding.contains(workload) {
                load.get_mut(node)
                    .expect("picked from load")
                    .add(cap(&self.memory, workload));
            }
            self.assigned.insert(workload.clone(), node.to_owned());
            changed.push((workload.clone(), Some(node.to_owned())));
        }
        // Whatever changed an assignment here ended a return under way;
        // the record that changed it says so to agents.
        for (workload, _) in &changed {
            self.returning.remove(workload);
        }
        let mut changes: Vec<Change> = changed
            .into_iter()
            .map(|(workload, node)| Change::Assign { workload, node })
            .collect();
        changes.extend(returned);
        let mut load: BTreeMap<String, Load> =
            load.into_iter().map(|(n, l)| (n.to_owned(), l)).collect();
        changes.extend(self.place_groups(takers, &mut load));
        changes
    }

    /// Sends back what each node that drained meaning to come back held
    /// then, once it takes work again and has room, by a
    /// [`Change::Return`] for each workload, the lowest ids first. A
    /// workload it holds again is given back: its return ends with an
    /// assignment to it, so agents stop letting it go. A workload that no
    /// longer runs, or is a group member, is not sent back: a group moves
    /// only whole ([`Self::place_groups`]). One the node has no room for
    /// waits until it has.
    fn give_back(
        &mut self,
        takers: &BTreeMap<String, Taker>,
        load: &mut BTreeMap<&str, Load>,
    ) -> Vec<Change> {
        let mut changes = Vec::new();
        for (node, to) in &mut self.give_back {
            let Some(taker) = takers.get(node) else {
                continue;
            };
            // A node back on a build of another ABI gets nothing pinned to
            // the one it left (#62), nor one back on a build whose executor
            // lacks a kind a workload binds (#71).
            to.retain(|w| {
                self.wanted.contains(w)
                    && !self.declared.contains_key(w)
                    && taker.runs(&needs!(self, w))
            });
            let back: Vec<String> = to
                .iter()
                .filter(|w| taker.holding.contains(*w))
                .cloned()
                .collect();
            for workload in back {
                to.remove(&workload);
                if self.returning.remove(&workload) {
                    self.assigned.insert(workload.clone(), node.clone());
                    changes.push(Change::Assign {
                        workload,
                        node: Some(node.clone()),
                    });
                }
            }
            for workload in to.iter() {
                if self.returning.contains(workload) {
                    continue;
                }
                let Some((name, l)) = load.get_key_value(node.as_str()).map(|(n, l)| (*n, *l))
                else {
                    continue;
                };
                if l.count >= taker.max_workloads {
                    break;
                }
                let memory = cap(&self.memory, workload);
                let counted = self.assigned.get(workload) == Some(node);
                // One whose cap does not fit yet waits, and one after it
                // that fits goes first.
                if !counted && !taker.has_room(l, memory) {
                    continue;
                }
                // Load counts what a node is assigned and does not hold.
                if !counted {
                    load.get_mut(name).expect("found above").add(memory);
                }
                // Off the node it was assigned to, whose load counted it.
                if let Some(from) = self.assigned.insert(workload.clone(), node.clone())
                    && from != *node
                    && let Some(l) = load.get_mut(from.as_str())
                    && !takers
                        .get(&from)
                        .is_some_and(|t| t.holding.contains(workload))
                {
                    l.take(memory);
                }
                self.returning.insert(workload.clone());
                changes.push(Change::Return {
                    workload: workload.clone(),
                    node: node.clone(),
                });
            }
        }
        self.give_back.retain(|_, to| !to.is_empty());
        changes
    }

    /// Moves running workloads from the takers that are fullest for their
    /// room to the emptiest, at most [`MOVES_PER_TICK`], called only at a
    /// tick (#100). A taker's count is what is headed for it: what it holds
    /// and is not assigned elsewhere, what is assigned to it and the group
    /// members placed on it. A move goes from a taker holding `s` of room
    /// `S` to one with `t` of room `T`, below its room, only while
    /// `(s - 1) * T >= (t + 1) * S`: the source stays at least as full,
    /// for its room, as the target becomes, so a move never calls for the
    /// move back and nodes of one size end at most one apart. The fullest
    /// taker gives first, its highest id first, to the emptiest taker that
    /// may run it, the lowest node id on a tie. Group members, workloads
    /// with no assignment, workloads already on their way somewhere and
    /// workloads waiting to go back to a node drained to come back are
    /// never moved. A held workload is moved by a [`Change::Return`], which
    /// asks its holder to let it go once the target takes work; one not
    /// held yet is assigned again.
    fn rebalance(&mut self, takers: &BTreeMap<String, Taker>) -> Vec<Change> {
        let mut at: BTreeMap<&str, BTreeSet<String>> = takers
            .keys()
            .map(|node| (node.as_str(), BTreeSet::new()))
            .collect();
        for (node, taker) in takers {
            let here = at.get_mut(node.as_str()).expect("every taker");
            here.extend(
                taker
                    .holding
                    .iter()
                    .filter(|w| self.assigned.get(*w).is_none_or(|n| n == node))
                    .cloned(),
            );
        }
        let placed = self.groups.values().flatten();
        for (workload, node) in self.assigned.iter().chain(placed) {
            if let Some(here) = at.get_mut(node.as_str()) {
                here.insert(workload.clone());
            }
        }
        let mut changes = Vec::new();
        while changes.len() < MOVES_PER_TICK {
            let Some((workload, from, to)) = self.next_move(takers, &at) else {
                break;
            };
            at.get_mut(from.as_str())
                .expect("a taker")
                .remove(&workload);
            at.get_mut(to.as_str())
                .expect("a taker")
                .insert(workload.clone());
            self.assigned.insert(workload.clone(), to.clone());
            if takers[&from].holding.contains(&workload) {
                self.returning.insert(workload.clone());
                changes.push(Change::Return { workload, node: to });
            } else {
                changes.push(Change::Assign {
                    workload,
                    node: Some(to),
                });
            }
        }
        changes
    }

    /// The next move [`Self::rebalance`] makes, as the workload, the taker
    /// it leaves and the one it goes to.
    fn next_move(
        &self,
        takers: &BTreeMap<String, Taker>,
        at: &BTreeMap<&str, BTreeSet<String>>,
    ) -> Option<(String, String, String)> {
        let count = |node: &str| at[node].len();
        // The caps of what is headed for each taker, against the memory it
        // may use.
        let used: BTreeMap<&str, u64> = at
            .iter()
            .map(|(node, here)| (*node, here.iter().map(|w| cap(&self.memory, w)).sum()))
            .collect();
        // Fuller first: s / S above s' / S', the lower node id on a tie.
        let mut sources: Vec<&str> = at.keys().copied().collect();
        sources.sort_by(|a, b| {
            let (sa, sb) = (
                count(a) * takers[*b].max_workloads,
                count(b) * takers[*a].max_workloads,
            );
            sb.cmp(&sa).then(a.cmp(b))
        });
        for from in sources {
            let s = count(from);
            let room_s = takers[from].max_workloads;
            let movable = at[from].iter().rev().filter(|w| {
                self.wanted.contains(*w)
                    && !self.declared.contains_key(*w)
                    && !self.returning.contains(*w)
                    && !self.give_back.values().any(|to| to.contains(*w))
                    && self.assigned.get(*w).is_some_and(|n| n == from)
            });
            for workload in movable {
                let needs = needs!(self, workload);
                let to = at
                    .keys()
                    .copied()
                    .filter(|&to| {
                        let (t, room_t) = (count(to), takers[to].max_workloads);
                        let load = Load {
                            count: t,
                            memory: used[to],
                        };
                        to != from
                            && takers[to].has_room(load, cap(&self.memory, workload))
                            && (s - 1) * room_t >= (t + 1) * room_s
                            && takers[to].runs(&needs)
                    })
                    .min_by(|a, b| {
                        let (ta, tb) = (
                            count(a) * takers[*b].max_workloads,
                            count(b) * takers[*a].max_workloads,
                        );
                        ta.cmp(&tb).then(a.cmp(b))
                    });
                if let Some(to) = to {
                    return Some((workload.clone(), from.to_owned(), to.to_owned()));
                }
            }
        }
        None
    }

    /// The groups every one of whose members is wanted and declares it. Two
    /// such groups under one name are both left out, so neither is placed.
    fn complete_groups(&self) -> BTreeMap<&str, &Group> {
        let mut complete: BTreeMap<&str, Option<&Group>> = BTreeMap::new();
        for group in self.declared.values() {
            let whole = group
                .members
                .iter()
                .all(|m| self.declared.get(m) == Some(group));
            if !whole {
                continue;
            }
            complete
                .entry(&group.name)
                .and_modify(|found| {
                    if *found != Some(group) {
                        *found = None;
                    }
                })
                .or_insert(Some(group));
        }
        complete
            .into_iter()
            .filter_map(|(name, group)| Some((name, group?)))
            .collect()
    }

    /// The node each member of `group` may run on, so no group move takes a
    /// member off a node that may still run it, or be about to (#247).
    ///
    /// A member runs where a node's latest fact says it is held; if two
    /// say so, the newer fact wins, then the lowest id. Silence does not end
    /// a lease, so a silent node's last fact still counts. A member the
    /// group's record places on a node also counts as running there while
    /// that node is silent or blocked, since a claim under way shows in no
    /// fact and such a node may still land one. A draining fact from a node
    /// not silent ends that: an agent says it is draining only once no
    /// claim is under way. A taker needs no hold, as the record stands while
    /// its nodes take work. So a node that takes work and then goes silent
    /// again is held again.
    fn running(&self, group: &Group) -> BTreeMap<String, String> {
        let mut running: BTreeMap<String, (u64, String)> = BTreeMap::new();
        for (node, heard) in &self.nodes {
            for member in group.members.iter().filter(|m| heard.holding.contains(*m)) {
                // Nodes come in id order, so a tie keeps the lowest id.
                let best = running
                    .entry(member.clone())
                    .or_insert_with(|| (heard.at_micros, node.clone()));
                if heard.at_micros > best.0 {
                    *best = (heard.at_micros, node.clone());
                }
            }
        }
        let record = self
            .groups
            .get(&group.name)
            .filter(|r| group.members.iter().eq(r.keys()));
        for (member, node) in record.into_iter().flatten() {
            // Not silent and not blocked means a taker or a settled drain.
            if self
                .nodes
                .get(node)
                .is_some_and(|h| h.blocked || self.silent(h))
            {
                running
                    .entry(member.clone())
                    .or_insert_with(|| (0, node.clone()));
            }
        }
        running
            .into_iter()
            .map(|(member, (_, node))| (member, node))
            .collect()
    }

    /// Where the members of every complete group run, so a member stopping
    /// on a node that takes no work still reconsiders its group.
    fn groups_running(&self) -> Vec<BTreeMap<String, String>> {
        if self.declared.is_empty() {
            return Vec::new();
        }
        self.complete_groups()
            .values()
            .map(|g| self.running(g))
            .collect()
    }

    /// Places each complete group with one record, or not at all. A group
    /// whose members all stopped running, or never ran, is placed on the
    /// least loaded takers with room, the lowest id first, and only if every
    /// member fits. A taker on a machine another member already uses is
    /// picked only when no other has room. While members run, a new placement keeps each of them on
    /// its node, which is how a member freed elsewhere is placed again. A
    /// member on a dead node is held there until the node is forgotten (see
    /// [`Self::running`]). A group with a member running off its placement
    /// is split and is not placed again until no member runs. A placement
    /// whose members all run where it says or sit on takers is left alone.
    /// The placement of a group no longer complete is withdrawn. A member
    /// pinned to a determinism ABI is placed only on a taker that implements
    /// it, and one that binds effect kinds only on a taker that performs
    /// them.
    fn place_groups(
        &mut self,
        takers: &BTreeMap<String, Taker>,
        load: &mut BTreeMap<String, Load>,
    ) -> Vec<Change> {
        let mut changes = Vec::new();
        let complete: BTreeMap<String, Group> = self
            .complete_groups()
            .into_iter()
            .map(|(n, g)| (n.to_owned(), g.clone()))
            .collect();
        let gone: Vec<String> = self
            .groups
            .keys()
            .filter(|name| {
                complete.get(*name).is_none_or(|g| {
                    // A placement for another member list is not this group's.
                    !g.members.iter().eq(self.groups[*name].keys())
                })
            })
            .cloned()
            .collect();
        for name in gone {
            if let Some(members) = self.groups.remove(&name) {
                add_load_owned(load, takers, &members, &self.memory, false);
            }
            changes.push(Change::Group {
                group: name,
                members: BTreeMap::new(),
            });
        }
        for (name, group) in complete {
            let running = self.running(&group);
            let current = self.groups.get(&name);
            // With no record, running members count as matching it: they stay
            // where they are and the rest is placed beside them.
            if current.is_some_and(|c| {
                !running.is_empty() && !running.iter().all(|(m, n)| c.get(m) == Some(n))
            }) {
                continue;
            }
            if let Some(current) = current
                && current.iter().all(|(m, n)| {
                    running.get(m) == Some(n)
                        || takers.get(n).is_some_and(|t| t.runs(&needs!(self, m)))
                })
            {
                continue;
            }
            let mut trial = load.clone();
            if let Some(current) = current {
                add_load_owned(&mut trial, takers, current, &self.memory, false);
            }
            let mut placed = running.clone();
            let mut fits = true;
            for member in group.members.iter().filter(|m| !running.contains_key(*m)) {
                let needs = needs!(self, member);
                let memory = cap(&self.memory, member);
                let need = |node: &str| match takers[node].holding.contains(member) {
                    true => 0,
                    false => memory,
                };
                // Off the domains the group already uses where room allows:
                // first the values of its spread label, then machines, since
                // one machine is one failure domain (#82).
                let used: BTreeSet<&str> =
                    placed.values().filter_map(|n| self.machine_of(n)).collect();
                let shares = |node: &str| {
                    takers[node]
                        .machine
                        .as_deref()
                        .is_some_and(|m| used.contains(m))
                };
                let spread = group.spread.as_deref();
                let domains: BTreeSet<&str> = spread
                    .map(|key| {
                        placed
                            .values()
                            .filter_map(|n| self.label_of(n, key))
                            .collect()
                    })
                    .unwrap_or_default();
                let shares_domain = |node: &str| {
                    spread.is_some_and(|key| {
                        takers[node]
                            .labels
                            .get(key)
                            .is_some_and(|v| domains.contains(v.as_str()))
                    })
                };
                let pick = trial
                    .iter()
                    .filter(|&(node, &l)| {
                        takers[node].has_room(l, need(node)) && takers[node].runs(&needs)
                    })
                    .min_by_key(|&(node, &l)| (shares_domain(node), shares(node), l.count, node))
                    .map(|(node, _)| node.clone());
                let Some(node) = pick else {
                    fits = false;
                    break;
                };
                trial
                    .get_mut(&node)
                    .expect("picked from the load")
                    .add(need(&node));
                placed.insert(member.clone(), node);
            }
            if !fits || current == Some(&placed) {
                continue;
            }
            *load = trial;
            self.groups.insert(name.clone(), placed.clone());
            changes.push(Change::Group {
                group: name,
                members: placed,
            });
        }
        changes
    }

    /// The machine node `node` last said it runs on, if it said.
    fn machine_of(&self, node: &str) -> Option<&str> {
        self.nodes.get(node).and_then(|h| h.machine.as_deref())
    }

    /// The value of the label `key` node `node` last said it has, if any.
    fn label_of(&self, node: &str, key: &str) -> Option<&str> {
        self.nodes
            .get(node)
            .and_then(|h| h.labels.get(key))
            .map(String::as_str)
    }

    /// The state as JSON, for snapshots and `inspect`.
    pub fn encode(&self) -> Vec<u8> {
        serde_json::to_vec(self).expect("scheduler state is always valid JSON")
    }

    pub fn decode(bytes: &[u8]) -> Result<Scheduler, DecodeError> {
        serde_json::from_slice(bytes).map_err(|e| DecodeError::Json(e.to_string()))
    }
}

/// Adds to the load of each taker that `members` places a member on and
/// that does not hold it already, or takes from it when not `add`.
fn add_load(
    load: &mut BTreeMap<&str, Load>,
    takers: &BTreeMap<String, Taker>,
    members: &BTreeMap<String, String>,
    memory: &BTreeMap<String, u64>,
    add: bool,
) {
    for (member, node) in members {
        if let Some((taker, t)) = takers.get_key_value(node)
            && !t.holding.contains(member)
            && let Some(l) = load.get_mut(taker.as_str())
        {
            match add {
                true => l.add(cap(memory, member)),
                false => l.take(cap(memory, member)),
            }
        }
    }
}

fn add_load_owned(
    load: &mut BTreeMap<String, Load>,
    takers: &BTreeMap<String, Taker>,
    members: &BTreeMap<String, String>,
    memory: &BTreeMap<String, u64>,
    add: bool,
) {
    for (member, node) in members {
        if takers
            .get(node)
            .is_some_and(|t| !t.holding.contains(member))
            && let Some(l) = load.get_mut(node)
        {
            match add {
                true => l.add(cap(memory, member)),
                false => l.take(cap(memory, member)),
            }
        }
    }
}

pub mod placements;

#[cfg(test)]
mod tests;
