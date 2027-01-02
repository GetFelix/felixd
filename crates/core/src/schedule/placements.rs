//! Where the scheduler's records place each workload, and what a different
//! sequence of records would move (#103). `felixd replay --placements` folds
//! the recorded assignments and the ones a candidate scheduler module gives
//! for the same inputs, and compares where each leaves every workload.

use std::collections::{BTreeMap, BTreeSet};

use serde::Serialize;

use super::{Change, NodeFact, Record, Refused, Scheduler};
use crate::labels::{self, Labels};
use crate::names;
use crate::node::{self, Resources};
use crate::spec::{DEFAULT_SNAPSHOT_EVERY, Limits, SpecRecord, WorkloadSpec, WorkloadState};

/// The node each workload is placed on, folded from scheduler records in
/// order: a single workload's assignment or return, a group's record, and a
/// table that replaces everything before it.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Placements {
    table: BTreeMap<String, String>,
    groups: BTreeMap<String, BTreeMap<String, String>>,
}

impl Placements {
    pub fn fold(&mut self, record: &Record) {
        match &record.change {
            Change::Assign {
                workload,
                node: Some(node),
            }
            | Change::Return { workload, node } => {
                self.table.insert(workload.clone(), node.clone());
            }
            Change::Assign {
                workload,
                node: None,
            } => {
                self.table.remove(workload);
            }
            Change::Group { group, members } if members.is_empty() => {
                self.groups.remove(group);
            }
            Change::Group { group, members } => {
                self.groups.insert(group.clone(), members.clone());
            }
            Change::Table {
                assignments,
                groups,
                ..
            } => {
                self.table = assignments.clone();
                self.groups = groups.clone();
            }
            Change::Progress | Change::Relisted { .. } => {}
        }
    }

    /// The node of every placed workload. A group's record places its
    /// members, ahead of any single assignment of the same workload.
    pub fn placed(&self) -> BTreeMap<String, String> {
        let mut placed = self.table.clone();
        for members in self.groups.values() {
            placed.extend(members.iter().map(|(w, n)| (w.clone(), n.clone())));
        }
        placed
    }
}

/// A workload placed differently in two [`Placements`]: on another node, or
/// on a node in one and on none in the other.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct Moved {
    pub workload: String,
    pub from: Option<String>,
    pub to: Option<String>,
}

/// Every workload `after` places differently from `before`, by id.
pub fn moved(before: &Placements, after: &Placements) -> Vec<Moved> {
    let (before, after) = (before.placed(), after.placed());
    let mut ids: Vec<&String> = before.keys().chain(after.keys()).collect();
    ids.sort();
    ids.dedup();
    ids.into_iter()
        .filter_map(|id| {
            let (from, to) = (before.get(id), after.get(id));
            (from != to).then(|| Moved {
                workload: id.clone(),
                from: from.cloned(),
                to: to.cloned(),
            })
        })
        .collect()
}

/// How many workloads each node holds in `placements`, by node.
pub fn per_node(placements: &Placements) -> BTreeMap<String, usize> {
    let mut counts = BTreeMap::new();
    for node in placements.placed().into_values() {
        *counts.entry(node).or_default() += 1;
    }
    counts
}

/// Default `max_workloads` for a synthetic node added with `--add-node` when
/// the specification omits `max`/`max_workloads`.
pub const DEFAULT_SYNTHETIC_MAX_WORKLOADS: usize = 64;

/// A synthetic node injected into a scheduler what-if replay (`--add-node`, #103).
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct SyntheticNode {
    pub id: String,
    pub max_workloads: usize,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cores: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub memory_bytes: Option<u64>,
    #[serde(skip_serializing_if = "Labels::is_empty")]
    pub labels: Labels,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub abi: Option<String>,
}

impl SyntheticNode {
    /// Parses `<id>` or `<id>:key=value,key=value,...`.
    ///
    /// Supported keys:
    /// - `max` / `max_workloads`: positive integer workload slots (default 64)
    /// - `cpu` / `cores`: positive integer core count
    /// - `mem` / `memory`: memory in MiB (or with `MiB`/`M`/`GiB`/`G` suffix)
    /// - `label` / `labels`: `k=v` pairs separated by `;`
    /// - `abi`: determinism ABI string
    pub fn parse(spec: &str) -> Result<Self, String> {
        let (id, attrs) = match spec.split_once(':') {
            Some((id, rest)) => (id.trim(), Some(rest.trim())),
            None => (spec.trim(), None),
        };
        if id.is_empty() || !id.bytes().all(|b| b.is_ascii_graphic()) {
            return Err(format!(
                "synthetic node id {id:?} must be non-empty printable ASCII with no spaces"
            ));
        }
        let mut node = SyntheticNode {
            id: id.to_owned(),
            max_workloads: DEFAULT_SYNTHETIC_MAX_WORKLOADS,
            cores: None,
            memory_bytes: None,
            labels: Labels::new(),
            abi: None,
        };
        let Some(attrs) = attrs.filter(|a| !a.is_empty()) else {
            return Ok(node);
        };
        for item in attrs.split(',') {
            let item = item.trim();
            if item.is_empty() {
                return Err(format!("empty attribute in --add-node {spec:?}"));
            }
            let (key, val) = item
                .split_once('=')
                .ok_or_else(|| format!("attribute {item:?} must be key=value"))?;
            let key = key.trim();
            let val = val.trim();
            match key {
                "max" | "max_workloads" => {
                    let n: usize = val
                        .parse()
                        .map_err(|_| format!("invalid {key} {val:?}: expected positive integer"))?;
                    if n == 0 {
                        return Err(format!("{key} must be at least 1"));
                    }
                    node.max_workloads = n;
                }
                "cpu" | "cores" => {
                    let n: u32 = val
                        .parse()
                        .map_err(|_| format!("invalid {key} {val:?}: expected positive integer"))?;
                    if n == 0 {
                        return Err(format!("{key} must be at least 1"));
                    }
                    node.cores = Some(n);
                }
                "mem" | "memory" => {
                    node.memory_bytes = Some(parse_memory_bytes(val)?);
                }
                "label" | "labels" => {
                    for pair in val.split(';') {
                        let pair = pair.trim();
                        if pair.is_empty() {
                            return Err(format!("empty label in --add-node {spec:?}"));
                        }
                        let (lk, lv) = labels::parse(pair).map_err(|e| e.to_string())?;
                        node.labels.insert(lk, lv);
                    }
                }
                "abi" => {
                    crate::spec::validate_abi(val).map_err(|e| e.to_string())?;
                    node.abi = Some(val.to_owned());
                }
                other => {
                    return Err(format!(
                        "unknown --add-node attribute {other:?}; expected max_workloads, cpu, mem, labels, or abi"
                    ));
                }
            }
        }
        labels::validate_given(&node.labels).map_err(|e| e.to_string())?;
        Ok(node)
    }

    /// Builds a live, non-draining [`NodeFact`] representing this synthetic
    /// node for scheduler replay.
    pub fn to_fact(&self, default_abi: Option<&str>, serves: &BTreeSet<String>) -> NodeFact {
        NodeFact {
            node: self.id.clone(),
            every_ms: 3_600_000,
            max_workloads: self.max_workloads,
            held: 0,
            holding: BTreeSet::new(),
            draining: false,
            returning: false,
            blocked: false,
            relist: 0,
            assignments: None,
            held_at: BTreeMap::new(),
            abi: self.abi.clone().or_else(|| default_abi.map(str::to_owned)),
            serves: serves.clone(),
            labels: self.labels.clone(),
            reads: Some(node::READS),
            resources: Resources {
                cores: self.cores,
                memory_bytes: self.memory_bytes,
                numa_nodes: None,
                accelerators: Vec::new(),
            },
            drained: BTreeSet::new(),
            leaves: BTreeSet::new(),
            machine: Some(node::machine_id(&format!("synthetic-{}", self.id))),
            claims: node::Claims::All,
        }
    }
}

fn parse_memory_bytes(raw: &str) -> Result<u64, String> {
    let s = raw.trim();
    let (digits, mult) = if let Some(d) = s
        .strip_suffix("GiB")
        .or_else(|| s.strip_suffix("gib"))
        .or_else(|| s.strip_suffix('G'))
        .or_else(|| s.strip_suffix('g'))
    {
        (d, 1024u64 * 1024 * 1024)
    } else if let Some(d) = s
        .strip_suffix("MiB")
        .or_else(|| s.strip_suffix("mib"))
        .or_else(|| s.strip_suffix('M'))
        .or_else(|| s.strip_suffix('m'))
    {
        (d, 1024u64 * 1024)
    } else {
        // Plain integer means MiB, matching `--add-node id:mem=4096`.
        (s, 1024u64 * 1024)
    };
    let n: u64 = digits
        .trim()
        .parse()
        .map_err(|_| format!("invalid memory {raw:?}: expected MiB integer or <N>MiB/<N>GiB"))?;
    if n == 0 {
        return Err("memory must be at least 1 MiB".to_owned());
    }
    n.checked_mul(mult)
        .ok_or_else(|| format!("memory {raw:?} overflows u64"))
}

/// Synthetic what-if perturbations applied purely in memory during
/// `felixd replay --id scheduler --placements` (#103).
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize)]
pub struct Scenario {
    /// Nodes simulated as lost/draining (all their recorded facts are rewritten
    /// to draining with zero held workloads, and a draining fact is injected if
    /// they were known from a restored snapshot).
    #[serde(skip_serializing_if = "BTreeSet::is_empty")]
    pub drop_nodes: BTreeSet<String>,
    /// Synthetic nodes added to the cluster during replay.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub add_nodes: Vec<SyntheticNode>,
    /// Additional synthetic running workloads appended at the end of replay to
    /// test capacity headroom.
    #[serde(skip_serializing_if = "is_zero_usize")]
    pub extra_workloads: usize,
    /// Optional memory cap (`limits.max_memory_bytes`) for each synthetic extra
    /// workload; defaults to [`Limits::default`].
    #[serde(skip_serializing_if = "Option::is_none")]
    pub extra_memory_bytes: Option<u64>,
}

fn is_zero_usize(v: &usize) -> bool {
    *v == 0
}

impl Scenario {
    pub fn is_empty(&self) -> bool {
        self.drop_nodes.is_empty() && self.add_nodes.is_empty() && self.extra_workloads == 0
    }

    /// Rewrites `fact` if its node is in [`Self::drop_nodes`], turning it into
    /// a non-returning draining fact with no held workloads so the scheduler
    /// evacuates its assignments.
    pub fn rewrite_fact(&self, fact: &NodeFact) -> Option<NodeFact> {
        if !self.drop_nodes.contains(&fact.node) {
            return None;
        }
        let mut dropped = fact.clone();
        dropped.draining = true;
        dropped.returning = false;
        dropped.held = 0;
        dropped.holding.clear();
        dropped.held_at.clear();
        dropped.drained.clear();
        Some(dropped)
    }

    /// Synthesizes a draining [`NodeFact`] for `node`, used when a dropped node
    /// existed in a restored snapshot and had no facts during the replayed
    /// window.
    pub fn draining_fact(node: &str) -> NodeFact {
        NodeFact {
            node: node.to_owned(),
            every_ms: 3_600_000,
            max_workloads: 0,
            held: 0,
            holding: BTreeSet::new(),
            draining: true,
            returning: false,
            blocked: false,
            relist: 0,
            assignments: None,
            held_at: BTreeMap::new(),
            abi: None,
            serves: BTreeSet::new(),
            labels: Labels::new(),
            reads: Some(node::READS),
            resources: Resources::default(),
            drained: BTreeSet::new(),
            leaves: BTreeSet::new(),
            machine: None,
            claims: node::Claims::All,
        }
    }

    /// Builds [`Self::extra_workloads`] synthetic running [`SpecRecord`]s for
    /// capacity headroom testing (`sim-extra-0`, `sim-extra-1`, ...).
    pub fn extra_spec_records(&self, default_abi: Option<&str>) -> Vec<SpecRecord> {
        let mut limits = Limits::default();
        if let Some(mem) = self.extra_memory_bytes {
            limits.max_memory_bytes = mem;
        }
        (0..self.extra_workloads)
            .map(|i| {
                let id = format!("sim-extra-{i}");
                let mut spec = WorkloadSpec {
                    module: "0".repeat(64),
                    inputs: vec![names::input_stream(&id)],
                    output: names::output_stream(&id),
                    snapshot_every: DEFAULT_SNAPSHOT_EVERY,
                    snapshot_every_ms: None,
                    snapshot_every_fuel: None,
                    keep_snapshots: None,
                    archive_every: None,
                    keep_archive: None,
                    restart_intensity: None,
                    upgrades: Vec::new(),
                    change: None,
                    settings: Default::default(),
                    names: Default::default(),
                    reads_output: BTreeMap::new(),
                    state: WorkloadState::Running,
                    group: None,
                    limits,
                    effects: Default::default(),
                    skips: BTreeSet::new(),
                    reads: 0,
                    abi: default_abi.map(str::to_owned),
                    on: Labels::new(),
                    labels: Labels::new(),
                    render: false,
                    view: None,
                    answers: None,
                    start_from: None,
                    owner: None,
                    failure: None,
                    record: None,
                };
                spec.say_reads();
                SpecRecord::new(&id, spec)
            })
            .collect()
    }
}

/// Per-node placement counts and capacity headroom from a scheduler simulation.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct NodeLoad {
    pub recorded: usize,
    pub candidate: usize,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub max_workloads: Option<usize>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub headroom: Option<usize>,
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    pub dropped: bool,
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    pub added: bool,
}

/// Placement and capacity summary for a scheduler what-if simulation (#103).
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize)]
pub struct CapacitySummary {
    /// Total running (wanted) workloads evaluated by the simulation.
    pub wanted: usize,
    /// Workloads assigned to a node in the candidate placement.
    pub placed: usize,
    /// Wanted workloads left without a node assignment (capacity or constraint
    /// exhaustion), sorted by id.
    pub unplaceable: Vec<String>,
    /// Workloads placed differently between recorded and candidate placements.
    pub moved: usize,
    /// Sum of `max_workloads` across known live non-draining nodes.
    pub total_capacity: usize,
    /// Remaining free slots across known live non-draining nodes.
    pub total_headroom: usize,
    /// Peak candidate workload count placed on any single node.
    pub max_per_node: usize,
    /// Per-node load and headroom breakdown, sorted by node id.
    pub nodes: BTreeMap<String, NodeLoad>,
}

impl CapacitySummary {
    /// Computes placement counts, unplaceable workloads, and per-node headroom.
    ///
    /// `wanted` is the set of running non-scheduler workload ids observed at the
    /// end of the simulation. `capacities` maps each live non-draining node id
    /// to its `max_workloads`.
    pub fn compute(
        recorded: &Placements,
        candidate: &Placements,
        wanted: &BTreeSet<String>,
        capacities: &BTreeMap<String, usize>,
        scenario: &Scenario,
    ) -> Self {
        let cand_placed = candidate.placed();
        let before = per_node(recorded);
        let after = per_node(candidate);
        let added_ids: BTreeSet<&str> = scenario.add_nodes.iter().map(|n| n.id.as_str()).collect();
        let mut unplaceable: Vec<String> = wanted
            .iter()
            .filter(|id| !cand_placed.contains_key(*id))
            .cloned()
            .collect();
        unplaceable.sort();

        let all_nodes: BTreeSet<String> = before
            .keys()
            .chain(after.keys())
            .chain(capacities.keys())
            .chain(scenario.drop_nodes.iter())
            .chain(scenario.add_nodes.iter().map(|n| &n.id))
            .cloned()
            .collect();

        let mut nodes = BTreeMap::new();
        let mut total_capacity = 0usize;
        let mut total_headroom = 0usize;
        let mut max_per_node = 0usize;

        for id in all_nodes {
            let rec = before.get(&id).copied().unwrap_or(0);
            let cand = after.get(&id).copied().unwrap_or(0);
            let dropped = scenario.drop_nodes.contains(&id);
            let added = added_ids.contains(id.as_str());
            let max_workloads = if dropped {
                None
            } else {
                capacities.get(&id).copied()
            };
            let headroom = max_workloads.map(|cap| cap.saturating_sub(cand));
            if let Some(cap) = max_workloads {
                total_capacity = total_capacity.saturating_add(cap);
                total_headroom = total_headroom.saturating_add(cap.saturating_sub(cand));
            }
            max_per_node = max_per_node.max(cand);
            nodes.insert(
                id,
                NodeLoad {
                    recorded: rec,
                    candidate: cand,
                    max_workloads,
                    headroom,
                    dropped,
                    added,
                },
            );
        }

        let moved_count = moved(recorded, candidate).len();
        CapacitySummary {
            wanted: wanted.len().max(cand_placed.len()),
            placed: cand_placed.len(),
            unplaceable,
            moved: moved_count,
            total_capacity,
            total_headroom,
            max_per_node,
            nodes,
        }
    }
}

/// One scheduler input record for pure in-memory what-if simulation (#103).
#[derive(Clone, Debug)]
pub struct SimInput {
    pub stream: String,
    pub offset: u64,
    pub timestamp_micros: u64,
    pub payload: Vec<u8>,
}

/// Output of [`simulate`]: baseline vs scenario placements, moved workloads,
/// capacity summary, and scheduler step count.
#[derive(Clone, Debug)]
pub struct InMemorySimulation {
    pub recorded: Placements,
    pub candidate: Placements,
    pub moved: Vec<Moved>,
    pub capacity: CapacitySummary,
    pub steps: u64,
}

/// Runs [`Scheduler`] purely in memory over `inputs` twice — once as recorded
/// and once under `scenario` (`--drop-node`, `--add-node`, `--extra-workloads`)
/// — returning the placement diff and [`CapacitySummary`] (#103).
pub fn simulate(
    inputs: &[SimInput],
    scenario: &Scenario,
    default_abi: Option<&str>,
) -> Result<InMemorySimulation, Refused> {
    let recorded = if scenario.is_empty() {
        None
    } else {
        let mut base_sched = Scheduler::default();
        let mut base = Placements::default();
        for input in inputs {
            let records = base_sched.step(
                &input.stream,
                input.offset,
                input.timestamp_micros,
                &input.payload,
            )?;
            for rec in &records {
                base.fold(rec);
            }
        }
        Some(base)
    };

    let mut cand_sched = Scheduler::default();
    let mut candidate = Placements::default();
    let mut wanted = BTreeSet::new();
    let mut capacities = BTreeMap::new();
    let mut seen_dropped = BTreeSet::new();
    let mut observed_serves = BTreeSet::new();
    let mut observed_abi: Option<String> = default_abi.map(str::to_owned);
    let mut next_spec_offset = 0u64;
    let mut next_fact_offset = 0u64;
    let mut last_ts = 0u64;
    let mut steps = 0u64;

    // Collect observed ABI/serves first so synthetic added nodes match cluster
    // capabilities when not explicitly overridden.
    for input in inputs {
        if input.stream == names::FACTS
            && let Ok(fact) = NodeFact::decode(&input.payload)
        {
            if observed_abi.is_none() && fact.abi.is_some() {
                observed_abi = fact.abi;
            }
            observed_serves.extend(fact.serves);
        }
    }

    // Inject added nodes at the start of the stream so they participate from
    // the beginning of the simulated window.
    let first_ts = inputs
        .first()
        .map_or(1_000_000, |i| i.timestamp_micros.saturating_sub(1));
    for added in &scenario.add_nodes {
        let fact = added.to_fact(observed_abi.as_deref(), &observed_serves);
        capacities.insert(fact.node.clone(), fact.max_workloads);
        let payload = fact.encode();
        let records = cand_sched.step(names::FACTS, next_fact_offset, first_ts, &payload)?;
        steps += 1;
        next_fact_offset += 1;
        for rec in &records {
            candidate.fold(rec);
        }
    }

    for input in inputs {
        last_ts = last_ts.max(input.timestamp_micros);
        let payload = match input.stream.as_str() {
            names::SPECS => {
                next_spec_offset = next_spec_offset.max(input.offset.saturating_add(1));
                if let Ok(rec) = SpecRecord::decode(&input.payload)
                    && rec.id != names::SCHEDULER
                    && !rec.skipped
                {
                    if rec.spec.state == WorkloadState::Running {
                        wanted.insert(rec.id);
                    } else {
                        wanted.remove(&rec.id);
                    }
                }
                input.payload.clone()
            }
            names::FACTS => {
                next_fact_offset = next_fact_offset.max(input.offset.saturating_add(1));
                if let Ok(fact) = NodeFact::decode(&input.payload) {
                    if let Some(rewritten) = scenario.rewrite_fact(&fact) {
                        seen_dropped.insert(rewritten.node.clone());
                        capacities.remove(&rewritten.node);
                        rewritten.encode()
                    } else {
                        if fact.draining || fact.blocked {
                            capacities.remove(&fact.node);
                        } else {
                            capacities.insert(fact.node.clone(), fact.max_workloads);
                        }
                        input.payload.clone()
                    }
                } else {
                    input.payload.clone()
                }
            }
            _ => input.payload.clone(),
        };
        let records = cand_sched.step(
            &input.stream,
            input.offset,
            input.timestamp_micros,
            &payload,
        )?;
        steps += 1;
        for rec in &records {
            candidate.fold(rec);
        }
    }

    // Refresh added nodes at the end if the recorded window outlived their
    // silent interval, and drain any dropped node not seen during the window.
    let end_ts = last_ts.saturating_add(1_000_000);
    for added in &scenario.add_nodes {
        let fact = added.to_fact(observed_abi.as_deref(), &observed_serves);
        capacities.insert(fact.node.clone(), fact.max_workloads);
        let payload = fact.encode();
        let records = cand_sched.step(names::FACTS, next_fact_offset, end_ts, &payload)?;
        steps += 1;
        next_fact_offset += 1;
        for rec in &records {
            candidate.fold(rec);
        }
    }
    for dropped in &scenario.drop_nodes {
        if !seen_dropped.contains(dropped) {
            let fact = Scenario::draining_fact(dropped);
            capacities.remove(dropped);
            let payload = fact.encode();
            let records = cand_sched.step(names::FACTS, next_fact_offset, end_ts, &payload)?;
            steps += 1;
            next_fact_offset += 1;
            for rec in &records {
                candidate.fold(rec);
            }
        }
    }

    for extra in scenario.extra_spec_records(observed_abi.as_deref()) {
        wanted.insert(extra.id.clone());
        let payload = extra.encode();
        let records = cand_sched.step(names::SPECS, next_spec_offset, end_ts, &payload)?;
        steps += 1;
        next_spec_offset += 1;
        for rec in &records {
            candidate.fold(rec);
        }
    }

    let recorded = recorded.unwrap_or_else(|| candidate.clone());
    let moved = moved(&recorded, &candidate);
    let capacity = CapacitySummary::compute(&recorded, &candidate, &wanted, &capacities, scenario);
    Ok(InMemorySimulation {
        recorded,
        candidate,
        moved,
        capacity,
        steps,
    })
}

#[cfg(test)]
mod tests;
