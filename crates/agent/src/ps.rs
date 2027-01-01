//! `felixd ps`: each workload's state, holder and positions, and each node,
//! read from the caches and streams. Needs read grants only.

use std::collections::{BTreeMap, BTreeSet, HashMap};

use anyhow::Result;
use felixd_core::class::Failure;
use felixd_core::guest_names::GuestNames;
use felixd_core::labels::{self, Labels};
use felixd_core::lease::Lease;
use felixd_core::node::{self, Drain, NodeInfo};
use felixd_core::placement::{Authority, PlacementRecord};
use felixd_core::schedule::{HeldClaim, NodeFact};
use felixd_core::spec::{Group, WorkloadSpec, WorkloadState};
use felixd_core::status::{self, Found, State};
use felixd_core::{merge, names, output};

use crate::assignments::{self, Placed};
use crate::drain;
use crate::felix::Felix;
use crate::runner;
use crate::settings::Settings;
use crate::snapshots;

/// How many records back from the tail `ps` looks for the divergence record
/// a failure follows.
const DIVERGENCE_LOOK: u64 = 8;
/// How many records back from the tail of `wl.<id>.placed` `ps` looks for
/// the holder's placement record. A node writing records without claims
/// could push it further back; `felixd check` reports those.
const PLACED_LOOK: u64 = 8;
/// How many records back from the tail of `sys.facts` `ps` looks for each
/// node's latest fact. Every node appends one at least every
/// `--facts-every-ms`, so this covers many nodes over many intervals; a node
/// whose fact is further back shows as not yet reported.
const FACTS_LOOK: u64 = 4096;
/// How many `sys.facts` records `ps` reads in one step back.
const FACTS_PAGE: u64 = 256;
/// How long after an assignment lands a node's fact must be appended to
/// count against it, in microseconds. A fact appended sooner may have been
/// built before the node could read the assignment.
pub const REPORT_AFTER_MICROS: u64 = 1_000_000;

/// What `felixd ps` shows.
#[derive(Debug)]
pub struct Report {
    pub workloads: Vec<Workload>,
    pub nodes: Vec<Node>,
    /// Whether the scheduler workload is running, so assignments are in force.
    pub scheduled: bool,
    /// Each group the running specs declare.
    pub groups: Vec<GroupReport>,
}

/// A group of workloads placed together, by name.
#[derive(Debug, PartialEq, Eq)]
pub struct GroupReport {
    pub name: String,
    /// Every member the group lists, with the node holding it.
    pub members: Vec<(String, Option<String>)>,
    pub status: GroupStatus,
}

/// Where a group stands, by the leases.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum GroupStatus {
    /// No member is held yet.
    Waiting,
    /// Every member is held, each where the group's record in force places
    /// it.
    Together,
    /// Every member is held but no record in force matches the group: the
    /// group bound released them, or no scheduler runs.
    Released,
    /// Some member is held and some is not, or a member is held off the
    /// group's record: the group bound passed, or a node died.
    Split,
}

impl GroupStatus {
    pub fn name(self) -> &'static str {
        match self {
            GroupStatus::Waiting => "waiting",
            GroupStatus::Together => "together",
            GroupStatus::Released => "released",
            GroupStatus::Split => "split",
        }
    }
}

/// The status of a group whose members are held by `holders`, against the
/// node each member has in the group's record in force, if there is one.
/// Without a record nothing is together.
pub(crate) fn group_status(
    members: &[(String, Option<String>)],
    record: Option<&BTreeMap<String, String>>,
) -> GroupStatus {
    let held = members
        .iter()
        .filter(|(_, holder)| holder.is_some())
        .count();
    if held == 0 {
        return GroupStatus::Waiting;
    }
    let Some(record) = record else {
        return if held < members.len() {
            GroupStatus::Split
        } else {
            GroupStatus::Released
        };
    };
    let off_record = members
        .iter()
        .any(|(m, holder)| holder.is_some() && holder.as_ref() != record.get(m));
    if held < members.len() || off_record {
        GroupStatus::Split
    } else {
        GroupStatus::Together
    }
}

#[derive(Debug)]
pub struct Workload {
    pub id: String,
    /// `None` when the spec does not decode; `unread` says why.
    pub state: Option<State>,
    /// The live lease.
    pub holder: Option<Lease>,
    /// Whether the holder is marked as draining.
    pub holder_draining: bool,
    /// The scheduler's assignment in force, while a scheduler runs.
    pub assigned: Option<Placed>,
    /// Who placed the holder's claim, while a scheduler runs and the
    /// workload is held.
    pub placed: Option<PlacedBy>,
    /// The claim the holder holds the workload at: its epoch and the
    /// assignment it acted on. Read from the placement record, so it is what
    /// was recorded, not what the node believes now.
    pub held_at: Option<HeldAt>,
    /// The `sys.specs` offset of the spec record in force, from the
    /// `workloads` cache.
    pub spec_record: Option<u64>,
    /// The determinism ABI the spec pins the workload to, if any (#62).
    pub abi: Option<String>,
    /// The effect kinds the spec binds (#71).
    pub bound: BTreeSet<String>,
    /// The names it goes by, as its spec ends on (#454).
    pub names: GuestNames,
    /// The node labels the spec places the workload on (#100).
    pub on: Labels,
    /// The operator's own labels on the spec (#101).
    pub labels: Labels,
    /// Who owns the workload, by its spec (#380).
    pub owner: Option<String>,
    /// Whether the spec asks for a change at the next input, so its holder
    /// steps nothing new until a spec settles it.
    pub changing: bool,
    /// The record level the spec says it needs, 0 for none (#65).
    pub reads: u32,
    /// The most linear memory the spec lets the workload grow to, which the
    /// scheduler fits in a node's memory (#100). `None` when the spec does
    /// not decode.
    pub max_memory: Option<u64>,
    /// The spec record the holder's claim names, as the holder's latest fact
    /// reports it for the lease's epoch. `None` when no such fact was read,
    /// as from a node of an older build.
    pub claim_spec: Option<u64>,
    /// The output stream's next offset.
    pub outputs: u64,
    /// The epoch of the last record on the output stream.
    pub last_epoch: Option<u64>,
    /// The divergence record the output stream ends on, behind any failure
    /// or other note after it, when it names the spec record the workload
    /// runs.
    pub divergence: Option<status::Diverged>,
    /// Where the workload is on each input. For a workload with several
    /// inputs, how far each has been merged.
    pub inputs: Vec<Position>,
    /// For a workload with several inputs, the next step on its merge log.
    pub steps: Option<Position>,
    /// The workload's pending alarm deadline, in microseconds since the Unix
    /// epoch (#456): reported live by its current holder when held, falling
    /// back to its latest snapshot otherwise.
    pub alarm: Option<u64>,
    /// Why some of the above could not be read.
    pub unread: Option<String>,
}

impl Workload {
    /// The spec record the holder's claim names and the newer one in force,
    /// when the holder runs a stale spec.
    pub fn stale_spec(&self) -> Option<(u64, u64)> {
        let claim = self.claim_spec?;
        let in_force = self.spec_record?;
        (claim < in_force).then_some((claim, in_force))
    }
}

/// The claim a workload is held at.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct HeldAt {
    pub epoch: u64,
    /// The `wl.scheduler.out` offset the claim was placed by, when the
    /// scheduler placed it.
    pub assignment: Option<u64>,
    /// The scheduler epoch that wrote that assignment.
    pub scheduler_epoch: Option<u64>,
    /// The assignment is below the oldest record `wl.scheduler.out` still
    /// holds, so what it said can no longer be read.
    pub trimmed: bool,
}

/// How a claim's assignment compares with the one now in force.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AssignmentLag {
    /// The claim's assignment is this many offsets behind; 0 when current.
    Behind(u64),
    /// The claim's assignment is at a higher offset than the one in force,
    /// as when a restarted scheduler rebuilt its table from earlier output.
    Ahead,
    /// The two were written by different scheduler epochs, so an offset
    /// difference says nothing useful.
    OtherEpoch,
    /// The claim's assignment has been trimmed from `wl.scheduler.out`.
    Trimmed,
}

impl HeldAt {
    /// The claim at `epoch` as `placed` recorded it.
    pub(crate) fn of(epoch: u64, placed: &PlacedBy) -> HeldAt {
        let (assignment, scheduler_epoch) = match placed {
            PlacedBy::Recorded(Authority::Assigned {
                assignment,
                scheduler_epoch,
            }) => (Some(*assignment), Some(*scheduler_epoch)),
            _ => (None, None),
        };
        HeldAt {
            epoch,
            assignment,
            scheduler_epoch,
            trimmed: false,
        }
    }

    /// Marks the claim's assignment as trimmed when it is below `oldest`,
    /// the oldest offset `wl.scheduler.out` still holds.
    pub(crate) fn held_from(self, oldest: u64) -> HeldAt {
        HeldAt {
            trimmed: self.assignment.is_some_and(|a| a < oldest),
            ..self
        }
    }

    /// How many offsets of `wl.scheduler.out` the claim's assignment is
    /// behind the one now in force for the workload. Offsets need not be
    /// dense, so this is a difference, not a count of records. `None` when
    /// the claim was not placed by an assignment or none is in force.
    pub fn assignment_lag(&self, in_force: Option<&Placed>) -> Option<AssignmentLag> {
        let in_force = in_force?;
        let held = self.assignment?;
        if self.trimmed {
            return Some(AssignmentLag::Trimmed);
        }
        if self.scheduler_epoch? != in_force.epoch {
            return Some(AssignmentLag::OtherEpoch);
        }
        Some(match in_force.offset.checked_sub(held) {
            Some(behind) => AssignmentLag::Behind(behind),
            None => AssignmentLag::Ahead,
        })
    }
}

/// What `wl.<id>.placed` says about the holder's claim.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum PlacedBy {
    Recorded(Authority),
    /// No placement record for the claim: an older holder, a workload
    /// admitted before placement records, a crash between the claim and the
    /// record, or one still being retried.
    Unknown,
}

/// How far a workload is along a stream.
#[derive(Debug, PartialEq, Eq)]
pub struct Position {
    pub stream: String,
    /// The next offset it takes, as far as the records show.
    pub next: u64,
    /// The stream's next offset.
    pub tail: u64,
}

impl Position {
    /// Records on the stream past `next`. Claims and other records that are
    /// not inputs count too.
    pub fn lag(&self) -> u64 {
        self.tail.saturating_sub(self.next)
    }
}

#[derive(Debug)]
pub struct Node {
    pub id: String,
    /// Whether it has an entry in `nodes`, which it keeps while it runs.
    pub up: bool,
    /// That entry, `None` if there is none or this build cannot read it.
    pub info: Option<NodeInfo>,
    /// Whether it is marked in `drains`.
    pub draining: bool,
    /// The mark, if this build reads it.
    pub mark: Option<Drain>,
    /// How many live leases name it.
    pub leases: usize,
    /// The newest assignment in force that names it, while a scheduler runs.
    pub newest_assignment: Option<Landed>,
    /// Its latest fact on `sys.facts`, if `ps` found one near the tail.
    pub reported: Option<Reported>,
}

/// An assignment on `wl.scheduler.out` and when it landed.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Landed {
    pub offset: u64,
    /// When it was appended, in microseconds since the Unix epoch.
    pub landed_micros: u64,
}

/// What a node's latest fact says.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Reported {
    /// When the fact was appended, in microseconds since the Unix epoch.
    pub appended_micros: u64,
    /// The next `wl.scheduler.out` offset the node had not read. `None` from
    /// a build that does not report it.
    pub assignments: Option<u64>,
    /// The spec record and claim epoch of each workload it held.
    pub held_at: BTreeMap<String, HeldClaim>,
}

/// Whether a node has read the newest assignment naming it, by its facts.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Reading {
    /// No assignment in force names the node, or no scheduler runs.
    Unassigned,
    /// Its latest fact reports reading past the newest assignment naming it.
    Current,
    /// A fact it appended at least [`REPORT_AFTER_MICROS`] after that
    /// assignment landed still reports `assignments` at or below it.
    Lagging,
    /// No fact appended that long after the assignment landed was found:
    /// one comes within the node's facts interval or at its next claim or
    /// release.
    NotYetReported,
    /// Its latest fact does not report `assignments`: a node of an older
    /// build.
    Unknown,
}

impl Reading {
    pub fn name(self) -> &'static str {
        match self {
            Reading::Unassigned => "-",
            Reading::Current => "current",
            Reading::Lagging => "lagging",
            Reading::NotYetReported => "not-yet-reported",
            Reading::Unknown => "unknown",
        }
    }
}

/// Where a node stands on `newest`, the newest assignment naming it, by its
/// latest fact. An `assignments` past the offset settles it whenever the fact
/// was appended; one at or below it counts only from a fact appended at
/// least [`REPORT_AFTER_MICROS`] after the assignment landed.
pub(crate) fn reading(newest: Option<Landed>, reported: Option<&Reported>) -> Reading {
    let Some(newest) = newest else {
        return Reading::Unassigned;
    };
    let Some(reported) = reported else {
        return Reading::NotYetReported;
    };
    let Some(read_to) = reported.assignments else {
        return Reading::Unknown;
    };
    if read_to > newest.offset {
        Reading::Current
    } else if reported.appended_micros < newest.landed_micros.saturating_add(REPORT_AFTER_MICROS) {
        Reading::NotYetReported
    } else {
        Reading::Lagging
    }
}

impl Node {
    /// Whether the node has read the newest assignment naming it.
    pub fn reading(&self) -> Reading {
        reading(self.newest_assignment, self.reported.as_ref())
    }

    /// Whether the node has said that it read its mark and has no claim
    /// under way. A node of an older build, or one that cannot read
    /// `drains`, never does.
    pub fn acknowledged(&self) -> bool {
        node::acknowledges(self.info.as_ref(), self.mark.as_ref())
    }
}

/// Reports on the workloads in `ids`, or every workload when it is empty,
/// and on every node that is up, holds a lease or is marked as draining.
pub async fn ps(settings: &Settings, ids: &[String]) -> Result<Report> {
    labelled(settings, ids, &Labels::new()).await
}

/// [`ps`] of only the workloads whose spec has every label in `selector`,
/// as `felixd run --label` sets them (#101). An empty selector picks every
/// workload.
pub async fn labelled(settings: &Settings, ids: &[String], selector: &Labels) -> Result<Report> {
    let felix = Felix::connect(settings).await?;
    let leases: HashMap<String, Lease> = drain::leases(&felix).await?.into_iter().collect();
    let marks = drain::draining(&felix).await?;
    let draining: BTreeSet<String> = marks.iter().map(|(n, _)| n.clone()).collect();
    let specs = felix.entries(names::WORKLOADS).await?;
    let scheduler = specs
        .iter()
        .find(|(id, _)| id == names::SCHEDULER)
        .and_then(|(_, value)| WorkloadSpec::decode(value).ok())
        .filter(|spec| spec.state == WorkloadState::Running);
    // A scheduler that failed leaves its spec `running`: the failure is on
    // its output stream. If that cannot be read, its assignments still show.
    let scheduled = match &scheduler {
        Some(spec) => !matches!(
            recorded_failure(&felix, names::SCHEDULER, spec).await,
            Ok(Some(_))
        ),
        None => false,
    };
    let followed = if scheduled {
        assignments::read(&felix).await?
    } else {
        assignments::Followed::default()
    };
    // The oldest scheduler record still held. A read that fails is taken as
    // nothing trimmed: it only leaves a trimmed assignment shown as a lag.
    let oldest_assignment = if scheduled {
        felix
            .oldest_held(&names::output_stream(names::SCHEDULER))
            .await
            .unwrap_or(0)
    } else {
        0
    };
    let mut placed = followed.table.clone();
    let declared: BTreeMap<String, Group> = specs
        .iter()
        .filter_map(|(id, value)| {
            let spec = WorkloadSpec::decode(value).ok()?;
            Some((
                id.clone(),
                spec.group
                    .filter(|_| spec.state == WorkloadState::Running)?,
            ))
        })
        .collect();
    let mut workloads = Vec::new();
    for (id, value) in specs {
        if !ids.is_empty() && !ids.contains(&id) {
            continue;
        }
        // A selector picks by the spec's own labels (#101); a spec that does
        // not decode has none, so a selector leaves it out.
        if !selector.is_empty()
            && !WorkloadSpec::decode(&value)
                .is_ok_and(|spec| labels::matches(&spec.labels, selector))
        {
            continue;
        }
        let holder = leases.get(&id).cloned();
        let assigned = placed.remove(&id).or_else(|| {
            let group = declared.get(&id)?;
            followed.group_placed(&id, group)
        });
        let holder_draining = holder.as_ref().is_some_and(|l| draining.contains(&l.owner));
        let mut workload = Workload {
            owner: None,
            id,
            state: None,
            assigned,
            placed: None,
            held_at: None,
            holder,
            holder_draining,
            spec_record: None,
            abi: None,
            bound: BTreeSet::new(),
            names: GuestNames::default(),
            on: Labels::new(),
            labels: Labels::new(),
            changing: false,
            reads: 0,
            max_memory: None,
            claim_spec: None,
            outputs: 0,
            last_epoch: None,
            divergence: None,
            inputs: Vec::new(),
            steps: None,
            alarm: None,
            unread: None,
        };
        match WorkloadSpec::decode(&value) {
            Ok(spec) => {
                workload.spec_record = spec.record;
                workload.abi = spec.abi.clone();
                workload.bound = spec.bound_kinds();
                workload.names = spec.names_at(u64::MAX).clone();
                workload.on = spec.on.clone();
                workload.labels = spec.labels.clone();
                workload.owner = spec.owner.clone();
                workload.changing = spec.change.is_some();
                workload.reads = spec.reads;
                workload.max_memory = Some(spec.limits.max_memory_bytes);
                if let Err(error) = read_streams(&felix, &spec, &mut workload).await {
                    workload.unread = Some(format!("{error:#}"));
                }
                let epoch = workload.holder.as_ref().map_or(0, |l| l.epoch);
                if scheduled && epoch > 0 {
                    match placement(&felix, &workload.id, epoch).await {
                        Ok(placed) => {
                            workload.held_at =
                                Some(HeldAt::of(epoch, &placed).held_from(oldest_assignment));
                            workload.placed = Some(placed);
                        }
                        Err(error) if workload.unread.is_none() => {
                            workload.unread = Some(format!("{error:#}"));
                        }
                        Err(_) => {}
                    }
                }
            }
            Err(error) => workload.unread = Some(format!("the spec does not decode: {error}")),
        }
        workloads.push(workload);
    }
    for id in ids {
        anyhow::ensure!(workloads.iter().any(|w| &w.id == id), "no workload {id}");
    }

    let mut nodes: BTreeMap<String, Node> = BTreeMap::new();
    for (id, value) in felix.entries(names::NODES).await? {
        let entry = node_entry(&mut nodes, &id);
        entry.up = true;
        entry.info = NodeInfo::decode(&value).ok();
    }
    for (id, mark) in marks {
        let entry = node_entry(&mut nodes, &id);
        entry.draining = true;
        entry.mark = mark;
    }
    for lease in leases.values() {
        node_entry(&mut nodes, &lease.owner).leases += 1;
    }
    let wanted: BTreeSet<String> = nodes.keys().cloned().collect();
    let mut facts = latest_facts(&felix, &wanted).await?;
    if scheduled {
        let mut landed = HashMap::new();
        for (node, offset) in newest_assignments(&followed) {
            let landed_micros = match landed.get(&offset) {
                Some(&micros) => micros,
                None => {
                    let micros = landed_at(&felix, offset).await?;
                    landed.insert(offset, micros);
                    micros
                }
            };
            node_entry(&mut nodes, &node).newest_assignment = Some(Landed {
                offset,
                landed_micros,
            });
        }
    }
    for workload in &mut workloads {
        workload.claim_spec = claim_spec(workload.holder.as_ref(), &workload.id, &facts);
        workload.alarm = workload_alarm(
            &workload.id,
            workload.holder.as_ref(),
            &nodes,
            workload.alarm,
        );
    }
    for node in nodes.values_mut() {
        node.reported = facts.remove(&node.id);
    }
    let groups = group_reports(&declared, &leases, &followed);
    Ok(Report {
        workloads,
        nodes: nodes.into_values().collect(),
        scheduled,
        groups,
    })
}

/// The pending alarm deadline for `id`: the live deadline reported by its
/// current holder's `nodes` entry when held and up, falling back to
/// `snapshot` otherwise (#456).
pub(crate) fn workload_alarm(
    id: &str,
    holder: Option<&Lease>,
    nodes: &BTreeMap<String, Node>,
    snapshot: Option<u64>,
) -> Option<u64> {
    let live = holder
        .and_then(|lease| nodes.get(&lease.owner))
        .filter(|node| node.up)
        .and_then(|node| node.info.as_ref())
        .and_then(|info| info.alarms.get(id).copied());
    live.or(snapshot)
}

/// A report for each group name whose members all declare the same group.
/// Members that disagree on a name are not reported.
fn group_reports(
    declared: &BTreeMap<String, Group>,
    leases: &HashMap<String, Lease>,
    followed: &assignments::Followed,
) -> Vec<GroupReport> {
    let mut by_name: BTreeMap<&str, Option<&Group>> = BTreeMap::new();
    for group in declared.values() {
        by_name
            .entry(&group.name)
            .and_modify(|found| {
                if *found != Some(group) {
                    *found = None;
                }
            })
            .or_insert(Some(group));
    }
    by_name
        .into_values()
        .flatten()
        .map(|group| {
            let members: Vec<(String, Option<String>)> = group
                .members
                .iter()
                .map(|m| (m.clone(), leases.get(m).map(|l| l.owner.clone())))
                .collect();
            let record = followed.group_record(group);
            GroupReport {
                name: group.name.clone(),
                status: group_status(&members, record),
                members,
            }
        })
        .collect()
}

fn node_entry<'a>(nodes: &'a mut BTreeMap<String, Node>, id: &str) -> &'a mut Node {
    nodes.entry(id.to_owned()).or_insert_with(|| Node {
        id: id.to_owned(),
        up: false,
        info: None,
        draining: false,
        mark: None,
        leases: 0,
        newest_assignment: None,
        reported: None,
    })
}

/// Why workload `id` failed, if the last record on its output stream is a
/// failure under the cache version of `spec` or a later one. The failure
/// stays there, and only there, until the spec changes: no node writes
/// `failed` into `workloads`. `None` too when the stream does not exist or
/// the cache no longer holds `spec`.
pub async fn recorded_failure(
    felix: &Felix,
    id: &str,
    spec: &WorkloadSpec,
) -> Result<Option<Failure>> {
    let Some(tail) = felix.read_tail_if_exists(&spec.output).await? else {
        return Ok(None);
    };
    let Some(last) = felix.last_record(&spec.output, tail).await? else {
        return Ok(None);
    };
    failure_in(felix, id, spec, &last.payload).await
}

/// As [`recorded_failure`], for `last`, the last record already read.
pub(crate) async fn failure_in(
    felix: &Felix,
    id: &str,
    spec: &WorkloadSpec,
    last: &[u8],
) -> Result<Option<Failure>> {
    if status::failure_version(last).is_none() {
        return Ok(None);
    }
    let Some(version) = spec_version(felix, id, spec).await? else {
        return Ok(None);
    };
    Ok(status::failed(last, version))
}

/// The `workloads` cache version of workload `id`, if the cache still holds
/// `spec` there.
async fn spec_version(felix: &Felix, id: &str, spec: &WorkloadSpec) -> Result<Option<u64>> {
    let Some(found) = felix.cache_get_versioned(names::WORKLOADS, id).await? else {
        return Ok(None);
    };
    let same = WorkloadSpec::decode(&found.value).is_ok_and(|current| current == *spec);
    Ok(same.then_some(found.version))
}

/// The `wl.scheduler.out` offset of the newest assignment in force naming
/// each node, by node, from the table and the group placements.
pub(crate) fn newest_assignments(followed: &assignments::Followed) -> BTreeMap<String, u64> {
    let mut newest: BTreeMap<String, u64> = BTreeMap::new();
    let placed = followed.table.values().map(|p| (&p.node, p.offset));
    let grouped = followed
        .groups
        .values()
        .flat_map(|g| g.members.values().map(move |node| (node, g.offset)));
    for (node, offset) in placed.chain(grouped) {
        let entry = newest.entry(node.clone()).or_insert(offset);
        *entry = (*entry).max(offset);
    }
    newest
}

/// When the scheduler output at `offset` was appended. The stream is never
/// trimmed, so the record is there.
async fn landed_at(felix: &Felix, offset: u64) -> Result<u64> {
    let stream = names::output_stream(names::SCHEDULER);
    let records = felix.read_range(&stream, offset, offset + 1).await?;
    let record = records
        .first()
        .ok_or_else(|| anyhow::anyhow!("no record at {stream}:{offset}"))?;
    Ok(record.timestamp_micros)
}

/// The latest fact of each node in `wanted`, looking back up to
/// [`FACTS_LOOK`] records from the tail of `sys.facts`.
async fn latest_facts(
    felix: &Felix,
    wanted: &BTreeSet<String>,
) -> Result<HashMap<String, Reported>> {
    let mut found = HashMap::new();
    let Some(tail) = felix.read_tail_if_exists(names::FACTS).await? else {
        return Ok(found);
    };
    let floor = tail.saturating_sub(FACTS_LOOK);
    let mut end = tail;
    while end > floor && found.len() < wanted.len() {
        let from = end.saturating_sub(FACTS_PAGE).max(floor);
        let (records, ended) = felix.read_back(names::FACTS, from, end).await?;
        fold_facts(
            records
                .iter()
                .rev()
                .map(|r| (r.timestamp_micros, &r.payload[..])),
            wanted,
            &mut found,
        );
        if ended {
            break;
        }
        end = from;
    }
    Ok(found)
}

/// Adds the first fact of each node in `wanted` not yet in `found`, from
/// `newest_first` records of `sys.facts` with their append times. Records
/// that do not decode are skipped.
pub(crate) fn fold_facts<'a>(
    newest_first: impl Iterator<Item = (u64, &'a [u8])>,
    wanted: &BTreeSet<String>,
    found: &mut HashMap<String, Reported>,
) {
    for (appended_micros, payload) in newest_first {
        let Ok(fact) = NodeFact::decode(payload) else {
            continue;
        };
        if !wanted.contains(&fact.node) || found.contains_key(&fact.node) {
            continue;
        }
        found.insert(
            fact.node,
            Reported {
                appended_micros,
                assignments: fact.assignments,
                held_at: fact.held_at,
            },
        );
    }
}

/// The spec record the claim of `holder` on workload `id` names, as the
/// holder's latest fact reports it for the lease's epoch.
pub(crate) fn claim_spec(
    holder: Option<&Lease>,
    id: &str,
    facts: &HashMap<String, Reported>,
) -> Option<u64> {
    let lease = holder?;
    let claim = facts.get(&lease.owner)?.held_at.get(id)?;
    (claim.epoch == lease.epoch).then_some(claim.spec)
}

/// The placement record of the claim at `epoch`. It is near the tail: one
/// record per claim, and a claim after it would have a later epoch.
async fn placement(felix: &Felix, id: &str, epoch: u64) -> Result<PlacedBy> {
    let stream = names::placed_stream(id);
    let Some(tail) = felix.read_tail_if_exists(&stream).await? else {
        return Ok(PlacedBy::Unknown);
    };
    let (recent, _) = felix
        .read_back(&stream, tail.saturating_sub(PLACED_LOOK), tail)
        .await?;
    Ok(placed_by(recent.iter().map(|r| &r.payload[..]), epoch))
}

/// The newest record for `epoch` among `records`, oldest first. A retried
/// append can leave two for one epoch.
fn placed_by<'a>(records: impl DoubleEndedIterator<Item = &'a [u8]>, epoch: u64) -> PlacedBy {
    records
        .rev()
        .filter_map(|r| PlacementRecord::decode(r).ok())
        .find(|p| p.epoch == epoch)
        .map_or(PlacedBy::Unknown, |p| PlacedBy::Recorded(p.authority))
}

/// Reads the state and positions from the workload's streams into
/// `workload`.
async fn read_streams(felix: &Felix, spec: &WorkloadSpec, workload: &mut Workload) -> Result<()> {
    let outputs = felix.read_tail(&spec.output).await?;
    workload.outputs = outputs;
    let last = felix.last_record(&spec.output, outputs).await?;
    let last = last.map(|r| r.payload);
    workload.last_epoch = last
        .as_deref()
        .and_then(|r| output::decode(r).ok())
        .map(|r| r.epoch());
    // The spec's version only matters when the last record is a failure.
    let spec_version = match last.as_deref() {
        Some(last) if status::failure_version(last).is_some() => {
            spec_version(felix, &workload.id, spec).await?
        }
        _ => None,
    };
    workload.state = Some(status::state(Found {
        spec,
        lease: workload.holder.as_ref(),
        last_record: last.as_deref(),
        spec_version,
    }));
    if let (Some(record), Some(last)) = (spec.record, last.as_deref())
        && status::may_follow_divergence(last)
    {
        let (recent, _) = felix
            .read_back(
                &spec.output,
                outputs.saturating_sub(DIVERGENCE_LOOK),
                outputs,
            )
            .await?;
        workload.divergence = status::divergence(recent.iter().map(|r| r.payload.as_ref()), record);
    }

    let written = runner::last_output(felix, &spec.output, outputs)
        .await?
        .map(|(_, w)| w.header);
    let snap_stream = names::snapshot_stream(&workload.id);
    let snap_tail = felix.read_tail(&snap_stream).await?;
    let snapshot = snapshots::latest(felix, &snap_stream, snap_tail)
        .await
        .map_err(snapshots::ReadError::into_anyhow)?
        .snapshot
        .map(|s| s.taken().header);
    workload.alarm = snapshot.and_then(|s| s.alarm).map(|a| a.due);
    let next = status::next_step(written, snapshot)
        .max(workload.holder.as_ref().and_then(|l| l.step).unwrap_or(0));
    if !spec.merged() {
        workload.inputs.push(Position {
            stream: spec.inputs[0].clone(),
            next,
            tail: felix.read_tail(&spec.inputs[0]).await?,
        });
        return Ok(());
    }
    let merge_stream = names::merge_stream(&workload.id);
    let merge_tail = felix.read_tail(&merge_stream).await?;
    let last_merged = felix.last_record(&merge_stream, merge_tail).await?;
    let decoded = last_merged
        .as_ref()
        .map(|r| merge::decode(&r.payload))
        .transpose()?;
    let sources = spec.sources();
    let cursor = merge::cursor(decoded.as_ref(), sources.len())?;
    for (input, merged) in sources.iter().zip(cursor) {
        workload.inputs.push(Position {
            stream: input.clone(),
            next: merged,
            tail: felix.read_tail(input).await?,
        });
    }
    workload.steps = Some(Position {
        stream: merge_stream,
        next,
        tail: merge_tail,
    });
    Ok(())
}

#[cfg(test)]
mod tests;
