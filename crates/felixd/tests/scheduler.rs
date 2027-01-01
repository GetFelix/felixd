//! The scheduler workload (#60): it assigns workloads to nodes, the nodes
//! claim what is assigned to them through the lease, its assignments carry
//! on after its own node dies, nothing waits on an assignee that cannot take
//! the work or on a scheduler with no holder, an assignee that does nothing
//! is passed over after the bound, a replay assigns the same way, each claim
//! records who placed it on `wl.<id>.placed`, with `keep_snapshots` its
//! holder deletes the node facts it no longer reads, and without a scheduler
//! nodes delete old facts and a later scheduler starts after them.
//!
//! Needs a Felix broker; see `common`.

mod common;

use std::collections::{BTreeSet, HashMap};
use std::process::ExitStatus;
use std::time::{Duration, Instant};

use bytes::Bytes;
use common::{Agent, INPUT, LEASE_TTL, TestFelix, eventually, replication_factor, test_felix};
use felixd_agent::admin::{StreamKind, ensure_stream};
use felixd_agent::assignments::{self, Placed};
use felixd_agent::drain;
use felixd_agent::felix::Felix;
use felixd_agent::ps;
use felixd_core::names;
use felixd_core::node::NodeInfo;
use felixd_core::output;
use felixd_core::placement::{Authority, PlacementRecord, Reason};
use felixd_core::schedule::{self, Change, NodeFact, SILENT_INTERVALS};
use felixd_core::spec::{SpecRecord, WorkloadState};
use felixd_core::trim::Trim;

/// How long the tests wait for anything that should happen within a few
/// lease TTLs.
const SOON: Duration = Duration::from_secs(90);
/// How often test nodes append facts, so a dead one goes silent quickly.
const FACTS_EVERY: Duration = Duration::from_secs(1);

/// Starts a node that leaves workloads to their assignee for up to `bound`
/// and waits as long for the scheduler to assign a new one, so a test sees
/// the fallback only where it means to.
fn start(t: &TestFelix, node: &str, bound: Duration) -> Agent {
    start_with(t, node, bound, "", &[])
}

fn start_with(t: &TestFelix, node: &str, bound: Duration, faults: &str, more: &[&str]) -> Agent {
    let bound = bound.as_millis().to_string();
    let every = FACTS_EVERY.as_millis().to_string();
    let mut args = vec![
        "--assignment-bound-ms",
        &bound,
        "--assignment-grace-ms",
        &bound,
        "--facts-every-ms",
        &every,
    ];
    args.extend(more);
    t.start_node_with_args(node, faults, LEASE_TTL, &args)
}

/// Submits the scheduler, snapshotting often so a takeover restores from a
/// snapshot, with `more` arguments.
fn run_scheduler(t: &TestFelix, more: &[&str]) {
    let module = felixd_testkit::workload("scheduler");
    let mut args = vec!["--snapshot-every", "5"];
    args.extend(more);
    let status = t.run_on(
        names::SCHEDULER,
        &module,
        &[names::SPECS, names::FACTS],
        &args,
    );
    assert!(status.success());
}

/// Submits the counter as `id`, reading [`INPUT`].
async fn run_counter(t: &TestFelix, id: &str) -> ExitStatus {
    run_counter_with(t, id, &[]).await
}

/// As [`run_counter`], submitted with `more` arguments.
async fn run_counter_with(t: &TestFelix, id: &str, more: &[&str]) -> ExitStatus {
    let kind = StreamKind {
        replication_factor: replication_factor(),
    };
    ensure_stream(&t.settings, INPUT, kind).await.unwrap();
    t.run(id, &felixd_testkit::workload("counter"), INPUT, more)
}

/// The node holding `id`'s lease once it has its epoch.
async fn holder(t: &TestFelix, id: &str) -> Option<String> {
    t.lease(id)
        .await
        .filter(|(lease, _)| lease.epoch > 0)
        .map(|(lease, _)| lease.owner)
}

async fn assigned(t: &TestFelix) -> HashMap<String, Placed> {
    assignments::read(&t.felix).await.unwrap().table
}

/// Waits for `id` to be assigned and returns the assignment.
async fn assignment(t: &TestFelix, id: &str) -> Placed {
    eventually(&format!("an assignment for {id}"), SOON, || async {
        assigned(t).await.remove(id)
    })
    .await
}

/// Waits until every one of `nodes` has a fact `sys.facts` still holds. A
/// scheduler that trims the stream may already have deleted the first ones.
async fn facts_from(t: &TestFelix, nodes: &[&str]) {
    eventually("a fact from every node", SOON, || async {
        let heard: BTreeSet<String> = t
            .read_readable(names::FACTS)
            .await
            .iter()
            .filter_map(|(_, r)| NodeFact::decode(r).ok())
            .map(|f| f.node)
            .collect();
        nodes.iter().all(|n| heard.contains(*n)).then_some(())
    })
    .await;
}

/// Starts the scheduler on `nodes` and waits until it runs and has heard
/// from all of them. Returns its holder.
async fn scheduler_on(t: &TestFelix, nodes: &[&str]) -> String {
    scheduler_with(t, nodes, &[]).await
}

/// As [`scheduler_on`], submitted with `more` arguments.
async fn scheduler_with(t: &TestFelix, nodes: &[&str], more: &[&str]) -> String {
    run_scheduler(t, more);
    let holder = eventually("the scheduler to be claimed", SOON, || {
        holder(t, names::SCHEDULER)
    })
    .await;
    facts_from(t, nodes).await;
    // Claimed is not running: a scheduler that starts slowly, as in a
    // worker, catches up on its inputs side by side, and a test that
    // submits now could have its spec read before the nodes' facts.
    eventually(
        "the scheduler to take in every node's fact",
        SOON,
        || async {
            let heard = merged_facts(t).await;
            nodes
                .iter()
                .all(|n| heard.iter().any(|f| f == n))
                .then_some(())
        },
    )
    .await;
    holder
}

/// The node of every fact the scheduler has taken into its merge log.
async fn merged_facts(t: &TestFelix) -> Vec<String> {
    let offsets: BTreeSet<u64> = t
        .read_readable(&names::merge_stream(names::SCHEDULER))
        .await
        .iter()
        .filter_map(|(_, r)| match felixd_core::merge::decode(r) {
            Ok(felixd_core::merge::Record::Entry { entry, .. }) if entry.input == FACTS_INPUT => {
                Some(entry.offset)
            }
            _ => None,
        })
        .collect();
    t.read_readable(names::FACTS)
        .await
        .into_iter()
        .filter(|(offset, _)| offsets.contains(offset))
        .filter_map(|(_, r)| NodeFact::decode(&r).ok().map(|f| f.node))
        .collect()
}

/// Waits for `id` to be held and checks it is held by its assignee.
async fn held_by_assignee(t: &TestFelix, id: &str) -> String {
    let owner = eventually(&format!("{id} to be claimed"), SOON, || holder(t, id)).await;
    // Read after the claim: a scheduler that has just taken over may assign
    // to a node that died before it finds the node silent, and then assign
    // again to the one that claims.
    let placed = assignment(t, id).await;
    assert_eq!(
        owner, placed.node,
        "{id} is assigned to {} but {owner} claimed it",
        placed.node
    );
    owner
}

/// A fact for a node that is not running, which the scheduler then takes
/// for one with room. Its long interval keeps it from going silent during
/// a test, and its id sorts before every test node's, so it is picked first.
async fn fake_fact(t: &TestFelix, node: &str) {
    let fact = NodeFact {
        claims: Default::default(),
        resources: Default::default(),
        leaves: BTreeSet::new(),
        drained: Default::default(),
        machine: None,
        reads: Some(felixd_core::node::READS),
        labels: Default::default(),
        abi: Some(felixd_runtime::abi()),
        serves: Default::default(),
        node: node.into(),
        every_ms: 3_600_000,
        max_workloads: 64,
        held: 0,
        holding: Default::default(),
        draining: false,
        blocked: false,
        relist: 0,
        assignments: None,
        held_at: Default::default(),
        returning: false,
    };
    t.felix.publish(names::FACTS, fact.encode()).await.unwrap();
    facts_from(t, &[node]).await;
}

/// As [`fake_fact`], and waits until the running scheduler has taken the
/// fact in.
async fn fake_fact_heard(t: &TestFelix, node: &str) {
    fake_fact(t, node).await;
    // The scheduler reads its two inputs side by side, so a spec appended
    // after this fact can still reach it first, as when it is catching up
    // after a slow start. Tests that submit next mean the fact to come
    // first, so wait until the scheduler has taken it into its merge log.
    eventually("the scheduler to take the fact in", SOON, || async {
        merged_facts(t)
            .await
            .iter()
            .any(|f| f == node)
            .then_some(())
    })
    .await;
}

/// `sys.facts`'s place among the scheduler's inputs, as [`run_scheduler`]
/// lists them.
const FACTS_INPUT: u16 = 1;

/// A `nodes` entry for a node that is not running, rewritten every renewal
/// interval as a live node's is, until dropped.
struct FakeEntry(tokio::task::JoinHandle<()>);

impl Drop for FakeEntry {
    fn drop(&mut self) {
        self.0.abort();
    }
}

async fn fake_entry(t: &TestFelix, node: &str, held: usize) -> FakeEntry {
    let info = NodeInfo {
        claims: Default::default(),
        machine: None,
        resources: Default::default(),
        labels: Default::default(),
        abi: Some(felixd_runtime::abi()),
        serves: Default::default(),
        reads: felixd_core::node::READS,
        version: "0.0.0".into(),
        max_workloads: 64,
        held,
        draining: None,
        blocked: false,
        assignments: None,
        alarms: Default::default(),
    };
    let felix = Felix::connect(&t.settings).await.unwrap();
    let node = node.to_owned();
    let every = LEASE_TTL / 3;
    FakeEntry(tokio::spawn(async move {
        loop {
            let value = Bytes::from(info.encode());
            felix.cache_put(names::NODES, &node, value).await.unwrap();
            tokio::time::sleep(every).await;
        }
    }))
}

/// Submits `id`, waits for it to be assigned to `to` and returns when the
/// test saw that.
async fn assigned_to(t: &TestFelix, id: &str, to: &str) -> Instant {
    assert!(run_counter(t, id).await.success());
    let placed = assignment(t, id).await;
    assert_eq!(placed.node, to);
    Instant::now()
}

/// How long until a node in `nodes` holds `id`, at most `within`.
async fn claimed_by(t: &TestFelix, id: &str, nodes: &[&str], within: Duration) -> Duration {
    let since = Instant::now();
    let owner = eventually(&format!("a live node to claim {id}"), within, || {
        holder(t, id)
    })
    .await;
    assert!(nodes.contains(&owner.as_str()), "{owner} holds {id}");
    since.elapsed()
}

/// The output records on the scheduler's output stream.
async fn scheduler_outputs(t: &TestFelix) -> usize {
    t.read_all(&names::output_stream(names::SCHEDULER))
        .await
        .iter()
        .filter(|(_, r)| !output::is_marker(r))
        .count()
}

#[tokio::test]
async fn assignments_carry_on_after_the_scheduler_s_node_dies() {
    let Some(t) = test_felix().await else {
        return;
    };
    // A bound far past the test's waits, so every claim below is one the
    // assignment made, not the fallback.
    let bound = Duration::from_secs(300);
    let ids = ["s1-a", "s1-b", "s1-c"];
    let mut agents: HashMap<&str, Agent> = ids.iter().map(|&n| (n, start(&t, n, bound))).collect();
    let first = scheduler_on(&t, &ids).await;
    for id in ["w-1", "w-2", "w-3"] {
        assert!(run_counter(&t, id).await.success());
        held_by_assignee(&t, id).await;
    }
    let on_first: Vec<String> = assigned(&t)
        .await
        .into_iter()
        .filter(|(_, p)| p.node == first)
        .map(|(id, _)| id)
        .collect();

    eprintln!("killing {first}, which runs the scheduler");
    agents.get_mut(first.as_str()).unwrap().kill();
    let second = eventually("another node to take the scheduler over", SOON, || async {
        holder(&t, names::SCHEDULER).await.filter(|n| *n != first)
    })
    .await;
    eprintln!("{second} took the scheduler over");
    // The new holder finds the dead node silent and moves what it had. Wait
    // for the assigned node itself to leave `first` rather than for any new
    // offset: a periodic `Change::Table` tick at a 10-minute boundary
    // advances the offset before the dead node goes silent.
    for id in &on_first {
        eventually(&format!("{id} to move off {first}"), SOON, || async {
            assigned(&t).await.remove(id).filter(|p| p.node != first)
        })
        .await;
    }
    // Until the scheduler finds the dead node silent it may still assign to
    // it, and other nodes then take that by first claim wins.
    tokio::time::sleep(FACTS_EVERY * SILENT_INTERVALS as u32 + Duration::from_secs(5)).await;

    for id in ["w-4", "w-5", "w-6"] {
        assert!(run_counter(&t, id).await.success());
        let owner = held_by_assignee(&t, id).await;
        assert_ne!(owner, first);
    }
    let (ok, report) = t.check(&["--id", names::SCHEDULER]);
    assert!(ok, "felixd check found problems:\n{report}");
}

/// The placement record of `id`'s claim at `epoch`, once it lands.
async fn placement_of(t: &TestFelix, id: &str, epoch: u64) -> Authority {
    let stream = names::placed_stream(id);
    eventually(
        &format!("a placement record for {id} at {epoch}"),
        SOON,
        || async {
            t.read_all(&stream)
                .await
                .iter()
                .filter_map(|(_, r)| PlacementRecord::decode(r).ok())
                .find(|p| p.epoch == epoch)
                .map(|p| p.authority)
        },
    )
    .await
}

async fn epoch_of(t: &TestFelix, id: &str) -> u64 {
    t.lease(id).await.expect("a lease").0.epoch
}

#[tokio::test]
async fn each_claim_records_who_placed_it_and_check_finds_a_record_without_a_claim() {
    let Some(t) = test_felix().await else {
        return;
    };
    let bound = Duration::from_secs(300);
    let nodes = ["s9-a", "s9-b"];
    let mut agents: HashMap<&str, Agent> =
        nodes.iter().map(|&n| (n, start(&t, n, bound))).collect();
    scheduler_on(&t, &nodes).await;
    let scheduler_epoch = epoch_of(&t, names::SCHEDULER).await;
    assert_eq!(
        placement_of(&t, names::SCHEDULER, scheduler_epoch).await,
        Authority::FirstClaim {
            reason: Reason::Scheduler
        }
    );

    assert!(run_counter(&t, "placed").await.success());
    let owner = held_by_assignee(&t, "placed").await;
    let first = epoch_of(&t, "placed").await;
    let Authority::Assigned {
        assignment,
        scheduler_epoch: by,
    } = placement_of(&t, "placed", first).await
    else {
        panic!("the assignee's claim is not recorded as assigned");
    };
    assert_eq!(by, scheduler_epoch);
    assert_eq!(
        assignment_at(&t, assignment, "placed").await.as_deref(),
        Some(owner.as_str()),
        "the placement record names no record that put the workload on {owner}"
    );
    // The holder's facts name its claim, and its facts and `nodes` entry
    // say it has read past the assignment it claimed on (#246).
    eventually("the holder to report its claim and reads", SOON, || async {
        let fact = t
            .read_readable(names::FACTS)
            .await
            .iter()
            .rev()
            .filter_map(|(_, r)| NodeFact::decode(r).ok())
            .find(|f| f.node == owner)?;
        let claim = fact.held_at.get("placed")?;
        let entry = t.felix.cache_get(names::NODES, &owner).await.ok()??;
        let info = NodeInfo::decode(&entry).ok()?;
        (claim.epoch == first
            && fact.assignments.is_some_and(|a| a > assignment)
            && info.assignments.is_some_and(|a| a > assignment))
        .then_some(())
    })
    .await;
    // `ps` reads the same facts: the holder has read its newest assignment,
    // and its claim names the spec record in force.
    eventually(
        "ps to show the holder current on its assignments",
        SOON,
        || async {
            let report = ps::ps(&t.settings, &["placed".to_owned()]).await.ok()?;
            let node = report.nodes.iter().find(|n| n.id == owner)?;
            let w = &report.workloads[0];
            (node.reading() == ps::Reading::Current
                && w.claim_spec.is_some()
                && w.claim_spec == w.spec_record
                && w.stale_spec().is_none())
            .then_some(())
        },
    )
    .await;

    // A crash: the next holder records its own claim.
    eprintln!("killing {owner}, which holds the workload");
    agents.get_mut(owner.as_str()).unwrap().kill();
    let next = eventually("another node to claim the workload", SOON, || async {
        let (lease, _) = t.lease("placed").await?;
        (lease.epoch > first && lease.owner != owner).then_some(lease.epoch)
    })
    .await;
    placement_of(&t, "placed", next).await;
    let (ok, report) = t.check(&["--id", "placed"]);
    assert!(ok, "felixd check found problems:\n{report}");

    // A record no claim stands behind, as a node without the lease could write.
    let rogue = PlacementRecord {
        epoch: next + 100,
        authority: Authority::FirstClaim {
            reason: Reason::NoScheduler,
        },
    };
    t.felix
        .publish(&names::placed_stream("placed"), rogue.encode())
        .await
        .unwrap();
    let (ok, report) = t.check(&["--id", "placed"]);
    assert!(!ok, "felixd check passed a placement record with no claim");
    assert!(
        report.contains(&format!("names epoch {}", next + 100)),
        "{report}"
    );
}

/// The node the scheduler output at `offset` puts `id` on.
async fn assignment_at(t: &TestFelix, offset: u64, id: &str) -> Option<String> {
    let records = t.read_all(&names::output_stream(names::SCHEDULER)).await;
    let (_, record) = records.iter().find(|(at, _)| *at == offset)?;
    let output::Record::Output(_, addressed) = output::decode(record).ok()? else {
        return None;
    };
    match schedule::Record::decode(addressed.payload).ok()?.change {
        Change::Assign { workload, node } if workload == id => node,
        Change::Table {
            mut assignments, ..
        } => assignments.remove(id),
        _ => None,
    }
}

#[tokio::test]
async fn a_workload_assigned_to_a_dead_node_is_claimed_at_once() {
    let Some(t) = test_felix().await else {
        return;
    };
    let bound = Duration::from_secs(30);
    let nodes = ["s2-a", "s2-b"];
    let _agents: Vec<Agent> = nodes.iter().map(|n| start(&t, n, bound)).collect();
    scheduler_on(&t, &nodes).await;
    // It said it was there, but it has no `nodes` entry.
    fake_fact_heard(&t, "a-ghost").await;
    assigned_to(&t, "dead", "a-ghost").await;
    let took = claimed_by(&t, "dead", &nodes, bound).await;
    assert!(took < bound / 2, "claimed {took:?} after the assignment");
}

#[tokio::test]
async fn a_workload_assigned_to_a_full_node_is_claimed_at_once() {
    let Some(t) = test_felix().await else {
        return;
    };
    let bound = Duration::from_secs(30);
    let nodes = ["s5-a", "s5-b"];
    let _agents: Vec<Agent> = nodes.iter().map(|n| start(&t, n, bound)).collect();
    scheduler_on(&t, &nodes).await;
    // Its fact is out of date: its `nodes` entry says it is full.
    let _entry = fake_entry(&t, "a-full", 64).await;
    fake_fact_heard(&t, "a-full").await;
    assigned_to(&t, "full", "a-full").await;
    let took = claimed_by(&t, "full", &nodes, bound).await;
    assert!(took < bound / 2, "claimed {took:?} after the assignment");
}

#[tokio::test]
async fn with_the_scheduler_down_a_new_workload_does_not_wait() {
    let Some(t) = test_felix().await else {
        return;
    };
    let bound = Duration::from_secs(30);
    let nodes = ["s6-a", "s6-b"];
    let _agents: Vec<Agent> = nodes.iter().map(|n| start(&t, n, bound)).collect();
    assert!(run_counter(&t, "seed").await.success());
    eventually("seed to be claimed", SOON, || holder(&t, "seed")).await;
    // A scheduler spec no node will run: without its spec record every node
    // leaves it to an operator, so its lease never has a holder.
    let mut spec = t.spec_of("seed").await;
    spec.record = None;
    spec.output = names::output_stream(names::SCHEDULER);
    t.felix
        .cache_put(
            names::WORKLOADS,
            names::SCHEDULER,
            Bytes::from(spec.encode()),
        )
        .await
        .unwrap();
    // Every node has seen it before the workload comes.
    tokio::time::sleep(Duration::from_secs(3)).await;
    assert!(holder(&t, names::SCHEDULER).await.is_none());
    assert!(run_counter(&t, "free").await.success());
    let took = claimed_by(&t, "free", &nodes, bound).await;
    assert!(took < bound / 2, "claimed {took:?} after it was submitted");
}

#[tokio::test]
async fn a_workload_the_scheduler_has_no_room_for_is_claimed_where_room_appears() {
    let Some(t) = test_felix().await else {
        return;
    };
    // Long waits, so a node that waited on the scheduler would show.
    let bound = Duration::from_secs(60);
    let nodes = ["s7-a", "s7-b"];
    let _agents: Vec<Agent> = nodes
        .iter()
        .map(|n| start_with(&t, n, bound, "", &["--max-workloads", "1"]))
        .collect();
    scheduler_on(&t, &nodes).await;
    // One node holds the scheduler, the other this: both are full.
    assert!(run_counter(&t, "first").await.success());
    eventually("first to be claimed", SOON, || holder(&t, "first")).await;
    tokio::time::sleep(Duration::from_secs(2)).await;
    assert!(run_counter(&t, "late").await.success());
    let record = t.spec_of("late").await.record.expect("a spec record");
    eventually("the scheduler to pass late's spec", SOON, || async {
        (assignments::read(&t.felix).await.unwrap().specs > record).then_some(())
    })
    .await;
    assert!(!assigned(&t).await.contains_key("late"));
    // Room turns up on a node the scheduler does not hear of.
    let _roomy = start_with(&t, "s7-c", bound, "no-facts=1", &["--max-workloads", "4"]);
    let took = claimed_by(&t, "late", &["s7-c"], bound).await;
    assert!(
        took < Duration::from_secs(20),
        "claimed {took:?} after room turned up"
    );
}

#[tokio::test]
async fn an_assignee_that_never_claims_is_passed_over_after_the_bound() {
    let Some(t) = test_felix().await else {
        return;
    };
    let bound = Duration::from_secs(8);
    let nodes = ["s3-a", "s3-b"];
    let _agents: Vec<Agent> = nodes.iter().map(|n| start(&t, n, bound)).collect();
    scheduler_on(&t, &nodes).await;
    // This one looks able in `nodes` too, but never claims anything.
    let _entry = fake_entry(&t, "a-stuck", 0).await;
    fake_fact_heard(&t, "a-stuck").await;
    // The bound runs from when a node first saw the workload free, which is
    // after it was submitted.
    let submitted = Instant::now();
    assigned_to(&t, "stuck", "a-stuck").await;
    claimed_by(&t, "stuck", &nodes, bound + Duration::from_secs(60)).await;
    let after = submitted.elapsed();
    assert!(
        after >= bound - Duration::from_millis(500),
        "claimed {after:?} after it was submitted, inside the {bound:?} bound"
    );
}

#[tokio::test]
async fn a_replay_of_the_scheduler_gives_the_same_assignments() {
    let Some(t) = test_felix().await else {
        return;
    };
    let bound = Duration::from_secs(60);
    let nodes = ["s4-a", "s4-b", "s4-c"];
    let mut agents: HashMap<&str, Agent> =
        nodes.iter().map(|&n| (n, start(&t, n, bound))).collect();
    let first = scheduler_on(&t, &nodes).await;
    for id in ["r-1", "r-2", "r-3", "r-4"] {
        assert!(run_counter(&t, id).await.success());
        assignment(&t, id).await;
    }

    // A stop, written as a spec record, drops an assignment.
    let mut stopped = t.spec_of("r-2").await;
    stopped.state = WorkloadState::Stopped;
    stopped.record = None;
    t.felix
        .publish(names::SPECS, SpecRecord::new("r-2", stopped).encode())
        .await
        .unwrap();
    eventually("r-2 to be unassigned", SOON, || async {
        (!assigned(&t).await.contains_key("r-2")).then_some(())
    })
    .await;

    // The scheduler fails over mid-history, so the replay crosses a takeover
    // and a snapshot restore.
    agents.get_mut(first.as_str()).unwrap().kill();
    eventually("another node to take the scheduler over", SOON, || async {
        holder(&t, names::SCHEDULER).await.filter(|n| *n != first)
    })
    .await;
    // A draining node's workloads move.
    let survivor = nodes.iter().find(|&&n| n != first).unwrap();
    let draining_on: Vec<String> = assigned(&t)
        .await
        .into_iter()
        .filter(|(_, p)| p.node == *survivor)
        .map(|(id, _)| id)
        .collect();
    let rf = replication_factor().to_string();
    let drain = t
        .felixd(&["drain", survivor, "--replication-factor", &rf])
        .status()
        .unwrap();
    assert!(drain.success());
    eventually("the drained node's workloads to move", SOON, || async {
        let now = assigned(&t).await;
        draining_on
            .iter()
            .all(|id| now.get(id).is_some_and(|p| p.node != *survivor))
            .then_some(())
    })
    .await;

    let recorded = scheduler_outputs(&t).await;
    assert!(recorded >= 5, "only {recorded} scheduler outputs");
    let (ok, report) = t.check(&["--id", names::SCHEDULER]);
    assert!(ok, "felixd check found problems:\n{report}");
    let (ok, diffed) = t.replay(&["--id", names::SCHEDULER, "--diff"]);
    assert!(ok, "felixd replay --diff: {diffed}");
    // The diff compares every output up to the merge log's tail. Outputs
    // written after the read above can only add to it.
    let matched: usize = diffed
        .split(": ")
        .nth(1)
        .and_then(|rest| rest.split(' ').next())
        .and_then(|n| n.parse().ok())
        .unwrap_or_else(|| panic!("unexpected replay output: {diffed}"));
    assert!(
        matched >= recorded,
        "{matched} outputs match, of {recorded} recorded: {diffed}"
    );

    // The same history as a simulator (#103): the scheduler's own module
    // places everything as recorded, and another policy moves what it places
    // differently, with the load on each node.
    let (ok, same) = t.replay(&["--id", names::SCHEDULER, "--placements"]);
    assert!(ok && same.contains("placed as recorded"), "{same}");
    let policy = std::env::temp_dir().join(format!("felixd-{}-policy.wasm", t.settings.namespace));
    std::fs::write(
        &policy,
        felixd_testkit::workload_with("scheduler", &["renamed-nodes"]),
    )
    .unwrap();
    let (ok, simulated) = t.replay(&[
        "--id",
        names::SCHEDULER,
        "--placements",
        "--module",
        policy.to_str().unwrap(),
    ]);
    assert!(ok, "{simulated}");
    let moves: Vec<(&str, &str, &str)> = simulated
        .lines()
        .filter_map(|line| {
            let (id, rest) = line.strip_prefix("  ")?.split_once(": ")?;
            let (from, to) = rest.split_once(" -> ")?;
            Some((id, from, to))
        })
        .collect();
    assert!(moves.len() >= 3, "{simulated}");
    for (id, from, to) in &moves {
        assert!(id.starts_with("r-") && *id != "r-2", "{simulated}");
        assert_eq!(*to, format!("moved-{from}"), "{simulated}");
    }
    assert!(
        simulated.contains(&format!(
            "{} of {} workloads placed elsewhere",
            moves.len(),
            moves.len()
        )),
        "{simulated}"
    );
    assert!(simulated.contains("RECORDED  CANDIDATE"), "{simulated}");

    // The what-if shows the same history as decisions: none change under the
    // scheduler's own module, and the other policy changes at least the
    // records behind each move.
    let (ok, same) = t.replay(&["--id", names::SCHEDULER, "--what-if"]);
    assert!(ok && same.ends_with("every decision as recorded"), "{same}");
    let (ok, report) = t.replay(&[
        "--id",
        names::SCHEDULER,
        "--what-if",
        "--json",
        "--module",
        policy.to_str().unwrap(),
    ]);
    assert!(ok, "{report}");
    let what_if: serde_json::Value = serde_json::from_str(&report).unwrap();
    let total: u64 = ["changed", "added", "removed"]
        .iter()
        .map(|k| what_if[k].as_u64().unwrap())
        .sum();
    assert!(total >= moves.len() as u64, "{report}");
    assert!(
        what_if["unanswered"].as_array().unwrap().is_empty(),
        "{report}"
    );
}

/// The trim records on the scheduler's output stream, in order.
async fn scheduler_trims(t: &TestFelix) -> Vec<Trim> {
    t.read_all(&names::output_stream(names::SCHEDULER))
        .await
        .iter()
        .filter_map(|(_, r)| output::decode(r).unwrap().trim())
        .collect()
}

/// The offset below which a trim record has the scheduler read nothing of
/// `sys.facts`, its second input.
fn facts_floor(trim: &Trim) -> u64 {
    trim.input_floors[1]
}

/// With `keep_snapshots` the scheduler's holder trims `sys.facts` below the
/// floor its trim record names, while the nodes keep appending to it. A
/// failover then resumes from a kept snapshot and places new workloads.
/// A replay starts from a snapshot, so it never reads `sys.facts` below the
/// floor and works. (`felixd check` starts at offset 0 and stops on the
/// trimmed merge log first, which #19 already covers.)
#[tokio::test]
async fn sys_facts_is_trimmed_below_the_schedulers_floor_and_failover_carries_on() {
    let Some(t) = test_felix().await else {
        return;
    };
    let bound = Duration::from_secs(300);
    let ids = ["s7-a", "s7-b"];
    let mut agents: HashMap<&str, Agent> = ids.iter().map(|&n| (n, start(&t, n, bound))).collect();
    let first = scheduler_with(&t, &ids, &["--keep-snapshots", "2"]).await;

    // The first floor past zero is the target: later records only raise it,
    // so it holds still while the nodes' facts keep the stream growing.
    let floor = eventually("sys.facts trimmed", Duration::from_secs(120), || async {
        let floor = scheduler_trims(&t)
            .await
            .iter()
            .map(facts_floor)
            .find(|&floor| floor > 0)?;
        (t.readable_from(names::FACTS).await >= floor).then_some(floor)
    })
    .await;

    agents.get_mut(first.as_str()).unwrap().kill();
    let second = eventually("another node to take the scheduler over", SOON, || async {
        holder(&t, names::SCHEDULER).await.filter(|n| *n != first)
    })
    .await;
    eprintln!("{second} took the scheduler over");
    for id in ["f-1", "f-2"] {
        assert!(run_counter(&t, id).await.success());
        assignment(&t, id).await;
    }
    let held = t.read_readable(names::FACTS).await;
    assert!(!held.is_empty(), "sys.facts holds nothing");
    assert!(
        held[0].0 >= floor,
        "{} is below the floor {floor}",
        held[0].0
    );
    assert!(
        held.windows(2).all(|w| w[1].0 > w[0].0),
        "sys.facts is out of order above the floor"
    );
    let below = t.felix.read_range(names::FACTS, 0, floor).await;
    assert!(
        below
            .as_ref()
            .is_err_and(|e| felixd_agent::felix::Trimmed::of(e).is_some()),
        "records below the floor {floor} are still readable: {below:?}"
    );
    let parked = t
        .read_all(&names::output_stream(names::SCHEDULER))
        .await
        .iter()
        .any(|(_, r)| {
            matches!(
                output::decode(r).unwrap(),
                output::Record::NeedsOperator { .. }
            )
        });
    assert!(!parked, "the scheduler resumed into trimmed history");

    // A running scheduler keeps snapshotting and trimming, so by the time the
    // replay connects the oldest kept snapshot can be past `last`, and there
    // is nothing to start from. Stop the nodes so the history holds still.
    for agent in agents.values_mut() {
        agent.kill();
    }
    let merge = names::merge_stream(names::SCHEDULER);
    let last = t.felix.tail(&merge).await.unwrap() - 1;
    let (ok, state) = t.replay(&["--id", names::SCHEDULER, "--to", &last.to_string()]);
    assert!(ok, "felixd replay: {state}");
    assert!(state.contains("f-2"), "{state}");
}

/// A scheduler started for the first time after the head of `sys.facts`
/// was deleted, as by an earlier scheduler's trim or by nodes with no
/// scheduler, starts at the oldest fact Felix holds instead of being left
/// to an operator, places work, and `felixd check` agrees (#274).
#[tokio::test]
async fn a_first_scheduler_starts_at_the_oldest_fact_left() {
    let Some(t) = test_felix().await else {
        return;
    };
    let kind = StreamKind {
        replication_factor: replication_factor(),
    };
    ensure_stream(&t.settings, names::FACTS, kind)
        .await
        .unwrap();
    for node in ["gone-1", "gone-2", "gone-3"] {
        fake_fact(&t, node).await;
    }
    let tail = t.felix.read_tail(names::FACTS).await.unwrap();
    t.felix
        .trim_before(names::FACTS, tail, tail)
        .await
        .expect("trim the head of sys.facts");
    let oldest = t.felix.oldest_held(names::FACTS).await.unwrap();
    assert!(
        oldest >= tail,
        "sys.facts still holds {oldest}, below {tail}"
    );

    let bound = Duration::from_secs(300);
    let ids = ["s9-a", "s9-b"];
    let mut agents: Vec<Agent> = ids.iter().map(|&n| start(&t, n, bound)).collect();
    scheduler_on(&t, &ids).await;
    assert!(run_counter(&t, "f-1").await.success());
    held_by_assignee(&t, "f-1").await;

    let out = t.read_all(&names::output_stream(names::SCHEDULER)).await;
    let parked = out.iter().any(|(_, r)| {
        matches!(
            output::decode(r).unwrap(),
            output::Record::NeedsOperator { .. }
        )
    });
    assert!(!parked, "the scheduler was left to an operator");
    let merge = t.read_all(&names::merge_stream(names::SCHEDULER)).await;
    let opened = felixd_core::merge::decode(&merge[0].1).unwrap();
    assert_eq!(opened.next()[0], 0, "sys.specs starts at 0");
    assert!(
        opened.next()[1] >= tail,
        "sys.facts starts at {}, below its oldest record",
        opened.next()[1]
    );

    for agent in &mut agents {
        agent.kill();
    }
    let (ok, report) = t.check(&["--id", names::SCHEDULER]);
    assert!(ok, "felixd check found problems:\n{report}");
}

/// With no scheduler, nodes holding a group member keep appending facts, and
/// delete those older than twice the window a new scheduler reads (here 10 s
/// in place of a day). A scheduler submitted later starts inside the window,
/// past everything deleted, places work, and `felixd check` agrees (#274).
#[tokio::test]
async fn without_a_scheduler_nodes_delete_old_facts_and_a_later_one_starts_after_them() {
    let Some(t) = test_felix().await else {
        return;
    };
    let faults = "facts-since-ms=10000";
    let bound = Duration::from_secs(300);
    let ids = ["s10-a", "s10-b"];
    let mut agents: Vec<Agent> = ids
        .iter()
        .map(|&n| start_with(&t, n, bound, faults, &[]))
        .collect();
    // A member whose partner never comes, so the nodes wait to claim it and
    // append facts with no scheduler.
    run_in_group(&t, "lonely", "pair=lonely,missing").await;
    let deleted = eventually("old facts deleted", Duration::from_secs(120), || async {
        let oldest = t.felix.oldest_held(names::FACTS).await.ok()?;
        (oldest > 0).then_some(oldest)
    })
    .await;

    scheduler_on(&t, &ids).await;
    assert!(run_counter(&t, "f-1").await.success());
    held_by_assignee(&t, "f-1").await;
    // Read once work is placed: the scheduler's first claim, which opens
    // its merge log, has landed by then. Right after `scheduler_on` its
    // holder may still be resuming, with the log empty.
    let merge = t.read_all(&names::merge_stream(names::SCHEDULER)).await;
    let opened = felixd_core::merge::decode(&merge[0].1).unwrap();
    assert!(
        opened.next()[1] >= deleted,
        "sys.facts starts at {}, below {deleted}, which was deleted",
        opened.next()[1]
    );

    for agent in &mut agents {
        agent.kill();
    }
    let (ok, report) = t.check(&["--id", names::SCHEDULER]);
    assert!(ok, "felixd check found problems:\n{report}");
}

/// Submits the counter as `id` in the group `spec` (`name=a,b`).
async fn run_in_group(t: &TestFelix, id: &str, spec: &str) {
    let kind = StreamKind {
        replication_factor: replication_factor(),
    };
    ensure_stream(&t.settings, INPUT, kind).await.unwrap();
    let module = felixd_testkit::workload("counter");
    assert!(t.run(id, &module, INPUT, &["--group", spec]).success());
}

/// The node each member of `group` is placed on by the record in force.
async fn group_record(t: &TestFelix, group: &str) -> Option<Vec<(String, String)>> {
    let followed = assignments::read(&t.felix).await.unwrap();
    let placed = followed.groups.get(group)?;
    Some(placed.members.clone().into_iter().collect())
}

/// The scheduler output offset of the latest `Change::Group` record for
/// `group`, if any.
///
/// Reads the stream directly rather than [`assignments::read`] so a periodic
/// `Change::Table` tick at a 10-minute wall-clock boundary does not advance
/// the offset when the group was not placed again.
async fn group_offset(t: &TestFelix, group: &str) -> Option<u64> {
    t.read_all(&names::output_stream(names::SCHEDULER))
        .await
        .into_iter()
        .filter_map(|(offset, record)| {
            let output::Record::Output(_, addressed) = output::decode(&record).ok()? else {
                return None;
            };
            let decoded = schedule::Record::decode(addressed.payload).ok()?;
            matches!(decoded.change, Change::Group { group: ref g, .. } if g == group)
                .then_some(offset)
        })
        .next_back()
}

/// Waits until both members of `group` are held and returns their holders.
async fn group_held(t: &TestFelix, group: &str, members: [&str; 2]) -> [String; 2] {
    eventually(&format!("group {group} to be held"), SOON, || async {
        let x = holder(t, members[0]).await?;
        let y = holder(t, members[1]).await?;
        Some([x, y])
    })
    .await
}

fn group_args(bound: &str) -> Vec<&str> {
    vec!["--group-bound-ms", bound]
}

#[tokio::test]
async fn a_group_is_placed_whole_and_both_members_follow_its_record() {
    let Some(t) = test_felix().await else {
        return;
    };
    let nodes = ["g1-a", "g1-b", "g1-c"];
    let more = group_args("300000");
    let _agents: Vec<Agent> = nodes
        .iter()
        .map(|n| start_with(&t, n, Duration::from_secs(300), "", &more))
        .collect();
    scheduler_on(&t, &nodes).await;
    run_in_group(&t, "gx", "pair=gx,gy").await;
    run_in_group(&t, "gy", "pair=gx,gy").await;
    let held = group_held(&t, "pair", ["gx", "gy"]).await;
    let record = group_record(&t, "pair").await.expect("a group record");
    assert_eq!(
        record,
        [
            ("gx".to_owned(), held[0].clone()),
            ("gy".to_owned(), held[1].clone())
        ]
    );
    for (id, epoch) in [
        ("gx", epoch_of(&t, "gx").await),
        ("gy", epoch_of(&t, "gy").await),
    ] {
        assert!(matches!(
            placement_of(&t, id, epoch).await,
            Authority::Assigned { .. }
        ));
    }
    let (ok, report) = t.check(&[]);
    assert!(ok, "felixd check found problems:\n{report}");
}

#[tokio::test]
async fn a_group_that_never_completes_is_released_after_the_bound() {
    let Some(t) = test_felix().await else {
        return;
    };
    let nodes = ["g2-a", "g2-b"];
    let bound = Duration::from_secs(8);
    let more = group_args("8000");
    let _agents: Vec<Agent> = nodes
        .iter()
        .map(|n| start_with(&t, n, Duration::from_secs(300), "", &more))
        .collect();
    scheduler_on(&t, &nodes).await;
    // Its partner is never submitted.
    let submitted = Instant::now();
    run_in_group(&t, "lonely", "pair=lonely,missing").await;
    claimed_by(&t, "lonely", &nodes, bound + Duration::from_secs(60)).await;
    let after = submitted.elapsed();
    assert!(
        after >= bound - Duration::from_millis(500),
        "claimed {after:?} after it was submitted, inside the {bound:?} bound"
    );
    let epoch = epoch_of(&t, "lonely").await;
    assert_eq!(
        placement_of(&t, "lonely", epoch).await,
        Authority::FirstClaim {
            reason: Reason::GroupBound
        }
    );
}

#[tokio::test]
async fn a_member_freed_by_a_node_death_is_placed_again_inside_the_bound() {
    let Some(t) = test_felix().await else {
        return;
    };
    let nodes = ["g3-a", "g3-b", "g3-c"];
    let more = group_args("300000");
    let mut agents: HashMap<&str, Agent> = nodes
        .iter()
        .map(|&n| (n, start_with(&t, n, Duration::from_secs(300), "", &more)))
        .collect();
    let sched = scheduler_on(&t, &nodes).await;
    run_in_group(&t, "dx", "pair=dx,dy").await;
    run_in_group(&t, "dy", "pair=dx,dy").await;
    let held = group_held(&t, "pair", ["dx", "dy"]).await;
    // Members land on different nodes, so one of them is not the
    // scheduler's.
    let (freed, kept) = if held[0] != sched { (0, 1) } else { (1, 0) };
    let ids = ["dx", "dy"];
    let victim = held[freed].clone();
    eprintln!("killing {victim}, which holds {}", ids[freed]);
    agents.get_mut(victim.as_str()).unwrap().kill();
    let again = eventually("the freed member to be held again", SOON, || async {
        holder(&t, ids[freed]).await.filter(|n| *n != victim)
    })
    .await;
    assert_ne!(again, victim);
    // The surviving member stayed, and the one placed again was placed by
    // the record, not by the bound.
    assert_eq!(
        holder(&t, ids[kept]).await.as_deref(),
        Some(held[kept].as_str())
    );
    let epoch = epoch_of(&t, ids[freed]).await;
    assert!(matches!(
        placement_of(&t, ids[freed], epoch).await,
        Authority::Assigned { .. }
    ));
}

#[tokio::test]
async fn a_group_record_survives_a_scheduler_crash_and_replays() {
    let Some(t) = test_felix().await else {
        return;
    };
    let nodes = ["g4-a", "g4-b", "g4-c"];
    let more = group_args("300000");
    let mut agents: HashMap<&str, Agent> = nodes
        .iter()
        .map(|&n| (n, start_with(&t, n, Duration::from_secs(300), "", &more)))
        .collect();
    let first = scheduler_on(&t, &nodes).await;
    run_in_group(&t, "rx", "pair=rx,ry").await;
    run_in_group(&t, "ry", "pair=rx,ry").await;
    let held = group_held(&t, "pair", ["rx", "ry"]).await;
    let before = group_record(&t, "pair").await.expect("a group record");
    let offset = group_offset(&t, "pair").await;
    agents.get_mut(first.as_str()).unwrap().kill();
    eventually("another node to take the scheduler over", SOON, || async {
        holder(&t, names::SCHEDULER).await.filter(|n| *n != first)
    })
    .await;
    // The new holder restores the groups from its snapshot or the stream
    // and does not move members that still run.
    tokio::time::sleep(FACTS_EVERY * SILENT_INTERVALS as u32 + Duration::from_secs(5)).await;
    for (id, node) in ["rx", "ry"].iter().zip(&held) {
        if *node != first {
            assert_eq!(holder(&t, id).await.as_ref(), Some(node));
        }
    }
    let after = group_record(&t, "pair").await.expect("a group record");
    for ((m, was), (_, now)) in before.iter().zip(&after) {
        if *was != first {
            assert_eq!(was, now, "{m} moved");
        }
    }
    // A holder that did not restore the groups would write the record again
    // for the same nodes, at a later offset.
    if before.iter().all(|(_, node)| *node != first) {
        assert_eq!(
            group_offset(&t, "pair").await,
            offset,
            "the group was placed again"
        );
    }
    let (ok, report) = t.check(&["--id", names::SCHEDULER]);
    assert!(ok, "felixd check found problems:\n{report}");
    let (ok, diffed) = t.replay(&["--id", names::SCHEDULER, "--diff"]);
    assert!(ok, "felixd replay --diff: {diffed}");
}

/// Marks `node` as draining and waits until it holds nothing.
async fn drained(t: &TestFelix, node: &str) {
    drain::mark(&t.settings, node, false, replication_factor())
        .await
        .unwrap();
    eventually(&format!("{node} to drain"), SOON, || async {
        let progress = drain::progress(&t.felix, node).await.ok()?;
        progress.done().then_some(())
    })
    .await;
}

/// A node lifted from a drain waits for the scheduler to answer its relist
/// nonce before it claims a group member its record places on it (#257),
/// and that answer comes: the members come back long before the bound.
#[tokio::test]
async fn an_undrained_node_takes_its_group_back_well_before_the_bound() {
    let Some(t) = test_felix().await else {
        return;
    };
    let nodes = ["g9-a", "g9-b"];
    let more = group_args("300000");
    let _agents: Vec<Agent> = nodes
        .iter()
        .map(|n| start_with(&t, n, Duration::from_secs(300), "", &more))
        .collect();
    scheduler_on(&t, &nodes).await;
    run_in_group(&t, "g9x", "pair=g9x,g9y").await;
    run_in_group(&t, "g9y", "pair=g9x,g9y").await;
    // The first record may put the members on different nodes, so drain the
    // other node and wait for the scheduler to join the group on `on`.
    let [on, _] = group_held(&t, "pair", ["g9x", "g9y"]).await;
    let other = nodes.iter().find(|n| **n != on).unwrap();
    drained(&t, other).await;
    eventually("the group record to join on one node", SOON, || async {
        let record = group_record(&t, "pair").await?;
        record.iter().all(|(_, n)| *n == on).then_some(())
    })
    .await;
    let held = group_held(&t, "pair", ["g9x", "g9y"]).await;
    assert_eq!(held, [on.clone(), on.clone()]);
    // With no taker left, the record keeps the group on `on`.
    drained(&t, &on).await;
    let record = group_record(&t, "pair").await.expect("a group record");
    assert!(record.iter().all(|(_, n)| *n == on), "{record:?}");

    // SOON is well under the bound.
    assert!(drain::lift(&t.settings, &on).await.unwrap());
    let held = group_held(&t, "pair", ["g9x", "g9y"]).await;
    assert_eq!(held, [on.clone(), on.clone()]);
    for id in ["g9x", "g9y"] {
        let epoch = epoch_of(&t, id).await;
        assert!(matches!(
            placement_of(&t, id, epoch).await,
            Authority::Assigned { .. }
        ));
    }
}

/// A node whose facts stop landing while the scheduler runs fences itself
/// and releases its group members before the scheduler can forget it and
/// move the group (#251): no member runs there while the record in force
/// places it elsewhere, and the group is placed again off that node.
#[tokio::test]
async fn a_node_whose_facts_stop_landing_releases_its_group_members_before_it_is_forgotten() {
    let Some(t) = test_felix().await else {
        return;
    };
    let nodes = ["g10-a", "g10-b", "g10-c"];
    let more = group_args("300000");
    let _agents: Vec<Agent> = nodes
        .iter()
        .map(|n| start_with(&t, n, Duration::from_secs(300), "facts-switch=1", &more))
        .collect();
    let sched = scheduler_on(&t, &nodes).await;
    let ids = ["fx", "fy"];
    run_in_group(&t, ids[0], "pair=fx,fy").await;
    run_in_group(&t, ids[1], "pair=fx,fy").await;
    let held = group_held(&t, "pair", ids).await;
    let victim = held
        .iter()
        .find(|n| **n != sched)
        .unwrap_or(&held[0])
        .clone();
    eprintln!("stopping the facts of {victim}, which holds {held:?}");
    let stopped = Instant::now();
    t.felix
        .cache_put(names::WORKLOADS, "stop-facts", Bytes::from(victim.clone()))
        .await
        .unwrap();

    let forget = FACTS_EVERY * schedule::FORGET_INTERVALS as u32;
    let mut released = None;
    let deadline = stopped + forget + SOON;
    loop {
        let record = group_record(&t, "pair").await.unwrap_or_default();
        let mut on_victim = false;
        for id in ids {
            let holds = holder(&t, id).await;
            on_victim |= holds.as_deref() == Some(victim.as_str());
            let placed = record.iter().find(|(m, _)| m == id).map(|(_, n)| n);
            assert!(
                !(holds.as_deref() == Some(victim.as_str())
                    && placed.is_some_and(|n| *n != victim)),
                "{id} runs on {victim} while the record places it on {placed:?}, {:?} after its facts stopped",
                stopped.elapsed()
            );
        }
        if !on_victim && released.is_none() {
            released = Some(stopped.elapsed());
        }
        let moved = record.len() == ids.len() && record.iter().all(|(_, n)| *n != victim);
        if moved && !on_victim {
            let placed: HashMap<_, _> = record.into_iter().collect();
            let mut all_held = true;
            for id in ids {
                all_held &= holder(&t, id).await.as_ref() == placed.get(id);
            }
            if all_held {
                break;
            }
        }
        assert!(
            Instant::now() < deadline,
            "the group never moved off {victim}"
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    let released = released.expect("released");
    assert!(
        released < forget,
        "{victim} released its members {released:?} after its facts stopped, past the {forget:?} forget window"
    );
    for id in ids {
        let epoch = epoch_of(&t, id).await;
        assert!(matches!(
            placement_of(&t, id, epoch).await,
            Authority::Assigned { .. }
        ));
    }
    t.felix
        .cache_delete(names::WORKLOADS, "stop-facts")
        .await
        .unwrap();
}

/// While the scheduler is stopped, a node whose watch still shows it wanted
/// keeps appending facts, here faked for a node that sorts first and has
/// room. On restart the scheduler finds no gap in `sys.facts`, so it counts
/// every quiet node silent. The group's holders kept appending through the
/// stop, so they are not forgotten and the group never runs split (#271).
#[tokio::test]
async fn a_stale_node_s_facts_during_a_scheduler_stop_do_not_forget_a_group_s_holders() {
    let Some(t) = test_felix().await else {
        return;
    };
    let nodes = ["g11-a", "g11-b", "g11-c"];
    let more = group_args("300000");
    let _agents: Vec<Agent> = nodes
        .iter()
        .map(|n| start_with(&t, n, Duration::from_secs(300), "", &more))
        .collect();
    scheduler_on(&t, &nodes).await;
    let ids = ["sx", "sy"];
    run_in_group(&t, ids[0], "spair=sx,sy").await;
    run_in_group(&t, ids[1], "spair=sx,sy").await;
    let held = group_held(&t, "spair", ids).await;
    eprintln!("spair is held by {held:?}");

    let running = t
        .felix
        .cache_get(names::WORKLOADS, names::SCHEDULER)
        .await
        .unwrap()
        .expect("the scheduler's spec");
    let mut stopped = t.spec_of(names::SCHEDULER).await;
    stopped.state = WorkloadState::Stopped;
    t.felix
        .cache_put(
            names::WORKLOADS,
            names::SCHEDULER,
            Bytes::from(stopped.encode()),
        )
        .await
        .unwrap();
    eventually("the scheduler to stop", SOON, || async {
        holder(&t, names::SCHEDULER).await.is_none().then_some(())
    })
    .await;
    // Past the forget window, with the stale node's facts landing all along.
    let stale = NodeFact {
        claims: Default::default(),
        resources: Default::default(),
        leaves: BTreeSet::new(),
        drained: Default::default(),
        machine: None,
        reads: Some(felixd_core::node::READS),
        labels: Default::default(),
        abi: Some(felixd_runtime::abi()),
        serves: Default::default(),
        node: "g11-0stale".into(),
        every_ms: u64::try_from(FACTS_EVERY.as_millis()).unwrap(),
        max_workloads: 64,
        held: 0,
        holding: Default::default(),
        draining: false,
        blocked: false,
        relist: 0,
        assignments: None,
        held_at: Default::default(),
        returning: false,
    };
    let forget = FACTS_EVERY * schedule::FORGET_INTERVALS as u32;
    let until = Instant::now() + forget + 5 * FACTS_EVERY;
    while Instant::now() < until {
        t.felix.publish(names::FACTS, stale.encode()).await.unwrap();
        tokio::time::sleep(FACTS_EVERY).await;
    }

    t.felix
        .cache_put(names::WORKLOADS, names::SCHEDULER, running)
        .await
        .unwrap();
    // Every node kept appending, so the scheduler may have nothing to
    // output. A relist answer to a fact appended after the stop's facts
    // says it has stepped all of them.
    let marker = NodeFact {
        claims: Default::default(),
        relist: 1,
        ..stale.clone()
    };
    t.felix
        .publish(names::FACTS, marker.encode())
        .await
        .unwrap();
    eventually("the scheduler to step the stop", SOON, || async {
        let followed = assignments::read(&t.felix).await.ok()?;
        (followed.relisted.get(&stale.node) == Some(&1)).then_some(())
    })
    .await;
    let watch_until = Instant::now() + 10 * FACTS_EVERY;
    while Instant::now() < watch_until {
        t.felix.publish(names::FACTS, stale.encode()).await.unwrap();
        let record = group_record(&t, "spair").await.unwrap_or_default();
        for id in ids {
            let holds = holder(&t, id).await;
            let placed = record.iter().find(|(m, _)| m == id).map(|(_, n)| n.clone());
            assert!(
                holds.is_none() || placed.is_none() || holds == placed,
                "{id} runs on {holds:?} while the record places it on {placed:?}"
            );
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    let record = group_record(&t, "spair").await.unwrap_or_default();
    assert!(
        record.iter().all(|(_, n)| held.contains(n)),
        "the scheduler moved spair to {record:?} off its live holders {held:?}"
    );
}

/// A node drained to come back, as for an upgrade, gets back what it held
/// once it is undrained: the node holding each workload lets it go and it
/// claims it at once (#82). What it did not hold stays where it is, and the
/// scheduler, placed by first claim wins, is never sent back.
#[tokio::test]
async fn a_node_drained_to_come_back_gets_its_workloads_back() {
    let Some(t) = test_felix().await else {
        return;
    };
    let nodes = ["r1-a", "r1-b"];
    // A long bound: nothing comes back by falling back to first claim.
    let _agents: Vec<Agent> = nodes
        .iter()
        .map(|n| start(&t, n, Duration::from_secs(300)))
        .collect();
    let scheduler = scheduler_on(&t, &nodes).await;
    let ids = ["r1w", "r1v", "r1u"];
    for id in ids {
        assert!(run_counter(&t, id).await.success());
    }
    let mut before = HashMap::new();
    for id in ids {
        before.insert(id, held_by_assignee(&t, id).await);
    }
    // The node holding r1w goes, meaning to come back.
    let back = before["r1w"].clone();
    let other = nodes.iter().find(|n| **n != back).unwrap().to_string();
    drain::mark(&t.settings, &back, true, replication_factor())
        .await
        .unwrap();
    eventually(&format!("{back} to drain"), SOON, || async {
        let progress = drain::progress(&t.felix, &back).await.ok()?;
        progress.done().then_some(())
    })
    .await;
    for id in ids {
        let on = eventually(&format!("{id} to run on {other}"), SOON, || async {
            holder(&t, id).await.filter(|h| *h == other)
        })
        .await;
        assert_eq!(on, other);
    }
    let lifted = Instant::now();
    assert!(drain::lift(&t.settings, &back).await.unwrap());
    for id in ids {
        let to = if before[id] == back { &back } else { &other };
        eventually(&format!("{id} back on {to}"), SOON, || async {
            holder(&t, id).await.filter(|h| h == to)
        })
        .await;
    }
    // Well inside the bound, so by the return and not by first claim.
    assert!(
        lifted.elapsed() < Duration::from_secs(120),
        "the workloads took {:?} to come back",
        lifted.elapsed()
    );
    // Those it never held stay put, and nothing moves again.
    tokio::time::sleep(Duration::from_secs(5)).await;
    for id in ids {
        let to = if before[id] == back { &back } else { &other };
        assert_eq!(holder(&t, id).await.as_ref(), Some(to), "{id} moved again");
    }
    if scheduler == back {
        assert_eq!(holder(&t, names::SCHEDULER).await, Some(other.clone()));
    }
    // The returns ended in plain assignments.
    let table = assigned(&t).await;
    assert!(
        ids.iter().all(|id| !table[*id].returning),
        "a return is still under way: {table:?}"
    );
    let (ok, report) = t.check(&["--id", names::SCHEDULER]);
    assert!(ok, "felixd check found problems:\n{report}");
    let (ok, diffed) = t.replay(&["--id", names::SCHEDULER, "--diff"]);
    assert!(ok, "felixd replay --diff: {diffed}");
}

/// Installs admission with `felixd init`, as an operator does first.
fn init_admission(t: &TestFelix) {
    let dir = std::env::temp_dir().join(format!("felixd-{}", t.settings.namespace));
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join("admission.wasm");
    std::fs::write(&path, felixd_testkit::workload("admission")).unwrap();
    let replicas = replication_factor().to_string();
    let status = t
        .felixd(&["init", "--replication-factor", &replicas])
        .arg(&path)
        .status()
        .unwrap();
    assert!(status.success(), "felixd init failed");
}

/// What `felixd ps` prints.
fn ps_printed(t: &TestFelix) -> String {
    let out = t
        .felixd(&["ps"])
        .stdout(std::process::Stdio::piped())
        .output()
        .unwrap();
    assert!(out.status.success());
    String::from_utf8_lossy(&out.stdout).into_owned()
}

/// Every workload `node`'s facts on `sys.facts` say it held.
async fn ever_held_by(t: &TestFelix, node: &str) -> BTreeSet<String> {
    t.read_readable(names::FACTS)
        .await
        .iter()
        .filter_map(|(_, r)| NodeFact::decode(r).ok())
        .filter(|f| f.node == node)
        .flat_map(|f| f.holding)
        .collect()
}

/// A node started with `--claims system` holds admission and the scheduler,
/// and never a user workload: not while the scheduler runs, not once it is
/// stopped, and not when every other node is gone. A user workload with no
/// other node stays unplaced, and `ps` says why (#395).
#[tokio::test(flavor = "multi_thread")]
async fn a_node_that_claims_system_workloads_holds_them_and_never_a_user_workload() {
    let Some(t) = test_felix().await else { return };
    let bound = Duration::from_secs(5);
    let _core = start_with(&t, "core", bound, "", &["--claims", "system"]);
    init_admission(&t);
    scheduler_on(&t, &["core"]).await;
    // The name service is a system workload too, and this test runs none.
    for id in [names::ADMISSION, names::SCHEDULER] {
        let held = eventually(&format!("{id} to be held"), SOON, || holder(&t, id)).await;
        assert_eq!(held, "core", "{id}");
    }

    // With no other node, a user workload is assigned nowhere and waits.
    assert!(run_counter(&t, "u-1").await.success());
    tokio::time::sleep(LEASE_TTL * 3).await;
    assert_eq!(holder(&t, "u-1").await, None);
    assert!(!assigned(&t).await.contains_key("u-1"));
    let printed = ps_printed(&t);
    assert!(printed.contains("\ncore (system) "), "{printed}");
    assert!(
        printed.contains(
            "u-1: a user workload, and every node that is up claims system workloads only\n"
        ),
        "{printed}"
    );

    // A node that claims all comes up and is given it.
    let mut other = start(&t, "other", bound);
    assert_eq!(held_by_assignee(&t, "u-1").await, "other");
    let (ok, diffed) = t.replay(&["--id", names::SCHEDULER, "--diff"]);
    assert!(ok, "felixd replay --diff: {diffed}");

    // With the scheduler stopped, first claim wins, and core still passes.
    // A system workload's spec is the operator's to write, around
    // admission: the record, then the cache value naming it.
    let mut stopped = t.spec_of(names::SCHEDULER).await;
    stopped.state = WorkloadState::Stopped;
    stopped.record = None;
    let payload = SpecRecord::new(names::SCHEDULER, stopped.clone()).encode();
    let offset = loop {
        let tail = t.felix.tail(names::SPECS).await.unwrap();
        let sent = t
            .felix
            .publish_if(names::SPECS, vec![payload.clone()], tail)
            .await
            .unwrap();
        if let felix_client::ConditionalWrite::Written { offset } = sent {
            break offset;
        }
    };
    stopped.record = Some(offset);
    t.felix
        .cache_put(
            names::WORKLOADS,
            names::SCHEDULER,
            Bytes::from(stopped.encode()),
        )
        .await
        .unwrap();
    eventually("the scheduler to stop", SOON, || async {
        holder(&t, names::SCHEDULER).await.is_none().then_some(())
    })
    .await;
    assert!(run_counter(&t, "u-2").await.success());
    let owner = eventually("u-2 to be claimed", SOON, || holder(&t, "u-2")).await;
    assert_eq!(owner, "other");

    // The other node goes: what it held waits, and core claims none of it.
    other.kill();
    tokio::time::sleep(LEASE_TTL * 4).await;
    for id in ["u-1", "u-2"] {
        assert_eq!(holder(&t, id).await, None, "{id}");
    }
    assert_eq!(holder(&t, names::ADMISSION).await.as_deref(), Some("core"));
    let held = ever_held_by(&t, "core").await;
    assert!(
        held.iter().all(|id| names::is_system(id)),
        "core held {held:?}"
    );
}

/// Two trust classes (ninelives#348): a node kept for tenant-a with
/// `--claims labelled` holds that tenant's workloads, placed on its label,
/// and nothing else, system workloads included; a node that claims all
/// holds the rest. Moving the label moves the tenant: kept restarts for
/// tenant-b, and tenant-a's workload goes to the node that now has its
/// label.
#[tokio::test(flavor = "multi_thread")]
async fn a_node_kept_for_one_tenant_holds_that_tenant_s_workloads_and_nothing_else() {
    let Some(t) = test_felix().await else { return };
    let bound = Duration::from_secs(5);
    let kept_for = |tenant: &'static str| {
        move |t: &TestFelix, node: &str| {
            let label = format!("trust={tenant}");
            start_with(
                t,
                node,
                bound,
                "",
                &["--claims", "labelled", "--label", &label],
            )
        }
    };
    let mut kept = kept_for("tenant-a")(&t, "kept");
    let _plain = start(&t, "plain", bound);
    scheduler_on(&t, &["kept", "plain"]).await;
    let held = eventually("the scheduler to be held", SOON, || {
        holder(&t, names::SCHEDULER)
    })
    .await;
    assert_eq!(held, "plain");

    assert!(
        run_counter_with(&t, "a-1", &["--on", "trust=tenant-a"])
            .await
            .success()
    );
    assert_eq!(held_by_assignee(&t, "a-1").await, "kept");
    // kept holds one and plain the scheduler: a workload that lists no
    // labels would go to the emptier node, but not to kept.
    for id in ["u-1", "u-2"] {
        assert!(run_counter(&t, id).await.success());
        assert_eq!(held_by_assignee(&t, id).await, "plain", "{id}");
    }
    let printed = ps_printed(&t);
    assert!(printed.contains("\nkept (labelled) "), "{printed}");

    // kept restarts for tenant-b: a-1 waits for a node with tenant-a's
    // label, and kept takes tenant-b's workload and none of the rest.
    kept.kill();
    let _kept = kept_for("tenant-b")(&t, "kept");
    let _new = kept_for("tenant-a")(&t, "new");
    eventually("a-1 to move to new", SOON, || async {
        (holder(&t, "a-1").await.as_deref() == Some("new")).then_some(())
    })
    .await;
    assert!(
        run_counter_with(&t, "b-1", &["--on", "trust=tenant-b"])
            .await
            .success()
    );
    assert_eq!(held_by_assignee(&t, "b-1").await, "kept");
    let (ok, diffed) = t.replay(&["--id", names::SCHEDULER, "--diff"]);
    assert!(ok, "felixd replay --diff: {diffed}");
    for (node, only) in [("kept", ["a-1", "b-1"].as_slice()), ("new", &["a-1"])] {
        let held = ever_held_by(&t, node).await;
        assert!(
            held.iter().all(|id| only.contains(&id.as_str())),
            "{node} held {held:?}"
        );
    }
}
