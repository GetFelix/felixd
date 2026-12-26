//! Admission (#114): a request on `sys.intake` is accepted or rejected by the
//! admission workload, only accepted specs run, a spec record written around
//! admission never runs, a node dying mid-decision or mid-projection leaves
//! each request decided and recorded once, and a replay of admission matches
//! and lists the requests a policy change decides otherwise.
//!
//! Needs a Felix broker; see `common`.

mod common;

use std::time::Duration;

use common::{
    ID, INPUT, LEASE_TTL, OUTPUT, SNAPSHOTS, TestFelix, assert_uninterrupted, eventually,
    replication_factor, test_felix,
};
use felix_client::ConditionalWrite;
use felixd_agent::admin::{StreamKind, ensure_stream};
use felixd_agent::admission::{self, Submitted};
use felixd_agent::module_store;
use felixd_core::admission::{Decision, Outcome, Policy, Reason, Request};
use felixd_core::revocations::Revocation;
use felixd_core::spec::{
    ChangeFact, ChangeFound, Limits, NextChange, SpecRecord, WorkloadSpec, WorkloadState,
};
use felixd_core::{module, names};

fn count(i: u64) -> Vec<u8> {
    i.to_be_bytes().to_vec()
}

fn kind() -> StreamKind {
    StreamKind {
        replication_factor: replication_factor(),
    }
}

/// Creates the input stream and runs `felixd init` with the admission
/// workload.
async fn init(t: &TestFelix) {
    ensure_stream(&t.settings, INPUT, kind()).await.unwrap();
    let dir = std::env::temp_dir().join(format!("felixd-{}", t.settings.namespace));
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join("admission.wasm");
    std::fs::write(&path, felixd_testkit::workload("admission")).unwrap();
    let replicas = replication_factor().to_string();
    let init = |name: &str| {
        let status = t
            .felixd(&["init", "--replication-factor", &replicas])
            .arg(&path)
            .status()
            .unwrap();
        assert!(status.success(), "{name} felixd init failed");
    };
    init("the first");
    let records = t.read_all(names::SPECS).await.len();
    // A second init with the same module changes nothing.
    init("a second");
    assert_eq!(t.read_all(names::SPECS).await.len(), records);
}

/// Admission's decisions, with their offsets on `wl.admission.out`.
async fn decisions(t: &TestFelix) -> Vec<(u64, Decision)> {
    let stream = names::output_stream(names::ADMISSION);
    t.read_all(&stream)
        .await
        .into_iter()
        .filter_map(|(at, r)| {
            felixd_agent::admission::decision_of(&r)
                .ok()
                .map(|d| (at, d))
        })
        .collect()
}

async fn decisions_for(t: &TestFelix, id: &str) -> Vec<(u64, Decision)> {
    let mut found = decisions(t).await;
    found.retain(|(_, d)| d.id == id);
    found
}

/// The spec records on `sys.specs`, with their offsets.
async fn records(t: &TestFelix) -> Vec<(u64, SpecRecord)> {
    t.read_all(names::SPECS)
        .await
        .into_iter()
        .map(|(at, r)| (at, SpecRecord::decode(&r).unwrap()))
        .collect()
}

/// Waits until `node` holds admission's lease.
async fn admission_held_by(t: &TestFelix, node: &str) {
    eventually("admission's lease", Duration::from_secs(60), || async {
        t.lease(names::ADMISSION)
            .await
            .filter(|(lease, _)| lease.owner == node)
            .map(|_| ())
    })
    .await;
}

/// Appends `record` to `sys.specs` and points `workloads` at it, the way a
/// submitter with direct write rights could, skipping admission.
async fn write_around_admission(t: &TestFelix, record: SpecRecord) -> u64 {
    let offset = append_record(t, &record).await;
    let mut spec = record.spec;
    spec.record = Some(offset);
    t.put_cache_spec(&spec).await;
    offset
}

/// Appends `record` to `sys.specs` alone.
async fn append_record(t: &TestFelix, record: &SpecRecord) -> u64 {
    let payload = record.encode();
    loop {
        let tail = t.felix.tail(names::SPECS).await.unwrap();
        let sent = t
            .felix
            .publish_if(names::SPECS, vec![payload.clone()], tail)
            .await
            .unwrap();
        if let ConditionalWrite::Written { offset } = sent {
            break offset;
        }
    }
}

/// A module over the 8 MiB one write holds is uploaded in chunks, admitted on
/// its length, checked by the projector, and runs.
#[tokio::test(flavor = "multi_thread")]
async fn a_module_over_one_write_is_admitted_and_runs() {
    let Some(t) = test_felix().await else { return };
    init(&t).await;
    let _a = t.start_agent();
    let module = felixd_testkit::padded(&felixd_testkit::workload("counter"), 9 << 20);
    assert!(t.run(ID, &module, INPUT, &[]).success());
    let [(_, decision)] = &decisions_for(&t, ID).await[..] else {
        panic!("not one decision for the request");
    };
    assert!(
        matches!(decision.outcome, Outcome::Accepted { module_bytes, .. } if module_bytes == 9 << 20),
        "{decision:?}"
    );
    assert!(
        records(&t)
            .await
            .iter()
            .any(|(_, r)| r.id == ID && !r.skipped)
    );
    t.publish_all(INPUT, (0..5).map(count)).await;
    assert_uninterrupted(&t, &module, 5).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_rejected_request_never_runs_and_an_accepted_one_does() {
    let Some(t) = test_felix().await else { return };
    init(&t).await;
    let _a = t.start_agent();
    let counter = felixd_testkit::workload("counter");

    let over = (Policy::default().max_fuel_per_call + 1).to_string();
    let status = t.run("big", &counter, INPUT, &["--fuel", &over]);
    assert_eq!(status.code(), Some(1), "a rejected request exits with 1");
    let [(_, rejected)] = &decisions_for(&t, "big").await[..] else {
        panic!("not one decision for the rejected request");
    };
    assert!(matches!(
        rejected.outcome,
        Outcome::Rejected {
            reason: Reason::OverLimit,
            ..
        }
    ));

    assert!(t.run(ID, &counter, INPUT, &[]).success());
    t.publish_all(INPUT, (0..5).map(count)).await;
    assert_uninterrupted(&t, &counter, 5).await;

    // Each decision names who published its request, as the broker stored it.
    for id in ["big", ID] {
        let [(_, decision)] = &decisions_for(&t, id).await[..] else {
            panic!("not one decision for {id}");
        };
        let asked = decision.request;
        let stored = t
            .felix
            .read_range(names::INTAKE, asked, asked + 1)
            .await
            .unwrap();
        let publisher = stored[0].publisher.clone();
        assert!(publisher.is_some(), "the broker recorded no publisher");
        assert_eq!(decision.requester, publisher, "{id}");
    }

    // A system workload's id is refused through intake, whatever it asks:
    // only an operator writes the scheduler's spec.
    let mut spec = admission::running(names::SCHEDULER, &module::hash(&counter), vec![]);
    spec.inputs = vec![names::SPECS.to_owned(), names::FACTS.to_owned()];
    let submitted = admission::request(
        &t.felix,
        names::SCHEDULER,
        counter.clone(),
        spec,
        replication_factor(),
        Duration::from_secs(60),
    )
    .await
    .unwrap();
    assert!(
        matches!(
            submitted,
            Submitted::Rejected {
                reason: Reason::Reserved,
                ..
            }
        ),
        "{submitted}"
    );
    assert!(
        records(&t)
            .await
            .iter()
            .all(|(_, r)| r.id != names::SCHEDULER)
    );

    // Nothing of the rejected request was recorded, so nothing could run it.
    assert!(records(&t).await.iter().all(|(_, r)| r.id != "big"));
    let entry = t.felix.cache_get(names::WORKLOADS, "big").await.unwrap();
    assert!(
        entry.is_none(),
        "the rejected workload has a workloads entry"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_spec_written_around_admission_never_runs() {
    let Some(t) = test_felix().await else { return };
    init(&t).await;
    let _a = t.start_agent();
    let counter = felixd_testkit::workload("counter");
    // A workload through admission, so the node is known to run what it may.
    assert!(t.run("ok", &counter, INPUT, &[]).success());
    let [(accepted, _)] = decisions_for(&t, "ok").await[..] else {
        panic!("not one decision for the accepted request");
    };

    // Workload ID, written straight to sys.specs with its streams created by
    // hand, as `felixd run` did before admission.
    ensure_stream(&t.settings, OUTPUT, kind()).await.unwrap();
    ensure_stream(&t.settings, SNAPSHOTS, kind()).await.unwrap();
    let spec = WorkloadSpec {
        start_from: None,
        names: Default::default(),
        settings: Default::default(),
        owner: None,
        on: Default::default(),
        labels: Default::default(),
        render: false,
        module: module::hash(&counter),
        inputs: vec![INPUT.to_owned()],
        output: OUTPUT.to_owned(),
        snapshot_every: 10,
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
        limits: Limits::default(),
        failure: None,
        effects: Default::default(),
        skips: Default::default(),
        reads: 0,
        abi: None,
        record: None,
        view: None,
        answers: None,
    };
    write_around_admission(&t, SpecRecord::new(ID, spec.clone())).await;
    t.publish_all(INPUT, (0..5).map(count)).await;
    let ok = names::output_stream("ok");
    eventually(
        "the admitted workload's output",
        Duration::from_secs(60),
        || async { (t.outputs(&ok).await.len() >= 5).then_some(()) },
    )
    .await;
    tokio::time::sleep(3 * LEASE_TTL).await;
    assert!(
        t.read_all(OUTPUT).await.is_empty(),
        "a spec admission never saw was claimed or ran"
    );

    // One naming a real decision, which accepted another workload's spec.
    let mut forged = SpecRecord::new(ID, spec.clone());
    forged.admitted = Some(accepted);
    write_around_admission(&t, forged).await;
    tokio::time::sleep(3 * LEASE_TTL).await;
    assert!(
        t.read_all(OUTPUT).await.is_empty(),
        "a spec naming another workload's decision was claimed or ran"
    );

    // One naming a decision that accepted this workload, under another spec:
    // stopped, with other limits.
    let mut stopped = spec.clone();
    stopped.state = WorkloadState::Stopped;
    stopped.limits.fuel_per_call /= 2;
    let submitted = admission::request(
        &t.felix,
        ID,
        counter.clone(),
        stopped,
        replication_factor(),
        Duration::from_secs(60),
    )
    .await
    .unwrap();
    let Submitted::Accepted { decision, .. } = submitted else {
        panic!("{submitted}");
    };
    let mut forged = SpecRecord::new(ID, spec);
    forged.admitted = Some(decision);
    write_around_admission(&t, forged).await;
    tokio::time::sleep(3 * LEASE_TTL).await;
    assert!(
        t.read_all(OUTPUT).await.is_empty(),
        "a spec naming a decision for another spec of the workload was claimed or ran"
    );
}

/// Starts node `a` with `faults`, lets it take admission, starts a healthy
/// node and submits ID. Node `a` dies at the fault; the other takes over.
/// Returns the module, once the submit has returned.
async fn submit_through_a_crash(t: &TestFelix, faults: &str) -> (Vec<u8>, common::Agent) {
    let mut a = t.start_agent_with_faults(faults);
    admission_held_by(t, &a.node_id).await;
    let b = t.start_agent();
    let counter = felixd_testkit::workload("counter");
    let started = std::time::Instant::now();
    assert!(t.run(ID, &counter, INPUT, &[]).success());
    eprintln!(
        "submitted through a takeover in {} ms",
        started.elapsed().as_millis()
    );
    // The record can be read before the aborting process has exited.
    let status = a.exited(Duration::from_secs(10)).await;
    assert!(!status.success(), "node a did not hit {faults}");
    (counter, b)
}

/// Every request on `sys.intake` has exactly one decision, and every accepted
/// one exactly one spec record.
async fn each_decided_and_recorded_once(t: &TestFelix) {
    let requests = t.read_all(names::INTAKE).await;
    let decided = decisions(t).await;
    let records = records(t).await;
    for (request, _) in &requests {
        let found: Vec<_> = decided
            .iter()
            .filter(|(_, d)| d.request == *request)
            .collect();
        assert_eq!(
            found.len(),
            1,
            "request {request} has {} decisions",
            found.len()
        );
        let (at, decision) = found[0];
        let recorded = records
            .iter()
            .filter(|(_, r)| r.admitted == Some(*at))
            .count();
        let want = usize::from(decision.accepted().is_some());
        assert_eq!(recorded, want, "decision {at} has {recorded} spec records");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_node_dying_mid_decision_leaves_each_request_decided_once() {
    let Some(t) = test_felix().await else { return };
    init(&t).await;
    // Admission's first decision is the first output node a sends.
    let (counter, _b) = submit_through_a_crash(&t, "crash-after-append-sent=1").await;
    each_decided_and_recorded_once(&t).await;
    t.publish_all(INPUT, (0..5).map(count)).await;
    assert_uninterrupted(&t, &counter, 5).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_node_dying_mid_projection_leaves_each_decision_recorded_once() {
    let Some(t) = test_felix().await else { return };
    init(&t).await;
    // It dies with the spec record sent and `workloads` not yet pointed at
    // it; the next node points it.
    let (counter, _b) = submit_through_a_crash(&t, "crash-after-projection-sent=1").await;
    each_decided_and_recorded_once(&t).await;
    t.publish_all(INPUT, (0..5).map(count)).await;
    assert_uninterrupted(&t, &counter, 5).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_replay_of_admission_matches_and_lists_what_a_policy_change_decides_otherwise() {
    let Some(t) = test_felix().await else { return };
    init(&t).await;
    let _a = t.start_agent();
    let counter = felixd_testkit::workload("counter");
    let fuel = Limits::default().fuel_per_call;
    // Accepted under both policies, under the default one only, and under
    // neither.
    assert!(t.run("plain", &counter, INPUT, &[]).success());
    let more = (2 * fuel).to_string();
    assert!(
        t.run("hungry", &counter, INPUT, &["--fuel", &more])
            .success()
    );
    // Over a limit both policies share, so both reject it the same way.
    let over = (Policy::default().max_memory_bytes + 1).to_string();
    let status = t.run("over", &counter, INPUT, &["--max-memory", &over]);
    assert_eq!(status.code(), Some(1));
    each_decided_and_recorded_once(&t).await;

    let (ok, report) = t.replay(&["--id", names::ADMISSION, "--diff"]);
    assert!(ok, "admission's replay diverged: {report}");

    let strict = felixd_testkit::workload("admission-strict");
    let hash = module::hash(&strict);
    t.felix
        .cache_put(names::MODULES, &hash, strict.into())
        .await
        .unwrap();
    let (ok, report) = t.replay(&[
        "--id",
        names::ADMISSION,
        "--diff",
        "--all",
        "--module",
        &hash,
    ]);
    assert!(!ok, "the stricter policy decided every request the same");
    let [(_, hungry)] = &decisions_for(&t, "hungry").await[..] else {
        panic!("not one decision for the request the policies differ on");
    };
    let lines: Vec<&str> = report.lines().collect();
    assert_eq!(lines.len(), 1, "{report}");
    assert!(
        lines[0].starts_with(&format!(
            "first divergence at input {} output 0",
            hungry.request
        )),
        "{report}"
    );
    // The what-if lists the one decision the stricter policy changes, both
    // ways, and counts every request it compared.
    let (ok, report) = t.replay(&[
        "--id",
        names::ADMISSION,
        "--what-if",
        "--json",
        "--module",
        &hash,
    ]);
    assert!(ok, "the what-if failed: {report}");
    let what_if: serde_json::Value = serde_json::from_str(&report).unwrap();
    assert_eq!(what_if["changed"], 1, "{report}");
    assert_eq!(what_if["added"], 0, "{report}");
    assert_eq!(what_if["removed"], 0, "{report}");
    assert_eq!(what_if["changes"][0]["input"], hungry.request, "{report}");
    let decision = &what_if["changes"][0]["decisions"][0];
    assert_eq!(decision["change"], "changed", "{report}");
    assert_ne!(
        decision["recorded"]["sha256"], decision["candidate"]["sha256"],
        "{report}"
    );
    assert_eq!(what_if["module"], hash.as_str(), "{report}");
    let (ok, report) = t.replay(&["--id", names::ADMISSION, "--what-if"]);
    assert!(ok, "the what-if failed: {report}");
    assert!(report.ends_with("every decision as recorded"), "{report}");
    // From past the last request there is nothing to compare, which is a
    // failure, not a report of no change.
    let past = t.felix.tail(names::INTAKE).await.unwrap().to_string();
    let (ok, report) = t.replay(&["--id", names::ADMISSION, "--what-if", "--from", &past]);
    assert!(!ok, "a what-if that compared nothing passed: {report}");

    // A policy that lists other requesters decides every recorded request
    // differently. That the replay hands a policy each request's stored
    // publisher is shown by the default-policy diff above matching.
    let listed = felixd_testkit::workload("admission-requesters");
    let hash = module::hash(&listed);
    t.felix
        .cache_put(names::MODULES, &hash, listed.into())
        .await
        .unwrap();
    let (ok, report) = t.replay(&[
        "--id",
        names::ADMISSION,
        "--diff",
        "--all",
        "--module",
        &hash,
    ]);
    assert!(!ok, "a list of other requesters changed nothing: {report}");
    let all = decisions(&t).await;
    assert_eq!(report.lines().count(), all.len(), "{report}");
    for (_, decision) in &all {
        // Only the first line says "first".
        let want = format!("divergence at input {} output 0", decision.request);
        assert!(
            report
                .lines()
                .any(|l| l.trim_start_matches("first ").starts_with(&want)),
            "{report}"
        );
    }
    let (_, report) = t.replay(&[
        "--id",
        names::ADMISSION,
        "--what-if",
        "--json",
        "--module",
        &hash,
    ]);
    let what_if: serde_json::Value = serde_json::from_str(&report).unwrap();
    assert_eq!(what_if["changed_inputs"], all.len(), "{report}");
    assert_eq!(what_if["inputs"], all.len(), "{report}");
}

#[tokio::test(flavor = "multi_thread")]
async fn an_old_acceptance_replayed_after_a_stop_never_runs() {
    let Some(t) = test_felix().await else { return };
    init(&t).await;
    let _a = t.start_agent();
    let counter = felixd_testkit::workload("counter");
    assert!(t.run(ID, &counter, INPUT, &[]).success());
    t.publish_all(INPUT, (0..5).map(count)).await;
    eventually("the first outputs", Duration::from_secs(60), || async {
        (t.outputs(OUTPUT).await.len() >= 5).then_some(())
    })
    .await;
    let (_, running) = records(&t)
        .await
        .into_iter()
        .rfind(|(_, r)| r.id == ID)
        .unwrap();

    // Stopped through admission, a later decision.
    let mut stopped = running.spec.clone();
    stopped.state = WorkloadState::Stopped;
    let submitted = admission::request(
        &t.felix,
        ID,
        counter.clone(),
        stopped,
        replication_factor(),
        Duration::from_secs(60),
    )
    .await
    .unwrap();
    assert!(
        matches!(submitted, Submitted::Accepted { .. }),
        "{submitted}"
    );
    eventually("the workload to stop", Duration::from_secs(30), || async {
        t.lease(ID).await.is_none().then_some(())
    })
    .await;

    // The running record appended again, naming its own, older decision.
    write_around_admission(&t, running).await;
    t.publish_all(INPUT, (5..10).map(count)).await;
    tokio::time::sleep(3 * LEASE_TTL).await;
    assert_eq!(
        t.outputs(OUTPUT).await.len(),
        5,
        "a replayed acceptance ran the workload again after its stop"
    );
}

/// An operator skipped an input of a workload its owner asked for; the
/// owner stops it, carrying the skip, and the stop is recorded. One that
/// carries a skip the workload doesn't have is recorded as skipped (#483).
#[tokio::test(flavor = "multi_thread")]
async fn an_owner_stops_a_workload_an_operator_changed() {
    let Some(t) = test_felix().await else { return };
    init(&t).await;
    let _a = t.start_agent();
    let counter = felixd_testkit::workload("counter");
    assert!(t.run(ID, &counter, INPUT, &[]).success());
    t.publish_all(INPUT, (0..3).map(count)).await;
    eventually("the first outputs", Duration::from_secs(60), || async {
        (t.outputs(OUTPUT).await.len() >= 3).then_some(())
    })
    .await;
    let (_, mut changed) = records(&t)
        .await
        .into_iter()
        .rfind(|(_, r)| r.id == ID)
        .unwrap();
    // What an operator's skip leaves in force.
    let first = t.read_all(INPUT).await[0].0;
    changed.spec.skips.insert(first + 1);
    write_around_admission(&t, changed.clone()).await;

    let stop = |skips: std::collections::BTreeSet<u64>| {
        let mut stopped = changed.spec.clone();
        stopped.state = WorkloadState::Stopped;
        stopped.record = None;
        stopped.skips = skips;
        stopped
    };
    let last_record = || async {
        records(&t)
            .await
            .into_iter()
            .rfind(|(_, r)| r.id == ID)
            .unwrap()
            .1
    };
    let other = stop([first].into());
    let refused = admission::request(
        &t.felix,
        ID,
        counter.clone(),
        other,
        replication_factor(),
        Duration::from_secs(60),
    )
    .await
    .expect_err("a stop naming another skip is not recorded");
    assert!(
        refused.to_string().contains("not the workload's own"),
        "{refused:#}"
    );
    let skipped = last_record().await;
    assert!(skipped.skipped && skipped.spec.state == WorkloadState::Stopped);
    assert_eq!(t.spec_of(ID).await.state, WorkloadState::Running);

    let own = stop(changed.spec.skips.clone());
    let submitted = admission::request(
        &t.felix,
        ID,
        counter.clone(),
        own,
        replication_factor(),
        Duration::from_secs(60),
    )
    .await
    .unwrap();
    assert!(
        matches!(submitted, Submitted::Accepted { .. }),
        "{submitted}"
    );
    let recorded = eventually("the stop recorded", Duration::from_secs(30), || async {
        let record = last_record().await;
        (record.spec.state == WorkloadState::Stopped && !record.skipped).then_some(record)
    })
    .await;
    assert_eq!(recorded.spec.skips, changed.spec.skips);
    let current = t.spec_of(ID).await;
    assert_eq!(current.state, WorkloadState::Stopped);
}

/// The owner changes a running workload's settings by requests alone: one with
/// the change, on which its holder says where it can start, and one with the
/// upgrade there. An upgrade at any other input that has run, or with anything
/// else in it, is recorded as skipped, and so is a spec that forgets the
/// upgrade. A change that is left out of the next request is taken back.
#[tokio::test(flavor = "multi_thread")]
async fn an_owner_changes_a_running_workload_by_request() {
    let Some(t) = test_felix().await else { return };
    init(&t).await;
    let _a = t.start_agent();
    let threshold = felixd_testkit::workload("threshold");
    let first = ["--set", "above=80"];
    assert!(t.run(ID, &threshold, INPUT, &first).success());
    let reading = |value: u64| format!(r#"{{"value":{value}}}"#).into_bytes();
    t.publish_all(INPUT, [90, 70].map(reading)).await;
    eventually("the first alerts", Duration::from_secs(60), || async {
        (t.outputs(OUTPUT).await.len() >= 2).then_some(())
    })
    .await;

    let ask = |spec: WorkloadSpec| {
        let (t, module) = (&t, threshold.clone());
        async move {
            let spec = WorkloadSpec {
                record: None,
                ..spec
            };
            let within = Duration::from_secs(60);
            admission::request(&t.felix, ID, module, spec, replication_factor(), within).await
        }
    };
    let refused = |asked: anyhow::Result<Submitted>| {
        let why = asked.expect_err("it is not recorded").to_string();
        assert!(why.contains("not the workload's own"), "{why}");
    };
    // Where its holder says that the change in the spec in force can start.
    let ready = || async {
        eventually("the holder's word", Duration::from_secs(60), || async {
            let record = t.spec().await.record;
            let facts = t.read_all(names::FACTS).await;
            facts.iter().rev().find_map(|(_, fact)| {
                let fact = ChangeFact::decode(fact).ok()?;
                (Some(fact.record) == record).then_some(fact.found)
            })
        })
        .await
    };
    let above = |limit: &str| {
        let settings = serde_json::from_value(serde_json::json!({"above": limit})).unwrap();
        NextChange {
            module: module::hash(&threshold),
            settings: Some(settings),
            names: None,
        }
    };

    let mut changing = t.spec().await;
    changing.change = Some(above("60"));
    ask(changing.clone()).await.unwrap();
    let next = t.read_all(INPUT).await.last().unwrap().0 + 1;
    assert_eq!(ready().await, ChangeFound::Ready(next));
    // It waits, and what comes in is stepped after it.
    t.publish_all(INPUT, [65].map(reading)).await;

    let settled = |change: NextChange, at: u64| {
        let mut spec = changing.clone();
        spec.change = None;
        spec.upgrades.push(change.at(at));
        spec
    };
    refused(ask(settled(above("60"), next - 1)).await);
    refused(ask(settled(above("50"), next)).await);
    assert!(t.spec().await.change.is_some());
    ask(settled(above("60"), next)).await.unwrap();
    eventually("the next alert", Duration::from_secs(60), || async {
        (t.outputs(OUTPUT).await.len() >= 3).then_some(())
    })
    .await;
    let now = t.spec().await;
    assert_eq!(now.settings_at(next).get("above"), Some("60"));
    assert_eq!(now.settings_at(next - 1).get("above"), Some("80"));

    // The spec it began with is no longer its own.
    let mut forgets = now.clone();
    forgets.upgrades.clear();
    refused(ask(forgets).await);

    // One it can't take is refused by its holder and taken back.
    let mut wrong = now.clone();
    let mut hot = above("60");
    hot.settings =
        Some(serde_json::from_value(serde_json::json!({"below": "70", "above": "60"})).unwrap());
    wrong.change = Some(hot);
    let why = ask(wrong)
        .await
        .expect_err("the module refuses its settings");
    assert!(
        why.to_string().contains("every reading is an alert"),
        "{why:#}"
    );
    let mut other = now.clone();
    other.change = Some(above("99"));
    ask(other).await.unwrap();
    assert_eq!(ready().await, ChangeFound::Ready(next + 1));
    ask(now.clone()).await.unwrap();
    t.publish_all(INPUT, [55, 61].map(reading)).await;
    eventually("the last alerts", Duration::from_secs(60), || async {
        (t.outputs(OUTPUT).await.len() >= 5).then_some(())
    })
    .await;
    assert_eq!(t.spec().await.upgrades, now.upgrades);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_forged_record_naming_a_huge_decision_blocks_nothing() {
    let Some(t) = test_felix().await else { return };
    init(&t).await;
    let _a = t.start_agent();
    let counter = felixd_testkit::workload("counter");
    assert!(t.run(ID, &counter, INPUT, &[]).success());
    t.publish_all(INPUT, (0..5).map(count)).await;
    eventually("the first outputs", Duration::from_secs(60), || async {
        (t.outputs(OUTPUT).await.len() >= 5).then_some(())
    })
    .await;
    let (_, running) = records(&t)
        .await
        .into_iter()
        .rfind(|(_, r)| r.id == ID)
        .unwrap();
    let mut forged = running.clone();
    forged.admitted = Some(u64::MAX);
    append_record(&t, &forged).await;

    // A stop through admission still takes effect.
    let mut stopped = running.spec.clone();
    stopped.state = WorkloadState::Stopped;
    let submitted = admission::request(
        &t.felix,
        ID,
        counter.clone(),
        stopped,
        replication_factor(),
        Duration::from_secs(60),
    )
    .await
    .unwrap();
    assert!(
        matches!(submitted, Submitted::Accepted { .. }),
        "{submitted}"
    );
    eventually("the workload to stop", Duration::from_secs(30), || async {
        t.lease(ID).await.is_none().then_some(())
    })
    .await;

    // And so does running it again: the forged record is not counted as a
    // later decision.
    assert!(t.run(ID, &counter, INPUT, &[]).success());
    t.publish_all(INPUT, (5..10).map(count)).await;
    eventually(
        "the outputs after the restart",
        Duration::from_secs(60),
        || async { (t.outputs(OUTPUT).await.len() >= 10).then_some(()) },
    )
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn pointing_workloads_back_at_an_old_acceptance_after_a_stop_never_runs() {
    let Some(t) = test_felix().await else { return };
    init(&t).await;
    let _a = t.start_agent();
    let counter = felixd_testkit::workload("counter");
    assert!(t.run(ID, &counter, INPUT, &[]).success());
    t.publish_all(INPUT, (0..5).map(count)).await;
    eventually("the first outputs", Duration::from_secs(60), || async {
        (t.outputs(OUTPUT).await.len() >= 5).then_some(())
    })
    .await;
    let (at, running) = records(&t)
        .await
        .into_iter()
        .rfind(|(_, r)| r.id == ID)
        .unwrap();

    let mut stopped = running.spec.clone();
    stopped.state = WorkloadState::Stopped;
    let submitted = admission::request(
        &t.felix,
        ID,
        counter.clone(),
        stopped,
        replication_factor(),
        Duration::from_secs(60),
    )
    .await
    .unwrap();
    assert!(
        matches!(submitted, Submitted::Accepted { .. }),
        "{submitted}"
    );
    eventually("the workload to stop", Duration::from_secs(30), || async {
        t.lease(ID).await.is_none().then_some(())
    })
    .await;

    // Nothing appended: `workloads` points back at the running record, which
    // names an accepting decision older than the stop's.
    let mut spec = running.spec;
    spec.record = Some(at);
    t.put_cache_spec(&spec).await;
    t.publish_all(INPUT, (5..10).map(count)).await;
    tokio::time::sleep(3 * LEASE_TTL).await;
    assert_eq!(
        t.outputs(OUTPUT).await.len(),
        5,
        "pointing workloads back at an old acceptance ran the workload after its stop"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_record_naming_a_decision_without_admission_slows_nothing() {
    let Some(t) = test_felix().await else { return };
    ensure_stream(&t.settings, INPUT, kind()).await.unwrap();
    // No `felixd init`, so there is no wl.admission.out. A first workload
    // creates sys.specs.
    let counter = felixd_testkit::workload("counter");
    assert!(t.run("first", &counter, INPUT, &[]).success());
    let mut odd = SpecRecord::new(
        "odd",
        admission::running("odd", &module::hash(&counter), vec![INPUT.to_owned()]),
    );
    odd.admitted = Some(0);
    append_record(&t, &odd).await;

    let _a = t.start_agent();
    assert!(t.run(ID, &counter, INPUT, &[]).success());
    t.publish_all(INPUT, (0..5).map(count)).await;
    eventually("the outputs", Duration::from_secs(60), || async {
        (t.outputs(OUTPUT).await.len() >= 5).then_some(())
    })
    .await;
}

/// The projector reads a chunked module whole before it records the spec, so
/// a missing or wrong chunk gets a skip record and the workload never runs.
#[tokio::test(flavor = "multi_thread")]
async fn a_chunked_module_with_a_missing_or_wrong_chunk_is_skipped() {
    let Some(t) = test_felix().await else { return };
    init(&t).await;
    let a = t.start_agent();
    admission_held_by(&t, &a.node_id).await;
    let counter = felixd_testkit::workload("counter");

    for (id, size, damage) in [("lost", 9 << 20, "delete"), ("wrong", 10 << 20, "flip")] {
        let module = felixd_testkit::padded(&counter, size);
        let key = module_store::put(&t.felix, &module).await.unwrap().key;
        // `init` made the chunk secret, so the chunks are in `chunks` under
        // keyed addresses (#77).
        let head = t
            .felix
            .cache_get(names::MODULES, &key)
            .await
            .unwrap()
            .unwrap();
        let Ok(module::Head::Chunked(manifest)) = module::read_head(&key, &head) else {
            panic!("not a manifest");
        };
        assert!(manifest.keyed());
        let (cache, chunk) = manifest.chunk_at(&key, 1);
        if damage == "delete" {
            t.felix.cache_delete(cache, &chunk).await.unwrap();
        } else {
            let mut bad = module[module::CHUNK_BYTES..2 * module::CHUNK_BYTES].to_vec();
            bad[3] ^= 1;
            t.felix.cache_put(cache, &chunk, bad.into()).await.unwrap();
        }
        let spec = admission::running(id, &key, vec![INPUT.to_owned()]);
        let request = Request::new(id, spec, module.len() as u64, replication_factor());
        t.felix
            .publish(names::INTAKE, request.encode())
            .await
            .unwrap();
        eventually("a skip record", Duration::from_secs(60), || async {
            records(&t)
                .await
                .into_iter()
                .any(|(_, r)| r.id == id && r.skipped)
                .then_some(())
        })
        .await;
    }
    let ran = records(&t).await;
    assert!(
        ran.iter()
            .filter(|(_, r)| r.id != names::ADMISSION)
            .all(|(_, r)| r.skipped),
        "a spec with a bad module was recorded as runnable"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_skipped_acceptance_stays_skipped_after_the_projector_restarts() {
    let Some(t) = test_felix().await else { return };
    init(&t).await;
    let a = t.start_agent();
    admission_held_by(&t, &a.node_id).await;

    // Accepted, then skipped by the projector with a skip record: its module
    // is not uploaded.
    let window = felixd_testkit::workload("window");
    let spec = admission::running("skipped", &module::hash(&window), vec![INPUT.to_owned()]);
    let request = Request::new("skipped", spec, window.len() as u64, replication_factor());
    t.felix
        .publish(names::INTAKE, request.encode())
        .await
        .unwrap();
    eventually("the decision", Duration::from_secs(60), || async {
        let found = decisions_for(&t, "skipped").await;
        found.first().map(|(_, d)| {
            assert!(matches!(d.outcome, Outcome::Accepted { .. }), "{d:?}");
        })
    })
    .await;
    // A later acceptance is recorded, so the projector has passed the first.
    let counter = felixd_testkit::workload("counter");
    assert!(t.run("later", &counter, INPUT, &[]).success());

    // The module turns up, and another node's projector takes over.
    t.felix
        .cache_put(
            names::MODULES,
            &module::hash(&window),
            window.clone().into(),
        )
        .await
        .unwrap();
    let b = t.start_agent();
    drop(a);
    admission_held_by(&t, &b.node_id).await;
    assert!(t.run("last", &counter, INPUT, &[]).success());
    let skipped: Vec<_> = records(&t)
        .await
        .into_iter()
        .filter(|(_, r)| r.id == "skipped")
        .collect();
    assert!(
        matches!(&skipped[..], [(_, r)] if r.skipped),
        "a restarted projector recorded an acceptance its predecessor skipped: {skipped:?}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_projector_that_starts_points_every_workload_at_its_newest_record() {
    let Some(t) = test_felix().await else { return };
    init(&t).await;
    let a = t.start_agent();
    admission_held_by(&t, &a.node_id).await;
    let counter = felixd_testkit::workload("counter");
    assert!(t.run(ID, &counter, INPUT, &[]).success());
    let (running_at, running) = records(&t)
        .await
        .into_iter()
        .rfind(|(_, r)| r.id == ID)
        .unwrap();
    let mut stopped = running.spec.clone();
    stopped.state = WorkloadState::Stopped;
    let submitted = admission::request(
        &t.felix,
        ID,
        counter.clone(),
        stopped,
        replication_factor(),
        Duration::from_secs(60),
    )
    .await
    .unwrap();
    assert!(
        matches!(submitted, Submitted::Accepted { .. }),
        "{submitted}"
    );
    // Another workload's record is the newest on sys.specs.
    assert!(t.run("other", &counter, INPUT, &[]).success());
    let (stop_at, _) = records(&t)
        .await
        .into_iter()
        .rfind(|(_, r)| r.id == ID)
        .unwrap();
    assert!(stop_at > running_at);

    // A projector that died after appending the stop but before pointing
    // `workloads` at it leaves the older record there.
    let mut spec = running.spec;
    spec.record = Some(running_at);
    t.put_cache_spec(&spec).await;

    let b = t.start_agent();
    drop(a);
    admission_held_by(&t, &b.node_id).await;
    eventually(
        "workloads to name the newest record",
        Duration::from_secs(60),
        || async {
            let found = t.felix.cache_get(names::WORKLOADS, ID).await.unwrap()?;
            let current = WorkloadSpec::decode(&found).unwrap();
            (current.record == Some(stop_at)).then_some(())
        },
    )
    .await;
}

/// Appends `decision` to admission's output stream as if its module wrote
/// it. No agent may run admission meanwhile: its replay would find the
/// record is not its output.
async fn append_decision(t: &TestFelix, decision: &Decision) {
    let stream = names::output_stream(names::ADMISSION);
    let payload = decision.encode();
    let record = felixd_core::output::encode_addressed(
        felixd_core::output::OutputHeader {
            input_offset: decision.request,
            index: 0,
        },
        1,
        felixd_core::output::Addressed {
            name: "out",
            key: Some(decision.id.as_bytes()),
            payload: &payload,
        },
    )
    .unwrap();
    loop {
        let tail = t.felix.tail(&stream).await.unwrap();
        let sent = t
            .felix
            .publish_if(&stream, vec![record.clone()], tail)
            .await
            .unwrap();
        if matches!(sent, ConditionalWrite::Written { .. }) {
            break;
        }
    }
}

/// `felixd run` refuses a spec that needs a record level admission's module
/// reads below, before it publishes the request: that module would accept
/// it without what it does not know (#65). A module that says this build's
/// level lets it through.
#[tokio::test(flavor = "multi_thread")]
async fn a_request_waits_for_admission_to_read_its_level() {
    let Some(t) = test_felix().await else { return };
    init(&t).await;
    let counter = felixd_testkit::workload("counter");
    let mut decided = Decision {
        format: 1,
        request: 0,
        id: "earlier".to_owned(),
        requester: Some("p:someone".to_owned()),
        reads: Some(1),
        owned_inputs: Vec::new(),
        namespace: None,
        outcome: Outcome::Rejected {
            reason: Reason::Unreadable,
            detail: String::new(),
            word: None,
        },
    };
    append_decision(&t, &decided).await;
    let mut spec = admission::running(ID, &module::hash(&counter), vec![INPUT.to_owned()]);
    spec.on = [("zone".to_owned(), "a".to_owned())].into();
    let intake = t.felix.tail(names::INTAKE).await.unwrap();
    let refused = admission::request(
        &t.felix,
        ID,
        counter.clone(),
        spec.clone(),
        replication_factor(),
        Duration::from_secs(1),
    )
    .await
    .unwrap_err()
    .to_string();
    assert!(
        refused.contains("admission's module reads records up to level 1, below the 2"),
        "{refused}"
    );
    assert_eq!(
        t.felix.tail(names::INTAKE).await.unwrap(),
        intake,
        "the refused request was published"
    );

    // Upgraded, its next decision says so.
    decided.request = 1;
    decided.reads = Some(felixd_core::node::READS);
    append_decision(&t, &decided).await;
    let waited = admission::request(
        &t.felix,
        ID,
        counter,
        spec,
        replication_factor(),
        Duration::from_secs(1),
    )
    .await
    .unwrap_err()
    .to_string();
    assert!(waited.contains("has not decided"), "{waited}");
}

/// A workload an operator wrote before admission ran has no owner, so a
/// request for it is not allowed to make its requester the owner: the
/// projector skips the accepted spec for good, and the workload runs on as
/// the operator left it (#380).
#[tokio::test(flavor = "multi_thread")]
async fn admission_does_not_hand_an_operator_s_workload_to_a_requester() {
    let Some(t) = test_felix().await else { return };
    ensure_stream(&t.settings, INPUT, kind()).await.unwrap();
    let counter = felixd_testkit::workload("counter");
    assert!(t.run("legacy", &counter, INPUT, &[]).success());
    init(&t).await;
    let _a = t.start_agent();

    let more = (2 * Limits::default().fuel_per_call).to_string();
    // Asked twice: the first skip record must not count as admission's
    // record of the workload for the second.
    for _ in 0..2 {
        let status = t.run("legacy", &counter, INPUT, &["--fuel", &more]);
        assert!(
            !status.success(),
            "a requester took over the operator's workload"
        );
    }
    let recorded: Vec<SpecRecord> = records(&t)
        .await
        .into_iter()
        .map(|(_, r)| r)
        .filter(|r| r.id == "legacy")
        .collect();
    let [direct, skipped @ ..] = &recorded[..] else {
        panic!("no records of legacy");
    };
    assert_eq!(skipped.len(), 2, "{recorded:?}");
    assert!(direct.admitted.is_none() && direct.spec.owner.is_none());
    for skipped in skipped {
        assert!(skipped.admitted.is_some() && skipped.skipped, "{skipped:?}");
    }
    let cached = t.felix.cache_get(names::WORKLOADS, "legacy").await.unwrap();
    let cached = WorkloadSpec::decode(&cached.unwrap()).unwrap();
    assert_eq!(cached.owner, None);
    assert_eq!(cached.limits.fuel_per_call, Limits::default().fuel_per_call);

    // A workload admission creates is owned by whoever asked, and its owner
    // may change it.
    assert!(t.run("owned", &counter, INPUT, &[]).success());
    assert!(
        t.run("owned", &counter, INPUT, &["--fuel", &more])
            .success()
    );
    let cached = t.felix.cache_get(names::WORKLOADS, "owned").await.unwrap();
    let cached = WorkloadSpec::decode(&cached.unwrap()).unwrap();
    assert!(cached.owner.is_some());
    assert_eq!(cached.reads, 7);
}

/// Claiming an operator's workload does not open its streams: admission
/// takes the claimer for its owner and lets a later spec of the claimer's
/// read the workload's output, but the projector finds the workload is not
/// recorded as the claimer's and skips that spec for good. A workload the
/// claimer created itself may be read.
#[tokio::test(flavor = "multi_thread")]
async fn claiming_an_operator_s_workload_does_not_let_a_requester_read_it() {
    let Some(t) = test_felix().await else { return };
    ensure_stream(&t.settings, INPUT, kind()).await.unwrap();
    let counter = felixd_testkit::workload("counter");
    assert!(t.run("legacy", &counter, INPUT, &[]).success());
    init(&t).await;
    let _a = t.start_agent();

    let spy = |t: &TestFelix| t.run("spy", &counter, "wl.legacy.out", &[]);
    assert!(!spy(&t).success(), "nobody's workload was readable");
    for _ in 0..2 {
        assert!(!t.run("legacy", &counter, INPUT, &[]).success());
    }
    assert!(!spy(&t).success(), "a claimed workload was readable");
    let spied: Vec<SpecRecord> = records(&t)
        .await
        .into_iter()
        .map(|(_, r)| r)
        .filter(|r| r.id == "spy")
        .collect();
    let [skipped] = &spied[..] else {
        panic!("not one record of spy: {spied:?}");
    };
    assert!(skipped.admitted.is_some() && skipped.skipped, "{skipped:?}");
    assert!(
        t.felix
            .cache_get(names::WORKLOADS, "spy")
            .await
            .unwrap()
            .is_none()
    );

    assert!(t.run("up", &counter, INPUT, &[]).success());
    assert!(t.run("down", &counter, "wl.up.out", &[]).success());
}

/// Removes, as the operator, a policy for `principal`, which Felix records as
/// a revocation of it. The policy is added first if it is not there.
fn revoke_by_removing_a_policy(t: &TestFelix, principal: &str) {
    change_a_policy(t, principal, true, true);
}

/// Adds, removes or both, as the operator, `principal`'s policy to read
/// the input stream.
fn change_a_policy(t: &TestFelix, principal: &str, add: bool, remove: bool) {
    let url = format!(
        "{}/v1/tenants/{}/rbac/policies",
        t.settings.controlplane_url.trim_end_matches('/'),
        t.settings.tenant
    );
    let token = t.settings.controlplane_token.as_ref().unwrap().current();
    let bearer = format!("Bearer {}", token.expose());
    let policy = serde_json::json!({
        "subject": principal,
        "object": format!("stream:{}/{}/{INPUT}", t.settings.tenant, t.settings.namespace),
        "action": "stream.subscribe",
    });
    if add {
        let added = ureq::post(&url)
            .header("Authorization", &bearer)
            .send_json(&policy);
        assert!(
            added.is_ok() || matches!(added, Err(ureq::Error::StatusCode(409))),
            "adding a policy: {added:?}"
        );
    }
    if remove {
        ureq::delete(&url)
            .header("Authorization", &bearer)
            .force_send_body()
            .send_json(&policy)
            .expect("removing a policy");
    }
}

/// The revocations on `sys.revocations` of `principal`.
async fn revocations_of(t: &TestFelix, principal: &str) -> Vec<Revocation> {
    t.read_all(names::REVOCATIONS)
        .await
        .into_iter()
        .filter_map(|(_, r)| Revocation::decode(&r).ok())
        .filter(|r| r.principal == principal)
        .collect()
}

/// A revocation in Felix reaches `sys.revocations` once, with the rules
/// that reached its principal, and a new holder of admission's lease copies
/// it no second time (#394).
#[tokio::test(flavor = "multi_thread")]
async fn a_revocation_in_felix_is_copied_once_with_the_rules_that_reached_it() {
    let Some(t) = test_felix().await else { return };
    init(&t).await;
    let mut a = t.start_agent();
    admission_held_by(&t, &a.node_id).await;
    let principal = format!("p:revoked-{}", t.settings.namespace);
    revoke_by_removing_a_policy(&t, &principal);
    let copied = eventually("the revocation copied", Duration::from_secs(60), || async {
        let found = revocations_of(&t, &principal).await;
        (!found.is_empty()).then_some(found)
    })
    .await;
    assert_eq!(copied.len(), 1, "{copied:?}");
    // The removed policy no longer reaches it, so nothing does.
    assert!(copied[0].grants.is_empty(), "{copied:?}");

    // Another node takes admission over and copies nothing again.
    let b = t.start_agent();
    a.kill();
    admission_held_by(&t, &b.node_id).await;
    // The copier reads Felix's feed every 2 s.
    tokio::time::sleep(Duration::from_secs(10)).await;
    assert_eq!(revocations_of(&t, &principal).await.len(), 1);
}

/// The whole copies of the tenant's rules on `sys.grants`.
async fn rule_copies(t: &TestFelix) -> Vec<felixd_core::rules::Rules> {
    let mut assembler = felixd_core::rules::Assembler::default();
    t.read_all(names::GRANTS)
        .await
        .into_iter()
        .filter_map(|(_, r)| felixd_core::rules::Rules::decode(&r).ok())
        .filter_map(|r| assembler.push(r))
        .collect()
}

/// The holder of admission's lease copies the tenant's rules to
/// `sys.grants` when they change, and a new holder copies them no second
/// time while they stay the same.
#[tokio::test(flavor = "multi_thread")]
async fn the_tenants_rules_are_copied_when_they_change() {
    let Some(t) = test_felix().await else { return };
    init(&t).await;
    let mut a = t.start_agent();
    admission_held_by(&t, &a.node_id).await;
    let principal = format!("p:copied-{}", t.settings.namespace);
    let object = format!(
        "stream:{}/{}/{INPUT}",
        t.settings.tenant, t.settings.namespace
    );
    let holds =
        |copy: &felixd_core::rules::Rules| copy.holds(&principal, "stream.subscribe", &object);
    let first = eventually("the rules copied", Duration::from_secs(60), || async {
        rule_copies(&t).await.pop()
    })
    .await;
    assert_eq!(first.tenant, t.settings.tenant);
    assert_eq!(first.namespace, t.settings.namespace);
    assert!(!holds(&first));

    // A policy added, then removed: a copy with it, then one without.
    change_a_policy(&t, &principal, true, false);
    eventually(
        "the added policy copied",
        Duration::from_secs(60),
        || async {
            rule_copies(&t)
                .await
                .last()
                .filter(|c| holds(c))
                .map(|_| ())
        },
    )
    .await;
    change_a_policy(&t, &principal, false, true);
    eventually("the removal copied", Duration::from_secs(60), || async {
        rule_copies(&t)
            .await
            .last()
            .filter(|c| !holds(c))
            .map(|_| ())
    })
    .await;

    // Another node takes admission over and writes no copy of the same rules.
    let copies = rule_copies(&t).await.len();
    let b = t.start_agent();
    a.kill();
    admission_held_by(&t, &b.node_id).await;
    tokio::time::sleep(Duration::from_secs(10)).await;
    assert_eq!(rule_copies(&t).await.len(), copies);
}

/// felixd's own admission decides a typed request too, refusing it as a type
/// it has no rule for, and the projector, which records workload specs,
/// passes over the decision and goes on to the next request.
#[tokio::test(flavor = "multi_thread")]
async fn a_typed_request_is_answered_and_passed_over_by_the_projector() {
    let Some(t) = test_felix().await else { return };
    init(&t).await;
    let _a = t.start_agent();
    let typed = felixd_core::admission::TypedRequest::new(
        "ninelives:vm/create@1",
        "a1",
        serde_json::json!({"vcpus": 2}),
    );
    t.publish_all(names::INTAKE, [typed.encode()]).await;
    let decided = eventually(
        "the typed request decided",
        Duration::from_secs(60),
        || async { decisions_for(&t, "vm/a1").await.pop() },
    )
    .await;
    match &decided.1.outcome {
        Outcome::Rejected { reason, .. } => assert_eq!(*reason, Reason::UnknownType),
        other => panic!("decided {other:?}"),
    }
    // A workload request after it is decided and recorded as before.
    let counter = felixd_testkit::workload("counter");
    assert!(t.run("after-typed", &counter, INPUT, &[]).success());
}

/// Calls the control plane's RBAC API as the operator.
fn rbac(t: &TestFelix, method: &str, what: &str, body: serde_json::Value) {
    let url = format!(
        "{}/v1/tenants/{}/rbac/{what}",
        t.settings.controlplane_url.trim_end_matches('/'),
        t.settings.tenant
    );
    let token = t.settings.controlplane_token.as_ref().unwrap().current();
    let bearer = format!("Bearer {}", token.expose());
    let sent = match method {
        "POST" => ureq::post(&url)
            .header("Authorization", &bearer)
            .send_json(&body),
        _ => ureq::delete(&url)
            .header("Authorization", &bearer)
            .force_send_body()
            .send_json(&body),
    };
    assert!(
        sent.is_ok() || matches!(sent, Err(ureq::Error::StatusCode(409))),
        "{method} rbac/{what}: {sent:?}"
    );
}

/// `felixd init --copier` names admission's copiers in its settings. The copier hands the tenant's rules to admission on
/// `sys.intake`, and a typed request is decided by them: granted once the
/// requester holds the type's grant on its key, refused for a key the grant
/// does not cover, and refused by the type's rule for a thing that exists.
#[tokio::test(flavor = "multi_thread")]
async fn a_typed_request_is_decided_by_the_rules_the_copier_hands_admission() {
    let Some(t) = test_felix().await else { return };
    ensure_stream(&t.settings, INPUT, kind()).await.unwrap();
    // The tests' agents hold admission with the operator's credential.
    let me = "p:dev";
    let dir = std::env::temp_dir().join(format!("felixd-{}", t.settings.namespace));
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join("admission-types.wasm");
    std::fs::write(&path, felixd_testkit::workload("admission-types")).unwrap();
    let replicas = replication_factor().to_string();
    let status = t
        .felixd(&["init", "--replication-factor", &replicas, "--copier", me])
        .arg(&path)
        .status()
        .unwrap();
    assert!(status.success(), "felixd init failed");
    let spec = WorkloadSpec::decode(
        &t.felix
            .cache_get(names::WORKLOADS, names::ADMISSION)
            .await
            .unwrap()
            .unwrap(),
    )
    .unwrap();
    assert_eq!(spec.settings.get("copiers"), Some(me));

    let a = t.start_agent();
    admission_held_by(&t, &a.node_id).await;
    let grant = serde_json::json!({
        "subject": me,
        "object": format!(
            "stream:{}/{}.sys/ask.thing.make=one-.*",
            t.settings.tenant, t.settings.namespace
        ),
        "action": "stream.publish",
    });
    rbac(&t, "POST", "policies", grant.clone());
    let ask = |key: &str| {
        felixd_core::admission::TypedRequest::new("test:thing/make@1", key, serde_json::json!({}))
    };
    let decided = |key: &'static str| {
        let t = &t;
        async move {
            eventually(
                "the typed request decided",
                Duration::from_secs(60),
                || async { decisions_for(t, &format!("thing/{key}")).await.pop() },
            )
            .await
            .1
        }
    };
    // Until the copy with the grant is in, the request is refused; ask until
    // it is granted.
    let mut granted = None;
    for attempt in 0..30 {
        let key: &'static str = Box::leak(format!("one-{attempt}").into_boxed_str());
        t.publish_all(names::INTAKE, [ask(key).encode()]).await;
        let decision = decided(key).await;
        if matches!(decision.outcome, Outcome::Granted { .. }) {
            granted = Some(decision);
            break;
        }
        tokio::time::sleep(Duration::from_secs(2)).await;
    }
    let granted = granted.expect("granted once the copy with the grant is in");
    assert_eq!(granted.requester.as_deref(), Some(me));

    // A key the grant does not cover is refused, and one it does, once
    // made, by the type's rule.
    t.publish_all(names::INTAKE, [ask("two").encode()]).await;
    match decided("two").await.outcome {
        Outcome::Rejected { reason, .. } => assert_eq!(reason, Reason::NoGrant),
        other => panic!("{other:?}"),
    }
    let made: &'static str = Box::leak(
        granted
            .id
            .strip_prefix("thing/")
            .unwrap()
            .to_owned()
            .into_boxed_str(),
    );
    t.publish_all(names::INTAKE, [ask(made).encode()]).await;
    let again = eventually("asked again", Duration::from_secs(60), || async {
        let found = decisions_for(&t, &format!("thing/{made}")).await;
        (found.len() == 2).then(|| found[1].1.clone())
    })
    .await;
    match again.outcome {
        Outcome::Rejected { reason, word, .. } => {
            assert_eq!((reason, word.as_deref()), (Reason::Refused, Some("exists")));
        }
        other => panic!("{other:?}"),
    }

    // A request with items starts its workloads, each on a decision of its
    // own. One with an item that is refused starts none of them.
    let counter = felixd_testkit::workload("counter");
    let module = module_store::put(&t.felix, &counter).await.unwrap().key;
    let workload = |id: &str| {
        let spec = admission::running(id, &module, vec![INPUT.to_owned()]);
        let request = Request::new(id, spec, counter.len() as u64, replication_factor());
        serde_json::to_value(request).unwrap()
    };
    let bundle = |key: &str, workloads: &[&str], thing: &str| {
        let workloads: Vec<_> = workloads.iter().map(|id| workload(id)).collect();
        let body = serde_json::json!({"things": [thing], "workloads": workloads});
        felixd_core::admission::TypedRequest::new("test:bundle/make@1", key, body).encode()
    };
    t.publish_all(
        names::INTAKE,
        [
            bundle("one-bad", &["left", ID], made),
            bundle("one-good", &["right", ID], "one-in"),
        ],
    )
    .await;
    let good = eventually("the bundle decided", Duration::from_secs(60), || async {
        decisions_for(&t, "thing/one-in").await.pop()
    })
    .await
    .1;
    let [(_, bad)] = &decisions_for(&t, "bundle/one-bad").await[..] else {
        panic!("not one decision for the refused bundle");
    };
    match &bad.outcome {
        Outcome::Rejected { reason, detail, .. } => {
            assert_eq!(*reason, Reason::Refused);
            assert!(detail.contains(&format!("{made} exists")), "{detail}");
        }
        other => panic!("{other:?}"),
    }
    assert!(decisions_for(&t, "left").await.is_empty());
    for id in ["bundle/one-good", "right", ID] {
        let [(_, decision)] = &decisions_for(&t, id).await[..] else {
            panic!("not one decision for {id}");
        };
        assert_eq!(decision.request, good.request, "{id}");
        assert_eq!(decision.requester.as_deref(), Some(me), "{id}");
    }
    t.publish_all(INPUT, (0..5).map(count)).await;
    assert_uninterrupted(&t, &counter, 5).await;
    let right = names::output_stream("right");
    eventually("the other workload", Duration::from_secs(60), || async {
        (t.outputs(&right).await.len() >= 5).then_some(())
    })
    .await;
    assert!(records(&t).await.iter().all(|(_, r)| r.id != "left"));
    let (ok, report) = t.replay(&["--id", names::ADMISSION, "--diff"]);
    assert!(ok, "admission's replay diverged: {report}");
    // Removing a grant is not tried here: it would revoke the operator's
    // credential this test and its agent use. The copier's test covers a
    // removal reaching the copy.
}

/// The name service is a system workload an operator runs: it reads its own
/// requests on `sys.names.in` beside a running admission, and a workload
/// submitted through admission can't read that stream (#465).
#[tokio::test(flavor = "multi_thread")]
async fn the_name_service_reads_its_own_requests_and_nothing_else_may() {
    let Some(t) = test_felix().await else { return };
    init(&t).await;
    let _a = t.start_agent();
    let counter = felixd_testkit::workload("counter");
    let requests = names::system_input(names::NAME_SERVICE);
    assert!(
        t.run(names::NAME_SERVICE, &counter, &requests, &[])
            .success(),
        "an operator's felixd run of the name service failed"
    );
    t.publish_all(&requests, (0..3).map(count)).await;
    let out = names::output_stream(names::NAME_SERVICE);
    eventually(
        "the name service's answers",
        Duration::from_secs(60),
        || async { (t.outputs(&out).await.len() >= 3).then_some(()) },
    )
    .await;
    assert!(
        decisions_for(&t, names::NAME_SERVICE).await.is_empty(),
        "the name service went through admission"
    );

    // Nothing else reads its requests.
    assert!(
        !t.run("eavesdrop", &counter, &requests, &[]).success(),
        "a workload was run on the name service's requests"
    );
    assert!(
        decisions_for(&t, "eavesdrop")
            .await
            .iter()
            .all(|(_, d)| !matches!(d.outcome, Outcome::Accepted { .. }))
    );
}
