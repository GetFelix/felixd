//! The determinism ABI (#62): a spec pinned to one runs only on nodes whose
//! build implements it, by first claim and by the scheduler, and a new spec
//! record with another pin moves it. One build plays two ABIs through the
//! `abi-revision` fault.
//!
//! Needs a Felix broker; see `common`.

mod common;

use std::process::Stdio;
use std::time::Duration;

use common::{ID, INPUT, LEASE_TTL, OUTPUT, SNAPSHOTS, TestFelix, eventually, test_felix};
use felixd_agent::assignments;
use felixd_core::class::OperatorReason;
use felixd_core::names;
use felixd_core::snapshot::{self, Manifest, Record};

const SOON: Duration = Duration::from_secs(90);

/// The ABI a node started with `abi-revision=revision` implements.
fn abi_of(revision: u32) -> String {
    felixd_runtime::abi().replacen(
        &format!("felixd-{}/", felixd_runtime::DETERMINISM_REVISION),
        &format!("felixd-{revision}/"),
        1,
    )
}

/// The node holding `id`'s lease once it has its epoch.
async fn holder(t: &TestFelix, id: &str) -> Option<String> {
    t.lease(id)
        .await
        .filter(|(lease, _)| lease.epoch > 0)
        .map(|(lease, _)| lease.owner)
}

async fn held_by(t: &TestFelix, id: &str, node: &str) {
    eventually(&format!("{id} to be held by {node}"), SOON, || async {
        (holder(t, id).await.as_deref() == Some(node)).then_some(())
    })
    .await;
}

/// Asserts that no other node claims `id` during `duration` and that `node`
/// holds it by the end. Tolerates a brief `None` gap if `node`'s short test
/// lease expires and is immediately reclaimed under runner load.
async fn stays_held_by(t: &TestFelix, id: &str, node: &str, duration: Duration) {
    let until = tokio::time::Instant::now() + duration;
    while tokio::time::Instant::now() < until {
        if let Some(current) = holder(t, id).await {
            assert_eq!(
                current, node,
                "{id} moved to {current} instead of staying on {node}"
            );
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    held_by(t, id, node).await;
}

/// Submits the counter as `id` reading the test input with `args`.
async fn run_counter(t: &TestFelix, id: &str, args: &[&str]) {
    t.submit_as(id, "counter", args).await;
}

/// Without a scheduler, the one node of the pinned ABI claims the workload
/// and the other never does, and a new pin moves it to the other node.
#[tokio::test]
async fn first_claim_leaves_a_pinned_workload_to_a_node_of_its_abi() {
    let Some(t) = test_felix().await else {
        return;
    };
    let other = abi_of(felixd_runtime::DETERMINISM_REVISION + 1);
    let _own = t.start_node("own", "");
    let _other = t.start_node(
        "other",
        &format!("abi-revision={}", felixd_runtime::DETERMINISM_REVISION + 1),
    );
    run_counter(&t, "w", &["--abi", &other]).await;
    held_by(&t, "w", "other").await;
    // It keeps it: the node of the build's own ABI never claims it, though
    // the lease is renewed under it every interval.
    stays_held_by(&t, "w", "other", LEASE_TTL * 3).await;
    // Pinned to the build's own ABI, it moves.
    run_counter(&t, "w", &["--abi", &felixd_runtime::abi()]).await;
    held_by(&t, "w", "own").await;
    // Pinned where no node is, nobody holds it.
    run_counter(&t, "w", &["--abi", &abi_of(99)]).await;
    eventually("w to be released", SOON, || async {
        holder(&t, "w").await.is_none().then_some(())
    })
    .await;
    tokio::time::sleep(LEASE_TTL * 3).await;
    assert_eq!(holder(&t, "w").await, None);
    let out = t
        .felixd(&["ps", "--id", "w"])
        .stdout(Stdio::piped())
        .output()
        .unwrap();
    assert!(out.status.success());
    let printed = String::from_utf8_lossy(&out.stdout);
    assert!(
        printed.contains("which no node that is up implements"),
        "{printed}"
    );
}

/// The scheduler assigns a pinned workload only to a node of its ABI, and
/// the other node does not claim it after the assignment bound either.
#[tokio::test]
async fn the_scheduler_assigns_a_pinned_workload_to_a_node_of_its_abi() {
    let Some(t) = test_felix().await else {
        return;
    };
    let revision = felixd_runtime::DETERMINISM_REVISION + 1;
    let faults = format!("abi-revision={revision}");
    let bound = "2000";
    let args = [
        "--assignment-bound-ms",
        bound,
        "--assignment-grace-ms",
        bound,
        "--facts-every-ms",
        "1000",
    ];
    // "a" sorts first, so an unpinned workload would go to it.
    let _a = t.start_node_with_args("a", "", LEASE_TTL, &args);
    let _b = t.start_node_with_args("b", &faults, LEASE_TTL, &args);
    let module = felixd_testkit::workload("scheduler");
    assert!(
        t.run_on(
            names::SCHEDULER,
            &module,
            &[names::SPECS, names::FACTS],
            &[]
        )
        .success()
    );
    eventually("the scheduler to be claimed", SOON, || {
        holder(&t, names::SCHEDULER)
    })
    .await;
    run_counter(&t, "w", &["--abi", &abi_of(revision)]).await;
    let placed = eventually("an assignment for w", SOON, || async {
        assignments::read(&t.felix).await.unwrap().table.remove("w")
    })
    .await;
    assert_eq!(placed.node, "b");
    held_by(&t, "w", "b").await;
    // Well past the assignment bound, a still holds nothing of it.
    stays_held_by(&t, "w", "b", LEASE_TTL * 3).await;
}

fn count(i: u64) -> Vec<u8> {
    i.to_be_bytes().to_vec()
}

/// The newest manifest on the snapshot stream.
async fn latest_manifest(t: &TestFelix) -> Option<Manifest> {
    t.read_all(SNAPSHOTS)
        .await
        .iter()
        .rev()
        .find_map(|(_, r)| match snapshot::decode(r) {
            Ok(Record::Manifest(m)) => Some(m),
            _ => None,
        })
}

/// A pinned workload's snapshots name its ABI. Pinned to another with
/// outputs past the latest snapshot, a node of the new ABI does not replay
/// them under its own: it records that the workload needs an operator, and
/// pinning it back runs it again (#62).
#[tokio::test]
async fn a_snapshot_of_another_abi_is_not_replayed_under_this_one() {
    let Some(t) = test_felix().await else {
        return;
    };
    let revision = felixd_runtime::DETERMINISM_REVISION + 1;
    let other = abi_of(revision);
    let own = felixd_runtime::abi();
    let _own = t.start_node("own", "");
    let _other = t.start_node("other", &format!("abi-revision={revision}"));
    let pinned = |abi: &str| {
        [
            "--abi".to_owned(),
            abi.to_owned(),
            "--snapshot-every".into(),
            "2".into(),
        ]
    };
    let args = pinned(&other);
    let args: Vec<&str> = args.iter().map(String::as_str).collect();
    t.submit_as(ID, "counter", &args).await;
    held_by(&t, ID, "other").await;
    t.publish_all(INPUT, (0..5).map(count)).await;
    eventually("the outputs", SOON, || async {
        (t.outputs(OUTPUT).await.len() >= 5).then_some(())
    })
    .await;
    let manifest = latest_manifest(&t).await.expect("a snapshot");
    assert_eq!(manifest.abi.as_deref(), Some(other.as_str()));

    let args = pinned(&own);
    let args: Vec<&str> = args.iter().map(String::as_str).collect();
    t.submit_as(ID, "counter", &args).await;
    assert_eq!(
        t.needs_operator_recorded().await,
        OperatorReason::SnapshotAbi
    );
    assert_eq!(t.outputs(OUTPUT).await.len(), 5, "it ran under {own}");

    let args = pinned(&other);
    let args: Vec<&str> = args.iter().map(String::as_str).collect();
    t.submit_as(ID, "counter", &args).await;
    t.publish_all(INPUT, (5..7).map(count)).await;
    eventually("the outputs after pinning it back", SOON, || async {
        (t.outputs(OUTPUT).await.len() >= 7).then_some(())
    })
    .await;
    held_by(&t, ID, "other").await;
}

/// `felixd run --abi B --upgrade-at N` moves a running workload to ABI B at
/// input N (#62). The node of the ABI before runs every input before N,
/// writes the snapshot of the state before it under its own ABI and leaves
/// the workload; the node of B resumes from that snapshot, so no input runs
/// under an ABI that did not first run it, and the counter's totals carry
/// on without a gap.
#[tokio::test]
async fn a_workload_moves_to_another_abi_at_the_input_its_spec_names() {
    let Some(t) = test_felix().await else {
        return;
    };
    let revision = felixd_runtime::DETERMINISM_REVISION + 1;
    let other = abi_of(revision);
    let own = felixd_runtime::abi();
    let _own = t.start_node("own", "");
    let _other = t.start_node("other", &format!("abi-revision={revision}"));
    let module = t
        .submit_as(ID, "counter", &["--abi", &own, "--snapshot-every", "100"])
        .await;
    held_by(&t, ID, "own").await;
    let i0 = t.first_offset(INPUT).await;
    t.publish_all(INPUT, (0..5).map(count)).await;
    eventually("the outputs before the switch", SOON, || async {
        (t.outputs(OUTPUT).await.len() >= 5).then_some(())
    })
    .await;

    let at = (i0 + 8).to_string();
    assert!(
        t.run(ID, &module, INPUT, &["--abi", &other, "--upgrade-at", &at])
            .success()
    );
    let spec = t.spec().await;
    assert_eq!(spec.abi.as_deref(), Some(own.as_str()));
    assert_eq!(spec.abi_at(i0 + 8), Some(other.as_str()));
    // Both nodes pick up the new spec before the inputs past the switch.
    tokio::time::sleep(LEASE_TTL * 2).await;
    t.publish_all(INPUT, (5..12).map(count)).await;
    let totals = eventually("the outputs after the switch", SOON, || async {
        let found = t.outputs(OUTPUT).await;
        (found.len() >= 12).then_some(found)
    })
    .await;
    let totals: Vec<u64> = totals
        .iter()
        .map(|(_, record)| {
            let (_, out) = felixd_core::output::decode(record)
                .unwrap()
                .output()
                .unwrap();
            u64::from_be_bytes(out.payload.try_into().unwrap())
        })
        .collect();
    assert_eq!(totals, (1..=12).collect::<Vec<u64>>());
    held_by(&t, ID, "other").await;

    let boundary = t
        .read_all(SNAPSHOTS)
        .await
        .iter()
        .find_map(|(_, r)| match snapshot::decode(r) {
            Ok(Record::Manifest(m)) if m.taken.header.input_offset == i0 + 7 => Some(m),
            _ => None,
        })
        .expect("the snapshot before the switch");
    assert_eq!(boundary.abi.as_deref(), Some(own.as_str()));
    // The node of the ABI before does not take it back.
    stays_held_by(&t, ID, "other", LEASE_TTL * 3).await;

    // A check and a diff from a build of the ABI before pass, and say the
    // inputs from the switch ran under the other and are replayed under
    // theirs.
    let note = format!(
        "inputs {} below {} ran under determinism ABI {other}",
        i0 + 8,
        i0 + 12
    );
    for args in [
        &["check", "--id", ID][..],
        &["replay", "--id", ID, "--diff"],
    ] {
        let out = t
            .felixd(args)
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .output()
            .unwrap();
        let said = String::from_utf8_lossy(&out.stderr);
        assert!(out.status.success(), "{args:?}: {said}");
        assert!(said.contains(&note), "{args:?}: {said}");
        assert_eq!(
            said.matches("ran under determinism ABI").count(),
            1,
            "{said}"
        );
    }
}

/// Issue #62: a new workload submitted without `--abi` pins to this build's
/// determinism ABI by default, so a node of another ABI never claims it and
/// its snapshots record the ABI. Passing `--abi any` leaves the spec unpinned
/// so any node may claim it.
#[tokio::test]
async fn new_workloads_pin_their_determinism_abi_by_default_and_abi_any_unpins() {
    let Some(t) = test_felix().await else {
        return;
    };
    let own = felixd_runtime::abi();
    let revision = felixd_runtime::DETERMINISM_REVISION + 1;
    let _other = t.start_node("other", &format!("abi-revision={revision}"));

    // Default-pinned workload: `spec.abi` is set to this build's ABI, so
    // `other` refuses to claim it.
    t.submit_as(ID, "counter", &["--snapshot-every", "1"]).await;
    let spec = t.spec().await;
    assert_eq!(spec.abi.as_deref(), Some(own.as_str()));
    tokio::time::sleep(LEASE_TTL * 2).await;
    assert_eq!(
        holder(&t, ID).await,
        None,
        "a node of another ABI must not claim a default-pinned workload"
    );

    // Once a node of our own ABI joins, it claims the workload and writes a
    // snapshot naming our ABI.
    let _own = t.start_node("own", "");
    held_by(&t, ID, "own").await;
    t.publish_all(INPUT, [count(0)]).await;
    let manifest = eventually("snapshot naming default ABI", SOON, || async {
        latest_manifest(&t).await
    })
    .await;
    assert_eq!(manifest.abi.as_deref(), Some(own.as_str()));

    // Passing `--abi any` leaves the workload unpinned so `other` may claim it.
    run_counter(&t, "unpinned", &["--abi", "any"]).await;
    assert_eq!(t.spec_of("unpinned").await.abi, None);
    eventually("unpinned workload to be claimed", SOON, || async {
        holder(&t, "unpinned").await
    })
    .await;
}
