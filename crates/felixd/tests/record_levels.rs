//! Record levels (#65): a node says in `nodes` which record level its build
//! reads, `felixd run` refuses a spec that needs a level a node that is up
//! reads below, and a spec says the level it needs, so a node that reads
//! less leaves it. An entry written by the test plays a node from before
//! levels, and a spec record written by the test one from a newer build.
//!
//! Needs a Felix broker; see `common`.

mod common;

use std::process::Stdio;
use std::time::Duration;

use bytes::Bytes;
use common::{ID, INPUT, LEASE_TTL, OUTPUT, SNAPSHOTS, TestFelix, eventually, test_felix};
use felix_client::ConditionalWrite;
use felixd_agent::executor;
use felixd_core::names;
use felixd_core::node::{NodeInfo, READS};
use felixd_core::spec::{SpecRecord, WorkloadSpec};

const SOON: Duration = Duration::from_secs(90);

#[tokio::test]
async fn a_spec_that_needs_a_newer_level_waits_for_every_node_up_to_read_it() {
    let Some(t) = test_felix().await else {
        return;
    };
    let _new = t.start_node("new", "");
    // A plain spec needs no level; the nodes cache exists once one is in.
    let module = t.submit_as("plain", "counter", &[]).await;
    let new = eventually("new's entry in nodes", SOON, || async {
        let value = t.felix.cache_get(names::NODES, "new").await.ok()??;
        NodeInfo::decode(&value).ok()
    })
    .await;
    assert_eq!(new.reads, READS);

    // A node from before levels, as its entry reads.
    let old = NodeInfo {
        claims: Default::default(),
        machine: None,
        reads: 0,
        abi: None,
        serves: Default::default(),
        version: "0.0.9".into(),
        ..new
    };
    t.felix
        .cache_put(names::NODES, "old", Bytes::from(old.encode()))
        .await
        .unwrap();
    let bound = ["--effect", executor::NOW];
    assert!(!t.run("bound", &module, INPUT, &bound).success());
    assert!(
        t.felix
            .cache_get(names::WORKLOADS, "bound")
            .await
            .unwrap()
            .is_none(),
        "the refused spec is not written"
    );
    // A spec that needs no level still goes in.
    assert!(t.run("plain2", &module, INPUT, &[]).success());
    // Nor do the operator's own labels, which no node acts on (#101).
    assert!(
        t.run("labelled", &module, INPUT, &["--label", "team=a"])
            .success()
    );

    // Upgraded, or gone, it no longer holds the spec back.
    t.felix.cache_delete(names::NODES, "old").await.unwrap();
    assert!(t.run("bound", &module, INPUT, &bound).success());
}

/// A node one level behind holds back only what the newest level adds:
/// node labels (#100), not effect bindings.
#[tokio::test]
async fn a_node_one_level_behind_holds_back_only_node_labels() {
    let Some(t) = test_felix().await else {
        return;
    };
    let _new = t.start_node_with_args("new", "", common::LEASE_TTL, &["--label", "zone=a"]);
    let module = t.submit_as("plain", "counter", &[]).await;
    let new = eventually("new's entry in nodes", SOON, || async {
        let value = t.felix.cache_get(names::NODES, "new").await.ok()??;
        NodeInfo::decode(&value).ok()
    })
    .await;
    // A node of the build before labels, as its entry reads.
    let old = NodeInfo {
        claims: Default::default(),
        machine: None,
        reads: 1,
        labels: Default::default(),
        version: "0.0.9".into(),
        ..new
    };
    t.felix
        .cache_put(names::NODES, "old", Bytes::from(old.encode()))
        .await
        .unwrap();
    let on = ["--on", "zone=a"];
    assert!(!t.run("placed", &module, INPUT, &on).success());
    assert!(
        t.felix
            .cache_get(names::WORKLOADS, "placed")
            .await
            .unwrap()
            .is_none(),
        "the refused spec is not written"
    );
    assert!(
        t.run("bound", &module, INPUT, &["--effect", executor::NOW])
            .success()
    );
    t.felix.cache_delete(names::NODES, "old").await.unwrap();
    assert!(t.run("placed", &module, INPUT, &on).success());
}

/// Writes `spec` for `id` as a newer build would: a spec record, then the
/// `workloads` cache value naming it.
async fn write_spec(t: &TestFelix, id: &str, mut spec: WorkloadSpec) {
    spec.record = None;
    let payload = SpecRecord::new(id, spec.clone()).encode();
    let offset = loop {
        let tail = t.felix.tail(names::SPECS).await.unwrap();
        let sent = t
            .felix
            .publish_if(names::SPECS, vec![payload.clone()], tail);
        if let ConditionalWrite::Written { offset } = sent.await.unwrap() {
            break offset;
        }
    };
    spec.record = Some(offset);
    t.felix
        .cache_put(names::WORKLOADS, id, Bytes::from(spec.encode()))
        .await
        .unwrap();
}

/// The node holding `id`'s lease once it has its epoch.
async fn holder(t: &TestFelix, id: &str) -> Option<String> {
    t.lease(id)
        .await
        .filter(|(lease, _)| lease.epoch > 0)
        .map(|(lease, _)| lease.owner)
}

/// A spec from a newer build, which says it needs a level this build does
/// not read, is left by every node of this build, and `felixd ps` says why;
/// back at a level it reads, it runs again.
#[tokio::test]
async fn a_node_leaves_a_spec_that_needs_a_level_its_build_does_not_read() {
    let Some(t) = test_felix().await else {
        return;
    };
    let _n = t.start_node_with_args("n", "", LEASE_TTL, &["--label", "zone=a"]);
    t.submit_as("w", "counter", &["--on", "zone=a"]).await;
    // `felixd run` wrote the level labels need.
    let spec = t.spec_of("w").await;
    assert_eq!(spec.reads, 2);
    eventually("w to be held by n", SOON, || async {
        (holder(&t, "w").await.as_deref() == Some("n")).then_some(())
    })
    .await;

    let mut ahead = spec.clone();
    ahead.reads = READS + 1;
    write_spec(&t, "w", ahead).await;
    eventually("w to be released", SOON, || async {
        holder(&t, "w").await.is_none().then_some(())
    })
    .await;
    tokio::time::sleep(LEASE_TTL * 3).await;
    assert_eq!(holder(&t, "w").await, None, "n never claims it again");
    let out = t
        .felixd(&["ps", "--id", "w"])
        .stdout(Stdio::piped())
        .output()
        .unwrap();
    assert!(out.status.success());
    let printed = String::from_utf8_lossy(&out.stdout);
    assert!(
        printed.contains(&format!(
            "w: its spec needs record level {}, which no node that is up reads",
            READS + 1
        )),
        "{printed}"
    );

    write_spec(&t, "w", spec).await;
    eventually("w to be held by n again", SOON, || async {
        (holder(&t, "w").await.as_deref() == Some("n")).then_some(())
    })
    .await;
}

/// A node of the build before renderings holds back a spec that renders its
/// snapshots (#76), and not one placed on labels.
#[tokio::test]
async fn a_node_before_renderings_holds_back_only_a_spec_that_renders() {
    let Some(t) = test_felix().await else {
        return;
    };
    let _new = t.start_node_with_args("new", "", common::LEASE_TTL, &["--label", "zone=a"]);
    let module = t.submit_as("plain", "counter", &[]).await;
    let new = eventually("new's entry in nodes", SOON, || async {
        let value = t.felix.cache_get(names::NODES, "new").await.ok()??;
        NodeInfo::decode(&value).ok()
    })
    .await;
    let old = NodeInfo {
        claims: Default::default(),
        reads: 2,
        version: "0.0.9".into(),
        ..new
    };
    t.felix
        .cache_put(names::NODES, "old", Bytes::from(old.encode()))
        .await
        .unwrap();
    assert!(!t.run("rendered", &module, INPUT, &["--render"]).success());
    assert!(
        t.run("placed", &module, INPUT, &["--on", "zone=a"])
            .success()
    );
    t.felix.cache_delete(names::NODES, "old").await.unwrap();
    assert!(t.run("rendered", &module, INPUT, &["--render"]).success());
}

/// A record of a version or kind this build does not know, which a newer
/// build may have written, is left to a node whose build reads more while
/// one is up, not failed; with none up, it fails the workload as before.
#[tokio::test]
async fn a_node_leaves_a_record_it_cannot_read_to_a_node_that_reads_more() {
    let Some(t) = test_felix().await else {
        return;
    };
    t.submit("counter", &[]).await;
    // b"junk" reads as a snapshot of a version this build does not know.
    // The snapshot stream was created a moment ago, and a publish to it can
    // come back with the connection lost and nothing said about whether it
    // landed. A second copy reads the same, so it is sent again until the
    // stream holds one.
    eventually("the junk snapshot", SOON, || async {
        if !t.read_all(SNAPSHOTS).await.is_empty() {
            return Some(());
        }
        let _ = t.felix.publish(SNAPSHOTS, b"junk".to_vec()).await;
        None
    })
    .await;
    let _n = t.start_node("n", "");
    let n = eventually("n's entry in nodes", SOON, || async {
        let value = t.felix.cache_get(names::NODES, "n").await.ok()??;
        NodeInfo::decode(&value).ok()
    })
    .await;
    // A node of a newer build, as its entry reads, up but never claiming:
    // it stands for one that reads what this build cannot.
    let newer = NodeInfo {
        claims: Default::default(),
        reads: READS + 1,
        version: "9.0.0".into(),
        ..n
    };
    t.felix
        .cache_put(names::NODES, "newer", Bytes::from(newer.encode()))
        .await
        .unwrap();
    // Its claim is on the output stream, and the lease it released is gone.
    eventually("n to claim and let go of the workload", SOON, || async {
        let claimed = t.felix.tail(OUTPUT).await.ok()? > 0;
        (claimed && holder(&t, ID).await.is_none()).then_some(())
    })
    .await;
    tokio::time::sleep(LEASE_TTL * 3).await;
    assert_eq!(holder(&t, ID).await, None, "n leaves it to the newer node");
    assert_eq!(t.recorded_failure().await, None, "nor is it failed");

    // The newer node goes: n takes the workload back and fails it, as a
    // build that cannot read the record does alone.
    t.felix.cache_delete(names::NODES, "newer").await.unwrap();
    let failure = t.failure().await;
    assert!(failure.contains("unknown record version"), "{failure}");
}

/// A record that an input was unreadable, which an earlier build wrote, is
/// passed over once by a node of a build that may read it: here every input
/// reads, so the workload runs on. One written again straight after the
/// claim that passed over it stays.
#[tokio::test]
async fn a_node_runs_past_a_record_that_an_earlier_build_could_not_read_an_input() {
    use felixd_core::class::OperatorReason;
    use felixd_core::output;
    let Some(t) = test_felix().await else {
        return;
    };
    t.submit("counter", &[]).await;
    let record = t.spec_of(ID).await.record.unwrap();
    let unreadable = |epoch| {
        output::encode_needs_operator(
            epoch,
            record,
            OperatorReason::InputUnreadable,
            "input 0 on an input is not an output record this build reads",
        )
    };
    t.publish_all(OUTPUT, [output::encode_claim(1, "older"), unreadable(1)])
        .await;
    t.publish_all(INPUT, (0..3u64).map(|i| i.to_be_bytes().to_vec()))
        .await;
    let _n = t.start_node("n", "");
    eventually("the workload to run past the record", SOON, || async {
        (t.outputs(OUTPUT).await.len() >= 3).then_some(())
    })
    .await;
    assert_eq!(t.recorded_failure().await, None);
}

#[tokio::test]
async fn a_record_that_an_input_was_unreadable_written_again_after_a_claim_stays() {
    use felixd_core::class::OperatorReason;
    use felixd_core::output;
    let Some(t) = test_felix().await else {
        return;
    };
    t.submit("counter", &[]).await;
    let record = t.spec_of(ID).await.record.unwrap();
    let unreadable = |epoch| {
        output::encode_needs_operator(
            epoch,
            record,
            OperatorReason::InputUnreadable,
            "input 0 on an input is not an output record this build reads",
        )
    };
    t.publish_all(
        OUTPUT,
        [
            output::encode_claim(1, "older"),
            unreadable(1),
            output::encode_claim(2, "newer"),
            unreadable(2),
        ],
    )
    .await;
    t.publish_all(INPUT, (0..3u64).map(|i| i.to_be_bytes().to_vec()))
        .await;
    let _n = t.start_node("n", "");
    tokio::time::sleep(LEASE_TTL * 5).await;
    assert_eq!(holder(&t, ID).await, None, "n leaves it to an operator");
    assert!(t.outputs(OUTPUT).await.is_empty());
}
