//! Node labels (#100): a node labelled with `felixd agent --label` says its
//! labels, its instruction set among them, in its `nodes` entry, and a
//! workload run with `--on` runs only on a node that has every label it
//! lists, by first claim and by the scheduler. A new spec record with other
//! labels moves it.
//!
//! Needs a Felix broker; see `common`.

mod common;

use std::process::Stdio;
use std::time::Duration;

use common::{LEASE_TTL, TestFelix, eventually, test_felix};
use felixd_agent::assignments;
use felixd_core::labels;
use felixd_core::names;
use felixd_core::node::NodeInfo;

const SOON: Duration = Duration::from_secs(90);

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

/// What `node` says of itself in `nodes`.
async fn entry(t: &TestFelix, node: &str) -> NodeInfo {
    eventually(&format!("{node}'s entry in nodes"), SOON, || async {
        let value = t.felix.cache_get(names::NODES, node).await.ok()??;
        NodeInfo::decode(&value).ok()
    })
    .await
}

/// Without a scheduler, a workload placed on `zone=b` goes to the node in
/// zone b and never to the one in zone a, placed on both a zone and the
/// build's instruction set it moves when the zone changes, and placed on a
/// zone no node is in it is held by nobody, which `ps` says.
#[tokio::test]
async fn first_claim_leaves_a_workload_to_a_node_with_its_labels() {
    let Some(t) = test_felix().await else {
        return;
    };
    let _a = t.start_node_with_args("a", "", LEASE_TTL, &["--label", "zone=a"]);
    let _b = t.start_node_with_args(
        "b",
        "",
        LEASE_TTL,
        &["--label", "zone=b", "--label", "disk=ssd"],
    );
    t.submit_as("w", "counter", &["--on", "zone=b"]).await;
    held_by(&t, "w", "b").await;
    // Each says its labels; the nodes cache exists once a workload has been
    // submitted.
    let arch = (labels::ARCH.to_owned(), std::env::consts::ARCH.to_owned());
    assert_eq!(
        entry(&t, "b").await.labels.into_iter().collect::<Vec<_>>(),
        [
            arch.clone(),
            ("disk".to_owned(), "ssd".to_owned()),
            ("zone".to_owned(), "b".to_owned()),
        ]
    );
    assert_eq!(
        entry(&t, "a").await.labels.into_iter().collect::<Vec<_>>(),
        [arch, ("zone".to_owned(), "a".to_owned())]
    );
    // It keeps it: the node in zone a never claims it, though the lease is
    // renewed under it every interval.
    tokio::time::sleep(LEASE_TTL * 3).await;
    assert_eq!(holder(&t, "w").await.as_deref(), Some("b"));
    // Placed on zone a and this build's instruction set, it moves.
    let on_arch = format!("arch={}", std::env::consts::ARCH);
    t.submit_as("w", "counter", &["--on", "zone=a", "--on", &on_arch])
        .await;
    held_by(&t, "w", "a").await;
    // Placed where no node is, nobody holds it.
    t.submit_as("w", "counter", &["--on", "zone=c"]).await;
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
        printed.contains("w: placed on nodes labelled zone=c, which no node that is up has"),
        "{printed}"
    );
}

/// The scheduler assigns a labelled workload only to a node with its
/// labels, and the other node does not claim it after the assignment bound
/// either.
#[tokio::test]
async fn the_scheduler_assigns_a_labelled_workload_to_a_node_with_its_labels() {
    let Some(t) = test_felix().await else {
        return;
    };
    let bound = "2000";
    let args = |zone: &'static str| {
        [
            "--assignment-bound-ms",
            bound,
            "--assignment-grace-ms",
            bound,
            "--facts-every-ms",
            "1000",
            "--label",
            zone,
        ]
    };
    // "a" sorts first, so an unlabelled workload would go to it.
    let _a = t.start_node_with_args("a", "", LEASE_TTL, &args("zone=a"));
    let _b = t.start_node_with_args("b", "", LEASE_TTL, &args("zone=b"));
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
    t.submit_as("w", "counter", &["--on", "zone=b"]).await;
    let placed = eventually("an assignment for w", SOON, || async {
        assignments::read(&t.felix).await.unwrap().table.remove("w")
    })
    .await;
    assert_eq!(placed.node, "b");
    held_by(&t, "w", "b").await;
    // Well past the assignment bound, a still holds nothing of it.
    tokio::time::sleep(LEASE_TTL * 3).await;
    assert_eq!(holder(&t, "w").await.as_deref(), Some("b"));
}

/// A node refuses to start with a label it may not set or one that is not
/// a label.
#[tokio::test]
async fn a_node_refuses_a_reserved_or_malformed_label() {
    let Some(t) = test_felix().await else {
        return;
    };
    for label in ["arch=riscv64", "zone", "Zone=a"] {
        let out = t
            .felixd(&["agent", "--node-id", "x", "--label", label])
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .output()
            .unwrap();
        assert!(!out.status.success(), "{label} was taken");
    }
}
