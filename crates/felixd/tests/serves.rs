//! The effect kinds a node performs (#71): a workload that binds kinds runs
//! only on a node whose executor performs every one, and a node says what
//! it performs in its `nodes` entry. One build plays a node that performs
//! none through the `serve-no-effects` fault.
//!
//! Needs a Felix broker; see `common`.

mod common;

use std::process::Stdio;
use std::time::Duration;

use common::{LEASE_TTL, TestFelix, eventually, test_felix};
use felixd_agent::executor;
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

/// Without a scheduler, a workload that binds `now` goes to the node that
/// performs it and never to the one that performs none, one that binds a
/// kind no node performs is held by nobody, and `ps` names that kind.
#[tokio::test]
async fn a_workload_that_binds_an_effect_runs_only_on_a_node_that_performs_it() {
    let Some(t) = test_felix().await else {
        return;
    };
    let _none = t.start_node("none", "serve-no-effects=1");
    let _own = t.start_node("own", "");
    t.submit_as("w", "counter", &["--effect", executor::NOW])
        .await;
    held_by(&t, "w", "own").await;
    // Each says what it performs; the nodes cache exists once a workload
    // has been submitted.
    assert_eq!(
        entry(&t, "own")
            .await
            .serves
            .into_iter()
            .collect::<Vec<_>>(),
        [
            felixd_core::alarm::KIND,
            executor::NOW,
            felixd_core::calls::copies::KIND
        ]
    );
    assert!(entry(&t, "none").await.serves.is_empty());
    // It keeps it: the node that performs none never claims it, though the
    // lease is renewed under it every interval.
    tokio::time::sleep(LEASE_TTL * 3).await;
    assert_eq!(holder(&t, "w").await.as_deref(), Some("own"));
    // Bound to a kind no node performs, nobody holds it.
    let fetch = "felixd:http/fetch@0.1.0";
    t.submit_as(
        "w",
        "counter",
        &["--effect", executor::NOW, "--effect", fetch],
    )
    .await;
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
        printed.contains(&format!(
            "w: binds effect kind {fetch}, which no node that is up performs"
        )),
        "{printed}"
    );
}
