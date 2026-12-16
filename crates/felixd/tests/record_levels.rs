//! Record levels (#65): a node says in `nodes` which record level its build
//! reads, and `felixd run` refuses a spec that needs a level a node that is
//! up reads below. An entry written by the test plays a node from before
//! levels.
//!
//! Needs a Felix broker; see `common`.

mod common;

use std::time::Duration;

use bytes::Bytes;
use common::{INPUT, eventually, test_felix};
use felixd_agent::executor;
use felixd_core::names;
use felixd_core::node::{NodeInfo, READS};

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
