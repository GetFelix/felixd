//! A step that traps in a way that can depend on the host, a stack overflow,
//! is tried once more after another node has had the chance to take it (#98).
//! A second trap at the same step fails the workload as poison, and so does
//! the first while a node that is up reads records below level 1 (#65).
//!
//! Needs a Felix broker; see `common`.

mod common;

use std::time::Duration;

use bytes::Bytes;
use common::{ID, INPUT, LEASE_TTL, OUTPUT, assert_uninterrupted, eventually, test_felix};
use felixd_agent::ps::ps;
use felixd_core::class::ErrorClass;
use felixd_core::names;
use felixd_core::node::NodeInfo;
use felixd_core::output::{self, Record};
use felixd_core::status::State;

fn count(i: u64) -> Vec<u8> {
    i.to_be_bytes().to_vec()
}

/// The host trap records on the output stream for `spec`, as `(epoch, step,
/// node)`.
async fn host_traps(t: &common::TestFelix, record: u64) -> Vec<(u64, u64, String)> {
    let mut found = Vec::new();
    for (_, bytes) in t.read_all(OUTPUT).await {
        if let Ok(Record::HostTrap {
            epoch,
            spec,
            step,
            node,
            ..
        }) = output::decode(&bytes)
            && spec == record
        {
            found.push((epoch, step, String::from_utf8_lossy(node).into_owned()));
        }
    }
    found
}

/// Node `first` traps once at the third input as a stack overflow would. It
/// records the trap and lets go, `felixd ps` shows the workload degraded,
/// and node `next`, which does not trap, takes the step and writes every
/// output once.
#[tokio::test(flavor = "multi_thread")]
async fn a_host_trap_is_released_and_another_node_gets_past_it() {
    let Some(t) = test_felix().await else { return };
    let module = t.submit("counter", &[]).await;
    t.publish_all(INPUT, (0..5).map(count)).await;
    let step = t.read_all(INPUT).await[2].0;
    let record = t.spec().await.record.expect("a spec record");
    let first = t.start_node_with_args(
        "first",
        &format!("host-trap-at={step}"),
        LEASE_TTL,
        &["--degraded-backoff-ms", "600000"],
    );

    let (epoch, at, node) = eventually("a host trap record", Duration::from_secs(60), || async {
        host_traps(&t, record).await.into_iter().next()
    })
    .await;
    assert_eq!((at, node.as_str()), (step, "first"));
    eventually(
        "the lease to be released",
        Duration::from_secs(30),
        || async { t.lease(ID).await.is_none().then_some(()) },
    )
    .await;
    let report = ps(&t.settings, &[ID.to_owned()]).await.unwrap();
    match &report.workloads[0].state {
        Some(State::Degraded(shown)) => {
            assert_eq!(
                shown.class,
                format!("host trap at step {step}, retried once")
            );
            assert_eq!(shown.node, "first");
            assert!(shown.detail.contains("call stack exhausted"), "{shown:?}");
        }
        other => panic!("not degraded: {other:?}"),
    }
    assert_eq!(t.recorded_failure().await, None);

    let next = t.start_node("next", "");
    eventually(
        "the other node to hold it",
        Duration::from_secs(60),
        || async {
            t.lease(ID)
                .await
                .filter(|(lease, _)| lease.owner == next.node_id && lease.epoch > epoch)
        },
    )
    .await;
    assert_uninterrupted(&t, &module, 5).await;
    assert_eq!(host_traps(&t, record).await.len(), 1);
    assert_eq!(t.recorded_failure().await, None);
    drop(first);
}

/// A real stack overflow traps on every node, so the node that tries the
/// step again fails the workload as poison, naming the node that trapped
/// first. The output before the step stays.
#[tokio::test(flavor = "multi_thread")]
async fn a_second_host_trap_at_the_same_step_fails_the_workload() {
    let Some(t) = test_felix().await else { return };
    t.submit("faulty", &[]).await;
    t.publish_all(INPUT, [b"hello".to_vec(), b"recurse".to_vec()])
        .await;
    let step = t.read_all(INPUT).await[1].0;
    let record = t.spec().await.record.expect("a spec record");
    let first =
        t.start_node_with_args("first", "", LEASE_TTL, &["--degraded-backoff-ms", "600000"]);
    eventually("a host trap record", Duration::from_secs(60), || async {
        host_traps(&t, record).await.into_iter().next()
    })
    .await;
    assert_eq!(t.recorded_failure().await, None);

    let _next = t.start_node("next", "");
    let detail = t.failure().await;
    assert!(detail.contains(&format!("step {step} trapped")), "{detail}");
    assert!(
        detail.contains("as it did on first, so it does not depend on the host"),
        "{detail}"
    );
    let failure = t.recorded_failure().await.expect("a failure");
    assert_eq!(failure.class, ErrorClass::Poison);
    let traps = host_traps(&t, record).await;
    assert_eq!(traps.len(), 1, "{traps:?}");
    assert_eq!((traps[0].1, traps[0].2.as_str()), (step, "first"));
    assert_eq!(t.outputs(OUTPUT).await.len(), 1);
    drop(first);
}

/// While a node that is up reads records below level 1, as one from before
/// levels would, a host trap is not recorded: that node may refuse the
/// record. The workload fails as poison at the first trap, naming the node,
/// as it did before the retry.
#[tokio::test(flavor = "multi_thread")]
async fn a_host_trap_is_not_retried_while_a_node_reads_below_its_level() {
    let Some(t) = test_felix().await else { return };
    t.submit("counter", &[]).await;
    t.publish_all(INPUT, (0..5).map(count)).await;
    let step = t.read_all(INPUT).await[2].0;
    let record = t.spec().await.record.expect("a spec record");
    // A node from before levels, as its entry reads, in before the one that
    // traps starts.
    let old = NodeInfo {
        claims: Default::default(),
        machine: None,
        resources: Default::default(),
        version: "0.0.9".into(),
        max_workloads: 0,
        held: 0,
        draining: None,
        blocked: false,
        assignments: None,
        abi: None,
        serves: Default::default(),
        labels: Default::default(),
        reads: 0,
        alarms: Default::default(),
    };
    t.felix
        .cache_put(names::NODES, "old", Bytes::from(old.encode()))
        .await
        .unwrap();
    let first = t.start_node_with_args(
        "first",
        &format!("host-trap-at={step}"),
        LEASE_TTL,
        &["--degraded-backoff-ms", "600000"],
    );

    let detail = t.failure().await;
    assert!(detail.contains(&format!("step {step} trapped")), "{detail}");
    assert!(
        detail.contains(
            "not tried on another node while node old (0.0.9) reads below record level 1"
        ),
        "{detail}"
    );
    let failure = t.recorded_failure().await.expect("a failure");
    assert_eq!(failure.class, ErrorClass::Poison);
    assert!(
        host_traps(&t, record).await.is_empty(),
        "no host trap record"
    );
    t.felix.cache_delete(names::NODES, "old").await.unwrap();
    drop(first);
}
