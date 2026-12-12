//! States no node can get past are recorded as a failed workload, not retried
//! forever.
//!
//! Needs a Felix broker; see `common`.

mod common;

use std::time::Duration;

use common::{ID, INPUT, OUTPUT, SNAPSHOTS, assert_uninterrupted, eventually, test_felix};
use felixd_agent::ps::ps;
use felixd_core::class::ErrorClass;
use felixd_core::output::{self, OutputHeader, Record};
use felixd_core::spec::WorkloadState;

fn count(i: u64) -> Vec<u8> {
    i.to_be_bytes().to_vec()
}

fn output_record(input_offset: u64, payload: &[u8]) -> Vec<u8> {
    output::encode(
        OutputHeader {
            input_offset,
            index: 0,
        },
        0,
        payload,
    )
}

#[tokio::test(flavor = "multi_thread")]
async fn a_trap_in_snapshot_fails_the_workload() {
    let Some(t) = test_felix().await else { return };
    t.submit("faulty", &["--snapshot-every", "1"]).await;
    t.publish_all(INPUT, [b"hello".to_vec(), b"trap-snapshot".to_vec()])
        .await;
    let _agent = t.start_agent();
    let failure = t.failure().await;
    assert!(failure.contains("unreachable"), "{failure}");
}

#[tokio::test(flavor = "multi_thread")]
async fn an_unreadable_snapshot_fails_the_workload() {
    let Some(t) = test_felix().await else { return };
    t.submit("counter", &[]).await;
    t.publish_all(SNAPSHOTS, [b"junk".to_vec()]).await;
    let _agent = t.start_agent();
    let failure = t.failure().await;
    assert!(failure.contains("unknown record version"), "{failure}");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_replayed_output_that_differs_from_the_stream_fails_the_workload() {
    let Some(t) = test_felix().await else { return };
    t.submit("counter", &[]).await;
    let i0 = t.first_offset(INPUT).await;
    t.publish_all(INPUT, (0..3).map(count)).await;
    // The counter's first two outputs are 1 and 2.
    t.publish_all(
        OUTPUT,
        [
            output_record(i0, &count(9)),
            output_record(i0 + 1, &count(2)),
        ],
    )
    .await;
    let _agent = t.start_agent();
    let failure = t.failure().await;
    assert!(failure.contains("replayed output differs"), "{failure}");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_different_record_at_the_tail_fails_the_workload() {
    let Some(t) = test_felix().await else { return };
    t.submit("counter", &[]).await;
    let i0 = t.first_offset(INPUT).await;
    t.publish_all(INPUT, (0..5).map(count)).await;
    let _agent = t.start_agent();
    eventually("the first outputs", Duration::from_secs(30), || async {
        (t.outputs(OUTPUT).await.len() >= 5).then_some(())
    })
    .await;
    // Something else writes where the sixth input's output goes.
    t.publish_all(OUTPUT, [output_record(i0 + 5, b"bogus")])
        .await;
    t.publish_all(INPUT, [count(5)]).await;
    let failure = t.failure().await;
    assert!(
        failure.contains("differ from this workload's output"),
        "{failure}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn output_too_large_for_one_write_fails_the_workload() {
    let Some(t) = test_felix().await else { return };
    t.submit("faulty", &[]).await;
    t.publish_all(INPUT, [b"huge".to_vec()]).await;
    let _agent = t.start_agent();
    let failure = t.failure().await;
    assert!(failure.contains("one write may hold"), "{failure}");
}

#[tokio::test(flavor = "multi_thread")]
async fn the_fuel_limit_comes_from_the_spec() {
    let Some(t) = test_felix().await else { return };
    t.submit("counter", &["--fuel", "10"]).await;
    t.publish_all(INPUT, [count(0)]).await;
    let _agent = t.start_agent();
    let failure = t.failure().await;
    assert!(failure.contains("fuel"), "{failure}");
}

/// Recording the failure is slow, longer than the lease TTL. The lease is
/// renewed meanwhile, so it is still the holder's until the failure is in
/// the spec, and then released.
#[tokio::test(flavor = "multi_thread")]
async fn the_lease_is_renewed_while_a_slow_failure_is_recorded() {
    let Some(t) = test_felix().await else { return };
    t.submit("counter", &["--fuel", "10"]).await;
    t.publish_all(INPUT, [count(0)]).await;
    let _agent = t.start_agent_with_faults("delay-failure-record=5000");
    eventually("a lease", Duration::from_secs(30), || t.lease(ID)).await;
    eventually("the failure", Duration::from_secs(30), || async {
        let lease = t.lease(ID).await;
        if lease.is_none() {
            assert!(
                t.recorded_failure().await.is_some(),
                "the lease lapsed before the failure was recorded"
            );
            return Some(());
        }
        None
    })
    .await;
}

/// The spec is edited while the holder is recording a failure. The edit
/// stays, and the failure is recorded under the edited spec.
#[tokio::test(flavor = "multi_thread")]
async fn a_failure_is_recorded_onto_a_spec_edited_meanwhile() {
    let Some(t) = test_felix().await else { return };
    t.submit("counter", &["--fuel", "10", "--snapshot-every", "10"])
        .await;
    t.publish_all(INPUT, [count(0)]).await;
    let _agent = t.start_agent_with_faults("delay-failure-record=5000");
    eventually("a lease", Duration::from_secs(30), || t.lease(ID)).await;
    tokio::time::sleep(Duration::from_millis(2500)).await;
    let mut spec = t.spec().await;
    assert_eq!(spec.state, WorkloadState::Running);
    spec.snapshot_every = 11;
    t.put_spec(&spec).await;
    let failure = t.failure().await;
    assert!(failure.contains("fuel"), "{failure}");
    assert_eq!(t.spec().await.snapshot_every, 11);
}

/// A node decides to fail the workload and is frozen before it writes the
/// failure, long enough for another node to claim. When it wakes its lease is
/// gone, so it must not fail the workload the other node now runs.
#[tokio::test(flavor = "multi_thread")]
async fn a_node_frozen_before_recording_a_failure_does_not_fail_a_later_owners_workload() {
    let Some(t) = test_felix().await else { return };
    let module = t.submit("counter", &[]).await;
    t.publish_all(INPUT, (0..5).map(count)).await;
    let stale = t.start_agent_with_faults("fail-workload=1,freeze-before-failure-record=1");
    eventually("the freeze", Duration::from_secs(60), || async {
        stale.stopped().then_some(())
    })
    .await;
    let next = t.start_agent();
    eventually("a new owner", Duration::from_secs(30), || async {
        t.lease(ID)
            .await
            .filter(|(lease, _)| lease.owner == next.node_id && lease.epoch > 0)
    })
    .await;
    stale.resume();
    tokio::time::sleep(Duration::from_secs(3)).await;
    assert_eq!(t.spec().await.state, WorkloadState::Running);
    assert_eq!(t.recorded_failure().await, None, "the stale node failed it");
    assert_uninterrupted(&t, &module, 5).await;
}

/// A node decides to fail the workload, confirms its lease with a renewal and
/// is frozen right after, before the failure is written. Another node claims
/// meanwhile and writes its claim record. The failure is a record on the
/// output stream behind the stale node's claim, so it is refused, and the
/// workload the other node now runs is not failed.
#[tokio::test(flavor = "multi_thread")]
async fn a_node_frozen_after_confirming_a_failure_does_not_fail_a_later_owners_workload() {
    let Some(t) = test_felix().await else { return };
    let module = t.submit("counter", &[]).await;
    t.publish_all(INPUT, (0..5).map(count)).await;
    let stale = t.start_agent_with_faults("fail-workload=1,freeze-before-failure-append=1");
    eventually("the freeze", Duration::from_secs(60), || async {
        stale.stopped().then_some(())
    })
    .await;
    let next = t.start_agent();
    let epoch = eventually("a new owner", Duration::from_secs(30), || async {
        t.lease(ID)
            .await
            .filter(|(lease, _)| lease.owner == next.node_id && lease.epoch > 0)
            .map(|(lease, _)| lease.epoch)
    })
    .await;
    eventually("its claim record", Duration::from_secs(30), || async {
        t.read_all(OUTPUT)
            .await
            .iter()
            .any(|(_, r)| matches!(output::decode(r), Ok(Record::Claim { epoch: e, .. }) if e == epoch))
            .then_some(())
    })
    .await;
    stale.resume();
    tokio::time::sleep(Duration::from_secs(3)).await;
    assert_eq!(t.spec().await.state, WorkloadState::Running);
    assert_eq!(t.recorded_failure().await, None, "the stale node failed it");
    assert_uninterrupted(&t, &module, 5).await;
    assert!(
        !t.read_all(OUTPUT)
            .await
            .iter()
            .any(|(_, r)| matches!(output::decode(r), Ok(Record::Failure { .. }))),
        "a failure record landed after the new owner's claim"
    );
}

/// The output stream records a failure under the current spec, whose spec
/// says running, as every failure now leaves it (#238). No node runs it or
/// holds it, and `ps` shows it failed from the record.
#[tokio::test(flavor = "multi_thread")]
async fn a_failure_record_fails_the_workload_on_the_next_claim() {
    let Some(t) = test_felix().await else { return };
    t.submit("counter", &[]).await;
    let at = t.first_offset(OUTPUT).await;
    t.publish_all(INPUT, (0..3).map(count)).await;
    let version = t.spec_version().await;
    t.publish_if(
        OUTPUT,
        vec![output::encode_failure(
            0,
            version,
            ErrorClass::Poison,
            "a trap",
        )],
        at,
    )
    .await;
    let _agent = t.start_agent();
    assert_eq!(t.failure().await, "a trap");
    tokio::time::sleep(Duration::from_secs(2)).await;
    assert_eq!(t.outputs(OUTPUT).await, vec![]);
    assert_eq!(t.spec().await.state, WorkloadState::Running);
    assert!(
        t.lease(ID).await.is_none(),
        "a node holds the failed workload"
    );
    let report = ps(&t.settings, &[ID.to_owned()]).await.unwrap();
    assert_eq!(
        report.workloads[0].state.as_ref().map(ToString::to_string),
        Some("failed (poison): a trap".to_owned())
    );
}

/// A failure record from before the spec was written again belongs to an
/// earlier run, and is passed over.
#[tokio::test(flavor = "multi_thread")]
async fn a_resubmitted_workload_runs_past_an_earlier_failure_record() {
    let Some(t) = test_felix().await else { return };
    let module = t.submit("counter", &[]).await;
    let at = t.first_offset(OUTPUT).await;
    t.publish_all(INPUT, (0..3).map(count)).await;
    let version = t.spec_version().await;
    t.publish_if(
        OUTPUT,
        vec![output::encode_failure(
            0,
            version,
            ErrorClass::Poison,
            "a trap",
        )],
        at,
    )
    .await;
    t.submit("counter", &[]).await;
    let _agent = t.start_agent();
    assert_uninterrupted(&t, &module, 3).await;
    assert_eq!(t.spec().await.state, WorkloadState::Running);
}
