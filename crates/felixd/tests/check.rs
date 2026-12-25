//! `felixd check` against real streams: a clean run passes, and a hand-made
//! duplicate, gap or stale epoch fails it.
//!
//! Needs a Felix broker; see `common`.

mod common;

use common::{ID, INPUT, OUTPUT, SNAPSHOTS, TestFelix, assert_uninterrupted, test_felix};
use felixd_core::output::{self, OutputHeader};
use felixd_core::snapshot::{self, SnapshotHeader};

fn count(i: u64) -> Vec<u8> {
    i.to_be_bytes().to_vec()
}

/// What the counter writes for its `i`th input, which is at `i0 + i`,
/// stamped with `epoch`.
fn counted(i0: u64, i: u64, epoch: u64) -> Vec<u8> {
    let header = OutputHeader {
        input_offset: i0 + i,
        index: 0,
    };
    output::encode(header, epoch, &count(i + 1))
}

/// Where a hand-written run's streams start: the first input's offset and
/// the first output's. Felix 0.8 may start a new stream past 0.
#[derive(Clone, Copy)]
struct Start {
    input: u64,
    output: u64,
}

/// A workload whose output stream is written by hand, so no agent runs.
/// `records` gets the first input's offset, and the run's starts come back.
async fn by_hand(t: &TestFelix, records: impl FnOnce(u64) -> Vec<Vec<u8>>) -> Start {
    t.submit("counter", &[]).await;
    let start = Start {
        input: t.first_offset(INPUT).await,
        output: t.first_offset(OUTPUT).await,
    };
    t.publish_all(INPUT, (0..5).map(count)).await;
    t.publish_all(OUTPUT, records(start.input)).await;
    start
}

fn assert_finds(t: &TestFelix, what: &str) {
    let (ok, report) = t.check(&["--id", ID, "--complete"]);
    assert!(!ok, "check passed:\n{report}");
    assert!(report.contains(what), "{report}");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_clean_run_passes() {
    let Some(t) = test_felix().await else { return };
    let module = t.submit("counter", &[]).await;
    let _agent = t.start_agent();
    t.publish_all(INPUT, (0..20).map(count)).await;
    // This runs `felixd check --complete` last.
    assert_uninterrupted(&t, &module, 20).await;
    let (ok, report) = t.check(&[]);
    assert!(ok, "{report}");
    assert!(report.contains("wl.wl.out: 20 records, ok"), "{report}");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_duplicate_fails_the_check() {
    let Some(t) = test_felix().await else { return };
    let s = by_hand(&t, |i0| {
        let mut records: Vec<_> = (0..5).map(|i| counted(i0, i, 1)).collect();
        records.insert(3, counted(i0, 2, 1));
        records
    })
    .await;
    assert_finds(
        &t,
        &format!(
            "duplicate at offset {}: input {} output 0",
            s.output + 3,
            s.input + 2
        ),
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_gap_fails_the_check() {
    let Some(t) = test_felix().await else { return };
    let s = by_hand(&t, |i0| [0, 1, 3, 4].map(|i| counted(i0, i, 1)).into()).await;
    assert_finds(
        &t,
        &format!("gap: input {} output 0 is missing", s.input + 2),
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_lower_epoch_after_a_higher_one_fails_the_check() {
    let Some(t) = test_felix().await else { return };
    let s = by_hand(&t, |i0| {
        [(0, 2), (1, 2), (2, 1), (3, 2), (4, 2)]
            .map(|(i, e)| counted(i0, i, e))
            .into()
    })
    .await;
    assert_finds(
        &t,
        &format!(
            "epoch regression at offset {}: epoch 1 after epoch 2",
            s.output + 2
        ),
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn outputs_out_of_order_fail_the_check() {
    let Some(t) = test_felix().await else { return };
    let s = by_hand(&t, |i0| [0, 2, 1, 3, 4].map(|i| counted(i0, i, 1)).into()).await;
    assert_finds(
        &t,
        &format!(
            "out of order at offset {}: input {} output 0",
            s.output + 2,
            s.input + 1
        ),
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_stream_that_stops_short_fails_only_a_complete_check() {
    let Some(t) = test_felix().await else { return };
    by_hand(&t, |i0| (0..3).map(|i| counted(i0, i, 1)).collect()).await;
    let (ok, report) = t.check(&["--id", ID]);
    assert!(ok, "{report}");
    assert_finds(&t, "behind: 2 outputs not written");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_snapshot_with_the_wrong_output_tail_fails_the_check() {
    let Some(t) = test_felix().await else { return };
    let s = by_hand(&t, |i0| (0..5).map(|i| counted(i0, i, 1)).collect()).await;
    let snap = t.first_offset(SNAPSHOTS).await;
    // Input 1's outputs end two past the first output, so a tail five past it
    // would skip three.
    let wrong = SnapshotHeader {
        input_offset: s.input + 1,
        output_tail: s.output + 5,
        outstanding: 0,
        alarm: None,
    };
    t.publish_all(SNAPSHOTS, [snapshot::encode(wrong, 1, &count(2))])
        .await;
    assert_finds(
        &t,
        &format!(
            "snapshot at offset {snap} covers input {} with output tail {}",
            s.input + 1,
            s.output + 5
        ),
    );
}
