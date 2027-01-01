//! Snapshots by count, by time and by fuel: two nodes running the same
//! workload over the same input, one starting late, snapshot at the same
//! inputs, and those are the ones the input's append times, the count and the
//! fuel the steps spend name.
//!
//! Needs a Felix broker; see `common`.

mod common;

use std::time::Duration;

use common::{INPUT, LEASE_TTL, TestFelix, assert_uninterrupted_on, eventually, test_felix};
use felixd_core::names;
use felixd_core::snapshot;
use felixd_runtime::{Input, Limits, Runtime};

const EVERY: u64 = 8;
const EVERY_MS: u64 = 300;

fn count(i: u64) -> Vec<u8> {
    i.to_be_bytes().to_vec()
}

/// The inputs an uninterrupted owner snapshots at, and whether each was the
/// time trigger.
fn points(stamps: &[(u64, u64)]) -> Vec<(u64, bool)> {
    let mut points = Vec::new();
    let mut since = 0;
    let mut previous = None;
    for &(offset, stamp) in stamps {
        let interval = snapshot::starts_interval(EVERY_MS, previous, stamp);
        previous = Some(stamp);
        since += 1;
        if interval || since >= EVERY {
            points.push((offset, interval));
            since = 0;
        }
    }
    points
}

/// Waits until the snapshot stream of `id` holds snapshots at exactly the
/// inputs `want`.
async fn assert_snapshots_at(t: &TestFelix, id: &str, want: &[u64]) {
    let stream = names::snapshot_stream(id);
    eventually("every snapshot", Duration::from_secs(30), || async {
        let got: Vec<u64> = t
            .read_all(&stream)
            .await
            .iter()
            .filter_map(|(_, r)| snapshot::decode(r).unwrap().taken())
            .map(|taken| taken.header.input_offset)
            .collect();
        (got == want).then_some(())
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn time_snapshots_land_at_the_same_inputs_on_two_nodes() {
    let Some(t) = test_felix().await else { return };
    let every = EVERY.to_string();
    let every_ms = EVERY_MS.to_string();
    let args = ["--snapshot-every", &every, "--snapshot-every-ms", &every_ms];
    let module = t.submit_as("a", "counter", &args).await;
    t.submit_as("b", "counter", &args).await;
    let one_each = ["--max-workloads", "1", "--claim-delay-ms", "0"];
    let _one = t.start_node_with_args("one", "", LEASE_TTL, &one_each);
    // Slow inputs cross an interval every two or three; a burst only reaches
    // the count.
    for i in 0..20 {
        t.publish_all(INPUT, [count(i)]).await;
        tokio::time::sleep(Duration::from_millis(130)).await;
    }
    // The second node starts late and runs its workload's history at once.
    let _two = t.start_node_with_args("two", "", LEASE_TTL, &one_each);
    t.publish_all(INPUT, (20..40).map(count)).await;
    for i in 40..46 {
        tokio::time::sleep(Duration::from_millis(400)).await;
        t.publish_all(INPUT, [count(i)]).await;
    }
    for id in ["a", "b"] {
        assert_uninterrupted_on(&t, &module, 46, &names::output_stream(id)).await;
    }
    let owners = (t.lease("a").await.unwrap().0, t.lease("b").await.unwrap().0);
    assert_ne!(owners.0.owner, owners.1.owner);

    let tail = t.felix.tail(INPUT).await.unwrap();
    let stamps: Vec<(u64, u64)> = t
        .felix
        .read_range(INPUT, 0, tail)
        .await
        .unwrap()
        .iter()
        .map(|r| (r.offset, r.timestamp_micros))
        .collect();
    let want = points(&stamps);
    assert!(
        want.iter().any(|(_, time)| *time),
        "no time trigger: {want:?}"
    );
    assert!(
        want.iter().any(|(_, time)| !*time),
        "no count trigger: {want:?}"
    );
    let want: Vec<u64> = want.into_iter().map(|(offset, _)| offset).collect();
    for id in ["a", "b"] {
        assert_snapshots_at(&t, id, &want).await;
    }
}

/// A `window` input: a timestamp in milliseconds and a value.
fn reading(ms: u64, value: i64) -> Vec<u8> {
    let mut r = ms.to_le_bytes().to_vec();
    r.extend(value.to_le_bytes());
    r
}

#[tokio::test(flavor = "multi_thread")]
async fn fuel_snapshots_land_at_the_same_inputs_on_two_nodes() {
    let Some(t) = test_felix().await else { return };
    // Far more fuel than a step spends, far fewer than the count: every
    // snapshot here is the fuel trigger's.
    const BUDGET: u64 = 12_000;
    let budget = BUDGET.to_string();
    let args = ["--snapshot-every", "1000", "--snapshot-every-fuel", &budget];
    let module = t.submit_as("a", "window", &args).await;
    t.submit_as("b", "window", &args).await;
    let one_each = ["--max-workloads", "1", "--claim-delay-ms", "0"];
    let _one = t.start_node_with_args("one", "", LEASE_TTL, &one_each);
    // A step that closes a window, or rejects a malformed input, costs more
    // than one that only adds to the open window.
    let inputs = |range: std::ops::Range<u64>| {
        range.map(|i| match i % 7 {
            6 => vec![1, 2, 3],
            _ => reading(i * 4_000, i as i64 - 20),
        })
    };
    t.publish_all(INPUT, inputs(0..30)).await;
    // The second node starts late and runs its workload's history at once.
    let _two = t.start_node_with_args("two", "", LEASE_TTL, &one_each);
    t.publish_all(INPUT, inputs(30..60)).await;
    for id in ["a", "b"] {
        assert_uninterrupted_on(&t, &module, 60, &names::output_stream(id)).await;
    }
    let owners = (t.lease("a").await.unwrap().0, t.lease("b").await.unwrap().0);
    assert_ne!(owners.0.owner, owners.1.owner);

    // Where an uninterrupted run reaches the budget.
    let tail = t.felix.tail(INPUT).await.unwrap();
    let records = t.felix.read_range(INPUT, 0, tail).await.unwrap();
    let mut workload = Runtime::new()
        .unwrap()
        .load(&module, Limits::default())
        .unwrap();
    let mut want = Vec::new();
    let mut spent = 0;
    for record in &records {
        let given = Input {
            publisher: record.publisher.as_deref(),
            ..common::input(record.offset, record.timestamp_micros, &record.payload)
        };
        workload.step(given).unwrap();
        spent += workload.step_fuel();
        if spent >= BUDGET {
            want.push(record.offset);
            spent = 0;
        }
    }
    assert!(want.len() >= 5, "too few fuel snapshots: {want:?}");
    let gaps: std::collections::BTreeSet<u64> = want.windows(2).map(|w| w[1] - w[0]).collect();
    assert!(
        gaps.len() > 1,
        "the fuel trigger fell at a fixed count: {want:?}"
    );
    for id in ["a", "b"] {
        assert_snapshots_at(&t, id, &want).await;
    }
}

/// Issue #62: a failover that replays across both time-based and count-based
/// snapshot points still takes every snapshot point at the exact same input
/// offsets as an uninterrupted run, with no dropped time snapshots and no
/// shifted count cadence.
#[tokio::test(flavor = "multi_thread")]
async fn snapshot_points_survive_mid_window_failover_and_replay() {
    let Some(t) = test_felix().await else { return };
    let every = EVERY.to_string();
    let every_ms = EVERY_MS.to_string();
    let args = ["--snapshot-every", &every, "--snapshot-every-ms", &every_ms];
    let module = t.submit("counter", &args).await;

    // First owner steps 20 inputs (crossing both time intervals and count
    // boundaries) while skipping snapshot writes, then dies so the second
    // owner must replay all 20 inputs.
    let mut first = t.start_agent_with_faults("skip-snapshots=100");
    for i in 0..8 {
        t.publish_all(INPUT, [count(i)]).await;
        tokio::time::sleep(Duration::from_millis(180)).await;
    }
    t.publish_all(INPUT, (8..20).map(count)).await;
    eventually(
        "first owner's 20 outputs",
        Duration::from_secs(60),
        || async { (t.outputs(common::OUTPUT).await.len() >= 20).then_some(()) },
    )
    .await;
    first.kill();
    assert!(t.read_all(common::SNAPSHOTS).await.is_empty());

    // Second owner replays 0..20 and continues through 32.
    let _second = t.start_agent();
    t.publish_all(INPUT, (20..28).map(count)).await;
    for i in 28..32 {
        tokio::time::sleep(Duration::from_millis(350)).await;
        t.publish_all(INPUT, [count(i)]).await;
    }
    assert_uninterrupted_on(&t, &module, 32, common::OUTPUT).await;

    let tail = t.felix.tail(INPUT).await.unwrap();
    let stamps: Vec<(u64, u64)> = t
        .felix
        .read_range(INPUT, 0, tail)
        .await
        .unwrap()
        .iter()
        .map(|r| (r.offset, r.timestamp_micros))
        .collect();
    let want = points(&stamps);
    assert!(
        want.iter().any(|(_, time)| *time),
        "no time trigger: {want:?}"
    );
    assert!(
        want.iter().any(|(_, time)| !*time),
        "no count trigger: {want:?}"
    );
    let want: Vec<u64> = want.into_iter().map(|(offset, _)| offset).collect();
    assert_snapshots_at(&t, common::ID, &want).await;
}

/// Issue #62: after each snapshot point, execution continues from a fresh
/// restored instance, so un-snapshotted heap growth cleared on restore does
/// not accumulate across snapshot windows and trip `max_memory_bytes`.
#[tokio::test(flavor = "multi_thread")]
async fn fresh_instance_after_each_snapshot_keeps_memory_age_bounded() {
    let Some(t) = test_felix().await else { return };
    // 24 MiB cap with 6 MiB leaked per step and a snapshot every 2 steps:
    // each window leaks 12 MiB (< 24 MiB), whereas 6 steps on an unrefreshed
    // instance would retain 36 MiB and trap.
    let cap = (24u64 << 20).to_string();
    let fuel = (1u64 << 32).to_string();
    t.submit(
        "faulty",
        &[
            "--snapshot-every",
            "2",
            "--max-memory",
            &cap,
            "--fuel",
            &fuel,
        ],
    )
    .await;
    let _agent = t.start_agent();
    let i0 = t.first_offset(INPUT).await;
    t.publish_all(INPUT, (0..6).map(|_| b"leak:6".to_vec()))
        .await;
    let outputs = eventually("all 6 leak outputs", Duration::from_secs(60), || async {
        let out = t.outputs(common::OUTPUT).await;
        (out.len() >= 6).then_some(out)
    })
    .await;
    let got: Vec<String> = outputs
        .iter()
        .map(|(_, r)| {
            let (_, out) = felixd_core::output::decode(r).unwrap().output().unwrap();
            String::from_utf8(out.payload.to_vec()).unwrap()
        })
        .collect();
    let want_out: Vec<String> = (0..6).map(|k| (i0 + k).to_string()).collect();
    assert_eq!(got, want_out);
    assert_snapshots_at(&t, common::ID, &[i0 + 1, i0 + 3, i0 + 5]).await;
}
