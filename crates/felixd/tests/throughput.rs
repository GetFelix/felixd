//! Steady-state throughput with Wasm in process and in workers (#379), as
//! a pair on one machine against one broker: counter workloads, each with its
//! own input already holding every record, run to the tail by a node with
//! `--workers off` and then by one with `--workers on`. It prints steps per
//! second for each, from a workload's first output to its last, and the
//! ratio.
//!
//! Skipped unless `FELIXD_THROUGHPUT` is set to the number of inputs per
//! workload, such as 100000. `FELIXD_THROUGHPUT_PAYLOAD` is each input's
//! size in bytes (default 4096) and `FELIXD_THROUGHPUT_WORKLOADS` how many
//! workloads run at once (default 1); each is a key of its own. Needs a
//! Felix broker; see `common`.

mod common;

use std::time::{Duration, Instant};

use common::{TestFelix, test_felix};
use felixd_agent::admin::{StreamKind, ensure_stream};
use felixd_core::names;

fn setting(name: &str, default: u64) -> u64 {
    std::env::var(name).map_or(default, |value| {
        value
            .parse()
            .unwrap_or_else(|_| panic!("{name} is not a number"))
    })
}

/// Puts `count` inputs of `size` bytes on `stream`, many in flight at once:
/// the counter does not care about their order.
async fn fill(t: &TestFelix, stream: &str, count: u64, size: usize) {
    const LANES: u64 = 32;
    let mut lanes = Vec::new();
    for lane in 0..LANES {
        let felix = t.felix.clone();
        let stream = stream.to_owned();
        lanes.push(tokio::spawn(async move {
            for _ in (lane..count).step_by(LANES as usize) {
                felix.publish(&stream, vec![b'7'; size]).await.unwrap();
            }
        }));
    }
    for lane in lanes {
        lane.await.unwrap();
    }
}

/// Runs `workloads` counters of `inputs` inputs each with `--workers mode`,
/// and returns the steps per second over all of them, from the first output
/// to the last.
async fn run(t: &TestFelix, mode: &str, workloads: u64, inputs: u64, size: usize) -> f64 {
    let module = felixd_testkit::workload("counter");
    let kind = StreamKind {
        replication_factor: common::replication_factor(),
    };
    let mut outputs = Vec::new();
    for n in 0..workloads {
        let (id, input) = (format!("tp-{mode}-{n}"), format!("in-{mode}-{n}"));
        ensure_stream(&t.settings, &input, kind).await.unwrap();
        fill(t, &input, inputs, size).await;
        assert!(t.run(&id, &module, &input, &[]).success());
        outputs.push(names::output_stream(&id));
    }
    let _node = t.start_node_with_args(
        &format!("throughput-{mode}"),
        "",
        Duration::from_secs(10),
        &["--workers", mode],
    );
    // A workload's output stream holds its claim and then an output per
    // input.
    let mut first: Option<Instant> = None;
    let deadline = Instant::now() + Duration::from_secs(3600);
    loop {
        let mut done = 0;
        let mut started = false;
        for output in &outputs {
            let held = t.felix.tail(output).await.unwrap_or(0);
            started |= held > 1;
            if held > inputs {
                done += 1;
            }
        }
        if started && first.is_none() {
            first = Some(Instant::now());
        }
        if done == outputs.len() {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "{mode}: not at the tail after an hour"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let took = first.expect("an output").elapsed();
    (workloads * inputs) as f64 / took.as_secs_f64()
}

#[tokio::test(flavor = "multi_thread")]
async fn steps_per_second_in_process_and_in_workers() {
    let Ok(inputs) = std::env::var("FELIXD_THROUGHPUT") else {
        return;
    };
    let inputs: u64 = inputs.parse().expect("FELIXD_THROUGHPUT is a number");
    let size = setting("FELIXD_THROUGHPUT_PAYLOAD", 4096) as usize;
    let workloads = setting("FELIXD_THROUGHPUT_WORKLOADS", 1);
    let Some(t) = test_felix().await else { return };
    let off = run(&t, "off", workloads, inputs, size).await;
    let on = run(&t, "on", workloads, inputs, size).await;
    println!(
        "throughput: {workloads} workload(s), {inputs} inputs of {size} B: \
         in process {off:.0} steps/s, in workers {on:.0} steps/s, workers/in process {:.3}",
        on / off
    );
}
