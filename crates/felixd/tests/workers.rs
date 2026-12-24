//! `felixd agent --workers on` runs Wasm in worker processes, one per key
//! (#379).
//!
//! Needs a Felix broker; see `common`.

mod common;

use std::net::TcpListener;
use std::time::Duration;

use common::{
    ID, INPUT, LEASE_TTL, OUTPUT, TestFelix, assert_uninterrupted, eventually, test_felix,
};
use felixd_agent::admin::{StreamKind, ensure_stream};
use felixd_agent::ps::ps;
use felixd_core::class::{ErrorClass, OperatorReason};
use felixd_core::names;
use felixd_core::output::{self, Record};
use felixd_core::status::State;

fn count(i: u64) -> Vec<u8> {
    i.to_be_bytes().to_vec()
}

fn free_addr() -> String {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    listener.local_addr().unwrap().to_string()
}

async fn workers(addr: &str) -> Option<f64> {
    metric(addr, "felixd_workers").await
}

/// The value of the metric line that starts `name ` on the node serving
/// metrics at `addr`.
async fn metric(addr: &str, name: &str) -> Option<f64> {
    let url = format!("http://{addr}/metrics");
    let body = tokio::task::spawn_blocking(move || {
        ureq::get(&url)
            .call()
            .ok()?
            .body_mut()
            .read_to_string()
            .ok()
    })
    .await
    .unwrap()?;
    body.lines()
        .find(|l| {
            l.strip_prefix(name)
                .is_some_and(|rest| rest.starts_with(' '))
        })
        .and_then(|l| l.rsplit(' ').next())
        .and_then(|v| v.parse().ok())
}

/// Two workloads an operator wrote have no owner, so each is its own
/// principal and runs in a worker of its own, and both produce what the
/// module produces in process.
#[tokio::test(flavor = "multi_thread")]
async fn workloads_of_two_principals_run_in_two_workers() {
    let Some(t) = test_felix().await else { return };
    let module = t.submit("counter", &[]).await;
    t.submit_as("second", "counter", &[]).await;
    let second = names::output_stream("second");
    let addr = free_addr();
    let _agent = t.start_node_with_args(
        "workers-node",
        "",
        Duration::from_secs(2),
        &["--metrics-bind", &addr, "--workers", "on"],
    );
    t.publish_all(INPUT, (0..10).map(count)).await;
    assert_uninterrupted(&t, &module, 10).await;
    eventually("two outputs", Duration::from_secs(60), || async {
        (t.outputs(&second).await.len() >= 10).then_some(())
    })
    .await;
    eventually("two workers", Duration::from_secs(30), || async {
        workers(&addr).await.filter(|&n| n == 2.0)
    })
    .await;
    assert_eq!(
        t.outputs(OUTPUT).await.len(),
        t.outputs(&second).await.len()
    );
}

/// With workers off, nothing is started.
#[tokio::test(flavor = "multi_thread")]
async fn a_node_with_workers_off_starts_none() {
    let Some(t) = test_felix().await else { return };
    let module = t.submit("counter", &[]).await;
    let addr = free_addr();
    let _agent = t.start_node_with_args(
        "in-process-node",
        "",
        Duration::from_secs(2),
        &["--metrics-bind", &addr, "--workers", "off"],
    );
    t.publish_all(INPUT, (0..3).map(count)).await;
    assert_uninterrupted(&t, &module, 3).await;
    assert_eq!(workers(&addr).await, Some(0.0));
}

/// A second workload, `second`, on an input of its own, so a worker fault
/// keyed to an input offset reaches only the first. It runs in a worker of
/// its own.
const SECOND: &str = "second";
const SECOND_IN: &str = "in-second";

async fn second_workload(t: &TestFelix) {
    let kind = StreamKind {
        replication_factor: common::replication_factor(),
    };
    ensure_stream(&t.settings, SECOND_IN, kind).await.unwrap();
    let module = felixd_testkit::workload("counter");
    assert!(t.run(SECOND, &module, SECOND_IN, &[]).success());
}

/// Waits for `second` to have `n` outputs.
async fn second_reaches(t: &TestFelix, n: usize) {
    let output = names::output_stream(SECOND);
    eventually(
        "the second workload's outputs",
        Duration::from_secs(90),
        || async { (t.outputs(&output).await.len() >= n).then_some(()) },
    )
    .await;
}

fn worker_node(t: &TestFelix, name: &str, faults: &str, args: &[&str]) -> common::Agent {
    let args: Vec<&str> = ["--workers", "on"]
        .into_iter()
        .chain(args.iter().copied())
        .collect();
    t.start_node_with_args(name, faults, LEASE_TTL, &args)
}

/// The claim records on the output stream.
async fn claims(t: &TestFelix) -> usize {
    t.read_all(OUTPUT)
        .await
        .iter()
        .filter(|(_, r)| matches!(output::decode(r), Ok(Record::Claim { .. })))
        .count()
}

/// The host trap records on the output stream, as `(step, node)`.
async fn host_traps(t: &TestFelix) -> Vec<(u64, String)> {
    let mut found = Vec::new();
    for (_, bytes) in t.read_all(OUTPUT).await {
        if let Ok(Record::HostTrap { step, node, .. }) = output::decode(&bytes) {
            found.push((step, String::from_utf8_lossy(node).into_owned()));
        }
    }
    found
}

/// A worker killed in the middle of a step is replaced, and the holder
/// resumes the workload in place: no second claim, every output once, and
/// `felixd check` passes. A workload in another worker steps on.
#[tokio::test(flavor = "multi_thread")]
async fn a_worker_killed_mid_step_is_replaced_and_the_holder_resumes() {
    let Some(t) = test_felix().await else { return };
    let module = t.submit("counter", &[]).await;
    second_workload(&t).await;
    t.publish_all(INPUT, (0..5).map(count)).await;
    t.publish_all(SECOND_IN, (0..2).map(count)).await;
    let step = t.read_all(INPUT).await[2].0;
    let addr = free_addr();
    let _node = worker_node(
        &t,
        "crashing",
        &format!("worker-crash-at={step}"),
        &["--metrics-bind", &addr],
    );
    assert_uninterrupted(&t, &module, 5).await;
    assert_eq!(claims(&t).await, 1);
    let restarts = "felixd_worker_restarts_total{reason=\"crash\"}";
    assert_eq!(metric(&addr, restarts).await, Some(1.0));
    let sent = "felixd_worker_bytes_total{direction=\"sent\"}";
    assert!(metric(&addr, sent).await.is_some_and(|b| b > 0.0));
    assert_eq!(t.recorded_failure().await, None);
    t.publish_all(SECOND_IN, (2..5).map(count)).await;
    second_reaches(&t, 5).await;
}

/// A step that kills its worker twice in a row is handled as a host trap:
/// the node records it and lets go, and another node gets past it.
#[tokio::test(flavor = "multi_thread")]
async fn a_step_that_kills_its_worker_twice_is_a_host_trap() {
    let Some(t) = test_felix().await else { return };
    let module = t.submit("counter", &[]).await;
    t.publish_all(INPUT, (0..5).map(count)).await;
    let step = t.read_all(INPUT).await[2].0;
    let first = worker_node(
        &t,
        "first",
        &format!("worker-crash-at={step},worker-fault-times=2"),
        &["--degraded-backoff-ms", "600000"],
    );
    let traps = eventually("a host trap record", Duration::from_secs(90), || async {
        Some(host_traps(&t).await).filter(|traps| !traps.is_empty())
    })
    .await;
    assert_eq!(traps, [(step, "first".to_owned())]);
    eventually(
        "the lease to be released",
        Duration::from_secs(30),
        || async { t.lease(ID).await.is_none().then_some(()) },
    )
    .await;
    assert_eq!(t.recorded_failure().await, None);
    let _next = worker_node(&t, "next", "", &[]);
    assert_uninterrupted(&t, &module, 5).await;
    assert_eq!(host_traps(&t).await.len(), 1);
    drop(first);
}

/// A step whose worker stops answering misses its deadline, the worker is
/// killed and the step runs again in a new one. A hang is never poison.
#[tokio::test(flavor = "multi_thread")]
async fn a_hung_worker_is_killed_after_the_deadline_and_the_step_runs_again() {
    let Some(t) = test_felix().await else { return };
    let module = t.submit("counter", &[]).await;
    t.publish_all(INPUT, (0..4).map(count)).await;
    let step = t.read_all(INPUT).await[1].0;
    let _node = worker_node(&t, "hanging", &format!("worker-hang-at={step}"), &[]);
    assert_uninterrupted(&t, &module, 4).await;
    assert_eq!(claims(&t).await, 1);
    assert_eq!(t.recorded_failure().await, None);
}

/// Three hangs in a row release the workload as degraded, not failed, and
/// another node runs it.
#[tokio::test(flavor = "multi_thread")]
async fn three_hangs_in_a_row_release_the_workload() {
    let Some(t) = test_felix().await else { return };
    let module = t.submit("counter", &[]).await;
    t.publish_all(INPUT, (0..4).map(count)).await;
    let step = t.read_all(INPUT).await[1].0;
    let first = worker_node(
        &t,
        "first",
        &format!("worker-hang-at={step},worker-fault-times=3"),
        &["--degraded-backoff-ms", "600000"],
    );
    let shown = eventually(
        "the workload degraded",
        Duration::from_secs(120),
        || async {
            let report = ps(&t.settings, &[ID.to_owned()]).await.ok()?;
            match &report.workloads[0].state {
                Some(State::Degraded(shown)) => Some(shown.clone()),
                _ => None,
            }
        },
    )
    .await;
    assert_eq!(shown.node, "first");
    assert!(
        shown.detail.contains("missed their deadline 3 times"),
        "{shown:?}"
    );
    assert_eq!(t.recorded_failure().await, None);
    let _next = worker_node(&t, "next", "", &[]);
    assert_uninterrupted(&t, &module, 4).await;
    drop(first);
}

/// An answer that breaks the protocol stops that workload for an operator,
/// reason worker_protocol, naming the input. A workload in another worker
/// steps on.
#[tokio::test(flavor = "multi_thread")]
async fn a_broken_answer_stops_only_its_workload_for_an_operator() {
    let Some(t) = test_felix().await else { return };
    t.submit("counter", &[]).await;
    second_workload(&t).await;
    t.publish_all(INPUT, (0..4).map(count)).await;
    t.publish_all(SECOND_IN, (0..2).map(count)).await;
    let step = t.read_all(INPUT).await[2].0;
    let _node = worker_node(&t, "garbled", &format!("worker-garbage-at={step}"), &[]);
    assert_eq!(
        t.needs_operator_recorded().await,
        OperatorReason::WorkerProtocol
    );
    let report = ps(&t.settings, &[ID.to_owned()]).await.unwrap();
    let state = format!("{:?}", report.workloads[0].state);
    assert!(state.contains(&format!("input {step}")), "{state}");
    assert_eq!(t.outputs(OUTPUT).await.len(), 2);
    assert!(
        t.recorded_failure()
            .await
            .is_none_or(|f| f.class != ErrorClass::Poison)
    );
    t.publish_all(SECOND_IN, (2..5).map(count)).await;
    second_reaches(&t, 5).await;
}

/// Runs `felixd <args> --workers <mode>` and returns whether it succeeded
/// and what it printed.
fn command_in(t: &TestFelix, args: &[&str], mode: &str) -> (bool, String) {
    let out = t
        .felixd(args)
        .args(["--workers", mode])
        .stdout(std::process::Stdio::piped())
        .output()
        .unwrap();
    (
        out.status.success(),
        String::from_utf8_lossy(&out.stdout).into_owned(),
    )
}

/// `felixd check` and `felixd replay` run the modules in a worker with
/// `--workers on` and say exactly what they say in process: a clean check,
/// a state, a diff with no divergence, and the divergences of another
/// module.
#[tokio::test(flavor = "multi_thread")]
async fn check_and_replay_say_the_same_from_a_worker() {
    let Some(t) = test_felix().await else { return };
    let module = t.submit("counter", &["--snapshot-every", "5"]).await;
    t.publish_all(INPUT, (0..20).map(count)).await;
    let _node = t.start_node("in-process", "");
    assert_uninterrupted(&t, &module, 20).await;
    let changed = std::env::temp_dir().join(format!("changed-{}.wasm", t.settings.namespace));
    std::fs::write(
        &changed,
        felixd_testkit::workload_with("counter", &["changed"]),
    )
    .unwrap();
    let changed = changed.to_str().unwrap();
    let to = t.read_all(INPUT).await[12].0.to_string();
    for args in [
        vec!["check", "--id", ID, "--complete"],
        vec!["replay", "--id", ID, "--to", &to],
        vec!["replay", "--id", ID, "--diff"],
        vec!["replay", "--id", ID, "--diff", "--all", "--module", changed],
    ] {
        let off = command_in(&t, &args, "off");
        let on = command_in(&t, &args, "on");
        assert!(!off.1.is_empty(), "{args:?} printed nothing");
        assert_eq!(off, on, "{args:?}");
    }
}
