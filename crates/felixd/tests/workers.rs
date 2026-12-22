//! `felixd agent --workers on` runs Wasm in worker processes, one per key
//! (#379).
//!
//! Needs a Felix broker; see `common`.

mod common;

use std::net::TcpListener;
use std::time::Duration;

use common::{INPUT, OUTPUT, assert_uninterrupted, eventually, test_felix};
use felixd_core::names;

fn count(i: u64) -> Vec<u8> {
    i.to_be_bytes().to_vec()
}

fn free_addr() -> String {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    listener.local_addr().unwrap().to_string()
}

async fn workers(addr: &str) -> Option<f64> {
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
        .find(|l| l.starts_with("felixd_workers "))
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
