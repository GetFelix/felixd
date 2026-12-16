//! A node that can't reach Felix says it is degraded on its metrics, marks
//! nothing failed, and says it no longer is once Felix answers (#99).
//!
//! Needs a Felix broker; see `common`. The agent dials the broker through a
//! UDP relay in this test, which drops every datagram while it is cut, as a
//! network partition between the node and Felix would.

mod common;

use std::collections::HashMap;
use std::net::{SocketAddr, TcpListener};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use common::{ID, INPUT, assert_uninterrupted, eventually, test_felix};
use tokio::net::UdpSocket;
use tokio::sync::Mutex;

fn count(i: u64) -> Vec<u8> {
    i.to_be_bytes().to_vec()
}

/// A port nothing listens on, for the agent to bind.
fn free_addr() -> String {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    listener.local_addr().unwrap().to_string()
}

/// The value of the series `series` in a scrape of `addr`.
async fn scrape(addr: &str, series: &str) -> Option<f64> {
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
        .find(|l| l.split(' ').next() == Some(series))
        .and_then(|l| l.rsplit(' ').next())
        .and_then(|v| v.parse().ok())
}

async fn reads(addr: &str, series: &str, value: f64, within: Duration) {
    eventually(&format!("{series} at {value}"), within, || async {
        (scrape(addr, series).await == Some(value)).then_some(())
    })
    .await;
}

/// Relays UDP between a client and `broker`, and drops every datagram either
/// way while `cut` is set.
struct Relay {
    addr: SocketAddr,
    cut: Arc<AtomicBool>,
    task: tokio::task::JoinHandle<()>,
}

impl Relay {
    async fn start(broker: SocketAddr) -> Relay {
        let front = Arc::new(UdpSocket::bind("127.0.0.1:0").await.unwrap());
        let addr = front.local_addr().unwrap();
        let cut = Arc::new(AtomicBool::new(false));
        let task = tokio::spawn({
            let cut = cut.clone();
            async move {
                // One socket to the broker for each client address.
                let backs: Arc<Mutex<HashMap<SocketAddr, Arc<UdpSocket>>>> = Arc::default();
                let mut buf = vec![0u8; 65536];
                loop {
                    let Ok((n, client)) = front.recv_from(&mut buf).await else {
                        return;
                    };
                    if cut.load(Ordering::SeqCst) {
                        continue;
                    }
                    let back = {
                        let mut backs = backs.lock().await;
                        match backs.get(&client) {
                            Some(back) => back.clone(),
                            None => {
                                let back = Arc::new(UdpSocket::bind("127.0.0.1:0").await.unwrap());
                                back.connect(broker).await.unwrap();
                                backs.insert(client, back.clone());
                                tokio::spawn({
                                    let (back, front, cut) =
                                        (back.clone(), front.clone(), cut.clone());
                                    async move {
                                        let mut buf = vec![0u8; 65536];
                                        while let Ok(n) = back.recv(&mut buf).await {
                                            if !cut.load(Ordering::SeqCst) {
                                                let _ = front.send_to(&buf[..n], client).await;
                                            }
                                        }
                                    }
                                });
                                back
                            }
                        }
                    };
                    let _ = back.send(&buf[..n]).await;
                }
            }
        });
        Relay { addr, cut, task }
    }

    fn cut(&self, cut: bool) {
        self.cut.store(cut, Ordering::SeqCst);
    }
}

impl Drop for Relay {
    fn drop(&mut self) {
        self.task.abort();
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_node_cut_off_from_felix_says_it_is_degraded_until_felix_answers() {
    let Some(t) = test_felix().await else { return };
    let brokers = std::env::var("FELIX_BROKERS").unwrap();
    let Some(broker) = brokers.split(',').next().and_then(|b| b.parse().ok()) else {
        eprintln!("skipping: the first broker is not an address the relay can dial");
        return;
    };
    let relay = Relay::start(broker).await;
    let module = t.submit("counter", &["--snapshot-every", "10"]).await;
    let metrics = free_addr();
    let ttl = Duration::from_secs(3);
    let mut agent = t
        .felixd(&[
            "agent",
            "--node-id",
            "cut-off",
            "--lease-ttl-ms",
            &ttl.as_millis().to_string(),
            "--metrics-bind",
            &metrics,
        ])
        .env("FELIX_BROKERS", relay.addr.to_string())
        .spawn()
        .unwrap();
    t.publish_all(INPUT, (0..10).map(count)).await;
    let steps = format!("felixd_steps_total{{workload=\"{ID}\"}}");
    eventually(&steps, Duration::from_secs(60), || async {
        scrape(&metrics, &steps).await.filter(|&v| v >= 10.0)
    })
    .await;
    assert_eq!(scrape(&metrics, "felixd_node_degraded").await, Some(0.0));
    assert_eq!(
        scrape(&metrics, "felixd_node_degraded_total").await,
        Some(0.0)
    );

    relay.cut(true);
    reads(
        &metrics,
        "felixd_node_degraded",
        1.0,
        Duration::from_secs(30),
    )
    .await;
    assert_eq!(
        scrape(&metrics, "felixd_node_degraded_total").await,
        Some(1.0)
    );
    assert!(agent.try_wait().unwrap().is_none(), "the agent exited");

    relay.cut(false);
    reads(
        &metrics,
        "felixd_node_degraded",
        0.0,
        Duration::from_secs(120),
    )
    .await;
    assert_eq!(
        scrape(&metrics, "felixd_node_degraded_total").await,
        Some(1.0)
    );
    // It claims again and carries on: nothing was marked failed.
    t.publish_all(INPUT, (10..20).map(count)).await;
    assert_uninterrupted(&t, &module, 20).await;
    agent.kill().unwrap();
    let _ = agent.wait();
}
