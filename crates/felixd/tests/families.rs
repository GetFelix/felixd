//! Kinds that change while the agent runs (#382): a service given a prefix
//! of kinds says which it performs now, the node performs those, a workload
//! that binds one runs where it is performed, and it follows the kind when
//! it moves to another node, with no request answered twice or answered that
//! no executor performs it.
//!
//! Needs a Felix broker; see `common`.

mod common;

use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use common::{ID, INPUT, LEASE_TTL, OUTPUT, TestFelix, eventually, test_felix};
use felixd_core::output::{self, Record};
use felixd_core::service::{Perform, Reply};
use felixd_core::{names, response};
use felixd_service::Target;
use tokio::sync::watch;

const PREFIX: &str = "test:fam/vm-";
const KIND: &str = "test:fam/vm-1@0.1.0";
const SOON: Duration = Duration::from_secs(60);

/// A machine's service: performs the kinds the test says it has, and says
/// which machine it is in each answer.
struct Machine {
    name: &'static str,
    kinds: watch::Sender<Vec<String>>,
}

impl Target for Machine {
    fn fence(&self, _: &str, _: &str, _: u64) -> std::io::Result<Result<(), u64>> {
        Ok(Ok(()))
    }

    fn perform(&self, call: &Perform) -> Reply {
        let mut said = self.name.as_bytes().to_vec();
        said.push(b' ');
        said.extend(&call.body);
        Reply::Ok(said)
    }

    fn kinds(&self) -> Option<watch::Receiver<Vec<String>>> {
        Some(self.kinds.subscribe())
    }
}

/// A machine's service on a socket of its own, with no kinds yet.
fn machine(name: &'static str) -> (PathBuf, Arc<Machine>) {
    let dir = std::env::temp_dir().join(format!(
        "felixd-fam-{}-{}-{name}",
        std::process::id(),
        felixd_service::now_micros()
    ));
    std::fs::create_dir_all(&dir).unwrap();
    let socket = dir.join("svc.sock");
    let listener = tokio::net::UnixListener::bind(&socket).unwrap();
    let machine = Arc::new(Machine {
        name,
        kinds: watch::channel(Vec::new()).0,
    });
    let uid = rustix::process::getuid().as_raw();
    tokio::spawn(felixd_service::serve(listener, uid, machine.clone()));
    (socket, machine)
}

fn node(t: &TestFelix, name: &str, socket: &std::path::Path) -> common::Agent {
    let family = format!("{PREFIX}={}", socket.display());
    t.start_node_with_args(name, "", LEASE_TTL, &["--executor-services-of", &family])
}

/// What the workload wrote of each answer, in order.
async fn answers(t: &TestFelix, count: usize) -> Vec<String> {
    eventually("the answers", SOON, || async {
        let found: Vec<String> = t
            .outputs(OUTPUT)
            .await
            .into_iter()
            .filter_map(|(_, r)| match output::decode(&r) {
                Ok(Record::Output(_, out)) => {
                    let text = String::from_utf8_lossy(out.payload).into_owned();
                    text.starts_with("response:").then_some(text)
                }
                _ => None,
            })
            .collect();
        (found.len() >= count).then_some(found)
    })
    .await
}

fn request(body: &str) -> Vec<u8> {
    format!("request:{KIND}::{body}").into_bytes()
}

fn hex(text: &str) -> String {
    text.bytes().map(|b| format!("{b:02x}")).collect()
}

#[tokio::test(flavor = "multi_thread")]
async fn a_workload_runs_where_its_kind_is_and_follows_it() {
    let Some(t) = test_felix().await else { return };
    let (socket_a, a) = machine("a");
    let (socket_b, b) = machine("b");
    t.submit("faulty", &["--snapshot-every", "1000", "--effect", KIND])
        .await;
    let _a = node(&t, "fam-a", &socket_a);
    let _b = node(&t, "fam-b", &socket_b);
    t.publish_all(INPUT, [request("one")]).await;

    // Nobody performs the kind, so nobody holds the workload.
    tokio::time::sleep(3 * LEASE_TTL).await;
    assert!(t.lease(ID).await.is_none());

    // The kind appears on a, and a runs the workload.
    a.kinds.send_replace(vec![KIND.to_owned()]);
    let got = answers(&t, 1).await;
    assert!(
        got[0].ends_with(&format!(":ok:{}", hex("a one"))),
        "{got:?}"
    );

    // It moves to b: a lets the workload go and b takes it over.
    a.kinds.send_replace(Vec::new());
    b.kinds.send_replace(vec![KIND.to_owned()]);
    eventually("b holds the workload", SOON, || async {
        let (lease, _) = t.lease(ID).await?;
        (lease.owner == "fam-b").then_some(())
    })
    .await;
    t.publish_all(INPUT, [request("two")]).await;
    let got = answers(&t, 2).await;
    assert!(
        got[1].ends_with(&format!(":ok:{}", hex("b two"))),
        "{got:?}"
    );

    // Each request was answered once, and none that no executor performs it.
    let responses: Vec<_> = t
        .read_readable(&names::response_stream(ID))
        .await
        .into_iter()
        .filter_map(|(_, r)| match response::decode(&r) {
            Ok(response::Record::Response { response, .. }) => Some(response),
            _ => None,
        })
        .collect();
    assert_eq!(responses.len(), 2, "{responses:?}");
    assert!(
        responses
            .iter()
            .all(|r| matches!(r.outcome, response::Outcome::Ok(_))),
        "{responses:?}"
    );
}
