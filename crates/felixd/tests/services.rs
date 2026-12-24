//! Executor services (#382): a node performs a kind through a local service
//! on a Unix socket, fences it on every claim, and hands it the token, the
//! request's idempotency key and a deadline. A frozen holder that wakes
//! after the next holder fenced the service is refused there. The next
//! holder settles a call it lost with the service once its deadline has
//! passed. A service that cannot be reached holds only the requests that
//! would reach it.
//!
//! Needs a Felix broker; see `common`.

mod common;

use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use common::{ID, INPUT, LEASE_TTL, OUTPUT, TestFelix, eventually, test_felix};
use felixd_core::output::{self, Record};
use felixd_core::service::{Perform, Reply};
use felixd_core::{names, response};
use felixd_service::{Settled, Target};

const KIND: &str = "test:svc/act@0.1.0";
const SOON: Duration = Duration::from_secs(60);
/// The agents' limit on a call, short so a lost call settles soon.
const LIMIT_MS: &str = "10000";

/// What the service saw: each fence and each call, refused or not.
#[derive(Clone, Debug, PartialEq, Eq)]
enum Seen {
    Fenced(u64),
    Performed {
        epoch: u64,
        key: String,
        tenant: String,
        target: Option<String>,
    },
    Refused {
        epoch: u64,
        at: u64,
    },
    /// Asked to settle `key`, which it had performed or not.
    Settled {
        key: String,
        performed: bool,
    },
}

#[derive(Default)]
struct Service {
    epochs: Mutex<HashMap<String, u64>>,
    seen: Mutex<Vec<Seen>>,
}

impl Service {
    fn raise(&self, tenant: &str, domain: &str, epoch: u64) -> Result<bool, u64> {
        let mut epochs = self.epochs.lock().unwrap();
        let at = epochs.entry(format!("{tenant}/{domain}")).or_default();
        if epoch < *at {
            return Err(*at);
        }
        let raised = epoch > *at;
        *at = epoch;
        Ok(raised)
    }

    fn seen(&self) -> Vec<Seen> {
        self.seen.lock().unwrap().clone()
    }
}

impl Target for Service {
    fn fence(&self, tenant: &str, domain: &str, epoch: u64) -> std::io::Result<Result<(), u64>> {
        Ok(self.raise(tenant, domain, epoch).map(|raised| {
            if raised {
                self.seen.lock().unwrap().push(Seen::Fenced(epoch));
            }
        }))
    }

    fn perform(&self, call: &Perform) -> Reply {
        // The compare-and-raise and the action are one step: the lock is
        // held across both.
        let mut seen = self.seen.lock().unwrap();
        match self.raise(&call.tenant, &call.domain, call.epoch) {
            Err(at) => {
                seen.push(Seen::Refused {
                    epoch: call.epoch,
                    at,
                });
                Reply::Fenced { at }
            }
            Ok(_) => {
                seen.push(Seen::Performed {
                    epoch: call.epoch,
                    key: call.key.clone(),
                    tenant: call.tenant.clone(),
                    target: call.target.clone(),
                });
                Reply::Ok(call.body.clone())
            }
        }
    }

    fn settle(&self, _: &str, _: &str, key: &str, _: u64) -> std::io::Result<Settled> {
        let mut seen = self.seen.lock().unwrap();
        let performed = seen
            .iter()
            .any(|s| matches!(s, Seen::Performed { key: k, .. } if k == key));
        seen.push(Seen::Settled {
            key: key.to_owned(),
            performed,
        });
        Ok(if performed {
            Settled::Finished(Reply::Ok(b"performed".to_vec()))
        } else {
            Settled::NeverStarted
        })
    }
}

/// A service on a socket of its own, answering this process's user, who
/// also runs the test's agents.
fn start_service() -> (PathBuf, Arc<Service>) {
    let socket = new_socket();
    let service = serve_at(&socket);
    (socket, service)
}

/// A socket path no service listens on yet.
fn new_socket() -> PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "felixd-svc-{}-{}",
        std::process::id(),
        felixd_service::now_micros()
    ));
    std::fs::create_dir_all(&dir).unwrap();
    dir.join("svc.sock")
}

/// Starts a service on `socket`.
fn serve_at(socket: &std::path::Path) -> Arc<Service> {
    let listener = tokio::net::UnixListener::bind(socket).unwrap();
    let service = Arc::new(Service::default());
    let uid = rustix::process::getuid().as_raw();
    tokio::spawn(felixd_service::serve(listener, uid, service.clone()));
    service
}

fn agent(t: &TestFelix, node: &str, faults: &str, socket: &std::path::Path) -> common::Agent {
    let arg = format!("{KIND}={}", socket.display());
    t.start_node_with_args(
        node,
        faults,
        LEASE_TTL,
        &[
            "--executor-service",
            &arg,
            "--executor-service-limit-ms",
            LIMIT_MS,
        ],
    )
}

async fn payloads(t: &TestFelix) -> Vec<String> {
    t.outputs(OUTPUT)
        .await
        .into_iter()
        .filter_map(|(_, r)| match output::decode(&r) {
            Ok(Record::Output(_, addressed)) => {
                Some(String::from_utf8_lossy(addressed.payload).into_owned())
            }
            _ => None,
        })
        .collect()
}

/// The starts on the workload's response stream.
async fn starts(t: &TestFelix) -> Vec<Option<response::ServiceStart>> {
    t.read_readable(&names::response_stream(ID))
        .await
        .into_iter()
        .filter_map(|(_, r)| match response::decode(&r) {
            Ok(response::Record::Started { service, .. }) => Some(service),
            _ => None,
        })
        .collect()
}

async fn responses(t: &TestFelix) -> Vec<response::Response> {
    t.read_readable(&names::response_stream(ID))
        .await
        .into_iter()
        .filter_map(|(_, r)| match response::decode(&r) {
            Ok(response::Record::Response { response, .. }) => Some(response),
            _ => None,
        })
        .collect()
}

/// A workload binds a kind that only the node's service performs: the node
/// says it performs it, fences the service on its claim, and the service
/// gets the call with the holder's epoch, the tenant and the request's
/// effect id as its key, and its answer is merged into the input.
#[tokio::test(flavor = "multi_thread")]
async fn a_service_performs_a_kind_for_the_node() {
    let Some(t) = test_felix().await else { return };
    let (socket, service) = start_service();
    t.submit("faulty", &["--snapshot-every", "1000", "--effect", KIND])
        .await;
    let _node = agent(&t, "svc-node", "", &socket);
    t.publish_all(INPUT, vec![format!("request:{KIND}::hello").into_bytes()])
        .await;
    let answer = eventually("the service's answer", SOON, || async {
        payloads(&t)
            .await
            .into_iter()
            .find(|p| p.starts_with("response:"))
    })
    .await;
    assert!(answer.ends_with(":ok:68656c6c6f"), "{answer}");
    // Its start names the kind and the deadline, since every node reads it.
    let before = felixd_service::now_micros();
    let [Some(start)] = &starts(&t).await[..] else {
        panic!("one start naming its service")
    };
    assert_eq!(start.kind, KIND);
    assert!(
        start.deadline > before && start.deadline <= before + 30_000_000,
        "{start:?}"
    );
    let (lease, _) = t.lease(ID).await.expect("the holder's lease");
    let [response] = &responses(&t).await[..] else {
        panic!("one response")
    };
    let id = response.request;
    let key = format!(
        "{}/{ID}/{}:{}:{}",
        t.settings.namespace, id.header.input_offset, id.header.index, id.epoch
    );
    assert_eq!(
        service.seen(),
        [
            Seen::Fenced(lease.epoch),
            Seen::Performed {
                epoch: lease.epoch,
                key,
                tenant: t.settings.tenant.clone(),
                target: None,
            }
        ]
    );
}

/// Contract 0.4: a request that names its target and key is written as an
/// addressed request, and the service gets the target and the workload's own
/// key, scoped to the workload, in place of the effect id. The start keeps
/// the key, for a later holder to settle the call with.
#[tokio::test(flavor = "multi_thread")]
async fn a_request_names_its_target_and_key_to_the_service() {
    let Some(t) = test_felix().await else { return };
    let (socket, service) = start_service();
    t.submit("faulty", &["--snapshot-every", "1000", "--effect", KIND])
        .await;
    let _node = agent(&t, "svc-addressed", "", &socket);
    t.publish_all(
        INPUT,
        vec![format!("addressed:{KIND}:vm/7f3c:vm-7f3c-start-12:hello").into_bytes()],
    )
    .await;
    eventually("the service's answer", SOON, || async {
        payloads(&t)
            .await
            .into_iter()
            .find(|p| p.starts_with("response:"))
    })
    .await;
    let requests: Vec<(Option<String>, Option<String>)> = t
        .read_readable(OUTPUT)
        .await
        .into_iter()
        .filter_map(|(_, r)| match output::decode(&r) {
            Ok(Record::Request(_, requested)) => Some((
                requested.target.map(str::to_owned),
                requested.key.map(str::to_owned),
            )),
            _ => None,
        })
        .collect();
    assert_eq!(
        requests,
        [(
            Some("vm/7f3c".to_owned()),
            Some("vm-7f3c-start-12".to_owned())
        )]
    );
    let [Some(start)] = &starts(&t).await[..] else {
        panic!("one start naming its service")
    };
    assert_eq!(start.key.as_deref(), Some("vm-7f3c-start-12"));
    let (lease, _) = t.lease(ID).await.expect("the holder's lease");
    assert_eq!(
        service.seen(),
        [
            Seen::Fenced(lease.epoch),
            Seen::Performed {
                epoch: lease.epoch,
                key: format!("{}/{ID}/key:vm-7f3c-start-12", t.settings.namespace),
                tenant: t.settings.tenant.clone(),
                target: Some("vm/7f3c".to_owned()),
            }
        ]
    );
}

/// The holder freezes after its start for a request landed and before it
/// called the service. The next holder fences the service and answers the
/// request `unknown`; when the frozen holder wakes and sends its call, the
/// service refuses its lower epoch, and nothing is performed.
#[tokio::test(flavor = "multi_thread")]
async fn a_frozen_holder_is_refused_by_a_service_the_next_holder_fenced() {
    let Some(t) = test_felix().await else { return };
    let (socket, service) = start_service();
    t.submit("faulty", &["--snapshot-every", "1000", "--effect", KIND])
        .await;
    let frozen = agent(&t, "svc-frozen", "freeze-after-effect-started=1", &socket);
    t.publish_all(INPUT, vec![format!("request:{KIND}::x").into_bytes()])
        .await;
    eventually("the freeze", SOON, || async {
        frozen.stopped().then_some(())
    })
    .await;
    let (stale, _) = t.lease(ID).await.expect("the frozen node's lease");
    assert_eq!(service.seen(), [Seen::Fenced(stale.epoch)]);

    let _next = agent(&t, "svc-next", "", &socket);
    // The next holder fences the service, then waits out the lost call's
    // deadline before it settles it.
    let owner = eventually("the next holder's fence", SOON, || async {
        let (owner, _) = t.lease(ID).await?;
        (owner.epoch > stale.epoch && service.seen().contains(&Seen::Fenced(owner.epoch)))
            .then_some(owner)
    })
    .await;

    // Woken before the deadline, the frozen holder's call reaches the
    // service and is refused.
    frozen.resume();
    eventually("the next holder's answer", SOON, || async {
        responses(&t).await.into_iter().next()
    })
    .await;
    let seen = service.seen();
    match &seen[..] {
        [
            Seen::Fenced(a),
            Seen::Fenced(b),
            Seen::Refused { epoch, at },
            Seen::Settled {
                key,
                performed: false,
            },
        ] if (*a, *b, *epoch, *at) == (stale.epoch, owner.epoch, stale.epoch, owner.epoch)
            && key.ends_with(&format!(":{}", stale.epoch)) => {}
        _ => panic!("{seen:?}"),
    }
    // Never started: the request is answered `timeout`, which says nothing
    // happened, not `unknown`.
    let answered = responses(&t).await;
    assert_eq!(answered.len(), 1, "answered once: {answered:?}");
    assert_eq!(answered[0].outcome, response::Outcome::Timeout);
}

/// A holder lost after its service performed a call, before it wrote the
/// answer: the next holder settles the call with the service, and answers
/// what came of it.
#[tokio::test(flavor = "multi_thread")]
async fn a_call_performed_by_a_lost_holder_is_answered_with_its_result() {
    let Some(t) = test_felix().await else { return };
    let (socket, service) = start_service();
    t.submit("faulty", &["--snapshot-every", "1000", "--effect", KIND])
        .await;
    let mut crashed = agent(&t, "svc-crashed", "crash-after-effect-performed=1", &socket);
    t.publish_all(INPUT, vec![format!("request:{KIND}::x").into_bytes()])
        .await;
    crashed.exited(SOON).await;
    assert!(responses(&t).await.is_empty(), "no answer before the crash");

    let _next = agent(&t, "svc-next", "", &socket);
    let answered = eventually("the next holder's answer", SOON, || async {
        Some(responses(&t).await).filter(|r| !r.is_empty())
    })
    .await;
    assert_eq!(answered.len(), 1, "answered once: {answered:?}");
    assert_eq!(
        answered[0].outcome,
        response::Outcome::Ok(b"performed".to_vec())
    );
    assert!(
        service.seen().iter().any(|s| matches!(
            s,
            Seen::Settled {
                performed: true,
                ..
            }
        )),
        "{:?}",
        service.seen()
    );
}

/// A service that is not there holds only the requests that would reach it:
/// the workload's `now` requests are answered, and one of the service's
/// kind waits, answered by nothing, until the service is up.
#[tokio::test(flavor = "multi_thread")]
async fn a_service_that_is_down_holds_only_its_own_kind() {
    let Some(t) = test_felix().await else { return };
    let socket = new_socket();
    let now = felixd_agent::executor::NOW;
    t.submit(
        "faulty",
        &[
            "--snapshot-every",
            "1000",
            "--effect",
            now,
            "--effect",
            KIND,
        ],
    )
    .await;
    let _node = agent(&t, "svc-down", "", &socket);
    t.publish_all(INPUT, vec![format!("request:{now}::").into_bytes()])
        .await;
    eventually("the now answer", SOON, || async {
        (responses(&t).await.len() == 1).then_some(())
    })
    .await;
    t.publish_all(INPUT, vec![format!("request:{KIND}::late").into_bytes()])
        .await;
    tokio::time::sleep(Duration::from_secs(5)).await;
    assert_eq!(
        responses(&t).await.len(),
        1,
        "nothing answered the service's request"
    );
    let service = serve_at(&socket);
    let answer = eventually("the service's answer", SOON, || async {
        payloads(&t)
            .await
            .into_iter()
            .find(|p| p.ends_with(":ok:6c617465"))
    })
    .await;
    assert!(answer.starts_with("response:"), "{answer}");
    let (lease, _) = t.lease(ID).await.expect("the holder's lease");
    let seen = service.seen();
    assert_eq!(seen.first(), Some(&Seen::Fenced(lease.epoch)), "{seen:?}");
    assert_eq!(responses(&t).await.len(), 2, "each answered once");
}
