use std::collections::{BTreeMap, HashMap};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use felixd_core::output::{EffectId, OutputHeader, Requested};
use felixd_core::response::Outcome;
use felixd_core::service::{Call, Perform, Reply};
use felixd_service::Target;

use super::*;

const KIND: &str = "test:svc/act@0.1.0";

/// A service that keeps epochs per domain and answers a perform by the
/// first byte of its body.
#[derive(Default)]
struct Fake {
    epochs: Mutex<HashMap<String, u64>>,
    calls: Mutex<Vec<Perform>>,
}

impl Target for Fake {
    fn fence(&self, tenant: &str, domain: &str, epoch: u64) -> io::Result<Result<(), u64>> {
        let mut epochs = self.epochs.lock().unwrap();
        let at = epochs.entry(format!("{tenant}/{domain}")).or_default();
        if epoch < *at {
            return Ok(Err(*at));
        }
        *at = epoch;
        Ok(Ok(()))
    }

    fn perform(&self, call: &Perform) -> Reply {
        if let Ok(Err(at)) = self.fence(&call.tenant, &call.domain, call.epoch) {
            return Reply::Fenced { at };
        }
        self.calls.lock().unwrap().push(call.clone());
        match call.body.first() {
            Some(b'e') => Reply::Error {
                code: 7,
                detail: "no such machine".to_owned(),
            },
            _ => Reply::Ok(b"done".to_vec()),
        }
    }
}

fn dir() -> PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "felixd-services-{}-{}",
        std::process::id(),
        now_micros()
    ));
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

fn start(socket: &Path) -> Arc<Fake> {
    let listener = tokio::net::UnixListener::bind(socket).unwrap();
    let fake = Arc::new(Fake::default());
    let uid = rustix::process::getuid().as_raw();
    tokio::spawn(felixd_service::serve(listener, uid, fake.clone()));
    fake
}

fn services(socket: &Path, limit: Duration) -> Services {
    Services::new(
        BTreeMap::from([(KIND.to_owned(), socket.to_owned())]),
        limit,
        "acme",
    )
    .unwrap()
}

fn token(epoch: u64) -> Token {
    Token {
        domain: "ns/wl".to_owned(),
        epoch,
    }
}

fn id() -> EffectId {
    EffectId {
        header: OutputHeader {
            input_offset: 12,
            index: 1,
        },
        epoch: 3,
    }
}

async fn perform(services: &Services, body: &[u8], epoch: u64) -> Outcome {
    let requested = Requested {
        kind: KIND,
        credential: Some("bmc"),
        body,
        held: false,
        target: None,
        key: None,
    };
    let stream = services.connect(KIND).await.unwrap();
    services
        .perform(
            stream,
            &requested,
            &token(epoch),
            &id(),
            services.deadline(now_micros()),
        )
        .await
        .unwrap()
}

#[tokio::test(flavor = "multi_thread")]
async fn a_service_is_fenced_and_performs_with_the_token_key_and_deadline() {
    let socket = dir().join("s.sock");
    let fake = start(&socket);
    let services = services(&socket, Duration::from_secs(5));
    assert_eq!(services.fence(&token(4)).await.unwrap(), Ok(()));
    let before = now_micros();
    assert_eq!(
        perform(&services, b"go", 4).await,
        Outcome::Ok(b"done".to_vec())
    );
    let calls = fake.calls.lock().unwrap().clone();
    let [call] = &calls[..] else {
        panic!("{calls:?}")
    };
    assert_eq!(call.kind, KIND);
    assert_eq!(call.credential.as_deref(), Some("bmc"));
    assert_eq!(call.tenant, "acme");
    assert_eq!((call.domain.as_str(), call.epoch), ("ns/wl", 4));
    assert_eq!(call.key, "ns/wl/12:1:3");
    assert!(call.deadline >= before + 5_000_000 && call.deadline <= now_micros() + 5_000_000);
    assert_eq!(call.body, b"go");
    assert_eq!(
        perform(&services, b"err", 4).await,
        Outcome::Error {
            code: 7,
            detail: "no such machine".to_owned()
        }
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_stale_holder_is_superseded_at_the_fence_and_refused_at_the_service() {
    let socket = dir().join("s.sock");
    let _fake = start(&socket);
    let services = services(&socket, Duration::from_secs(5));
    assert_eq!(services.fence(&token(5)).await.unwrap(), Ok(()));
    assert_eq!(
        services.fence(&token(4)).await.unwrap(),
        Err(Fenced { at: 5 })
    );
    let Outcome::Error { code, .. } = perform(&services, b"go", 4).await else {
        panic!("a stale holder's call was performed")
    };
    assert_eq!(code, FENCED);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_service_that_cannot_be_reached_is_an_error_not_an_answer() {
    let socket = dir().join("missing.sock");
    let services = services(&socket, Duration::from_secs(5));
    assert!(services.fence(&token(1)).await.is_err());
    assert!(services.connect(KIND).await.is_err());
}

#[tokio::test(flavor = "multi_thread")]
async fn a_call_lost_after_it_was_sent_is_unknown() {
    let socket = dir().join("s.sock");
    let listener = tokio::net::UnixListener::bind(&socket).unwrap();
    // Reads the call and hangs up without a reply.
    tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.unwrap();
        let _ = felixd_service::read_frame(&mut stream).await;
    });
    let services = services(&socket, Duration::from_secs(5));
    assert_eq!(perform(&services, b"go", 1).await, Outcome::Unknown);
}

/// A web `get` is never answered `unknown`: the executor starts again and
/// performs it again, as after a lost holder (#455).
#[tokio::test(flavor = "multi_thread")]
async fn a_get_lost_after_it_was_sent_is_an_error_not_an_answer() {
    let socket = dir().join("s.sock");
    let listener = tokio::net::UnixListener::bind(&socket).unwrap();
    tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.unwrap();
        let _ = felixd_service::read_frame(&mut stream).await;
    });
    let get = felixd_core::web::GET;
    let services = Services::new(
        BTreeMap::from([(get.to_owned(), socket.clone())]),
        Duration::from_secs(5),
        "acme",
    )
    .unwrap();
    let requested = Requested {
        kind: get,
        credential: None,
        body: b"",
        held: false,
        target: Some("https://example.org/a"),
        key: None,
    };
    let stream = services.connect(get).await.unwrap();
    let lost = services
        .perform(
            stream,
            &requested,
            &token(1),
            &id(),
            services.deadline(now_micros()),
        )
        .await
        .unwrap_err();
    assert!(lost.to_string().contains("was lost"), "{lost}");
}

#[test]
fn replies_map_to_outcomes() {
    assert_eq!(outcome(Reply::NotStarted, &token(1)), Outcome::Timeout);
    assert_eq!(outcome(Reply::Raised, &token(1)), Outcome::Unknown);
    let Outcome::Error { code, detail } = outcome(Reply::Fenced { at: 9 }, &token(2)) else {
        panic!()
    };
    assert_eq!(code, FENCED);
    assert!(detail.contains("epoch 9"), "{detail}");
}

#[test]
fn a_call_is_due_by_the_limit_from_when_it_is_sent() {
    let services = services(Path::new("/nowhere"), Duration::from_millis(1500));
    let requested = Requested {
        kind: KIND,
        credential: None,
        body: b"",
        held: false,
        target: None,
        key: None,
    };
    let Call::Perform(call) = services.call(&requested, &token(2), &id(), services.deadline(1_000))
    else {
        panic!()
    };
    assert_eq!(call.deadline, 1_501_000);
    assert_eq!(call.credential, None);
}

#[test]
fn only_a_valid_kind_this_build_does_not_perform_goes_to_a_service() {
    let new = |kind: &str, limit| {
        Services::new(
            BTreeMap::from([(kind.to_owned(), PathBuf::from("/s"))]),
            limit,
            "t",
        )
    };
    let second = Duration::from_secs(1);
    assert!(new(KIND, second).is_ok());
    assert!(new(crate::executor::NOW, second).is_err());
    assert!(new(crate::executor::fencing::TEST_ACTUATE, second).is_err());
    assert!(new("not a kind", second).is_err());
    assert!(new(KIND, Duration::ZERO).is_err());
    assert_eq!(
        Services::parse("test:svc/act@0.1.0=/run/s.sock").unwrap(),
        (KIND.to_owned(), PathBuf::from("/run/s.sock"))
    );
    assert!(Services::parse("test:svc/act@0.1.0").is_err());
    assert!(Services::parse("=/run/s.sock").is_err());
}

#[test]
fn a_named_key_replaces_the_effect_id_and_never_reads_as_one() {
    assert_eq!(
        key("ns/wl", &id(), None),
        format!(
            "ns/wl/{}:{}:{}",
            id().header.input_offset,
            id().header.index,
            id().epoch
        )
    );
    assert_eq!(key("ns/wl", &id(), Some("7:0:1")), "ns/wl/key:7:0:1");
    // An effect id's part starts with a digit, a named key's with `key:`.
    assert!(key("ns/wl", &id(), None)["ns/wl/".len()..].starts_with(|c: char| c.is_ascii_digit()));
}

#[tokio::test]
async fn a_deadline_further_off_than_the_limit_is_not_waited_for() {
    let services = services(Path::new("/nowhere"), Duration::from_secs(1));
    let far = services.deadline(now_micros()) + 3_600_000_000;
    let settled = tokio::time::timeout(
        Duration::from_millis(500),
        services.settle(KIND, &token(2), &id(), None, far),
    )
    .await
    .expect("answered at once");
    assert!(settled.unwrap_err().to_string().contains("the limit"));
}
