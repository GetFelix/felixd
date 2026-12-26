//! A service answers the agent's user only, and never starts a call past
//! its deadline.

use std::collections::HashMap;
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Arc, Mutex};

use felixd_core::service::{self, Call, Perform, Reply};
use felixd_service::{Settled, Target, now_micros, read_frame, serve};
use tokio::io::AsyncWriteExt;
use tokio::net::{UnixListener, UnixStream};

/// Keeps epochs per domain and the keys it acted on.
#[derive(Default)]
struct Fake {
    epochs: Mutex<HashMap<String, u64>>,
    acted: Mutex<Vec<String>>,
    /// Keys it said it never started, and the deadlines it said it for.
    settled: Mutex<Vec<(String, u64)>>,
}

impl Target for Fake {
    fn fence(&self, tenant: &str, domain: &str, epoch: u64) -> std::io::Result<Result<(), u64>> {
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
        let settled = self.settled.lock().unwrap();
        if settled
            .iter()
            .any(|(key, deadline)| *key == call.key && call.deadline <= *deadline)
        {
            return Reply::NotStarted;
        }
        self.acted.lock().unwrap().push(call.key.clone());
        Reply::Ok(call.body.clone())
    }

    fn settle(&self, _: &str, _: &str, key: &str, deadline: u64) -> std::io::Result<Settled> {
        Ok(match key {
            "lost" => Settled::Unknown,
            _ if self.acted.lock().unwrap().iter().any(|k| k == key) => {
                Settled::Finished(Reply::Ok(b"x".to_vec()))
            }
            _ => {
                self.settled
                    .lock()
                    .unwrap()
                    .push((key.to_owned(), deadline));
                Settled::NeverStarted
            }
        })
    }
}

fn uid() -> u32 {
    rustix::process::getuid().as_raw()
}

async fn start(agent_uid: u32) -> (std::path::PathBuf, Arc<Fake>) {
    // The tests run at once, so the time alone can name two the same.
    static STARTED: AtomicU32 = AtomicU32::new(0);
    let dir = std::env::temp_dir().join(format!(
        "felixd-service-{}-{}-{}",
        std::process::id(),
        now_micros(),
        STARTED.fetch_add(1, Ordering::Relaxed)
    ));
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join("s.sock");
    let listener = UnixListener::bind(&path).unwrap();
    let fake = Arc::new(Fake::default());
    tokio::spawn(serve(listener, agent_uid, fake.clone()));
    (path, fake)
}

async fn call(path: &std::path::Path, call: &Call) -> std::io::Result<Reply> {
    let mut stream = UnixStream::connect(path).await?;
    stream.write_all(&service::frame(&call.encode())).await?;
    let message = read_frame(&mut stream).await?;
    Ok(Reply::decode(&message).unwrap())
}

fn perform(epoch: u64, key: &str, deadline: u64) -> Call {
    Call::Perform(Perform {
        kind: "test:svc/act@0.1.0".to_owned(),
        credential: None,
        tenant: "t".to_owned(),
        domain: "ns/wl".to_owned(),
        epoch,
        key: key.to_owned(),
        target: None,
        deadline,
        body: b"x".to_vec(),
        answer_by: None,
    })
}

#[tokio::test(flavor = "multi_thread")]
async fn fences_and_performs_for_the_agents_user() {
    let (path, fake) = start(uid()).await;
    let later = now_micros() + 60_000_000;
    let fence_of = |tenant: &str, epoch| Call::Fence {
        tenant: tenant.to_owned(),
        domain: "ns/wl".to_owned(),
        epoch,
    };
    let fence = |epoch| fence_of("t", epoch);
    assert_eq!(call(&path, &fence(2)).await.unwrap(), Reply::Raised);
    assert_eq!(
        call(&path, &perform(2, "a", later)).await.unwrap(),
        Reply::Ok(b"x".to_vec())
    );
    assert_eq!(call(&path, &fence(3)).await.unwrap(), Reply::Raised);
    // The stale holder is refused, by fence and by perform.
    assert_eq!(
        call(&path, &fence(2)).await.unwrap(),
        Reply::Fenced { at: 3 }
    );
    assert_eq!(
        call(&path, &perform(2, "b", later)).await.unwrap(),
        Reply::Fenced { at: 3 }
    );
    // Another tenant's workload of the same name has epochs of its own.
    assert_eq!(call(&path, &fence_of("u", 1)).await.unwrap(), Reply::Raised);
    assert_eq!(*fake.acted.lock().unwrap(), ["a"]);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_call_past_its_deadline_never_reaches_the_target() {
    let (path, fake) = start(uid()).await;
    assert_eq!(
        call(&path, &perform(1, "late", now_micros() - 1))
            .await
            .unwrap(),
        Reply::NotStarted
    );
    assert!(fake.acted.lock().unwrap().is_empty());
}

#[tokio::test(flavor = "multi_thread")]
async fn another_users_connection_is_closed_unanswered() {
    let (path, fake) = start(uid().wrapping_add(1)).await;
    let refused = call(&path, &perform(1, "a", now_micros() + 60_000_000)).await;
    assert!(refused.is_err(), "{refused:?}");
    assert!(fake.acted.lock().unwrap().is_empty());
}

#[tokio::test(flavor = "multi_thread")]
async fn a_call_is_settled_only_past_its_deadline() {
    let (path, _fake) = start(uid()).await;
    let later = now_micros() + 60_000_000;
    assert_eq!(
        call(&path, &perform(1, "done", later)).await.unwrap(),
        Reply::Ok(b"x".to_vec())
    );
    let settle = |key: &str, deadline| Call::Settle {
        tenant: "t".to_owned(),
        domain: "ns/wl".to_owned(),
        key: key.to_owned(),
        deadline,
    };
    let past = now_micros() - 1;
    // Before the deadline nothing is certain: it could still start.
    assert_eq!(
        call(&path, &settle("never", later)).await.unwrap(),
        Reply::Unknown
    );
    assert_eq!(
        call(&path, &settle("never", past)).await.unwrap(),
        Reply::NotStarted
    );
    // Asked for again with the same key, it is due later and starts: the
    // service only said that nothing had happened.
    assert_eq!(
        call(&path, &perform(1, "never", later)).await.unwrap(),
        Reply::Ok(b"x".to_vec())
    );
    assert_eq!(
        call(&path, &settle("done", past)).await.unwrap(),
        Reply::Ok(b"x".to_vec())
    );
    assert_eq!(
        call(&path, &settle("lost", past)).await.unwrap(),
        Reply::Unknown
    );
}

/// A service of a family, whose kinds the test sets.
struct Family(tokio::sync::watch::Sender<Vec<String>>);

impl Target for Family {
    fn fence(&self, _: &str, _: &str, _: u64) -> std::io::Result<Result<(), u64>> {
        Ok(Ok(()))
    }

    fn perform(&self, _: &Perform) -> Reply {
        Reply::Ok(Vec::new())
    }

    fn kinds(&self) -> Option<tokio::sync::watch::Receiver<Vec<String>>> {
        Some(self.0.subscribe())
    }
}

#[tokio::test]
async fn a_family_says_its_kinds_and_says_them_again_when_they_change() {
    let dir = std::env::temp_dir().join(format!(
        "felixd-service-kinds-{}-{}",
        std::process::id(),
        now_micros()
    ));
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join("s.sock");
    let listener = UnixListener::bind(&path).unwrap();
    let (kinds, _) = tokio::sync::watch::channel(vec!["n:app/vm-1@1".to_owned()]);
    let family = Arc::new(Family(kinds));
    tokio::spawn(serve(listener, uid(), family.clone()));

    let mut stream = UnixStream::connect(&path).await.unwrap();
    stream
        .write_all(&service::frame(&Call::Kinds.encode()))
        .await
        .unwrap();
    let list = |message: Vec<u8>| match Reply::decode(&message).unwrap() {
        Reply::Kinds(kinds) => kinds,
        other => panic!("{other:?}"),
    };
    assert_eq!(
        list(read_frame(&mut stream).await.unwrap()),
        ["n:app/vm-1@1"]
    );
    family
        .0
        .send_replace(vec!["n:app/vm-1@1".to_owned(), "n:app/vm-2@1".to_owned()]);
    assert_eq!(
        list(read_frame(&mut stream).await.unwrap()),
        ["n:app/vm-1@1", "n:app/vm-2@1"]
    );
    family.0.send_replace(Vec::new());
    assert!(list(read_frame(&mut stream).await.unwrap()).is_empty());

    // A service of fixed kinds says so.
    let (path, _) = start(uid()).await;
    assert!(matches!(
        call(&path, &Call::Kinds).await.unwrap(),
        Reply::Error { .. }
    ));
}
