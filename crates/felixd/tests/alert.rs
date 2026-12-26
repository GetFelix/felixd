//! The `alert` example (#455): each record it reads is posted to a webhook
//! through the node's service for `felixd:http/fetch`, and what came of the
//! post is written down. A replay reads the recorded answers, with no
//! service at all.
//!
//! Needs a Felix broker; see `common`.

mod common;

use std::path::PathBuf;
use std::process::Stdio;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use common::{ID, LEASE_TTL, OUTPUT, TestFelix, eventually, replication_factor, test_felix};
use felixd_core::output::{self, Record};
use felixd_core::service::{Perform, Reply};
use felixd_core::{module, names, web};
use felixd_service::{Settled, Target};

/// The workload's own input, which `felixd run` makes.
const INPUT: &str = "wl.wl.in";
const HOOK: &str = "https://hooks.example/services/T1";
const SOON: Duration = Duration::from_secs(60);

/// A webhook's service: answers each post with the status the test sets,
/// and keeps what it was sent.
#[derive(Default)]
struct Webhook {
    status: Mutex<Option<u16>>,
    posts: Mutex<Vec<(String, Option<String>, String)>>,
}

impl Target for Webhook {
    fn fence(&self, _: &str, _: &str, _: u64) -> std::io::Result<Result<(), u64>> {
        Ok(Ok(()))
    }

    fn perform(&self, call: &Perform) -> Reply {
        let (head, body): (web::Head, &[u8]) = web::decode(&call.body).unwrap();
        assert_eq!(head.method, "POST");
        self.posts.lock().unwrap().push((
            call.key.clone(),
            call.credential.clone(),
            String::from_utf8_lossy(body).into_owned(),
        ));
        match *self.status.lock().unwrap() {
            Some(status) => Reply::Ok(web::encode(
                &web::Answered {
                    status,
                    headers: Vec::new(),
                },
                b"",
            )),
            // The connection was lost after the post went: it may have landed.
            None => Reply::Unknown,
        }
    }

    fn settle(&self, _: &str, _: &str, _: &str, _: u64) -> std::io::Result<Settled> {
        Ok(Settled::Unknown)
    }
}

fn dir(t: &TestFelix) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("felixd-{}", t.settings.namespace));
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

fn run_alert(t: &TestFelix) {
    let names = serde_json::json!({
        "in": {"read": INPUT},
        "hook": {"ask": {"kind": web::FETCH, "target": HOOK, "credential": "hook-key"}},
    });
    let names_path = dir(t).join("alert-names.json");
    std::fs::write(&names_path, names.to_string()).unwrap();
    let alert = felixd_testkit::workload("alert");
    let path = dir(t).join(format!("{}.wasm", module::hash(&alert)));
    std::fs::write(&path, &alert).unwrap();
    let replicas = replication_factor().to_string();
    let out = t
        .felixd(&["run", "--id", ID, "--replication-factor", &replicas])
        .args(["--names", names_path.to_str().unwrap()])
        .args(["--set", "field=message"])
        .arg(&path)
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
}

fn node(t: &TestFelix, webhook: &Arc<Webhook>) -> common::Agent {
    let socket = dir(t).join("webhook.sock");
    let _ = std::fs::remove_file(&socket);
    let listener = tokio::net::UnixListener::bind(&socket).unwrap();
    let uid = rustix::process::getuid().as_raw();
    tokio::spawn(felixd_service::serve(listener, uid, webhook.clone()));
    let service = format!("{}={}", web::FETCH, socket.display());
    t.start_node_with_args(
        "alert-node",
        "",
        LEASE_TTL,
        &["--executor-service", &service],
    )
}

/// Each output as `name payload`, once there are `count`.
async fn written(t: &TestFelix, count: usize) -> Vec<String> {
    eventually("the outputs", SOON, || async {
        let found: Vec<String> = t
            .outputs(OUTPUT)
            .await
            .iter()
            .filter_map(|(_, record)| match output::decode(record) {
                Ok(Record::Output(_, out)) => Some(format!(
                    "{} {}",
                    out.name,
                    String::from_utf8_lossy(out.payload)
                )),
                _ => None,
            })
            .collect();
        (found.len() >= count).then_some(found)
    })
    .await
}

#[tokio::test(flavor = "multi_thread")]
async fn an_alert_is_posted_and_what_came_of_it_is_written_down() {
    let Some(t) = test_felix().await else { return };
    run_alert(&t);
    let webhook = Arc::new(Webhook::default());
    *webhook.status.lock().unwrap() = Some(200);
    let mut node = node(&t, &webhook);

    t.publish_all(INPUT, [b"cpu over 90".to_vec()]).await;
    assert_eq!(written(&t, 1).await, ["sent 200"]);
    let posts = webhook.posts.lock().unwrap().clone();
    let [(key, credential, body)] = &posts[..] else {
        panic!("one post: {posts:?}")
    };
    assert_eq!(body, r#"{"message":"cpu over 90"}"#);
    assert_eq!(credential.as_deref(), Some("hook-key"));
    // The key the workload named, its input's place, so a post asked again
    // is the same post.
    assert!(key.contains("/key:alert-"), "{key}");

    *webhook.status.lock().unwrap() = Some(503);
    t.publish_all(INPUT, [b"disk full".to_vec()]).await;
    assert_eq!(written(&t, 2).await[1], "failed status 503");
    *webhook.status.lock().unwrap() = None;
    t.publish_all(INPUT, [b"fan stopped".to_vec()]).await;
    assert_eq!(written(&t, 3).await[2], "unknown it may have been sent");
    node.kill();

    // A replay reads the recorded answers, with no service anywhere.
    let out = t
        .felixd(&["replay", "--id", ID, "--diff"])
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    // The secret is the service's: no record names more than the credential.
    for (_, record) in t.read_all(&names::response_stream(ID)).await {
        assert!(!String::from_utf8_lossy(&record).contains("Bearer"));
    }
}
