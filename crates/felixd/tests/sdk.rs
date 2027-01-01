//! A workload written with `felixd-sdk` (#458) on a real Felix: the
//! `accounts` example through a takeover, its snapshots restored by the next
//! holder, and checked with `felixd replay`.
//!
//! Needs a Felix broker; see `common`.

mod common;

use std::path::PathBuf;
use std::process::Stdio;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use common::{ID, INPUT, LEASE_TTL, OUTPUT, TestFelix, eventually, replication_factor, test_felix};
use felixd_core::module;
use felixd_core::output::{self, Record};
use felixd_core::service::{Perform, Reply};
use felixd_service::{Settled, Target};

const SLOW_KIND: &str = "test:svc/slow@0.1.0";
const OWNED_INPUT: &str = "wl.wl.in";
const LIMIT_MS: &str = "10000";
const SOON: Duration = Duration::from_secs(60);

fn call(to: &str, call: &str) -> Vec<u8> {
    format!(r#"{{"to":"{to}","call":{call}}}"#).into_bytes()
}

/// The answers on the output stream, as each account's name and balance,
/// and the codes of the rejections, in order.
async fn written(t: &TestFelix) -> (Vec<(String, String)>, Vec<u32>) {
    let mut answers = Vec::new();
    let mut rejected = Vec::new();
    for (_, record) in t.outputs(OUTPUT).await {
        match output::decode(&record) {
            Ok(Record::Output(_, addressed)) => answers.push((
                String::from_utf8_lossy(addressed.key.unwrap_or_default()).into_owned(),
                String::from_utf8_lossy(addressed.payload).into_owned(),
            )),
            Ok(Record::Rejection(_, refused)) => rejected.push(refused.code),
            _ => {}
        }
    }
    (answers, rejected)
}

async fn produced(t: &TestFelix, n: usize) {
    eventually("the outputs", SOON, || async {
        (t.outputs(OUTPUT).await.len() >= n).then_some(())
    })
    .await;
}

/// The answers of `key`, in order.
fn of(answers: &[(String, String)], key: &str) -> Vec<String> {
    answers
        .iter()
        .filter(|(k, _)| k == key)
        .map(|(_, v)| v.clone())
        .collect()
}

/// An in-test executor service that records every call it performs and
/// returns `done:<body>`.
#[derive(Default)]
struct SlowService {
    seen: Mutex<Vec<String>>,
}

impl Target for SlowService {
    fn fence(&self, _: &str, _: &str, _: u64) -> std::io::Result<Result<(), u64>> {
        Ok(Ok(()))
    }

    fn perform(&self, call: &Perform) -> Reply {
        let body = String::from_utf8_lossy(&call.body).into_owned();
        self.seen.lock().unwrap().push(body.clone());
        Reply::Ok(format!("done:{body}").into_bytes())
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

fn start_slow_service(t: &TestFelix, service: &Arc<SlowService>) -> PathBuf {
    let socket = dir(t).join("slow.sock");
    let _ = std::fs::remove_file(&socket);
    let listener = tokio::net::UnixListener::bind(&socket).unwrap();
    let uid = rustix::process::getuid().as_raw();
    tokio::spawn(felixd_service::serve(listener, uid, service.clone()));
    socket
}

fn start_customers_node(t: &TestFelix, node_id: &str, socket: &std::path::Path) -> common::Agent {
    let arg = format!("{SLOW_KIND}={}", socket.display());
    t.start_node_with_args(
        node_id,
        "",
        LEASE_TTL,
        &[
            "--executor-service",
            &arg,
            "--executor-service-limit-ms",
            LIMIT_MS,
        ],
    )
}

fn run_customers(t: &TestFelix, extra_args: &[&str]) {
    let names = serde_json::json!({
        "in": {"read": OWNED_INPUT},
        "now": {"ask": {"kind": "felixd:time/now@0.1.0"}},
        "alarm": {"ask": {"kind": felixd_core::alarm::KIND}},
        "slow": {"ask": {"kind": SLOW_KIND}},
    });
    let names_path = dir(t).join("customers-names.json");
    std::fs::write(&names_path, names.to_string()).unwrap();
    let wasm = felixd_testkit::workload("customers");
    let path = dir(t).join(format!("{}.wasm", module::hash(&wasm)));
    std::fs::write(&path, &wasm).unwrap();
    let replicas = replication_factor().to_string();
    let out = t
        .felixd(&[
            "run",
            "--id",
            ID,
            "--replication-factor",
            &replicas,
            "--snapshot-every",
            "1",
            "--answers-keep-s",
            "600",
        ])
        .args(["--names", names_path.to_str().unwrap()])
        .args(extra_args)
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

/// Every deposit and withdrawal waits for the executor's time, so the
/// calls to one account wait their turn, and the holder is killed partway,
/// when some may still wait.
#[tokio::test(flavor = "multi_thread")]
async fn accounts_keep_their_balances_through_a_takeover() {
    let Some(t) = test_felix().await else { return };
    t.submit(
        "accounts",
        &["--snapshot-every", "2", "--effect", "felixd:time/now@0.1.0"],
    )
    .await;
    let mut first = t.start_agent();
    t.publish_all(
        INPUT,
        [
            call("alice", r#"{"Deposit":5}"#),
            call("bob", r#"{"Deposit":7}"#),
            call("alice", r#"{"Withdraw":9}"#),
            call("alice", r#"{"Withdraw":2}"#),
            b"not a call".to_vec(),
        ],
    )
    .await;
    produced(&t, 4).await;
    first.kill();
    let _second = t.start_agent();
    t.publish_all(
        INPUT,
        [
            call("bob", r#""Balance""#),
            call("alice", r#"{"Deposit":1}"#),
        ],
    )
    .await;
    // Four requests for the time, six answers and one rejection.
    produced(&t, 11).await;
    let (answers, rejected) = written(&t).await;
    let refused = r#"{"refused":{"code":1,"detail":"not enough in the account"}}"#;
    assert_eq!(
        of(&answers, "alice"),
        [r#"{"ok":5}"#, refused, r#"{"ok":3}"#, r#"{"ok":4}"#]
    );
    assert_eq!(of(&answers, "bob"), [r#"{"ok":7}"#, r#"{"ok":7}"#]);
    assert_eq!(rejected, [felixd_sdk::code::NOT_A_CALL]);
    let (ok, report) = t.replay(&["--id", ID, "--diff"]);
    assert!(ok, "{report}");
    assert!(report.contains("outputs match"), "{report}");
}

/// `felixd call` on an SDK workload (#457, #458): each call is answered
/// under the caller's key once its effect is in, and the same call asked for
/// again reads that answer.
#[tokio::test(flavor = "multi_thread")]
async fn felixd_call_reaches_an_sdk_workload_and_reads_its_answer() {
    let Some(t) = test_felix().await else { return };
    t.submit(
        "accounts",
        &[
            "--effect",
            "felixd:time/now@0.1.0",
            "--answers-keep-s",
            "600",
        ],
    )
    .await;
    let _a = t.start_agent();
    let call = |args: &[&str]| {
        let out = t
            .felixd(&["call", ID, "accounts:account/call@1", "--key", "alice"])
            .args(args)
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .output()
            .unwrap();
        (
            out.status.code().unwrap_or(-1),
            String::from_utf8_lossy(&out.stdout).into_owned(),
            String::from_utf8_lossy(&out.stderr).into_owned(),
        )
    };
    let (code, out, err) = call(&["--body", r#"{"Deposit":5}"#, "--id", "d1"]);
    assert_eq!((code, out.as_str()), (0, "5"), "{err}");
    let (code, out, err) = call(&["--body", r#"{"Withdraw":9}"#]);
    assert_eq!(code, 2, "{out} {err}");
    let (code, out, _) = call(&["--body", r#"{"Deposit":5}"#, "--id", "d1"]);
    assert_eq!((code, out.as_str()), (0, "5"), "asked again, read again");
    let (code, out, err) = call(&["--body", r#"{"Withdraw":2}"#]);
    assert_eq!((code, out.as_str()), (0, "3"), "{err}");
}

/// Issue #458 "Done when" #2: an SDK workload (`customers`, contract 0.8)
/// asks a slow executor service and then sleeps durably via `#456` alarm.
/// The holder is killed mid-call while sleeping; a second node takes over,
/// fires the alarm, finishes the call, and answers once without re-calling
/// the slow service.
#[tokio::test(flavor = "multi_thread")]
async fn customers_service_call_and_sleep_survive_mid_call_failover() {
    let Some(t) = test_felix().await else { return };
    run_customers(&t, &[]);
    let service = Arc::new(SlowService::default());
    let socket = start_slow_service(&t, &service);

    let mut first = start_customers_node(&t, "cust-first", &socket);
    t.publish_all(
        OWNED_INPUT,
        [call(
            "alice",
            r#"{"Process":{"item":"order-1","delay_ms":8000}}"#,
        )],
    )
    .await;

    // Wait until the slow service has run AND the workload has armed its
    // durable sleep alarm (mid-call, before any answer is written).
    eventually("slow service call and armed alarm", SOON, || async {
        let saw_slow = service.seen.lock().unwrap().len() == 1;
        let has_alarm = t.outputs(OUTPUT).await.iter().any(|(_, r)| {
            matches!(
                output::decode(r),
                Ok(Record::Request(_, req)) if req.kind == felixd_core::alarm::KIND && req.body.len() == 8
            )
        });
        (saw_slow && has_alarm).then_some(())
    })
    .await;
    assert!(
        written(&t).await.0.is_empty(),
        "no answer before the sleep finishes"
    );

    // Kill the holder mid-call while the customer is sleeping.
    first.kill();
    let mut second = start_customers_node(&t, "cust-second", &socket);

    // Wait for the replacement holder to wake the alarm and answer once.
    let answer = eventually("the customer's answer after failover", SOON, || async {
        let (answers, _) = written(&t).await;
        of(&answers, "alice").into_iter().next()
    })
    .await;
    let parsed: serde_json::Value = serde_json::from_str(&answer).unwrap();
    assert_eq!(parsed["ok"]["count"], 1, "{answer}");
    assert_eq!(parsed["ok"]["result"], "done:alice:order-1", "{answer}");
    assert!(
        parsed["ok"]["woke_at"].as_u64().unwrap_or(0) > 0,
        "{answer}"
    );

    // The slow service was invoked exactly once (never re-issued on replay).
    assert_eq!(
        service.seen.lock().unwrap().as_slice(),
        ["alice:order-1"],
        "slow service called exactly once across failover"
    );

    // A follow-up Status call sees the persisted state.
    t.publish_all(OWNED_INPUT, [call("alice", r#""Status""#)])
        .await;
    let status = eventually("follow-up Status answer", SOON, || async {
        let (answers, _) = written(&t).await;
        of(&answers, "alice").into_iter().nth(1)
    })
    .await;
    let status_json: serde_json::Value = serde_json::from_str(&status).unwrap();
    assert_eq!(status_json["ok"]["count"], 1, "{status}");
    assert_eq!(
        status_json["ok"]["result"], "done:alice:order-1",
        "{status}"
    );
    second.kill();

    let (ok, report) = t.replay(&["--id", ID, "--diff"]);
    assert!(ok, "{report}");
    assert!(report.contains("outputs match"), "{report}");
}

/// A sharded SDK workload (`--set shard=0 --set shards=4`) serves keys that
/// hash to its shard and rejects misrouted keys with `WRONG_SHARD` (#458).
#[tokio::test(flavor = "multi_thread")]
async fn sharded_sdk_workload_accepts_own_keys_and_refuses_other_shards() {
    let Some(t) = test_felix().await else { return };
    run_customers(&t, &["--set", "shard=0", "--set", "shards=4"]);
    let service = Arc::new(SlowService::default());
    let socket = start_slow_service(&t, &service);
    let _node = start_customers_node(&t, "cust-shard-0", &socket);

    let owned = (0..100)
        .map(|i| format!("cust-{i}"))
        .find(|k| felixd_sdk::shard_for_key(k, 4) == 0)
        .expect("a key in shard 0");
    let foreign = (0..100)
        .map(|i| format!("cust-{i}"))
        .find(|k| felixd_sdk::shard_for_key(k, 4) != 0)
        .expect("a key in another shard");

    t.publish_all(
        OWNED_INPUT,
        [call(&owned, r#""Status""#), call(&foreign, r#""Status""#)],
    )
    .await;
    produced(&t, 2).await;
    let (answers, rejected) = written(&t).await;
    assert_eq!(of(&answers, &owned).len(), 1, "{answers:?}");
    assert!(of(&answers, &foreign).is_empty(), "{answers:?}");
    assert_eq!(rejected, [felixd_sdk::code::WRONG_SHARD]);
}
