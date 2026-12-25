//! A workload written with `felixd-sdk` (#458) on a real Felix: the
//! `accounts` example through a takeover, its snapshots restored by the next
//! holder, and checked with `felixd replay`.
//!
//! Needs a Felix broker; see `common`.

mod common;

use std::time::Duration;

use common::{ID, INPUT, OUTPUT, TestFelix, eventually, test_felix};
use felixd_core::output::{self, Record};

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
    eventually("the outputs", Duration::from_secs(60), || async {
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
            .stdout(std::process::Stdio::piped())
            .stderr(std::process::Stdio::piped())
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
