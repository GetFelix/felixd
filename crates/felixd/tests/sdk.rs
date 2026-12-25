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

#[tokio::test(flavor = "multi_thread")]
async fn accounts_keep_their_balances_through_a_takeover() {
    let Some(t) = test_felix().await else { return };
    t.submit("accounts", &["--snapshot-every", "2"]).await;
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
    produced(&t, 5).await;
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
    produced(&t, 7).await;
    let (answers, rejected) = written(&t).await;
    let owned = |pairs: &[(&str, &str)]| -> Vec<(String, String)> {
        pairs
            .iter()
            .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
            .collect()
    };
    assert_eq!(
        answers,
        owned(&[
            ("alice", "5"),
            ("bob", "7"),
            ("alice", "3"),
            ("bob", "7"),
            ("alice", "4")
        ])
    );
    assert_eq!(rejected, [1, felixd_sdk::code::NOT_A_CALL]);
    let (ok, report) = t.replay(&["--id", ID, "--diff"]);
    assert!(ok, "{report}");
    assert!(report.contains("outputs match"), "{report}");
}
