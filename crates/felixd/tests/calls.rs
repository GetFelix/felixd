//! Requests with answers (#457): `felixd call` publishes a call, the
//! workload answers it under the caller the broker recorded, and its holder
//! keeps the answer in cache `views` for the spec's `keep_s`, where the
//! caller reads it.
//!
//! Needs a Felix broker; see `common`.

mod common;

use std::process::Stdio;
use std::time::Duration;

use common::{ID, INPUT, TestFelix, eventually, test_felix};
use felixd_core::calls::{self, Answer, Call};
use felixd_core::names;
use felixd_core::views::{self, Entry, Value};

async fn echo(t: &TestFelix) {
    t.submit("echo-calls", &["--answers-keep-s", "600"]).await;
}

/// `felixd call`'s exit code, stdout and stderr.
fn call(t: &TestFelix, args: &[&str]) -> (i32, String, String) {
    let out = t
        .felixd(&["call", ID, "test:echo/upper@1"])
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
}

/// The answer the cache holds for `caller`'s call `id`, if any.
async fn cached(t: &TestFelix, caller: &str, id: &str) -> Option<(Answer, Vec<u8>)> {
    let key = views::entry_key(ID, calls::ANSWER, &calls::answer_key(caller, id));
    let bytes = t.felix.cache_get(names::VIEWS, &key).await.unwrap()?;
    let Value::Payload(payload) = Entry::decode(&bytes).unwrap().value else {
        panic!("an answer that is not in the cache")
    };
    let (answer, body) = Answer::decode(&payload).unwrap();
    Some((answer, body.to_vec()))
}

#[tokio::test(flavor = "multi_thread")]
async fn a_call_is_answered_and_the_answer_is_kept_for_its_caller() {
    let Some(t) = test_felix().await else { return };
    let _a = t.start_agent();
    echo(&t).await;
    let (code, out, err) = call(&t, &["--body", "hello", "--id", "first"]);
    assert_eq!(code, 0, "{err}");
    assert_eq!(out, "HELLO");
    assert!(err.contains("call first: answered"), "{err}");

    // The same id again reads the answer and sends nothing: a workload that
    // keeps ids would refuse the same id with another `by`.
    let sent = t.read_all(INPUT).await.len();
    let (code, out, _) = call(&t, &["--body", "hello", "--id", "first"]);
    assert_eq!((code, out.as_str()), (0, "HELLO"));
    assert_eq!(
        t.read_all(INPUT).await.len(),
        sent,
        "an answered call was sent again"
    );

    // Sent with its id and `by`, a call reads byte for byte the same each
    // time, and says its `by` so it can be sent again.
    let by = (std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_micros()
        + 30_000_000)
        .to_string();
    let (code, out, err) = call(&t, &["--body", "b", "--id", "second", "--by", &by]);
    assert_eq!((code, out.as_str()), (0, "B"), "{err}");
    assert!(err.contains(&format!("call second, by {by}")), "{err}");

    // It is under the caller the broker recorded for this token, and nobody
    // else's.
    let caller = calls::publisher_caller("p:dev");
    assert_eq!(
        cached(&t, &caller, "first").await,
        Some((Answer::Answered, b"HELLO".to_vec()))
    );
    assert_eq!(
        cached(&t, &calls::publisher_caller("p:other"), "first").await,
        None
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_call_appended_after_its_by_is_answered_expired() {
    let Some(t) = test_felix().await else { return };
    let _a = t.start_agent();
    echo(&t).await;
    let late = Call {
        call: calls::VERSION,
        id: "late".into(),
        what: "test:echo/upper@1".into(),
        key: None,
        by: 1,
        on_behalf: None,
        as_groups: None,
        web: None,
    };
    t.publish_all(INPUT, [late.encode(b"too late")]).await;
    let caller = calls::publisher_caller("p:dev");
    let found = eventually("the late call's answer", Duration::from_secs(60), || {
        cached(&t, &caller, "late")
    })
    .await;
    assert_eq!(found, (Answer::Expired, Vec::new()));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_workload_that_takes_no_calls_is_not_called() {
    let Some(t) = test_felix().await else { return };
    t.submit("echo-calls", &[]).await;
    let (code, _, err) = call(&t, &["--body", "x"]);
    assert_eq!(code, 1);
    assert!(err.contains("takes no calls"), "{err}");
}
