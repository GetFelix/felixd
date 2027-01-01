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

/// Issue #457: a client calls a workload (`accounts`), the holder is killed
/// before answering while the client retries the same call id, a replacement
/// takes over, the client gets one answer, and duplicate retries act once.
#[tokio::test(flavor = "multi_thread")]
async fn holder_killed_before_answering_still_answers_client_once_and_deduplicates_retries() {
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
    let mut first = t.start_agent_with_faults("crash-after-effect-performed=1");

    // Client runs `felixd call` concurrently, retrying every 1s with the same id.
    let mut cmd = t.felixd(&[
        "call",
        ID,
        "accounts:account/call@1",
        "--key",
        "alice",
        "--body",
        r#"{"Deposit":5}"#,
        "--id",
        "dep1",
        "--again-secs",
        "1",
        "--within-secs",
        "60",
    ]);
    cmd.stdout(Stdio::piped()).stderr(Stdio::piped());
    let caller_task = tokio::task::spawn_blocking(move || cmd.output().unwrap());

    // First holder crashes mid-call before any answer is written.
    assert!(
        !first.exited(Duration::from_secs(60)).await.success(),
        "first holder should crash via crash-after-effect-performed=1"
    );
    let caller = calls::publisher_caller("p:dev");
    assert_eq!(
        cached(&t, &caller, "dep1").await,
        None,
        "no answer before failover"
    );

    // Second holder takes over, deduplicates any retried copies, and answers once.
    let _second = t.start_agent();
    let out = caller_task.await.unwrap();
    let stdout = String::from_utf8_lossy(&out.stdout);
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert_eq!(out.status.code(), Some(0), "{stdout} {stderr}");
    assert_eq!(stdout, "5", "{stderr}");

    // Exactly one answer output was written for `(caller, dep1)`.
    let want_key = calls::answer_key(&caller, "dep1");
    let matching_answers = t
        .outputs(common::OUTPUT)
        .await
        .into_iter()
        .filter(|(_, record)| {
            matches!(
                felixd_core::output::decode(record),
                Ok(felixd_core::output::Record::Output(_, addressed))
                    if addressed.name == calls::ANSWER
                        && addressed.key == Some(want_key.as_bytes())
            )
        })
        .count();
    assert_eq!(matching_answers, 1, "expected exactly one answer on .out");

    // Balance is 5 (not 10), confirming retried duplicates acted exactly once.
    let bal = t
        .felixd(&[
            "call",
            ID,
            "accounts:account/call@1",
            "--key",
            "alice",
            "--body",
            r#""Balance""#,
            "--id",
            "bal1",
        ])
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .output()
        .unwrap();
    assert_eq!(
        bal.status.code(),
        Some(0),
        "{}",
        String::from_utf8_lossy(&bal.stderr)
    );
    assert_eq!(String::from_utf8_lossy(&bal.stdout), "5");
}

/// Issue #457: `as`, `as_groups`, and `web` are believed only from publishers
/// listed in the workload's `gateways` setting, and refused otherwise.
#[tokio::test(flavor = "multi_thread")]
async fn trusted_gateway_fields_require_configured_gateway_setting() {
    let Some(t) = test_felix().await else { return };
    let _a = t.start_agent();
    let by = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_micros() as u64
        + 60_000_000;
    let gw_call = Call {
        call: calls::VERSION,
        id: "gw-call".into(),
        what: "test:echo/caller@1".into(),
        key: None,
        by,
        on_behalf: Some("p:okta|ana".into()),
        as_groups: Some(vec!["finance".into()]),
        web: Some(calls::Web {
            method: "POST".into(),
            path: "/items".into(),
            query: None,
            headers: Vec::new(),
        }),
    };
    let caller = calls::publisher_caller("p:dev");

    // Without `--set gateways=p:dev`, the workload refuses gateway fields.
    echo(&t).await;
    t.publish_all(INPUT, [gw_call.encode(b"hi")]).await;
    let refused = eventually("untrusted gateway refusal", Duration::from_secs(60), || {
        cached(&t, &caller, "gw-call")
    })
    .await;
    assert!(
        matches!(
            refused.0,
            Answer::Refused {
                code: calls::refused::UNTRUSTED_GATEWAY,
                ..
            }
        ),
        "{refused:?}"
    );

    // With `--set gateways=p:dev`, the workload reads the same call from INPUT,
    // trusts `as`, and answers with it.
    t.submit_as(
        "gw-ok",
        "echo-calls",
        &["--answers-keep-s", "600", "--set", "gateways=p:dev"],
    )
    .await;
    let gw_key = views::entry_key(
        "gw-ok",
        calls::ANSWER,
        &calls::answer_key(&caller, "gw-call"),
    );
    let accepted = eventually(
        "trusted gateway answer",
        Duration::from_secs(60),
        || async {
            let bytes = t.felix.cache_get(names::VIEWS, &gw_key).await.unwrap()?;
            let Value::Payload(payload) = Entry::decode(&bytes).unwrap().value else {
                return None;
            };
            let (answer, body) = Answer::decode(&payload).unwrap();
            Some((answer, body.to_vec()))
        },
    )
    .await;
    assert_eq!(accepted, (Answer::Answered, b"p:okta|ana".to_vec()));
}
