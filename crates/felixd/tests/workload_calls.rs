//! One workload calls another (#457): the asker's request is on its own
//! output, the callee's holder copies it to the callee's calls stream, the
//! callee answers it under the asker's key, and the asker's executor reads
//! that answer and gives it to the asker as the request's answer.
//!
//! Needs a Felix broker; see `common`.

mod common;

use std::path::PathBuf;
use std::process::Stdio;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use common::{TestFelix, eventually, replication_factor, test_felix};
use felixd_core::calls::{self, Answer, copies};
use felixd_core::output::{self, Record};
use felixd_core::{module, names};

const ASKER: &str = "asker";
const DESK: &str = "desk";
const SOON: Duration = Duration::from_secs(60);

fn dir(t: &TestFelix) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("felixd-{}", t.settings.namespace));
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

/// Runs the relay as `id`, reading its own input, with its `service` name
/// bound to call the workload `calls`, and `args`.
fn run(t: &TestFelix, id: &str, calls: &str, args: &[&str]) {
    let names = serde_json::json!({
        "in": {"read": names::input_stream(id)},
        "service": {"ask": {"kind": copies::KIND, "target": calls}},
    });
    let names_path = dir(t).join(format!("{id}-names.json"));
    std::fs::write(&names_path, names.to_string()).unwrap();
    let relay = felixd_testkit::workload("relay");
    let path = dir(t).join(format!("{}.wasm", module::hash(&relay)));
    std::fs::write(&path, &relay).unwrap();
    let replicas = replication_factor().to_string();
    let out = t
        .felixd(&["run", "--id", id, "--replication-factor", &replicas])
        .args(["--names", names_path.to_str().unwrap()])
        .args(args)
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

fn now_micros() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_micros() as u64
}

/// Asks the asker to call the desk with `id` and `by` and `body`.
async fn ask(t: &TestFelix, id: &str, by: u64, body: &str) {
    let record = format!("call@service {id} {by} {body}").into_bytes();
    t.publish_all(&names::input_stream(ASKER), [record]).await;
}

/// The outputs of `workload`: name, key and payload.
async fn outputs(t: &TestFelix, workload: &str) -> Vec<(String, String, Vec<u8>)> {
    t.outputs(&names::output_stream(workload))
        .await
        .into_iter()
        .filter_map(|(_, record)| match output::decode(&record) {
            Ok(Record::Output(_, out)) => Some((
                out.name.to_owned(),
                String::from_utf8_lossy(out.key.unwrap_or_default()).into_owned(),
                out.payload.to_vec(),
            )),
            _ => None,
        })
        .collect()
}

/// What the asker was answered, in order: the outcome, and for `ok` the
/// callee's answer and its body.
async fn answered(t: &TestFelix, count: usize) -> Vec<(String, Option<(Answer, String)>)> {
    eventually("the asker's answers", SOON, || async {
        let found: Vec<_> = outputs(t, ASKER)
            .await
            .into_iter()
            .filter(|(name, _, _)| name == "answer")
            .map(|(_, key, payload)| {
                let answer = (key == "ok").then(|| {
                    let (answer, body) = Answer::decode(&payload).unwrap();
                    (answer, String::from_utf8_lossy(body).into_owned())
                });
                (key, answer)
            })
            .collect();
        (found.len() >= count).then_some(found)
    })
    .await
}

/// The copies on the desk's calls stream, as (asker, offset on its output).
async fn copied(t: &TestFelix) -> Vec<(String, u64)> {
    t.read_all(&names::calls_stream(DESK))
        .await
        .into_iter()
        .filter_map(|(_, record)| match copies::decode(&record).unwrap() {
            copies::Record::Copy(copy) => Some((copy.asker, copy.offset)),
            copies::Record::Claim(_) => None,
        })
        .collect()
}

#[tokio::test(flavor = "multi_thread")]
async fn one_workload_calls_another_and_is_given_its_answer() {
    let Some(t) = test_felix().await else { return };
    let mut first = t.start_agent();
    run(&t, DESK, "spare", &["--answers-keep-s", "600"]);
    run(&t, ASKER, DESK, &[]);

    ask(&t, "c1", now_micros() + 60_000_000, "hello").await;
    let got = answered(&t, 1).await;
    assert_eq!(
        got[0],
        (
            "ok".to_owned(),
            Some((Answer::Answered, "hello".to_owned()))
        )
    );
    // The desk answered it under the asker's key, as a workload, never as a
    // principal.
    let key = calls::answer_key(&calls::workload_caller(ASKER), "c1");
    assert!(
        outputs(&t, DESK)
            .await
            .iter()
            .any(|(name, k, _)| name == calls::ANSWER && *k == key)
    );
    assert_eq!(copied(&t).await.len(), 1);

    // A new holder copies on from where the last one reached, so the first
    // call is not copied again.
    first.kill();
    let _second = t.start_agent();
    ask(&t, "c2", now_micros() + 60_000_000, "again").await;
    let got = answered(&t, 2).await;
    assert_eq!(
        got[1],
        (
            "ok".to_owned(),
            Some((Answer::Answered, "again".to_owned()))
        )
    );
    let copies = copied(&t).await;
    assert_eq!(copies.len(), 2, "{copies:?}");
    assert!(copies.iter().all(|(asker, _)| asker == ASKER));
    assert_ne!(copies[0].1, copies[1].1);

    // A call whose `by` has passed is never copied, and once a later record
    // on the calls stream was appended after it, the asker is told it timed
    // out: no copy of it can be taken up.
    ask(&t, "late", now_micros() - 1_000_000, "x").await;
    ask(&t, "c3", now_micros() + 60_000_000, "after").await;
    let got = answered(&t, 4).await;
    // Calls are waited on side by side, so the late one, settled after its
    // `by` and a little more, is answered after the call that followed it.
    let outcomes: Vec<&str> = got.iter().map(|(key, _)| key.as_str()).collect();
    assert_eq!(outcomes, ["ok", "ok", "ok", "timeout"], "{got:?}");
    assert_eq!(got[2].1.as_ref().unwrap().1, "after");
    assert_eq!(copied(&t).await.len(), 3);

    // The asker replays from its own streams: the answers are on its
    // response stream.
    let out = t
        .felixd(&["replay", "--id", ASKER, "--diff"])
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

#[tokio::test(flavor = "multi_thread")]
async fn a_call_to_a_workload_that_takes_none_is_answered_unknown_after_by() {
    let Some(t) = test_felix().await else { return };
    let _a = t.start_agent();
    // The desk takes no calls: no holder copies them, and nothing shows the
    // call can no longer be taken up.
    run(&t, DESK, "spare", &[]);
    run(&t, ASKER, DESK, &[]);
    ask(&t, "c1", now_micros() + 2_000_000, "hello").await;
    let got = answered(&t, 1).await;
    assert_eq!(got[0].0, "unknown", "{got:?}");
}

/// Issue #457: the callee's holder is killed right after copying a call to
/// `.calls` (before merging/answering it). A replacement holder takes over,
/// does not copy the call again, merges and answers it exactly once, and the
/// asker's replay succeeds even after the callee's streams and cache entries
/// are deleted.
#[tokio::test(flavor = "multi_thread")]
async fn callee_holder_killed_between_calls_copy_and_merge_takes_call_up_once_and_asker_replays_without_callee()
 {
    let Some(t) = test_felix().await else { return };
    run(
        &t,
        DESK,
        "spare",
        &["--answers-keep-s", "600", "--on", "role=desk"],
    );
    run(&t, ASKER, DESK, &["--on", "role=asker"]);

    let mut asker_node = t.start_node_with_args(
        "asker-node",
        "",
        common::LEASE_TTL,
        &["--label", "role=asker"],
    );
    let mut desk_first = t.start_node_with_args(
        "desk-first",
        "crash-after-call-copy=1",
        common::LEASE_TTL,
        &["--label", "role=desk"],
    );

    ask(&t, "c1", now_micros() + 60_000_000, "hello").await;

    // `desk_first` crashes immediately after copying `c1` onto `wl.desk.calls`,
    // before answering it.
    assert!(
        !desk_first.exited(SOON).await.success(),
        "desk-first should crash right after copying the call to .calls"
    );
    assert_eq!(copied(&t).await.len(), 1, "call was copied to .calls");
    assert!(
        outputs(&t, DESK).await.is_empty(),
        "callee must not have answered before failover"
    );

    // Replacement holder takes over, sees the copy already on `.calls`, merges
    // it, and answers once.
    let mut desk_second = t.start_node_with_args(
        "desk-second",
        "",
        common::LEASE_TTL,
        &["--label", "role=desk"],
    );
    let got = answered(&t, 1).await;
    assert_eq!(
        got[0],
        (
            "ok".to_owned(),
            Some((Answer::Answered, "hello".to_owned()))
        )
    );
    assert_eq!(copied(&t).await.len(), 1, "call copied exactly once");
    let answer_key = calls::answer_key(&calls::workload_caller(ASKER), "c1");
    let desk_answers = outputs(&t, DESK)
        .await
        .into_iter()
        .filter(|(name, key, _)| name == calls::ANSWER && *key == answer_key)
        .count();
    assert_eq!(desk_answers, 1, "call taken up and answered exactly once");

    // Stop both nodes and wipe the callee's state (workloads entry, cached
    // answer, and every stream's records): the asker's replay still succeeds
    // using only its own streams.
    asker_node.kill();
    desk_second.kill();
    let view_key = felixd_core::views::entry_key(DESK, calls::ANSWER, &answer_key);
    let _ = t.felix.cache_delete(names::VIEWS, &view_key).await;
    let _ = t.felix.cache_delete(names::WORKLOADS, DESK).await;
    for stream in [
        names::input_stream(DESK),
        names::output_stream(DESK),
        names::calls_stream(DESK),
        names::merge_stream(DESK),
        names::snapshot_stream(DESK),
    ] {
        if let Ok(tail) = t.felix.tail(&stream).await
            && tail > 0
        {
            let _ = t.felix.trim_before(&stream, tail, tail).await;
        }
    }

    let (ok, report) = t.replay(&["--id", ASKER, "--diff"]);
    assert!(ok, "asker's replay diverged: {report}");
}
