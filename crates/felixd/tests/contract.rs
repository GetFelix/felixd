//! Workload contract 0.3 end to end: rejections, poison, addressed outputs,
//! chunked snapshots, input metadata, the publisher and 0.1 modules, each through a takeover
//! where it matters, and checked with `felixd check` and `felixd replay`.
//!
//! Needs a Felix broker; see `common`.

mod common;

use std::collections::HashSet;
use std::process::Stdio;
use std::time::Duration;

use bytes::Bytes;
use common::{
    ID, INPUT, LEASE_TTL, OUTPUT, SNAPSHOTS, TestFelix, assert_uninterrupted, eventually,
    test_felix,
};
use felixd_agent::admin::{StreamKind, ensure_stream};
use felixd_agent::executor;
use felixd_agent::executor::fencing::{Entry, TEST_ACTUATE, TestTarget};
use felixd_core::class::OperatorReason;
use felixd_core::output::{self, EffectId, OutputHeader, Record, Rejected};
use felixd_core::response;
use felixd_core::snapshot::{self, ChunkRef, Manifest, SnapshotHeader, Taken};
use felixd_core::spec::{Limits, WorkloadSpec, WorkloadState};
use felixd_core::{module, names};

fn inputs(payloads: &[&str]) -> Vec<Vec<u8>> {
    payloads.iter().map(|p| p.as_bytes().to_vec()).collect()
}

/// Waits for `n` outputs and rejections on `stream`.
async fn produced(t: &TestFelix, stream: &str, n: usize) {
    eventually("the outputs", Duration::from_secs(60), || async {
        (t.outputs(stream).await.len() >= n).then_some(())
    })
    .await;
}

async fn read_stamped(t: &TestFelix, stream: &str) -> Vec<felix_client::StreamRecord> {
    let tail = t.felix.tail(stream).await.unwrap();
    t.felix.read_range(stream, 0, tail).await.unwrap()
}

fn diff_passes(t: &TestFelix, id: &str) {
    let (ok, report) = t.replay(&["--id", id, "--diff"]);
    assert!(ok, "{report}");
    assert!(report.contains("outputs match"), "{report}");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_rejection_is_recorded_and_the_workload_keeps_running() {
    let Some(t) = test_felix().await else { return };
    let module = t.submit("faulty", &["--snapshot-every", "1000"]).await;
    let mut first = t.start_agent();
    t.publish_all(INPUT, inputs(&["a", "reject:7", "b"])).await;
    produced(&t, OUTPUT, 3).await;
    // The next owner steps the rejected input again and checks the record.
    first.kill();
    let _second = t.start_agent();
    t.publish_all(INPUT, inputs(&["reject:8", "c"])).await;
    assert_uninterrupted(&t, &module, 5).await;

    let input_offsets: Vec<u64> = t.read_all(INPUT).await.iter().map(|r| r.0).collect();
    let rejections: Vec<(u64, u32)> = t
        .outputs(OUTPUT)
        .await
        .iter()
        .filter_map(|(_, r)| match output::decode(r).unwrap() {
            Record::Rejection(written, Rejected { code, detail }) => {
                assert_eq!(written.header.index, 0);
                assert_eq!(detail, b"asked to reject");
                Some((written.header.input_offset, code))
            }
            _ => None,
        })
        .collect();
    assert_eq!(
        rejections,
        [(input_offsets[1], 7), (input_offsets[3], 8)],
        "the rejections"
    );
    let spec = t.spec().await;
    assert_eq!(spec.state, WorkloadState::Running);
    assert!(t.lease(ID).await.is_some(), "the workload is still held");
    diff_passes(&t, ID);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_request_the_spec_binds_is_recorded_and_checked_after_a_takeover() {
    let Some(t) = test_felix().await else { return };
    t.submit(
        "faulty",
        &[
            "--snapshot-every",
            "1000",
            "--effect",
            "felixd:http/fetch@0.1.0",
            "--credential",
            "gh-token",
        ],
    )
    .await;
    assert_eq!(
        t.spec().await.effects.kinds.iter().collect::<Vec<_>>(),
        ["felixd:http/fetch@0.1.0"]
    );
    let mut first = t.start_agent_with_faults("claim-any-effects=1");
    t.publish_all(
        INPUT,
        inputs(&["a", "request:felixd:http/fetch@0.1.0:gh-token:GET /", "b"]),
    )
    .await;
    // The three, and the executor's answer: no executor performs the kind.
    produced(&t, OUTPUT, 4).await;
    // The next owner steps the request again under the same binding and
    // checks it against the record.
    first.kill();
    let _second = t.start_agent_with_faults("claim-any-effects=1");
    t.publish_all(INPUT, inputs(&["c"])).await;
    produced(&t, OUTPUT, 5).await;
    let requests: Vec<_> = t
        .outputs(OUTPUT)
        .await
        .into_iter()
        .filter_map(|(_, r)| match output::decode(&r) {
            Ok(Record::Request(_, requested)) => Some((
                requested.kind.to_owned(),
                requested.credential.map(str::to_owned),
                requested.body.to_vec(),
            )),
            _ => None,
        })
        .collect();
    assert_eq!(
        requests,
        [(
            "felixd:http/fetch@0.1.0".to_owned(),
            Some("gh-token".to_owned()),
            b"GET /".to_vec()
        )]
    );
    assert_eq!(t.spec().await.state, WorkloadState::Running);
    diff_passes(&t, ID);
}

/// The effect requests on the output stream, in order.
async fn requests(t: &TestFelix) -> Vec<EffectId> {
    t.outputs(OUTPUT)
        .await
        .into_iter()
        .filter_map(|(_, r)| match output::decode(&r) {
            Ok(Record::Request(written, _)) => Some(EffectId {
                header: written.header,
                epoch: written.epoch,
            }),
            _ => None,
        })
        .collect()
}

/// The outputs' payloads, in order.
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

/// The requests the response stream answers, once for each response.
/// The requests the responses Felix still holds answer, in stream order.
async fn answered(t: &TestFelix) -> Vec<EffectId> {
    t.read_readable(&names::response_stream(ID))
        .await
        .into_iter()
        .filter_map(|(_, r)| match response::decode(&r) {
            Ok(response::Record::Response { response, .. }) => Some(response.request),
            _ => None,
        })
        .collect()
}

fn answer_prefix(request: &EffectId) -> String {
    format!(
        "response:{}:{}:{}:",
        request.header.input_offset, request.header.index, request.epoch
    )
}

#[tokio::test(flavor = "multi_thread")]
async fn a_response_is_merged_into_the_input_and_replays() {
    let Some(t) = test_felix().await else { return };
    t.submit(
        "faulty",
        &[
            "--snapshot-every",
            "1000",
            "--effect",
            "felixd:http/fetch@0.1.0",
        ],
    )
    .await;
    let mut first = t.start_agent_with_faults("claim-any-effects=1");
    t.publish_all(INPUT, inputs(&["a", "request"])).await;
    // The executor answers a kind no executor performs with an error, and
    // the answer is stepped like an input. Steps are numbered by the merge
    // log once responses are merged in.
    produced(&t, OUTPUT, 3).await;
    first.kill();
    let _second = t.start_agent_with_faults("claim-any-effects=1");
    t.publish_all(INPUT, inputs(&["b"])).await;
    produced(&t, OUTPUT, 4).await;
    let [request] = requests(&t).await[..] else {
        panic!("one request on the output stream")
    };
    let want = format!(
        "{}error:{}:no executor on this node performs felixd:http/fetch@0.1.0",
        answer_prefix(&request),
        executor::NOT_SERVED
    );
    assert_eq!(payloads(&t).await, ["a", &want, "b"], "the outputs");
    assert_eq!(answered(&t).await, [request], "answered once");
    assert!(
        t.read_all(&names::merge_stream(ID)).await.len() >= 4,
        "the merge log numbers the steps"
    );
    diff_passes(&t, ID);
}

#[tokio::test(flavor = "multi_thread")]
async fn the_executor_answers_now_once_through_a_takeover() {
    let Some(t) = test_felix().await else { return };
    t.submit(
        "faulty",
        &["--snapshot-every", "1000", "--effect", executor::NOW],
    )
    .await;
    let before = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_micros() as u64;
    let mut first = t.start_agent();
    let request = format!("request:{}::", executor::NOW);
    t.publish_all(INPUT, inputs(&["a", &request])).await;
    produced(&t, OUTPUT, 3).await;
    // The next holder's executor finds the request answered.
    first.kill();
    let _second = t.start_agent();
    t.publish_all(INPUT, inputs(&[&request])).await;
    produced(&t, OUTPUT, 5).await;
    let requests = requests(&t).await;
    assert_eq!(requests.len(), 2, "two requests");
    let mut answers = answered(&t).await;
    answers.sort_by_key(|r| (r.header.input_offset, r.header.index, r.epoch));
    assert_eq!(answers, requests, "each answered once");
    let payloads = payloads(&t).await;
    assert_eq!(payloads.len(), 3, "{payloads:?}");
    assert_eq!(payloads[0], "a");
    for (request, payload) in requests.iter().zip(&payloads[1..]) {
        let hex = payload
            .strip_prefix(&answer_prefix(request))
            .and_then(|p| p.strip_prefix("ok:"))
            .unwrap_or_else(|| panic!("{payload} answers {request:?} ok"));
        let micros = u64::from_str_radix(hex, 16).expect("the time in hex");
        assert!(micros >= before, "{micros} is the time it was performed");
    }
    diff_passes(&t, ID);
}

fn micros_now() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_micros() as u64
}

/// The input that asks `faulty` to set its alarm for `due`, or clears it
/// with `None` (#456).
fn alarm_at(due: Option<u64>) -> Vec<u8> {
    let mut payload = format!("request:{}::", felixd_core::alarm::KIND).into_bytes();
    if let Some(due) = due {
        payload.extend(due.to_be_bytes());
    }
    payload
}

/// The firings on the response stream, by the request they answer.
async fn firings(t: &TestFelix) -> Vec<(EffectId, u64)> {
    t.read_readable(&names::response_stream(ID))
        .await
        .into_iter()
        .filter_map(|(_, r)| match response::decode(&r) {
            Ok(response::Record::Response {
                response:
                    response::Response {
                        request,
                        outcome: response::Outcome::Fired { at },
                    },
                ..
            }) => Some((request, at)),
            _ => None,
        })
        .collect()
}

/// The time an output reads `ok` with, for the answer to `request`.
fn answered_at(payload: &str, request: &EffectId) -> u64 {
    let hex = payload
        .strip_prefix(&answer_prefix(request))
        .and_then(|p| p.strip_prefix("ok:"))
        .unwrap_or_else(|| panic!("{payload} answers {request:?} ok"));
    u64::from_str_radix(hex, 16).expect("the time in hex")
}

/// An alarm set before its holder is killed fires once, from the next
/// holder, never before its time, and the step reads the firing as `ok`
/// with the time (#456).
#[tokio::test(flavor = "multi_thread")]
async fn an_alarm_fires_once_through_a_takeover() {
    let Some(t) = test_felix().await else { return };
    t.submit(
        "faulty",
        &[
            "--snapshot-every",
            "1",
            "--effect",
            felixd_core::alarm::KIND,
        ],
    )
    .await;
    let mut first = t.start_agent();
    let due = micros_now() + 4_000_000;
    t.publish_all(INPUT, vec![b"a".to_vec(), alarm_at(Some(due))])
        .await;
    produced(&t, OUTPUT, 2).await;
    first.kill();
    let _second = t.start_agent();
    produced(&t, OUTPUT, 3).await;
    let [request] = requests(&t).await[..] else {
        panic!("one request on the output stream")
    };
    let fired = firings(&t).await;
    assert_eq!(fired.len(), 1, "fired once: {fired:?}");
    assert_eq!(fired[0].0.header, request.header);
    assert!(fired[0].1 >= due, "never before its time");
    let payloads = payloads(&t).await;
    assert_eq!(payloads.len(), 2, "{payloads:?}");
    assert_eq!(answered_at(&payloads[1], &fired[0].0), fired[0].1);
    // Later inputs bring no second firing.
    t.publish_all(INPUT, inputs(&["b"])).await;
    produced(&t, OUTPUT, 4).await;
    assert_eq!(firings(&t).await.len(), 1);
    diff_passes(&t, ID);
}

/// An alarm replaced before it is due never reaches the workload: only the
/// one in force is stepped, and one cleared not at all. A replaced one may
/// still fire if its firing crossed the step that replaced it, and that
/// firing is passed over (#456).
#[tokio::test(flavor = "multi_thread")]
async fn only_the_alarm_in_force_reaches_the_workload() {
    let Some(t) = test_felix().await else { return };
    t.submit(
        "faulty",
        &[
            "--snapshot-every",
            "1000",
            "--effect",
            felixd_core::alarm::KIND,
        ],
    )
    .await;
    let _agent = t.start_agent();
    t.publish_all(INPUT, inputs(&["a"])).await;
    produced(&t, OUTPUT, 1).await;
    let soon = micros_now() + 2_000_000;
    let later = soon + 2_000_000;
    t.publish_all(
        INPUT,
        vec![
            alarm_at(Some(soon)),
            alarm_at(Some(later)),
            alarm_at(Some(soon)),
            alarm_at(None),
            alarm_at(Some(later)),
        ],
    )
    .await;
    produced(&t, OUTPUT, 7).await;
    let requests = requests(&t).await;
    assert_eq!(requests.len(), 5);
    let last = requests[4];
    let fired = firings(&t).await;
    assert!(
        fired
            .iter()
            .any(|(request, _)| request.header == last.header),
        "the last one set fired: {fired:?}"
    );
    // Give the replaced ones time to fire too: none is stepped.
    tokio::time::sleep(Duration::from_secs(3)).await;
    let payloads = payloads(&t).await;
    assert_eq!(payloads.len(), 2, "{payloads:?}");
    let (request, at) = fired
        .iter()
        .find(|(request, _)| request.header == last.header)
        .copied()
        .unwrap();
    assert!(at >= later);
    assert_eq!(answered_at(&payloads[1], &request), at);
    diff_passes(&t, ID);
}

/// A spec that no longer binds the alarm's kind ends the alarm in force:
/// the holder that resumes under it never fires it, and `check` and a replay,
/// which apply the change at the same input, agree (#456).
#[tokio::test(flavor = "multi_thread")]
async fn a_spec_that_drops_the_alarm_ends_it() {
    let Some(t) = test_felix().await else { return };
    t.submit(
        "faulty",
        &[
            "--snapshot-every",
            "1",
            "--effect",
            felixd_core::alarm::KIND,
        ],
    )
    .await;
    let _agent = t.start_agent();
    let due = micros_now() + 12_000_000;
    t.publish_all(INPUT, vec![b"a".to_vec(), alarm_at(Some(due))])
        .await;
    produced(&t, OUTPUT, 2).await;
    // It still binds an effect, so its responses are merged as before.
    let mut spec = t.spec().await;
    spec.effects.kinds.remove(felixd_core::alarm::KIND);
    spec.effects
        .kinds
        .insert("felixd:time/now@0.1.0".to_owned());
    t.put_spec(&spec).await;
    t.publish_all(INPUT, inputs(&["b"])).await;
    produced(&t, OUTPUT, 3).await;
    let past = due.saturating_sub(micros_now()) + 4_000_000;
    tokio::time::sleep(Duration::from_micros(past)).await;
    assert_eq!(firings(&t).await, [], "the alarm ended with the spec");
    assert_eq!(payloads(&t).await.len(), 2);
    let (ok, report) = t.check(&["--id", ID]);
    assert!(ok, "{report}");
    diff_passes(&t, ID);
}

/// An alarm set for an hour ahead does not keep `.out` from being trimmed:
/// the executor counts the alarm request as answered once read, and the
/// snapshot manifest carries the alarm so `.out` deletes strictly past the
/// request while the alarm stays armed in both live `ps` and the snapshot
/// fallback (#456).
#[tokio::test(flavor = "multi_thread")]
async fn an_hour_ahead_alarm_does_not_keep_out_from_being_trimmed() {
    let Some(t) = test_felix().await else { return };
    t.submit(
        "faulty",
        &[
            "--snapshot-every",
            "2",
            "--keep-snapshots",
            "1",
            "--effect",
            felixd_core::alarm::KIND,
        ],
    )
    .await;
    let mut agent = t.start_agent_with_faults("skip-shared-deletion=0");
    let due = micros_now() + 3_600_000_000;
    // Publish one input first (below `--snapshot-every 2`) so the alarm
    // request lands on `.out` before any snapshot or trim can delete it.
    t.publish_all(INPUT, vec![alarm_at(Some(due))]).await;
    let (alarm_offset, _) = eventually(
        "the alarm request on .out",
        Duration::from_secs(60),
        || async { request_offsets(&t).await.into_iter().next() },
    )
    .await;
    assert!(
        t.readable_from(OUTPUT).await <= alarm_offset,
        "alarm request at {alarm_offset} is still readable before trimming"
    );

    let rest: Vec<String> = (0..12).map(|i| format!("b{i}")).collect();
    let rest: Vec<&str> = rest.iter().map(String::as_str).collect();
    t.publish_all(INPUT, inputs(&rest)).await;
    eventually(
        "`.out` to trim past the hour-ahead alarm request",
        Duration::from_secs(60),
        || async {
            let last = t.read_readable(OUTPUT).await.iter().any(|(_, r)| {
                matches!(output::decode(r), Ok(Record::Output(_, a)) if a.payload == b"b11")
            });
            (last && t.readable_from(OUTPUT).await > alarm_offset).then_some(())
        },
    )
    .await;
    assert!(
        t.readable_from(OUTPUT).await > alarm_offset,
        "`.out` did not trim past the alarm request at {alarm_offset}"
    );
    assert!(
        firings(&t).await.is_empty(),
        "an hour-ahead alarm must not fire early"
    );
    eventually(
        "live ps to show the pending alarm",
        Duration::from_secs(30),
        || async {
            let report = felixd_agent::ps::ps(&t.settings, &[ID.to_owned()])
                .await
                .ok()?;
            (report.workloads.first()?.alarm == Some(due)).then_some(())
        },
    )
    .await;

    // With the holder gone, `ps` still shows the alarm from the snapshot.
    agent.kill();
    eventually("the lease to expire", Duration::from_secs(30), || async {
        t.lease(ID).await.is_none().then_some(())
    })
    .await;
    let report = felixd_agent::ps::ps(&t.settings, &[ID.to_owned()])
        .await
        .unwrap();
    assert_eq!(report.workloads[0].alarm, Some(due));

    let (ok, check_out) = t.check(&["--id", ID, "--complete", "--from-snapshot"]);
    assert!(ok, "{check_out}");
}

/// `felixd ps` and `felixd ps --json` report a live holder's pending alarm
/// before any snapshot has been taken, follow updates when the alarm is
/// moved, and drop it once cleared (#456).
#[tokio::test(flavor = "multi_thread")]
async fn ps_shows_a_live_alarm_before_the_next_snapshot() {
    let Some(t) = test_felix().await else { return };
    t.submit(
        "faulty",
        &[
            "--snapshot-every",
            "1000",
            "--effect",
            felixd_core::alarm::KIND,
        ],
    )
    .await;
    let _agent = t.start_agent();
    let due = micros_now() + 3_600_000_000;
    t.publish_all(INPUT, vec![alarm_at(Some(due))]).await;
    eventually(
        "ps to report the live alarm before any snapshot",
        Duration::from_secs(60),
        || async {
            let report = felixd_agent::ps::ps(&t.settings, &[ID.to_owned()])
                .await
                .ok()?;
            (report.workloads.first()?.alarm == Some(due)).then_some(())
        },
    )
    .await;

    let text = t.felixd(&["ps"]).stdout(Stdio::piped()).output().unwrap();
    assert!(text.status.success());
    let text = String::from_utf8_lossy(&text.stdout);
    assert!(text.contains(&format!("{ID}: alarm due at ")), "{text}");

    let json_out = t
        .felixd(&["ps", "--json"])
        .stdout(Stdio::piped())
        .output()
        .unwrap();
    assert!(json_out.status.success());
    let parsed: serde_json::Value = serde_json::from_slice(&json_out.stdout).unwrap();
    assert_eq!(parsed["workloads"][0]["alarm_due_micros"], due);
    assert!(parsed["workloads"][0]["alarm_due"].is_string());

    // Moving the alarm updates the live deadline; clearing it removes it.
    let later = due + 600_000_000;
    t.publish_all(INPUT, vec![alarm_at(Some(later))]).await;
    eventually(
        "ps to show the moved alarm",
        Duration::from_secs(30),
        || async {
            let report = felixd_agent::ps::ps(&t.settings, &[ID.to_owned()])
                .await
                .ok()?;
            (report.workloads.first()?.alarm == Some(later)).then_some(())
        },
    )
    .await;

    t.publish_all(INPUT, vec![alarm_at(None)]).await;
    eventually("ps to clear the alarm", Duration::from_secs(30), || async {
        let report = felixd_agent::ps::ps(&t.settings, &[ID.to_owned()])
            .await
            .ok()?;
        report.workloads.first()?.alarm.is_none().then_some(())
    })
    .await;

    let snaps = t
        .read_all(SNAPSHOTS)
        .await
        .into_iter()
        .filter(|(_, r)| snapshot::decode(r).ok().and_then(|s| s.taken()).is_some())
        .count();
    assert_eq!(snaps, 0, "no snapshot was taken");
}

/// A request asked for at the spec's bound on outstanding requests is
/// written held, never performed, and answered `held`, which the workload
/// reads as backpressure; a takeover holds the same requests again (#71).
#[tokio::test(flavor = "multi_thread")]
async fn a_request_at_the_bound_is_held_and_answered_without_being_performed() {
    let Some(t) = test_felix().await else { return };
    t.submit(
        "faulty",
        &[
            "--snapshot-every",
            "1000",
            "--effect",
            "felixd:http/fetch@0.1.0",
            "--max-outstanding",
            "1",
        ],
    )
    .await;
    assert_eq!(t.spec().await.effects.max_outstanding, Some(1));
    // Published before the workload runs, so the requests are stepped
    // before the first is answered.
    t.publish_all(INPUT, inputs(&["request", "request", "request"]))
        .await;
    let mut first = t.start_agent_with_faults("claim-any-effects=1");
    // Three requests and three answers.
    produced(&t, OUTPUT, 6).await;
    first.kill();
    let _second = t.start_agent_with_faults("claim-any-effects=1");
    t.publish_all(INPUT, inputs(&["b"])).await;
    produced(&t, OUTPUT, 7).await;
    let written: Vec<(EffectId, bool)> = t
        .outputs(OUTPUT)
        .await
        .into_iter()
        .filter_map(|(_, r)| match output::decode(&r) {
            Ok(Record::Request(written, requested)) => Some((
                EffectId {
                    header: written.header,
                    epoch: written.epoch,
                },
                requested.held,
            )),
            _ => None,
        })
        .collect();
    assert_eq!(written.len(), 3, "{written:?}");
    assert!(!written[0].1, "the first request is not held");
    assert!(written.iter().any(|&(_, held)| held), "{written:?}");
    let mut answers = answered(&t).await;
    answers.sort_by_key(|r| (r.header.input_offset, r.header.index, r.epoch));
    let requests: Vec<EffectId> = written.iter().map(|&(id, _)| id).collect();
    assert_eq!(answers, requests, "each answered once");
    // A held request is never started.
    let started: Vec<EffectId> = t
        .read_all(&names::response_stream(ID))
        .await
        .into_iter()
        .filter_map(|(_, r)| match response::decode(&r) {
            Ok(response::Record::Started { request, .. }) => Some(request),
            _ => None,
        })
        .collect();
    let performed: Vec<EffectId> = written
        .iter()
        .filter(|&&(_, held)| !held)
        .map(|&(id, _)| id)
        .collect();
    assert_eq!(started, performed, "only requests not held are started");
    let payloads = payloads(&t).await;
    for (request, held) in &written {
        let prefix = answer_prefix(request);
        let answer = payloads
            .iter()
            .find(|p| p.starts_with(&prefix))
            .unwrap_or_else(|| panic!("{request:?} is answered in {payloads:?}"));
        assert_eq!(
            answer.ends_with(":backpressure"),
            *held,
            "{answer} answers a request held {held}"
        );
    }
    assert_eq!(t.spec().await.state, WorkloadState::Running);
    diff_passes(&t, ID);
}

/// The requests the starts on the response stream name, in stream order.
async fn started(t: &TestFelix) -> Vec<EffectId> {
    t.read_readable(&names::response_stream(ID))
        .await
        .into_iter()
        .filter_map(|(_, r)| match response::decode(&r) {
            Ok(response::Record::Started { request, .. }) => Some(request),
            _ => None,
        })
        .collect()
}

/// The holder is lost after its executor performed a `now` request and
/// before it answered. `now` is safe to perform again, so it wrote no start,
/// and the next holder's executor performs it again and answers it `ok`,
/// once.
#[tokio::test(flavor = "multi_thread")]
async fn a_now_request_whose_executor_was_lost_is_performed_again() {
    let Some(t) = test_felix().await else { return };
    t.submit(
        "faulty",
        &["--snapshot-every", "1000", "--effect", executor::NOW],
    )
    .await;
    let mut first = t.start_agent_with_faults("crash-after-effect-performed=1");
    let request = format!("request:{}::", executor::NOW);
    t.publish_all(INPUT, inputs(&["a", &request])).await;
    first.exited(Duration::from_secs(60)).await;
    assert!(answered(&t).await.is_empty(), "nothing was answered");
    assert!(
        started(&t).await.is_empty(),
        "now is performed with no start"
    );
    let before = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_micros() as u64;
    let _second = t.start_agent();
    t.publish_all(INPUT, inputs(&["b"])).await;
    produced(&t, OUTPUT, 4).await;
    let [request] = requests(&t).await[..] else {
        panic!("one request on the output stream")
    };
    assert_eq!(answered(&t).await, [request], "answered once");
    let payloads = payloads(&t).await;
    let prefix = answer_prefix(&request);
    let answer = payloads
        .iter()
        .find_map(|p| p.strip_prefix(&prefix))
        .unwrap_or_else(|| panic!("{request:?} is answered in {payloads:?}"));
    let hex = answer
        .strip_prefix("ok:")
        .unwrap_or_else(|| panic!("{answer} is ok"));
    let micros = u64::from_str_radix(hex, 16).expect("the time in hex");
    assert!(
        micros >= before,
        "{micros} is the time the next executor performed it"
    );
    diff_passes(&t, ID);
}

/// The holder is lost after a start for a request landed and before its
/// answer, as an older build's executor, which wrote a start even for
/// `now`, could be. The next holder's executor does not perform it again:
/// it answers it `unknown`, once.
#[tokio::test(flavor = "multi_thread")]
async fn a_started_request_whose_executor_was_lost_is_answered_unknown() {
    let Some(t) = test_felix().await else { return };
    t.submit(
        "faulty",
        &["--snapshot-every", "1000", "--effect", executor::NOW],
    )
    .await;
    let mut first = t.start_agent_with_faults("crash-after-effect-performed=1");
    let request = format!("request:{}::", executor::NOW);
    t.publish_all(INPUT, inputs(&["a", &request])).await;
    first.exited(Duration::from_secs(60)).await;
    assert!(answered(&t).await.is_empty(), "nothing was answered");
    let [request] = requests(&t).await[..] else {
        panic!("one request on the output stream")
    };
    // The start the first holder's executor would have written, were it
    // from a build that starts every kind.
    let resp = names::response_stream(ID);
    let epoch = t
        .read_all(&resp)
        .await
        .iter()
        .filter_map(|(_, r)| response::decode(r).ok())
        .map(|r| r.epoch())
        .max()
        .expect("the first holder's claim");
    t.publish_all(&resp, [response::encode_started(epoch, &request)])
        .await;
    let _second = t.start_agent();
    t.publish_all(INPUT, inputs(&["b"])).await;
    produced(&t, OUTPUT, 4).await;
    let want = format!("{}unknown", answer_prefix(&request));
    let payloads = payloads(&t).await;
    assert!(
        payloads == ["a", &want, "b"] || payloads == ["a", "b", &want],
        "{payloads:?}"
    );
    assert_eq!(answered(&t).await, [request], "answered once");
    diff_passes(&t, ID);
}

/// The holder is frozen after its executor's start for a request landed and
/// before it acted on the target. The next holder claims the response
/// stream, fences the target at its epoch and answers the request
/// `unknown`. When the frozen holder wakes and acts, the target refuses its
/// lower epoch: nothing acts twice, and nothing acts after the answer said
/// it might have (ninelives#261).
#[tokio::test(flavor = "multi_thread")]
async fn a_frozen_holder_cannot_act_on_a_target_after_the_next_holder_fences_it() {
    let Some(t) = test_felix().await else { return };
    let target = TestTarget::for_namespace(&t.settings.namespace);
    let _ = std::fs::remove_dir_all(target.dir());
    let domain = format!("{}/{ID}", t.settings.namespace);
    t.submit(
        "faulty",
        &["--snapshot-every", "1000", "--effect", TEST_ACTUATE],
    )
    .await;
    let frozen = t.start_agent_with_faults("test-target=1,freeze-after-effect-started=1");
    let request = format!("request:{TEST_ACTUATE}::");
    t.publish_all(INPUT, inputs(&["a", &request])).await;
    eventually("the freeze", Duration::from_secs(60), || async {
        frozen.stopped().then_some(())
    })
    .await;
    let (stale, _) = t.lease(ID).await.expect("the frozen node's lease");
    let [request] = started(&t).await[..] else {
        panic!("one start on the response stream")
    };
    assert!(answered(&t).await.is_empty(), "nothing was answered");
    // Its executor fenced the target on its claim and has not acted.
    let first = Entry::Fenced {
        domain: domain.clone(),
        epoch: stale.epoch,
    };
    assert_eq!(target.log().unwrap(), std::slice::from_ref(&first));

    let _next = t.start_agent_with_faults("test-target=1");
    eventually(
        "the next holder's answer",
        Duration::from_secs(60),
        || async { (answered(&t).await == [request]).then_some(()) },
    )
    .await;
    let (owner, _) = t.lease(ID).await.expect("the next owner's lease");
    assert!(owner.epoch > stale.epoch, "{owner:?} after {stale:?}");
    assert_eq!(
        target.log().unwrap(),
        [
            first,
            Entry::Fenced {
                domain: domain.clone(),
                epoch: owner.epoch
            }
        ],
        "the next holder fenced the target before it answered"
    );

    frozen.resume();
    let refused = eventually(
        "the frozen holder's attempt",
        Duration::from_secs(60),
        || async {
            target
                .log()
                .unwrap()
                .into_iter()
                .find(|e| matches!(e, Entry::Refused { .. }))
        },
    )
    .await;
    let Entry::Refused { epoch, at, .. } = refused else {
        unreachable!()
    };
    assert_eq!((epoch, at), (stale.epoch, owner.epoch));
    assert!(
        !target
            .log()
            .unwrap()
            .iter()
            .any(|e| matches!(e, Entry::Performed { .. })),
        "the target acted: {:?}",
        target.log()
    );

    t.publish_all(INPUT, inputs(&["b"])).await;
    produced(&t, OUTPUT, 4).await;
    let want = format!("{}unknown", answer_prefix(&request));
    let payloads = payloads(&t).await;
    assert!(
        payloads == ["a", &want, "b"] || payloads == ["a", "b", &want],
        "{payloads:?}"
    );
    assert_eq!(answered(&t).await, [request], "answered once");
    let (held, _) = t.lease(ID).await.expect("a live lease");
    assert_eq!(held.owner, owner.owner);
    diff_passes(&t, ID);
}

#[tokio::test(flavor = "multi_thread")]
async fn poison_fails_the_workload() {
    let Some(t) = test_felix().await else { return };
    t.submit("faulty", &[]).await;
    t.publish_all(INPUT, inputs(&["a", "poison", "b"])).await;
    let _agent = t.start_agent();
    let failure = t.failure().await;
    assert!(failure.contains("poison: asked to poison"), "{failure}");
    let records = t.read_all(OUTPUT).await;
    assert!(
        records
            .iter()
            .any(|(_, r)| matches!(output::decode(r), Ok(Record::Failure { .. }))),
        "no failure record"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_result_that_breaks_the_contract_fails_the_workload() {
    let Some(t) = test_felix().await else { return };
    let cases = [
        ("request", "request", "which the spec does not bind"),
        (
            "name",
            "named:Not-Valid::x",
            "which is not 1 to 64 characters",
        ),
        ("chunk", "big-chunk", "more than the 4194304 allowed"),
    ];
    let module = felixd_testkit::workload("faulty");
    let kind = StreamKind {
        replication_factor: common::replication_factor(),
    };
    for (id, _, _) in cases {
        let input = format!("in-{id}");
        ensure_stream(&t.settings, &input, kind).await.unwrap();
        let run = t.run(id, &module, &input, &["--snapshot-every", "1"]);
        assert!(run.success());
    }
    let _agent = t.start_agent();
    for (id, input, _) in cases {
        let stream = format!("in-{id}");
        t.publish_all(&stream, [input.as_bytes().to_vec()]).await;
    }
    for (id, _, want) in cases {
        let failure = t.failure_of(id).await;
        assert!(failure.contains(want), "{id}: {failure}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn addressed_outputs_land_with_their_name_and_key() {
    let Some(t) = test_felix().await else { return };
    let module = t.submit("faulty", &["--snapshot-every", "2"]).await;
    let steps = [
        "named:alerts:k1:hot",
        "named:out::cold",
        "split:ab",
        "named:out:k9:meta",
        "named:other::meta",
        "meta",
    ];
    let mut first = t.start_agent();
    t.publish_all(INPUT, inputs(&steps[..3])).await;
    produced(&t, OUTPUT, 4).await;
    first.kill();
    let _second = t.start_agent();
    t.publish_all(INPUT, inputs(&steps[3..])).await;
    assert_uninterrupted(&t, &module, steps.len() as u64).await;

    let found: Vec<(String, Option<Vec<u8>>, Vec<u8>)> = t
        .outputs(OUTPUT)
        .await
        .iter()
        .map(|(_, r)| {
            let (_, a) = output::decode(r).unwrap().output().unwrap();
            (
                a.name.to_owned(),
                a.key.map(<[u8]>::to_vec),
                a.payload.to_vec(),
            )
        })
        .collect();
    let want = |name: &str, key: Option<&[u8]>, payload: &[u8]| {
        (name.to_owned(), key.map(<[u8]>::to_vec), payload.to_vec())
    };
    assert_eq!(found[0], want("alerts", Some(b"k1"), b"hot"));
    assert_eq!(found[1], want("out", None, b"cold"));
    assert_eq!(found[2], want("out", None, b"a"));
    assert_eq!(found[4], want("out", Some(b"k9"), b"meta"));
    assert_eq!(found[5], want("other", None, b"meta"));
    diff_passes(&t, ID);

    // A workload reading this one's output gets only what is addressed to
    // `out`, as its key and payload.
    assert!(t.run("down", &module, OUTPUT, &[]).success());
    let down = names::output_stream("down");
    let upstream = t.read_all(OUTPUT).await;
    let addressed: Vec<(u64, Vec<u8>)> = upstream
        .iter()
        .filter(|(_, r)| matches!(output::addressed_to(r, "out"), Ok(Some(_))))
        .cloned()
        .collect();
    produced(&t, &down, addressed.len()).await;
    let got: Vec<Vec<u8>> = t.outputs(&down).await.into_iter().map(|r| r.1).collect();
    assert_eq!(got.len(), addressed.len());
    let stamps = read_stamped(&t, OUTPUT).await;
    let stamp_of = |offset: u64| {
        stamps
            .iter()
            .find(|r| r.offset == offset)
            .unwrap()
            .timestamp_micros
    };
    for (record, (offset, _)) in got.iter().zip(&addressed) {
        let (written, a) = output::decode(record).unwrap().output().unwrap();
        assert_eq!(written.header.input_offset, *offset);
        if a.payload.starts_with(b"wl.wl.out ") {
            let text = String::from_utf8(a.payload.to_vec()).unwrap();
            assert_eq!(
                text,
                format!("wl.wl.out 0 {offset} {} 6b39 6d657461", stamp_of(*offset))
            );
        }
    }
    let metas = got
        .iter()
        .filter(|r| {
            let (_, a) = output::decode(r).unwrap().output().unwrap();
            a.payload.starts_with(b"wl.wl.out ")
        })
        .count();
    assert_eq!(metas, 1, "only the `out` meta record reaches the reader");
    let (ok, report) = t.check(&["--id", "down", "--complete"]);
    assert!(ok, "{report}");
    diff_passes(&t, "down");
}

/// The kinds on the snapshot stream: `C` for a chunk, `M` for a manifest,
/// `R` for a rendering.
async fn snapshot_layout(t: &TestFelix) -> String {
    t.read_all(SNAPSHOTS)
        .await
        .iter()
        .map(|(_, r)| match snapshot::decode(r).unwrap() {
            snapshot::Record::Chunk { .. } => 'C',
            snapshot::Record::Manifest(_) => 'M',
            snapshot::Record::Whole(..) => 'W',
            snapshot::Record::Upgrade(_) => 'U',
            snapshot::Record::Rendering { .. } => 'R',
            snapshot::Record::Stamp { .. } => 'S',
        })
        .collect()
}

#[tokio::test(flavor = "multi_thread")]
async fn chunked_snapshots_write_only_changed_chunks_and_restore_identically() {
    let Some(t) = test_felix().await else { return };
    let module = t.submit("faulty", &["--snapshot-every", "1"]).await;
    let mut first = t.start_agent();
    t.publish_all(INPUT, inputs(&["chunks:4", "touch:1", "touch:1", "x"]))
        .await;
    eventually("four snapshots", Duration::from_secs(60), || async {
        (snapshot_layout(&t).await.matches('M').count() >= 4).then_some(())
    })
    .await;
    // Four new chunks, then one changed chunk twice, then none.
    assert_eq!(snapshot_layout(&t).await, "CCCCMCMCMM");
    first.kill();

    // The next owner restores the last manifest, whose chunks were written
    // by three different snapshots, and carries on from that state.
    let _second = t.start_agent();
    t.publish_all(INPUT, inputs(&["touch:1", "touch:3"])).await;
    assert_uninterrupted(&t, &module, 6).await;
    let touched: Vec<Vec<u8>> = t.outputs(OUTPUT).await.into_iter().map(|r| r.1).collect();
    let last = output::decode(&touched[touched.len() - 2]).unwrap();
    assert_eq!(last.output().unwrap().1.payload, b"3");
    let (ok, state) = t.replay(&[
        "--id",
        ID,
        "--to",
        &t.read_all(INPUT).await[5].0.to_string(),
    ]);
    assert!(ok, "{state}");
    assert_eq!(state, r#"{"chunks":[0,3,0,1]}"#);
    diff_passes(&t, ID);
}

/// A snapshot larger than one write goes out in several, a write's worth
/// at a time, and its manifest names chunks from all of them. The next
/// snapshot writes only the chunk that changed, and a new owner restores
/// the state whole.
#[tokio::test(flavor = "multi_thread")]
async fn a_snapshot_over_one_write_is_written_in_several_and_restores() {
    let Some(t) = test_felix().await else { return };
    let module = t.submit("faulty", &["--snapshot-every", "1"]).await;
    let mut first = t.start_agent();
    // Five chunks of 3 MiB: 15 MiB, which takes three writes.
    t.publish_all(INPUT, inputs(&["wide:5", "touch:2"])).await;
    eventually("two snapshots", Duration::from_secs(120), || async {
        (snapshot_layout(&t).await.matches('M').count() >= 2).then_some(())
    })
    .await;
    assert_eq!(snapshot_layout(&t).await, "CCCCCMCM");
    first.kill();

    let _second = t.start_agent();
    t.publish_all(INPUT, inputs(&["touch:2", "touch:4"])).await;
    assert_uninterrupted(&t, &module, 4).await;
    let touched: Vec<Vec<u8>> = t.outputs(OUTPUT).await.into_iter().map(|r| r.1).collect();
    let last = output::decode(&touched[touched.len() - 2]).unwrap();
    assert_eq!(last.output().unwrap().1.payload, b"2");
    diff_passes(&t, ID);
}

/// The first snapshot fits one write; the second, of five 3 MiB chunks,
/// takes three. A holder stopped after the second's first write leaves two
/// chunks with no manifest, which are inert, and the next owner resumes
/// from the first snapshot (#403).
#[tokio::test(flavor = "multi_thread")]
async fn a_crash_between_two_writes_of_one_snapshot_resumes_from_the_one_before() {
    let Some(t) = test_felix().await else { return };
    let module = t.submit("faulty", &["--snapshot-every", "1"]).await;
    t.publish_all(INPUT, inputs(&["chunks:2", "wide:5"])).await;
    let mut first = t.start_agent_with_faults("crash-after-snapshot-batch=1");
    assert!(!first.exited(Duration::from_secs(120)).await.success());
    assert_eq!(snapshot_layout(&t).await, "CCMCC");

    let _second = t.start_agent();
    t.publish_all(INPUT, inputs(&["touch:2"])).await;
    assert_uninterrupted(&t, &module, 3).await;
    assert!(
        snapshot_layout(&t).await.starts_with("CCMCCCCCCCM"),
        "{}",
        snapshot_layout(&t).await
    );
    diff_passes(&t, ID);
}

/// A holder frozen between two writes of one snapshot loses its lease. When
/// it wakes it writes nothing more: each write checks the fence first, and
/// the next owner's records are at the tail (#403).
#[tokio::test(flavor = "multi_thread")]
async fn a_holder_that_loses_its_lease_between_two_writes_of_one_snapshot_writes_no_more() {
    let Some(t) = test_felix().await else { return };
    let module = t.submit("faulty", &["--snapshot-every", "1"]).await;
    t.publish_all(INPUT, inputs(&["chunks:2", "wide:5"])).await;
    let frozen = t.start_node_with_ttl(
        "holder",
        "freeze-after-snapshot-batch=1",
        Duration::from_secs(30),
    );
    eventually("the freeze", Duration::from_secs(120), || async {
        frozen.stopped().then_some(())
    })
    .await;
    let (stale, version) = t.lease(ID).await.expect("the frozen node's lease");
    t.felix
        .cache_delete_if(names::LEASES, ID, version)
        .await
        .unwrap();
    let held = t.read_all(SNAPSHOTS).await.len();

    let _next = t.start_agent();
    t.publish_all(INPUT, inputs(&["touch:2"])).await;
    assert_uninterrupted(&t, &module, 3).await;
    frozen.resume();
    tokio::time::sleep(Duration::from_secs(5)).await;
    let after: Vec<u64> = t.read_all(SNAPSHOTS).await[held..]
        .iter()
        .map(|(_, r)| snapshot::decode(r).unwrap().epoch())
        .collect();
    assert!(
        after.iter().all(|&e| e > stale.epoch),
        "the frozen holder wrote at epoch {} after its lease ended: {after:?}",
        stale.epoch
    );
    diff_passes(&t, ID);
}

/// A record of the holder's own epoch lands at the tail between two writes
/// of a snapshot, as a stale write of its own would. The last write, with
/// the manifest, is refused at the moved tail and made again with the
/// manifest built for the offsets it then lands at, and a new owner
/// restores from it (#403).
#[tokio::test(flavor = "multi_thread")]
async fn a_write_refused_at_a_moved_tail_rebuilds_the_manifest_for_its_new_offsets() {
    let Some(t) = test_felix().await else { return };
    let module = t.submit("faulty", &["--snapshot-every", "1"]).await;
    t.publish_all(INPUT, inputs(&["chunks:2", "wide:5"])).await;
    let mut frozen = t.start_node_with_ttl(
        "holder",
        "freeze-after-snapshot-batch=2",
        Duration::from_secs(30),
    );
    eventually("the freeze", Duration::from_secs(120), || async {
        frozen.stopped().then_some(())
    })
    .await;
    assert_eq!(snapshot_layout(&t).await, "CCMCCCC");
    let (held, _) = t.lease(ID).await.expect("the frozen node's lease");
    let stray = b"not part of any snapshot";
    t.publish_all(
        SNAPSHOTS,
        [snapshot::encode_chunk(held.epoch, &[7; 32], stray)],
    )
    .await;
    frozen.resume();
    eventually(
        "the snapshot's manifest",
        Duration::from_secs(60),
        || async { (snapshot_layout(&t).await.matches('M').count() >= 2).then_some(()) },
    )
    .await;
    assert!(
        snapshot_layout(&t).await.starts_with("CCMCCCCCCM"),
        "{}",
        snapshot_layout(&t).await
    );
    frozen.kill();

    // A new owner restores the second snapshot, so it replays nothing
    // before the touch.
    let _next = t.start_agent();
    t.publish_all(INPUT, inputs(&["touch:2"])).await;
    assert_uninterrupted(&t, &module, 3).await;
    diff_passes(&t, ID);
}

/// What `felixd at` prints for workload `ID`, with `args`: whether it
/// succeeded, stdout and stderr.
fn at(t: &TestFelix, args: &[&str]) -> (bool, String, String) {
    let out = t
        .felixd(&["at", ID])
        .args(args)
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .output()
        .unwrap();
    (
        out.status.success(),
        String::from_utf8_lossy(&out.stdout).trim().to_owned(),
        String::from_utf8_lossy(&out.stderr).trim().to_owned(),
    )
}

#[tokio::test(flavor = "multi_thread")]
async fn a_rendered_snapshot_reads_as_replay_reaches_it_without_the_module() {
    let Some(t) = test_felix().await else { return };
    t.submit("faulty", &["--snapshot-every", "1", "--render"])
        .await;
    let _agent = t.start_agent();
    t.publish_all(INPUT, inputs(&["chunks:4", "touch:1", "touch:1", "x"]))
        .await;
    eventually("four snapshots", Duration::from_secs(60), || async {
        (snapshot_layout(&t).await.matches('M').count() >= 4).then_some(())
    })
    .await;
    // Each manifest has its rendering right after it, in the same write.
    assert_eq!(snapshot_layout(&t).await, "CCCCMRCMRCMRMR");
    let offsets: Vec<String> = t
        .read_all(INPUT)
        .await
        .iter()
        .map(|(offset, _)| offset.to_string())
        .collect();
    // The latest state, and the state as of the first input, read as a
    // replay to those inputs finds them.
    let (ok, latest, said) = at(&t, &[]);
    assert!(ok, "{said}");
    assert!(
        said.contains(&format!("after input {}", offsets[3])),
        "{said}"
    );
    let (ok, replayed) = t.replay(&["--id", ID, "--to", &offsets[3]]);
    assert!(ok, "{replayed}");
    assert_eq!(latest, replayed);
    let (ok, first, said) = at(&t, &["--to", &offsets[0]]);
    assert!(ok, "{said}");
    let (ok, replayed) = t.replay(&["--id", ID, "--to", &offsets[0]]);
    assert!(ok, "{replayed}");
    assert_eq!(first, replayed);
    assert_ne!(first, latest);
    diff_passes(&t, ID);
}

/// Now, as RFC 3339.
fn now() -> String {
    time::OffsetDateTime::now_utc()
        .format(&time::format_description::well_known::Rfc3339)
        .unwrap()
}

#[tokio::test(flavor = "multi_thread")]
async fn a_time_reads_the_state_after_the_inputs_appended_before_it() {
    let Some(t) = test_felix().await else { return };
    t.submit("faulty", &["--snapshot-every", "1", "--render"])
        .await;
    let _agent = t.start_agent();
    let before = now();
    tokio::time::sleep(Duration::from_millis(300)).await;
    t.publish_all(INPUT, inputs(&["chunks:4", "touch:1"])).await;
    eventually("two snapshots", Duration::from_secs(60), || async {
        (snapshot_layout(&t).await.matches('M').count() >= 2).then_some(())
    })
    .await;
    tokio::time::sleep(Duration::from_millis(300)).await;
    let between = now();
    tokio::time::sleep(Duration::from_millis(300)).await;
    t.publish_all(INPUT, inputs(&["touch:1", "x"])).await;
    eventually("four snapshots", Duration::from_secs(60), || async {
        (snapshot_layout(&t).await.matches('M').count() >= 4).then_some(())
    })
    .await;
    let offsets: Vec<String> = t
        .read_all(INPUT)
        .await
        .iter()
        .map(|(offset, _)| offset.to_string())
        .collect();
    // The state as of a time between the batches is that after the second
    // input, as a replay to that time rebuilds it.
    let (ok, then, said) = at(&t, &["--to", &between]);
    assert!(ok, "{said}");
    assert!(
        said.contains(&format!("after input {}", offsets[1])),
        "{said}"
    );
    let (ok, replayed) = t.replay(&["--id", ID, "--to", &between]);
    assert!(ok, "{replayed}");
    assert_eq!(then, replayed);
    let (ok, latest, said) = at(&t, &["--to", &now()]);
    assert!(ok, "{said}");
    assert_ne!(then, latest);
    // Before any input there is no state to read.
    let (ok, printed, said) = at(&t, &["--to", &before]);
    assert!(!ok);
    assert_eq!(printed, "");
    assert!(said.contains("appended before that time"), "{said}");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_workload_that_does_not_render_has_nothing_to_read_at() {
    let Some(t) = test_felix().await else { return };
    t.submit("faulty", &["--snapshot-every", "1"]).await;
    let _agent = t.start_agent();
    t.publish_all(INPUT, inputs(&["chunks:1"])).await;
    eventually("a snapshot", Duration::from_secs(60), || async {
        snapshot_layout(&t).await.contains('M').then_some(())
    })
    .await;
    assert!(!snapshot_layout(&t).await.contains('R'));
    let (ok, printed, said) = at(&t, &[]);
    assert!(!ok);
    assert_eq!(printed, "");
    assert!(said.contains("has no rendering"), "{said}");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_chunk_that_does_not_match_its_manifest_fails_the_workload() {
    let Some(t) = test_felix().await else { return };
    t.submit("counter", &[]).await;
    t.publish_all(INPUT, [vec![0]]).await;
    let input_offset = t.read_all(INPUT).await[0].0;
    let header = OutputHeader {
        input_offset,
        index: 0,
    };
    t.publish_all(OUTPUT, [output::encode(header, 1, &1u64.to_be_bytes())])
        .await;
    let state = 1u64.to_be_bytes();
    let at = t.felix.tail(SNAPSHOTS).await.unwrap();
    let chunk = snapshot::encode_chunk(1, &snapshot::sha256(&state), &state);
    let manifest = Manifest {
        taken: Taken {
            header: SnapshotHeader {
                input_offset,
                output_tail: t.read_all(OUTPUT).await[0].0 + 1,
                outstanding: 0,
                alarm: None,
            },
            epoch: 1,
        },
        chunks: vec![ChunkRef {
            sha256: snapshot::sha256(b"something else"),
            offset: at,
        }],
        abi: None,
        addresses: Vec::new(),
    };
    t.publish_if(
        SNAPSHOTS,
        vec![chunk, snapshot::encode_manifest(&manifest)],
        at,
    )
    .await;
    let _agent = t.start_agent();
    let failure = t.failure().await;
    assert!(failure.contains("does not have the hash"), "{failure}");
}

#[tokio::test(flavor = "multi_thread")]
async fn the_input_metadata_is_the_same_live_after_a_takeover_and_in_a_replay() {
    let Some(t) = test_felix().await else { return };
    let module = t.submit("faulty", &["--snapshot-every", "3"]).await;
    let mut first = t.start_agent();
    t.publish_all(INPUT, inputs(&["meta"; 5])).await;
    produced(&t, OUTPUT, 5).await;
    first.kill();
    let _second = t.start_agent();
    t.publish_all(INPUT, inputs(&["meta"; 5])).await;
    // Compares every output with one computed here from the input stream.
    assert_uninterrupted(&t, &module, 10).await;
    let input = read_stamped(&t, INPUT).await;
    let first_output = t.outputs(OUTPUT).await[0].1.clone();
    let (_, a) = output::decode(&first_output).unwrap().output().unwrap();
    assert_eq!(
        String::from_utf8(a.payload.to_vec()).unwrap(),
        format!(
            "{INPUT} 0 {} {} - 6d657461",
            input[0].offset, input[0].timestamp_micros
        )
    );
    diff_passes(&t, ID);
}

#[tokio::test(flavor = "multi_thread")]
async fn the_publisher_is_the_same_live_after_a_takeover_and_in_a_replay() {
    let Some(t) = test_felix().await else { return };
    let module = t.submit("faulty", &["--snapshot-every", "3"]).await;
    let mut first = t.start_agent();
    t.publish_all(INPUT, inputs(&["publisher"; 5])).await;
    produced(&t, OUTPUT, 5).await;
    first.kill();
    let _second = t.start_agent();
    t.publish_all(INPUT, inputs(&["publisher"; 5])).await;
    // Compares every output with one computed here from the stored records,
    // publisher included.
    assert_uninterrupted(&t, &module, 10).await;
    let input = read_stamped(&t, INPUT).await;
    let who = input[0]
        .publisher
        .clone()
        .expect("the broker recorded the publisher");
    assert!(!who.is_empty());
    for record in &input {
        assert_eq!(record.publisher.as_deref(), Some(who.as_str()));
    }
    let first_output = t.outputs(OUTPUT).await[0].1.clone();
    let (_, a) = output::decode(&first_output).unwrap().output().unwrap();
    assert_eq!(a.payload, who.as_bytes());
    diff_passes(&t, ID);
    let (ok, report) = t.check(&["--id", ID, "--complete"]);
    assert!(ok, "{report}");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_contract_01_module_is_refused_and_left_for_an_operator() {
    refused_and_left_for_an_operator(felixd_testkit::contract_01_component()).await;
}

/// A module of a contract this build does not know is left to an operator
/// too, never failed: a newer felixd may run it.
#[tokio::test(flavor = "multi_thread")]
async fn a_module_of_a_newer_contract_is_left_for_an_operator() {
    refused_and_left_for_an_operator(felixd_testkit::newer_contract_component()).await;
}

async fn refused_and_left_for_an_operator(old: Vec<u8>) {
    let Some(t) = test_felix().await else { return };
    // Another workload, so the caches exist and an agent has work it does.
    t.submit_as("other", "counter", &[]).await;
    let hash = module::hash(&old);
    assert!(!t.run(ID, &old, INPUT, &[]).success(), "felixd run took it");
    assert!(
        t.felix
            .cache_get(names::MODULES, &hash)
            .await
            .unwrap()
            .is_none()
    );
    assert!(
        t.felix
            .cache_get(names::WORKLOADS, ID)
            .await
            .unwrap()
            .is_none()
    );

    // A spec written some other way, as an older felixd would have.
    let kind = StreamKind {
        replication_factor: common::replication_factor(),
    };
    for stream in [OUTPUT, SNAPSHOTS] {
        ensure_stream(&t.settings, stream, kind).await.unwrap();
    }
    t.felix
        .cache_put(names::MODULES, &hash, Bytes::from(old))
        .await
        .unwrap();
    t.put_spec(&WorkloadSpec {
        reads_output: Default::default(),
        start_from: None,
        names: Default::default(),
        settings: Default::default(),
        owner: None,
        on: Default::default(),
        labels: Default::default(),
        render: false,
        module: hash,
        inputs: vec![INPUT.into()],
        output: OUTPUT.into(),
        snapshot_every: 1000,
        snapshot_every_ms: None,
        snapshot_every_fuel: None,
        keep_snapshots: None,
        archive_every: None,
        keep_archive: None,
        restart_intensity: None,
        change: None,
        upgrades: Vec::new(),
        state: WorkloadState::Running,
        group: None,
        limits: Limits::default(),
        failure: None,
        effects: Default::default(),
        skips: Default::default(),
        reads: 0,
        abi: None,
        record: None,
        view: None,
        answers: None,
    })
    .await;
    // Two nodes: one records it, and the other finds the record and skips it.
    let _agent = t.start_agent();
    let _other = t.start_agent();
    t.publish_all(INPUT, [vec![1]]).await;
    produced(&t, &names::output_stream("other"), 1).await;
    assert_eq!(
        t.needs_operator_recorded().await,
        OperatorReason::ModuleRefused
    );
    tokio::time::sleep(LEASE_TTL * 2).await;
    assert!(t.lease(ID).await.is_none(), "the refused workload is held");
    let record = t.spec().await.record.unwrap();
    assert_eq!(
        t.needs_operator().await,
        (vec![(record, OperatorReason::ModuleRefused)], 0),
        "not one needs-operator record and nothing else"
    );
    let spec = t.spec().await;
    assert_eq!(spec.state, WorkloadState::Running);
    assert_eq!(t.recorded_failure().await, None);
}

/// The module is not in the cache. Once that has lasted, the agent records
/// that the workload needs an operator instead of retrying, and only a spec
/// change makes it try again.
#[tokio::test(flavor = "multi_thread")]
async fn a_missing_module_is_recorded_until_the_spec_changes() {
    let Some(t) = test_felix().await else { return };
    // Another workload, so the caches exist.
    t.submit_as("other", "window", &[]).await;
    let counter = felixd_testkit::workload("counter");
    let hash = module::hash(&counter);
    let kind = StreamKind {
        replication_factor: common::replication_factor(),
    };
    for stream in [INPUT, OUTPUT, SNAPSHOTS] {
        ensure_stream(&t.settings, stream, kind).await.unwrap();
    }
    let spec = WorkloadSpec {
        reads_output: Default::default(),
        start_from: None,
        names: Default::default(),
        settings: Default::default(),
        owner: None,
        on: Default::default(),
        labels: Default::default(),
        render: false,
        module: hash.clone(),
        inputs: vec![INPUT.into()],
        output: OUTPUT.into(),
        snapshot_every: 1000,
        snapshot_every_ms: None,
        snapshot_every_fuel: None,
        keep_snapshots: None,
        archive_every: None,
        keep_archive: None,
        restart_intensity: None,
        change: None,
        upgrades: Vec::new(),
        state: WorkloadState::Running,
        group: None,
        limits: Limits::default(),
        failure: None,
        effects: Default::default(),
        skips: Default::default(),
        reads: 0,
        abi: None,
        record: None,
        view: None,
        answers: None,
    };
    t.put_spec(&spec).await;
    let _agent = t.start_agent();
    t.publish_all(INPUT, inputs(&["a"])).await;
    assert_eq!(
        t.needs_operator_recorded().await,
        OperatorReason::ModuleMissing
    );

    // The module turning up is not enough: the record stands for that spec.
    t.felix
        .cache_put(names::MODULES, &hash, Bytes::from(counter))
        .await
        .unwrap();
    tokio::time::sleep(LEASE_TTL * 2).await;
    assert!(
        t.outputs(OUTPUT).await.is_empty(),
        "it ran without a spec change"
    );
    let current = t.spec().await;
    assert_eq!(current.state, WorkloadState::Running);
    assert_eq!(t.recorded_failure().await, None);

    t.put_spec(&spec).await;
    produced(&t, OUTPUT, 1).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_snapshot_that_runs_out_of_fuel_is_skipped_and_the_workload_goes_on() {
    let Some(t) = test_felix().await else { return };
    // Each step fits in the fuel; a snapshot of 20,000 chunks does not.
    let module = t
        .submit(
            "faulty",
            &[
                "--snapshot-every",
                "1",
                "--fuel",
                "2000000",
                "--snapshot-fuel",
                "2000000",
            ],
        )
        .await;
    let mut first = t.start_agent();
    t.publish_all(INPUT, inputs(&["a"])).await;
    eventually("the first snapshot", Duration::from_secs(60), || async {
        snapshot_layout(&t).await.contains('M').then_some(())
    })
    .await;
    let before = snapshot_layout(&t).await;
    t.publish_all(INPUT, inputs(&["chunks:20000", "b", "c"]))
        .await;
    // "chunks" outputs nothing, so a, b and c make three.
    produced(&t, OUTPUT, 3).await;
    assert_eq!(snapshot_layout(&t).await, before, "a snapshot was written");
    let spec = t.spec().await;
    assert_eq!(spec.state, WorkloadState::Running);
    assert_eq!(t.recorded_failure().await, None);
    assert!(t.lease(ID).await.is_some(), "the workload is still held");

    // The next owner restores the older snapshot and replays from it.
    first.kill();
    let _second = t.start_agent();
    t.publish_all(INPUT, inputs(&["d"])).await;
    assert_uninterrupted(&t, &module, 5).await;
    assert_eq!(snapshot_layout(&t).await, before);
    diff_passes(&t, ID);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_restore_that_runs_out_of_fuel_is_left_for_an_operator() {
    let Some(t) = test_felix().await else { return };
    t.submit("faulty", &["--snapshot-every", "1"]).await;
    let mut first = t.start_agent();
    t.publish_all(INPUT, inputs(&["chunks:20000", "x"])).await;
    eventually("two snapshots", Duration::from_secs(60), || async {
        (snapshot_layout(&t).await.matches('M').count() >= 2).then_some(())
    })
    .await;
    first.kill();
    let outputs = t.outputs(OUTPUT).await.len();

    let mut spec = t.spec().await;
    spec.limits.snapshot_fuel = 2_000_000;
    t.put_spec(&spec).await;
    let _second = t.start_agent();
    t.publish_all(INPUT, inputs(&["y"])).await;
    // The second agent claims only after the first one's lease has expired
    // and its own claim delay has passed, so wait for the record, not a
    // fixed time.
    assert_eq!(
        t.needs_operator_recorded().await,
        OperatorReason::RestoreFuel
    );
    eventually("the lease released", Duration::from_secs(30), || async {
        t.lease(ID).await.is_none().then_some(())
    })
    .await;
    let records = t.read_all(OUTPUT).await.len();
    tokio::time::sleep(LEASE_TTL * 2).await;
    assert!(t.lease(ID).await.is_none(), "the workload was held again");
    assert_eq!(
        t.read_all(OUTPUT).await.len(),
        records,
        "a node claimed it again or recorded it twice"
    );
    assert_eq!(
        t.outputs(OUTPUT).await.len(),
        outputs,
        "something was written"
    );
    let spec = t.spec().await;
    assert_eq!(spec.state, WorkloadState::Running);
    assert_eq!(t.recorded_failure().await, None);
}

/// The `.out` offsets of the effect requests Felix still holds.
async fn request_offsets(t: &TestFelix) -> Vec<(u64, EffectId)> {
    t.read_readable(OUTPUT)
        .await
        .into_iter()
        .filter_map(|(offset, r)| match output::decode(&r) {
            Ok(Record::Request(written, _)) => Some((
                offset,
                EffectId {
                    header: written.header,
                    epoch: written.epoch,
                },
            )),
            _ => None,
        })
        .collect()
}

/// The executor is stuck on the second request it would perform while its
/// holder snapshots and trims well past it. `.out` is deleted, but not past
/// that request, so the next holder's executor still finds it and answers it.
#[tokio::test(flavor = "multi_thread")]
async fn out_is_kept_from_a_request_the_executor_has_not_answered() {
    let Some(t) = test_felix().await else { return };
    t.submit(
        "faulty",
        &[
            "--snapshot-every",
            "2",
            "--keep-snapshots",
            "1",
            "--effect",
            "felixd:http/fetch@0.1.0",
        ],
    )
    .await;
    let mut first =
        t.start_agent_with_faults("hold-effect=2,skip-shared-deletion=0,claim-any-effects=1");
    t.publish_all(INPUT, inputs(&["request", "request"])).await;
    // The first is answered, and `.out` may already be deleted past it. The
    // second is never answered by this holder.
    let (stuck, request) = eventually(
        "one request answered and the other held",
        Duration::from_secs(60),
        || async {
            let answers = answered(&t).await;
            let readable = request_offsets(&t).await;
            let asked: HashSet<EffectId> = answers
                .iter()
                .chain(readable.iter().map(|(_, request)| request))
                .copied()
                .collect();
            let waiting: Vec<_> = readable
                .into_iter()
                .filter(|(_, request)| !answers.contains(request))
                .collect();
            (asked.len() == 2 && waiting.len() == 1).then(|| waiting[0])
        },
    )
    .await;
    let rest: Vec<String> = (0..12).map(|i| format!("b{i}")).collect();
    let rest: Vec<&str> = rest.iter().map(String::as_str).collect();
    t.publish_all(INPUT, inputs(&rest)).await;
    // Every input stepped, and `.out` deleted from its head. It is read only
    // from where Felix still holds it.
    eventually(
        "the last output, with `.out` deleted",
        Duration::from_secs(60),
        || async {
            let last = t.read_readable(OUTPUT).await.iter().any(|(_, r)| {
                matches!(output::decode(r), Ok(Record::Output(_, a)) if a.payload == b"b11")
            });
            (last && t.readable_from(OUTPUT).await > 0).then_some(())
        },
    )
    .await;
    assert!(
        t.readable_from(OUTPUT).await <= stuck,
        "`.out` was deleted past the request at {stuck} that is not answered"
    );
    assert!(!answered(&t).await.contains(&request));

    first.kill();
    let _second = t.start_agent_with_faults("skip-shared-deletion=0,claim-any-effects=1");
    eventually(
        "the next holder to answer it",
        Duration::from_secs(60),
        || async { answered(&t).await.contains(&request).then_some(()) },
    )
    .await;
}

/// The holder deletes `.resp` from its head once `.out` no longer holds the
/// requests its records are about. The next holder's executor reads both
/// from their heads: it answers a new request and performs none again.
#[tokio::test(flavor = "multi_thread")]
async fn resp_is_deleted_below_the_requests_out_no_longer_holds() {
    let Some(t) = test_felix().await else { return };
    t.submit(
        "faulty",
        &[
            "--snapshot-every",
            "2",
            "--keep-snapshots",
            "1",
            "--effect",
            executor::NOW,
        ],
    )
    .await;
    let resp = names::response_stream(ID);
    let request = format!("request:{}::", executor::NOW);
    let mut first = t.start_agent_with_faults("skip-shared-deletion=0");
    let mut batch = Vec::new();
    for filler in ["a", "b", "c", "d", "e", "f"] {
        batch.push(request.as_str());
        batch.push(filler);
    }
    t.publish_all(INPUT, inputs(&batch)).await;
    eventually(
        "`.resp` deleted from its head",
        Duration::from_secs(60),
        || async { (t.readable_from(&resp).await > 0).then_some(()) },
    )
    .await;

    first.kill();
    let _second = t.start_agent_with_faults("skip-shared-deletion=0");
    t.publish_all(INPUT, inputs(&[&request, "g"])).await;
    // The new request's header is past every earlier one, and the second
    // holder wrote it. Its executor claims `.resp` from the head, finds what
    // is still answered there, and answers it.
    eventually(
        "the next holder to answer the new request",
        Duration::from_secs(60),
        || async { answered(&t).await.iter().any(|r| r.epoch > 1).then_some(()) },
    )
    .await;
    let answers = answered(&t).await;
    let distinct: HashSet<&EffectId> = answers.iter().collect();
    assert_eq!(
        distinct.len(),
        answers.len(),
        "a request answered twice: {answers:?}"
    );
    assert_eq!(
        answers.iter().filter(|r| r.epoch > 1).count(),
        1,
        "only the new request is the second holder's: {answers:?}"
    );
    assert!(t.readable_from(&resp).await > 0);
}
