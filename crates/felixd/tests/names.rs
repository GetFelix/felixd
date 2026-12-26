//! Names end to end (#454): a workload is told only its own names, its spec
//! binds them, and they are bound to something else at an input as a module
//! changes, on every node that resumes it and in every replay. A name the
//! spec does not have fails the workload at the same input everywhere.
//!
//! Needs a Felix broker; see `common`.

mod common;

use std::path::PathBuf;
use std::process::Stdio;
use std::sync::Arc;
use std::time::Duration;

use common::{ID, LEASE_TTL, OUTPUT, TestFelix, eventually, replication_factor, test_felix};
use felixd_agent::admin::{StreamKind, ensure_stream};
use felixd_core::output::{self, Record};
use felixd_core::service::{Perform, Reply};
use felixd_core::{module, names, snapshot};
use felixd_service::{Settled, Target};

const KIND: &str = "test:svc/act@0.1.0";
/// The workload's own input, which `felixd run` makes.
const INPUT: &str = "wl.wl.in";
const SOON: Duration = Duration::from_secs(60);

/// Answers each call with its target and body.
struct Echo;

impl Target for Echo {
    fn fence(&self, _: &str, _: &str, _: u64) -> std::io::Result<Result<(), u64>> {
        Ok(Ok(()))
    }

    fn perform(&self, call: &Perform) -> Reply {
        let mut said = call.target.clone().unwrap_or_default().into_bytes();
        said.extend(b" got ");
        said.extend(&call.body);
        Reply::Ok(said)
    }

    fn settle(&self, _: &str, _: &str, _: &str, _: u64) -> std::io::Result<Settled> {
        Ok(Settled::NeverStarted)
    }
}

fn dir(t: &TestFelix) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("felixd-{}", t.settings.namespace));
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

/// A names file binding `in` to the input and `service` to `target`.
fn bound_to(t: &TestFelix, target: &str) -> String {
    let path = dir(t).join(format!("{}.json", module::hash(target.as_bytes())));
    let names = serde_json::json!({
        "in": {"read": INPUT, "from": "/app/desk/in"},
        "service": {"ask": {"kind": KIND, "target": target}},
    });
    std::fs::write(&path, names.to_string()).unwrap();
    path.to_str().unwrap().to_owned()
}

/// What `felixd run` with `args` did: whether it succeeded, and what it said.
fn run(t: &TestFelix, module: Option<&[u8]>, args: &[&str]) -> (bool, String) {
    let replicas = replication_factor().to_string();
    let mut command = t.felixd(&["run", "--id", ID, "--replication-factor", &replicas]);
    command.args(args);
    if let Some(module) = module {
        let path = dir(t).join(format!("{}.wasm", module::hash(module)));
        std::fs::write(&path, module).unwrap();
        command.arg(path);
    }
    let command = command.stdout(Stdio::piped()).stderr(Stdio::piped());
    let out = command.output().unwrap();
    let said = String::from_utf8_lossy(&[out.stdout, out.stderr].concat()).into_owned();
    (out.status.success(), said)
}

fn agent(t: &TestFelix, node: &str) -> common::Agent {
    let socket = dir(t).join(format!("{node}.sock"));
    let listener = tokio::net::UnixListener::bind(&socket).unwrap();
    let uid = rustix::process::getuid().as_raw();
    tokio::spawn(felixd_service::serve(listener, uid, Arc::new(Echo)));
    let service = format!("{KIND}={}", socket.display());
    t.start_node_with_args(node, "", LEASE_TTL, &["--executor-service", &service])
}

/// Each output as `name key payload`, once there are `count`.
async fn outputs(t: &TestFelix, count: usize) -> Vec<String> {
    let text = |bytes: &[u8]| String::from_utf8_lossy(bytes).into_owned();
    eventually("the outputs", SOON, || async {
        let found: Vec<String> = t
            .outputs(OUTPUT)
            .await
            .iter()
            .filter_map(|(_, record)| match output::decode(record) {
                Ok(Record::Output(_, out)) => Some(format!(
                    "{} {} {}",
                    out.name,
                    text(out.key.unwrap_or_default()),
                    text(out.payload)
                )),
                _ => None,
            })
            .collect();
        (found.len() >= count).then_some(found)
    })
    .await
}

fn payloads(payloads: &[&str]) -> Vec<Vec<u8>> {
    payloads.iter().map(|p| p.as_bytes().to_vec()).collect()
}

#[tokio::test(flavor = "multi_thread")]
async fn a_name_is_bound_to_something_else_at_the_input_the_spec_says() {
    let Some(t) = test_felix().await else { return };
    let relay = felixd_testkit::workload("relay");
    let old = bound_to(&t, "https://old.example/v1/");
    let new = bound_to(&t, "https://new.example/");

    // Refused before anything is on record.
    let counter = felixd_testkit::workload("counter");
    let (ok, said) = run(&t, Some(&counter), &["--names", &old]);
    assert!(!ok && said.contains("which takes none"), "{said}");
    let (ok, said) = run(&t, Some(&relay), &["--input", INPUT]);
    assert!(!ok && said.contains("the spec has no names"), "{said}");
    let (ok, said) = run(&t, Some(&relay), &["--names", &old, "--effect", KIND]);
    assert!(!ok && said.contains("cannot be used with"), "{said}");
    let everything = bound_to(&t, "https://");
    let (ok, said) = run(&t, Some(&relay), &["--names", &everything]);
    assert!(!ok && said.contains("https://"), "{said}");

    let args = &["--names", &old, "--snapshot-every", "5"];
    let (ok, said) = run(&t, Some(&relay), args);
    assert!(ok, "{said}");
    let spec = t.spec().await;
    assert_eq!(
        (&spec.inputs[..], spec.effects.is_empty()),
        (&[INPUT.to_owned()][..], true)
    );
    let merge = t.first_offset(&names::merge_stream(ID)).await;
    let mut first = agent(&t, "names-one");
    t.publish_all(INPUT, payloads(&["hello", "ask orders/7 {}"]))
        .await;
    let mut said_all = vec![
        "read in hello".to_owned(),
        "answer ok https://old.example/v1/orders/7 got {}".to_owned(),
    ];
    assert_eq!(outputs(&t, 2).await, said_all);
    let listed = ps(&t);
    assert!(
        listed.contains(&format!("{ID}: in reads {INPUT} (from /app/desk/in)")),
        "{listed}"
    );
    assert!(
        listed.contains(&format!(
            "{ID}: service asks {KIND} on https://old.example/v1/"
        )),
        "{listed}"
    );

    // The inputs so far ran under the old binding, so another one needs an
    // input to start at: a step of the merge log, since answers are merged in.
    let (ok, said) = run(&t, Some(&relay), &["--names", &new]);
    assert!(!ok && said.contains("began with other names"), "{said}");
    let at = (merge + 12).to_string();
    let args = &["--names", &old, "--upgrade-at", &at];
    let (ok, said) = run(&t, None, args);
    assert!(!ok && said.contains("already runs module"), "{said}");
    let (ok, said) = run(&t, None, &["--names", &new, "--upgrade-at", &at]);
    assert!(ok, "{said}");
    let spec = t.spec().await;
    assert_eq!(spec.upgrades[0].module, module::hash(&relay));
    assert_eq!(spec.snapshot_every, 5);

    // Three steps so far. Eight more, two of them an ask and its answer, are
    // still before the change.
    t.publish_all(INPUT, payloads(&["ask a -"])).await;
    said_all.push("answer ok https://old.example/v1/a got -".to_owned());
    assert_eq!(outputs(&t, 3).await, said_all);
    let more: Vec<String> = (0..10).map(|n| format!("more {n}")).collect();
    let more: Vec<&str> = more.iter().map(String::as_str).collect();
    t.publish_all(INPUT, payloads(&more)).await;
    said_all.extend(more.iter().map(|n| format!("read in {n}")));
    assert_eq!(outputs(&t, 13).await, said_all);
    t.publish_all(INPUT, payloads(&["ask b -"])).await;
    said_all.push("answer ok https://new.example/b got -".to_owned());
    assert_eq!(outputs(&t, 14).await, said_all);

    // Another node resumes on the names in force, and every replay looks each
    // input's name up in its own binding.
    first.kill();
    let _second = agent(&t, "names-two");
    t.publish_all(INPUT, payloads(&["ask c -"])).await;
    said_all.push("answer ok https://new.example/c got -".to_owned());
    assert_eq!(outputs(&t, 15).await, said_all);
    let (ok, report) = t.check(&["--id", ID, "--complete"]);
    assert!(ok, "felixd check found problems:\n{report}");
    let (ok, report) = t.replay(&["--id", ID, "--diff"]);
    assert!(ok && report.contains("match"), "{report}");
    // Which requests would have gone somewhere else, had it started so.
    let (ok, report) = t.replay(&["--id", ID, "--what-if", "--names", &new]);
    assert!(
        ok && report.contains("https://new.example/orders/7"),
        "{report}"
    );
    assert!(
        report.contains("https://old.example/v1/orders/7"),
        "{report}"
    );
    let (ok, report) = t.replay(&["--id", ID, "--diff", "--names", &old]);
    assert!(!ok && report.contains("first divergence"), "{report}");
}

/// A name the spec does not have, and a path out of its target, fail the
/// workload at that input on whichever node runs it, and in a replay. The
/// service is asked nothing.
#[tokio::test(flavor = "multi_thread")]
async fn what_no_name_covers_fails_the_workload_the_same_everywhere() {
    for (payload, why) in [
        ("ask@other x", "not one of the workload's names"),
        ("ask %2e%2e/admin", "not a path below its target"),
    ] {
        let Some(t) = test_felix().await else { return };
        let relay = felixd_testkit::workload("relay");
        let names = bound_to(&t, "https://a.example/v1/");
        let (ok, said) = run(&t, Some(&relay), &["--names", &names]);
        assert!(ok, "{said}");
        let _node = agent(&t, "names-poison");
        t.publish_all(INPUT, payloads(&["hello", payload, "after"]))
            .await;
        let failure = t.failure().await;
        assert!(failure.contains(why), "{failure}");
        assert_eq!(outputs(&t, 1).await, ["read in hello"]);
        let last = t.felix.tail(&names::merge_stream(ID)).await.unwrap() - 1;
        let mut replay = t.felixd(&["replay", "--id", ID, "--to", &last.to_string()]);
        let out = replay.stderr(Stdio::piped()).output().unwrap();
        let report = String::from_utf8_lossy(&out.stderr);
        assert!(!out.status.success() && report.contains(why), "{report}");
        let resp = t.read_readable(&names::response_stream(ID)).await;
        assert!(
            resp.iter()
                .all(|(_, r)| !String::from_utf8_lossy(r).contains("a.example"))
        );
    }
}

/// The alarm in force in the newest snapshot that has stepped input `to`
/// or past it, once there is one.
async fn alarm_at_snapshot(t: &TestFelix, to: u64) -> Option<felixd_core::alarm::Alarm> {
    eventually("a snapshot", SOON, || async {
        t.read_all(&names::snapshot_stream(ID))
            .await
            .iter()
            .filter_map(|(_, r)| snapshot::decode(r).ok()?.taken())
            .rfind(|taken| taken.header.input_offset >= to)
            .map(|taken| taken.header.alarm)
    })
    .await
}

/// An alarm set through a name ends at an upgrade whose names no longer
/// bind the alarm's kind: the holder carries none on, and `check` and a
/// replay agree (#456).
#[tokio::test(flavor = "multi_thread")]
async fn an_alarm_ends_when_the_names_drop_its_kind() {
    let Some(t) = test_felix().await else { return };
    let relay = felixd_testkit::workload("relay");
    let names = |file: &str, kind: &str| {
        let path = dir(&t).join(format!("{file}.json"));
        let names = serde_json::json!({
            "in": {"read": INPUT},
            "service": {"ask": {"kind": kind}},
        });
        std::fs::write(&path, names.to_string()).unwrap();
        path.to_str().unwrap().to_owned()
    };
    let alarmed = names("alarmed", felixd_core::alarm::KIND);
    let plain = names("plain", "felixd:time/now@0.1.0");
    let args = ["--names", &alarmed, "--snapshot-every", "1"];
    let (ok, said) = run(&t, Some(&relay), &args);
    assert!(ok, "{said}");
    assert_eq!(
        t.spec().await.reads_needed().map(|(level, _)| level),
        Some(felixd_core::alarm::READS)
    );
    let _node = t.start_agent();
    // Due in 2032, so it never fires here: eight bytes `relay` can send as
    // text.
    let due: u64 = 0x0007_0000_0000_0000;
    let body = String::from_utf8(due.to_be_bytes().to_vec()).unwrap();
    t.publish_all(INPUT, vec![format!("ask - {body}").into_bytes()])
        .await;
    t.publish_all(INPUT, payloads(&["hello"])).await;
    assert_eq!(outputs(&t, 1).await, ["read in hello"]);
    let merge = names::merge_stream(ID);
    let alarm = alarm_at_snapshot(&t, 0).await;
    assert_eq!(alarm.map(|a| a.due), Some(due), "set by the name");

    let at = t.felix.tail(&merge).await.unwrap();
    let upgrade = ["--names", &plain, "--upgrade-at", &at.to_string()];
    let (ok, said) = run(&t, None, &upgrade);
    assert!(ok, "{said}");
    t.publish_all(INPUT, payloads(&["after"])).await;
    assert_eq!(outputs(&t, 2).await, ["read in hello", "read in after"]);
    assert_eq!(
        alarm_at_snapshot(&t, at).await,
        None,
        "ended at the upgrade"
    );
    let (ok, report) = t.check(&["--id", ID, "--complete"]);
    assert!(ok, "felixd check found problems:\n{report}");
    let (ok, report) = t.replay(&["--id", ID, "--diff"]);
    assert!(ok && report.contains("match"), "{report}");
}

/// What `felixd ps` prints of the workload.
fn ps(t: &TestFelix) -> String {
    let mut command = t.felixd(&["ps", "--id", ID]);
    let out = command.stdout(Stdio::piped()).output().unwrap();
    assert!(out.status.success());
    String::from_utf8_lossy(&out.stdout).into_owned()
}

/// The library's `join`: what the slower stream said before a holder died is
/// still known to the one after it, and a replay joins the same pairs.
#[tokio::test(flavor = "multi_thread")]
async fn a_join_carries_on_with_what_it_knew() {
    const PRODUCTS: &str = "products";
    let Some(t) = test_felix().await else { return };
    let kind = StreamKind {
        replication_factor: replication_factor(),
    };
    ensure_stream(&t.settings, PRODUCTS, kind).await.unwrap();
    let names = dir(&t).join("join.json");
    let both = serde_json::json!({"in": {"read": INPUT}, "reference": {"read": PRODUCTS}});
    std::fs::write(&names, both.to_string()).unwrap();
    let join = felixd_testkit::workload("join");
    let args = [
        &["--names", names.to_str().unwrap(), "--snapshot-every", "2"][..],
        &["--set", "key=/sku", "--set", "missing=drop"],
    ];
    let (ok, said) = run(&t, Some(&join), &args.concat());
    assert!(ok, "{said}");

    let mut first = agent(&t, "join-one");
    t.publish_all(PRODUCTS, payloads(&[r#"{"sku":"a","name":"tea"}"#]))
        .await;
    // The holder decides which of the two streams it reads first, so one of
    // these may still come too early.
    let joined = r#"out a {"reference":{"name":"tea","sku":"a"},"sku":"a"}"#;
    eventually("a joined record", SOON, || async {
        t.publish_all(INPUT, payloads(&[r#"{"sku":"a"}"#])).await;
        let found = t.outputs(OUTPUT).await.iter().any(|(_, record)| {
            matches!(output::decode(record), Ok(Record::Output(_, out)) if out.name == "out")
        });
        found.then_some(())
    })
    .await;
    first.kill();
    let _second = agent(&t, "join-two");
    t.publish_all(INPUT, payloads(&[r#"{"sku":"a","last":true}"#]))
        .await;
    let last = r#"out a {"last":true,"reference":{"name":"tea","sku":"a"},"sku":"a"}"#;
    let all = eventually("the last sale", SOON, || async {
        let all = outputs(&t, 1).await;
        all.iter().any(|said| said == last).then_some(all)
    })
    .await;
    assert_eq!(all[0], joined);
    let (ok, report) = t.check(&["--id", ID, "--complete"]);
    assert!(ok, "felixd check found problems:\n{report}");
    let (ok, report) = t.replay(&["--id", ID, "--diff"]);
    assert!(ok && report.contains("match"), "{report}");
}
