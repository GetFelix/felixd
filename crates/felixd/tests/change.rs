//! `--upgrade-at next` end to end: the holder stops at the next input, tries the
//! change on the state it has and says where it can start, and the workload runs
//! on from there with it, or as it was.
//!
//! Needs a Felix broker; see `common`.

mod common;

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::process::{Command, Stdio};
use std::time::Duration;

use common::{ID, OUTPUT, TestFelix, eventually};
use common::{replication_factor, test_felix};
use felixd_agent::admin::{StreamKind, ensure_stream};
use felixd_core::guest_settings::GuestSettings;
use felixd_core::spec::{ChangeFact, ChangeFound, NextChange};
use felixd_core::{alarm, module, names, output, response};

/// The workload's own input stream, made with it.
const INPUT: &str = "wl.wl.in";

fn reading(value: u64) -> Vec<u8> {
    format!(r#"{{"value":{value}}}"#).into_bytes()
}

/// `felixd run` for the test's workload, with `args`.
fn run(t: &TestFelix, args: &[&str]) -> Command {
    let replicas = replication_factor().to_string();
    let mut command = t.felixd(&["run", "--id", ID, "--input", INPUT]);
    command
        .args(["--replication-factor", &replicas])
        .args(args)
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    command
}

/// Whether it succeeded, and all it said.
fn said(mut command: Command) -> (bool, String) {
    let out = command.output().unwrap();
    let text = [out.stdout, out.stderr].concat();
    (
        out.status.success(),
        String::from_utf8_lossy(&text).trim().to_owned(),
    )
}

fn threshold(t: &TestFelix) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("felixd-{}", t.settings.namespace));
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join("threshold.wasm");
    std::fs::write(&path, felixd_testkit::workload("threshold")).unwrap();
    path
}

/// Each alert's state and value, with the input it came of, once there are
/// `count`.
async fn alerts(t: &TestFelix, count: usize) -> Vec<(u64, String)> {
    let found = eventually("the alerts", Duration::from_secs(60), || async {
        let found = t.outputs(OUTPUT).await;
        (found.len() >= count).then_some(found)
    })
    .await;
    found
        .iter()
        .map(|(_, record)| {
            let (header, out) = output::decode(record).unwrap().output().unwrap();
            let alert: serde_json::Value = serde_json::from_slice(out.payload).unwrap();
            let state = alert["state"].as_str().unwrap();
            (
                header.header.input_offset,
                format!("{state} {}", alert["value"]),
            )
        })
        .collect()
}

/// Nothing is on its way when the limit changes, and the workload is taken up
/// again right where it was. Before the first input there is nothing to carry
/// over, and the settings are the ones it begins with.
#[tokio::test(flavor = "multi_thread")]
async fn a_limit_changes_now_with_no_input_on_its_way() {
    let Some(t) = test_felix().await else { return };
    let file = threshold(&t);
    let mut first = run(&t, &["--set", "above=80", "--snapshot-every", "5"]);
    first.arg(&file);
    let (ok, text) = said(first);
    assert!(ok, "{text}");
    let next = ["--upgrade-at", "next"];

    // No node runs it, so nobody can say where.
    let (ok, text) = said(run(
        &t,
        &[&next[..], &["--set", "above=90", "--wait-secs", "2"]].concat(),
    ));
    assert!(!ok && text.contains("so it was taken back"), "{text}");
    let spec = t.spec().await;
    assert_eq!((spec.change, spec.upgrades.len()), (None, 0));
    assert_eq!(spec.settings.get("above"), Some("80"));

    let mut agent = t.start_agent();
    let (ok, text) = said(run(&t, &[&next[..], &["--set", "above=70"]].concat()));
    assert!(ok && text.ends_with("from input 0"), "{text}");
    let spec = t.spec().await;
    assert_eq!(spec.settings_at(0).get("above"), Some("70"));
    // What the run did not name stays.
    assert_eq!((spec.snapshot_every, spec.upgrades[0].at), (5, 0));

    t.publish_all(INPUT, [75, 60, 75].map(reading)).await;
    let last = alerts(&t, 3).await.last().unwrap().0;
    for (set, why) in [
        ("above=70", "already runs module"),
        ("above=hot", "is a number"),
    ] {
        let (ok, text) = said(run(&t, &[&next[..], &["--set", set]].concat()));
        assert!(!ok && text.contains(why), "{text}");
    }
    // A slip of the hand, put right before anything came in.
    let from = last + 1;
    for above in ["above=9", "above=90"] {
        let (ok, text) = said(run(&t, &[&next[..], &["--set", above]].concat()));
        assert!(
            ok && text.ends_with(&format!("from input {from}")),
            "{text}"
        );
    }
    let spec = t.spec().await;
    let ats: Vec<u64> = spec.upgrades.iter().map(|u| u.at).collect();
    assert_eq!((spec.change, ats), (None, vec![0, from, from]));

    // 75 was over the limit before and is back under the new one.
    t.publish_all(INPUT, [75, 85, 95].map(reading)).await;
    let after = alerts(&t, 5).await;
    assert_eq!(
        after[3..],
        [
            (from, "ok 75.0".to_owned()),
            (from + 2, "alert 95.0".to_owned())
        ]
    );
    agent.kill();
    let (ok, report) = t.check(&["--id", ID, "--complete"]);
    assert!(ok, "felixd check found problems:\n{report}");
    let (ok, report) = t.replay(&["--id", ID, "--diff"]);
    assert!(ok && report.contains("5 outputs match"), "{report}");
}

/// Records keep coming, several nodes run it, and its holder dies while the
/// change waits. Every input still runs once, each under the limit of its place.
#[tokio::test(flavor = "multi_thread")]
async fn limits_change_while_records_flow_and_a_holder_dies() {
    let Some(t) = test_felix().await else { return };
    let file = threshold(&t);
    let mut first = run(&t, &["--set", "above=0", "--snapshot-every", "7"]);
    first.arg(&file);
    let (ok, text) = said(first);
    assert!(ok, "{text}");
    let mut agent = t.start_agent();

    // Over 0 and not over 1000, by turns, so every input writes one alert.
    let turns = |i: u64| reading(if i.is_multiple_of(2) { 1_000 } else { 0 });
    let total = 400_u64;
    let flow = async {
        for i in 0..total {
            t.publish_all(INPUT, [turns(i)]).await;
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    };
    let changes = async {
        alerts(&t, 20).await;
        let mut froms = Vec::new();
        for above in ["above=500", "above=999"] {
            let command = run(&t, &["--upgrade-at", "next", "--set", above]);
            if above == "above=999" {
                // Nobody holds it when the change is asked for.
                agent.kill();
            }
            let asked = tokio::task::spawn_blocking(move || said(command));
            let next = (above == "above=999").then(|| t.start_agent());
            let (ok, text) = asked.await.unwrap();
            assert!(ok, "{text}");
            let from: u64 = text.trim().rsplit(' ').next().unwrap().parse().unwrap();
            froms.push(from);
            if let Some(next) = next {
                agent = next;
            }
            tokio::time::sleep(Duration::from_secs(1)).await;
        }
        froms
    };
    let ((), froms) = tokio::join!(flow, changes);
    let found = alerts(&t, usize::try_from(total).unwrap()).await;
    let inputs: Vec<u64> = found.iter().map(|(input, _)| *input).collect();
    let all: Vec<u64> = (inputs[0]..inputs[0] + total).collect();
    assert_eq!(inputs, all, "every input ran once");
    let spec = t.spec().await;
    let ats: Vec<u64> = spec.upgrades.iter().map(|u| u.at).collect();
    assert_eq!(ats, froms);
    agent.kill();
    let (ok, report) = t.check(&["--id", ID, "--complete"]);
    assert!(ok, "felixd check found problems:\n{report}");
    let (ok, report) = t.replay(&["--id", ID, "--diff"]);
    assert!(ok && report.contains("400 outputs match"), "{report}");
}

/// With several inputs the change starts at an entry of the merge log, after all
/// that was merged so far.
#[tokio::test(flavor = "multi_thread")]
async fn a_change_starts_at_the_next_merge_entry() {
    let Some(t) = test_felix().await else { return };
    const OTHER: &str = "other";
    let kind = StreamKind {
        replication_factor: replication_factor(),
    };
    ensure_stream(&t.settings, OTHER, kind).await.unwrap();
    let file = threshold(&t);
    let inputs = ["--input", OTHER];
    let mut first = run(&t, &[&inputs[..], &["--set", "above=80"]].concat());
    first.arg(&file);
    let (ok, text) = said(first);
    assert!(ok, "{text}");
    let mut agent = t.start_agent();
    t.publish_all(INPUT, [85, 60].map(reading)).await;
    alerts(&t, 2).await;
    t.publish_all(OTHER, [85].map(reading)).await;
    let last = alerts(&t, 3).await[2].0;
    for above in ["above=9", "above=90"] {
        let set = ["--upgrade-at", "next", "--set", above];
        let (ok, text) = said(run(&t, &[&inputs[..], &set].concat()));
        assert!(ok, "{text}");
    }
    let spec = t.spec().await;
    let at = spec.upgrades[1].at;
    assert!(
        spec.upgrades[0].at > last && at > last,
        "{:?}",
        spec.upgrades
    );
    t.publish_all(OTHER, [85].map(reading)).await;
    // A holder's claim on the merge log takes an entry's place too.
    let (step, alert) = alerts(&t, 4).await[3].clone();
    assert!(step >= at && alert == "ok 85.0", "{step} {alert}");
    agent.kill();
    let (ok, report) = t.check(&["--id", ID, "--complete"]);
    assert!(ok, "felixd check found problems:\n{report}");
}

/// The run that asked is gone. The holder says why the change cannot start,
/// steps nothing, and says it again; taken back, the workload runs on.
#[tokio::test(flavor = "multi_thread")]
async fn a_change_nobody_settles_waits_until_it_is_taken_back() {
    let Some(t) = test_felix().await else { return };
    let file = threshold(&t);
    let mut first = run(&t, &["--set", "above=80"]);
    first.arg(&file);
    let (ok, text) = said(first);
    assert!(ok, "{text}");
    let mut agent = t.start_agent();
    t.publish_all(INPUT, [85].map(reading)).await;
    alerts(&t, 1).await;

    let hash = module::hash(&std::fs::read(&file).unwrap());
    let settled = t.spec().await;
    let hot: GuestSettings = BTreeMap::from([("above".to_owned(), "hot".to_owned())])
        .try_into()
        .unwrap();
    for (change, why) in [
        (
            NextChange {
                module: hash.clone(),
                settings: Some(hot),
                names: None,
            },
            "above is a number",
        ),
        (
            NextChange {
                module: "0".repeat(64),
                settings: None,
                names: None,
            },
            "is missing",
        ),
    ] {
        let mut spec = settled.clone();
        spec.change = Some(change);
        spec.say_reads();
        t.put_spec(&spec).await;
        let record = t.spec().await.record.unwrap();
        let facts = eventually(
            "the holder's answer, twice",
            Duration::from_secs(60),
            || async {
                let facts: Vec<ChangeFact> = t
                    .read_all(names::FACTS)
                    .await
                    .iter()
                    .filter_map(|(_, r)| ChangeFact::decode(r).ok())
                    .filter(|fact| fact.record == record)
                    .collect();
                (facts.len() >= 2).then_some(facts)
            },
        )
        .await;
        let ChangeFound::Refused(found) = &facts[0].found else {
            panic!("{:?}", facts[0]);
        };
        assert!(found.contains(why), "{found}");
        assert_eq!(facts[0], facts[1]);
    }
    t.publish_all(INPUT, [60].map(reading)).await;
    tokio::time::sleep(Duration::from_secs(2)).await;
    assert_eq!(alerts(&t, 1).await.len(), 1, "it steps nothing");

    let (ok, text) = said(run(&t, &["--confirm-upgrade"]));
    assert!(!ok && text.contains("waits on a change"), "{text}");
    let (ok, text) = said(run(&t, &["--withdraw-upgrade"]));
    assert!(ok, "{text}");
    assert_eq!(t.spec().await.change, None);
    assert_eq!(alerts(&t, 2).await[1].1, "ok 60.0");
    agent.kill();
    let (ok, report) = t.check(&["--id", ID, "--complete"]);
    assert!(ok, "felixd check found problems:\n{report}");
}

/// An alarm that comes due while the workload waits on a change waits with it,
/// as an input does. The module that takes over is answered once, for the alarm
/// the one before it set.
#[tokio::test(flavor = "multi_thread")]
async fn an_alarm_waits_behind_a_change_and_fires_into_what_takes_over() {
    let Some(t) = test_felix().await else { return };
    let first = felixd_testkit::workload_with("faulty", &["declared"]);
    // Another module, which behaves the same.
    let second = felixd_testkit::padded(&first, first.len() + 100);
    let effect = ["--effect", alarm::KIND];
    let kind = StreamKind {
        replication_factor: replication_factor(),
    };
    ensure_stream(&t.settings, INPUT, kind).await.unwrap();
    assert!(t.run(ID, &first, INPUT, &effect).success());
    // Only so that the module is on Felix.
    assert!(t.run("other", &second, INPUT, &effect).success());
    let settled = t.spec().await;
    let mut agent = t.start_agent();
    let now = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH);
    // Late enough that the holder has read the change by then, on a busy
    // machine too.
    let due = u64::try_from(now.unwrap().as_micros()).unwrap() + 20_000_000;
    let ask = format!("request:{}::", alarm::KIND).into_bytes();
    t.publish_all(INPUT, [[ask, due.to_be_bytes().to_vec()].concat()])
        .await;
    let within = Duration::from_secs(60);
    eventually("the alarm's request", within, || async {
        (!t.outputs(OUTPUT).await.is_empty()).then_some(())
    })
    .await;

    let mut spec = settled;
    spec.change = Some(NextChange {
        module: module::hash(&second),
        settings: None,
        names: None,
    });
    spec.say_reads();
    t.put_spec(&spec).await;
    eventually("the alarm's firing", within, || async {
        let answers = t.read_readable(&names::response_stream(ID)).await;
        let fired = answers.iter().any(|(_, r)| {
            matches!(response::decode(r), Ok(response::Record::Response { response, .. })
                if matches!(response.outcome, response::Outcome::Fired { .. }))
        });
        fired.then_some(())
    })
    .await;
    tokio::time::sleep(Duration::from_secs(2)).await;
    assert_eq!(t.outputs(OUTPUT).await.len(), 1, "it steps nothing");
    let mut ps = t.felixd(&["ps", "--id", ID]);
    let ps = ps.stdout(Stdio::piped()).output().unwrap().stdout;
    let ps = String::from_utf8_lossy(&ps);
    assert!(ps.contains("wl: waits on a change"), "{ps}");

    // What asked is gone, so it is asked again.
    let next = [&effect[..], &["--upgrade-at", "next"]].concat();
    assert!(t.run(ID, &second, INPUT, &next).success());
    let spec = t.spec().await;
    assert_eq!((spec.change, spec.upgrades.len()), (None, 1));
    let records = eventually("the answer", within, || async {
        let records = t.outputs(OUTPUT).await;
        (records.len() >= 2).then_some(records)
    })
    .await;
    let (header, out) = output::decode(&records[1].1).unwrap().output().unwrap();
    assert!(header.header.input_offset >= spec.upgrades[0].at);
    let payload = String::from_utf8_lossy(out.payload);
    let at = payload.rsplit_once(":ok:").unwrap().1;
    assert!(u64::from_str_radix(at, 16).unwrap() >= due, "{payload}");
    t.publish_all(INPUT, [b"after".to_vec()]).await;
    eventually("the next output", within, || async {
        (t.outputs(OUTPUT).await.len() == 3).then_some(())
    })
    .await;
    agent.kill();
    let (ok, report) = t.check(&["--id", ID, "--complete"]);
    assert!(ok, "felixd check found problems:\n{report}");
}
