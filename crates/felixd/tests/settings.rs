//! Settings end to end: a workload of the library runs under the settings its
//! spec gives it, over the input stream made with it; they change at an input
//! as a module does, on every node that resumes it and in every replay; and a
//! module that cannot use its settings is refused before anything is written.
//!
//! Needs a Felix broker; see `common`.

mod common;

use std::process::Stdio;
use std::time::Duration;

use common::{TestFelix, eventually, replication_factor, test_felix};
use felixd_agent::admission::{self, Submitted};
use felixd_core::admission::Reason;
use felixd_core::{module, names, output};

const ID: &str = "boiler";
const INPUT: &str = "wl.boiler.in";
const OUTPUT: &str = "wl.boiler.out";

fn reading(value: u64) -> Vec<u8> {
    format!(r#"{{"value":{value}}}"#).into_bytes()
}

/// What `felixd run` with `args` for workload `id` did: whether it succeeded,
/// and its stderr.
fn run(t: &TestFelix, id: &str, module: Option<&[u8]>, args: &[&str]) -> (bool, String) {
    let input = names::input_stream(id);
    let replicas = replication_factor().to_string();
    let mut command = t.felixd(&["run", "--id", id, "--input", &input]);
    command.args(["--replication-factor", &replicas]).args(args);
    if let Some(module) = module {
        let dir = std::env::temp_dir().join(format!("felixd-{}", t.settings.namespace));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join(format!("{}.wasm", module::hash(module)));
        std::fs::write(&path, module).unwrap();
        command.arg(path);
    }
    let out = command
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .output()
        .unwrap();
    let said = [out.stdout, out.stderr].concat();
    (
        out.status.success(),
        String::from_utf8_lossy(&said).trim().to_owned(),
    )
}

/// Each alert as `state value`, once there are `count`.
async fn alerts(t: &TestFelix, count: usize) -> Vec<String> {
    let found = eventually("the alerts", Duration::from_secs(60), || async {
        let found = t.outputs(OUTPUT).await;
        (found.len() >= count).then_some(found)
    })
    .await;
    found
        .iter()
        .map(|(_, record)| {
            let (_, out) = output::decode(record).unwrap().output().unwrap();
            assert_eq!((out.name, out.key), ("alert", Some(&b"all"[..])));
            let alert: serde_json::Value = serde_json::from_slice(out.payload).unwrap();
            format!("{} {}", alert["state"].as_str().unwrap(), alert["value"])
        })
        .collect()
}

#[tokio::test(flavor = "multi_thread")]
async fn a_limit_changes_at_the_input_the_spec_names() {
    let Some(t) = test_felix().await else { return };
    let threshold = felixd_testkit::workload("threshold");

    // Refused with the workload's own reason, and nothing is on record.
    for (args, why) in [
        (&["--set", "above=hot"][..], "above is a number"),
        (
            &["--set", "abvoe=80", "--set", "above=80"],
            "no such setting",
        ),
        (&[], "set above, below or both"),
    ] {
        let (ok, said) = run(&t, ID, Some(&threshold), args);
        assert!(!ok && said.contains(why), "{said}");
    }
    let counter = felixd_testkit::workload("counter");
    let (ok, said) = run(&t, ID, Some(&counter), &["--set", "above=80"]);
    assert!(!ok && said.contains("takes none"), "{said}");

    let first = &["--set", "above=80", "--snapshot-every", "5"];
    let (ok, said) = run(&t, ID, Some(&threshold), first);
    assert!(ok, "{said}");
    let mut agent = t.start_agent();
    // `felixd run` made the workload's own input stream.
    let i0 = t.first_offset(INPUT).await;
    let offset = |i: u64| (i0 + i).to_string();
    // Alerts at inputs 1 and 5, over at 3 and 7.
    let readings = [70, 85, 86, 60, 70, 85, 85, 60];
    t.publish_all(INPUT, readings.map(reading)).await;
    let before = ["alert 85.0", "ok 60.0", "alert 85.0", "ok 60.0"];
    assert_eq!(alerts(&t, 4).await, before);

    // Those inputs ran under the old limit, so it cannot change for them.
    let (ok, said) = run(&t, ID, Some(&threshold), &["--set", "above=90"]);
    assert!(!ok && said.contains("began with other settings"), "{said}");
    let args = &["--upgrade-at", &offset(5), "--set", "above=90"];
    let (ok, said) = run(&t, ID, None, args);
    assert!(!ok && said.contains("choose a later input"), "{said}");
    let args = &["--upgrade-at", &offset(10), "--set", "above=80"];
    let (ok, said) = run(&t, ID, None, args);
    assert!(!ok && said.contains("already runs module"), "{said}");
    let args = &["--upgrade-at", &offset(10), "--unset", "above"];
    let (ok, said) = run(&t, ID, None, args);
    assert!(!ok && said.contains("set above, below or both"), "{said}");

    // What the new limit would have made of the inputs so far.
    let (ok, report) = t.replay(&["--id", ID, "--what-if", "--set", "above=85"]);
    assert!(ok, "{report}");
    // The first alert comes one input later and the second not at all. The
    // first's end is another one too where that input came a millisecond
    // later, since it says since when, so it isn't asked for here.
    assert!(report.contains("8 inputs, "), "{report}");
    for (at, how) in [(1, "removed"), (2, "added"), (5, "removed"), (7, "removed")] {
        let line = format!("input {} output 0: {how}", offset(at));
        assert!(report.contains(&line), "{line}: {report}");
    }

    // A new limit from input 10 on, with no module file given. The setting
    // not named stays.
    let args = &["--upgrade-at", &offset(10), "--set", "above=90"];
    let (ok, said) = run(&t, ID, None, args);
    assert!(ok, "{said}");
    let args = &["--upgrade-at", &offset(10), "--set", "above=90"];
    assert!(!run(&t, ID, None, args).0, "input 10 has its settings");
    let spec = t.spec_of(ID).await;
    assert_eq!(spec.snapshot_every, 5);
    assert_eq!(spec.settings_at(i0 + 9).get("above"), Some("80"));
    assert_eq!(spec.settings_at(i0 + 10).get("above"), Some("90"));
    assert_eq!(spec.upgrades[0].module, module::hash(&threshold));
    // Input 9 is the last under 80, and is still past 90 at 11.
    t.publish_all(INPUT, [70, 85, 85, 95].map(reading)).await;
    let changed = ["alert 85.0", "ok 85.0", "alert 95.0"];
    let all: Vec<&str> = before.iter().chain(&changed).copied().collect();
    assert_eq!(alerts(&t, 7).await, all);

    // A node that takes over resumes on the same settings, whichever side of
    // the change its snapshot is from.
    agent.kill();
    let mut second = t.start_agent();
    t.publish_all(INPUT, [89, 91].map(reading)).await;
    let all = [&all[..], &["ok 89.0", "alert 91.0"]].concat();
    assert_eq!(alerts(&t, 9).await, all);

    let (ok, report) = t.check(&["--id", ID, "--complete"]);
    assert!(ok, "felixd check found problems:\n{report}");
    let (ok, report) = t.replay(&["--id", ID, "--diff"]);
    assert!(ok && report.contains("9 outputs match"), "{report}");
    // The same module over the recorded inputs keeps to the recorded
    // settings, change and all.
    let hash = module::hash(&threshold);
    let (ok, report) = t.replay(&["--id", ID, "--diff", "--module", &hash]);
    assert!(ok && report.contains("9 outputs match"), "{report}");
    // Under the new limit from the first input it does not.
    let (ok, report) = t.replay(&["--id", ID, "--diff", "--set", "above=90"]);
    assert!(!ok && report.contains("first divergence"), "{report}");

    // A rollback returns to the settings before, at a later input.
    let (ok, said) = run(&t, ID, None, &["--rollback-at", &offset(16)]);
    assert!(ok, "{said}");
    let spec = t.spec_of(ID).await;
    assert_eq!(spec.settings_at(i0 + 15).get("above"), Some("90"));
    assert_eq!(spec.settings_at(i0 + 16).get("above"), Some("80"));
    t.publish_all(INPUT, [60, 85, 85].map(reading)).await;
    let all = [&all[..], &["ok 60.0", "alert 85.0"]].concat();
    assert_eq!(alerts(&t, 11).await, all);
    second.kill();
    let (ok, report) = t.check(&["--id", ID, "--complete"]);
    assert!(ok, "felixd check found problems:\n{report}");
}

/// Through admission: the settings are in the spec it accepts, the workload's
/// own input stream is made with its others, and nobody else's is.
#[tokio::test(flavor = "multi_thread")]
async fn admission_makes_a_workloads_own_input_and_no_other() {
    let Some(t) = test_felix().await else { return };
    let dir = std::env::temp_dir().join(format!("felixd-{}", t.settings.namespace));
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join("admission.wasm");
    std::fs::write(&path, felixd_testkit::workload("admission")).unwrap();
    let replicas = replication_factor().to_string();
    let init = t
        .felixd(&["init", "--replication-factor", &replicas])
        .arg(&path)
        .status()
        .unwrap();
    assert!(init.success());
    let _agent = t.start_agent();
    let threshold = felixd_testkit::workload("threshold");

    // The module's own reason, before admission is asked.
    let (ok, said) = run(&t, ID, Some(&threshold), &["--set", "above=hot"]);
    assert!(!ok && said.contains("above is a number"), "{said}");

    let (ok, said) = run(&t, ID, Some(&threshold), &["--set", "above=80"]);
    assert!(ok, "{said}");
    assert_eq!(t.spec_of(ID).await.settings.get("above"), Some("80"));
    t.publish_all(INPUT, [85, 60].map(reading)).await;
    assert_eq!(alerts(&t, 2).await, ["alert 85.0", "ok 60.0"]);

    // A stream that is another workload's by its name is refused, whether
    // that workload is there or not, and is not made.
    let mut spec = admission::running(
        "nosy",
        &module::hash(&threshold),
        vec!["wl.not-there-yet.in".to_owned()],
    );
    spec.settings = t.spec_of(ID).await.settings;
    let within = Duration::from_secs(60);
    let submitted = admission::request(
        &t.felix,
        "nosy",
        threshold.clone(),
        spec,
        replication_factor(),
        within,
    )
    .await
    .unwrap();
    assert!(
        matches!(
            submitted,
            Submitted::Rejected {
                reason: Reason::NotReader,
                ..
            }
        ),
        "{submitted}"
    );
    assert!(t.felix.read_tail("wl.not-there-yet.in").await.is_err());
}
