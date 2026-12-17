//! `felixd run --skip`: an operator passes over the input a workload failed
//! at, which is copied to its dead-letter stream (#98), and every node,
//! `check` and `replay` pass over it after.
//!
//! Needs a Felix broker; see `common`.

mod common;

use std::collections::BTreeSet;
use std::time::Duration;

use common::{ID, INPUT, OUTPUT, eventually, test_felix};
use felixd_core::{dead, names, output};

fn payloads(records: &[(u64, Vec<u8>)]) -> Vec<String> {
    records
        .iter()
        .filter_map(|(_, r)| match output::decode(r) {
            Ok(output::Record::Output(_, addressed)) => {
                Some(String::from_utf8_lossy(addressed.payload).into_owned())
            }
            _ => None,
        })
        .collect()
}

#[tokio::test(flavor = "multi_thread")]
async fn a_failed_workload_runs_on_past_a_skipped_input() {
    let Some(t) = test_felix().await else { return };
    let module = t.submit("faulty", &["--snapshot-every", "2"]).await;
    for input in ["a", "b", "poison", "c"] {
        t.publish_all(INPUT, [input.as_bytes().to_vec()]).await;
    }
    let held = t.read_all(INPUT).await;
    let at = |payload: &str| {
        held.iter()
            .find(|(_, p)| p == payload.as_bytes())
            .map(|(offset, _)| offset.to_string())
            .unwrap()
    };
    let _agent = t.start_agent();
    let failure = t.failure().await;
    assert!(failure.contains("poison"), "{failure}");

    // A step that has run cannot be skipped.
    assert!(!t.run(ID, &module, INPUT, &["--skip", &at("b")]).success());
    assert!(
        t.run(ID, &module, INPUT, &["--skip", &at("poison")])
            .success()
    );
    t.publish_all(INPUT, [b"d".to_vec()]).await;
    eventually("the outputs", Duration::from_secs(60), || async {
        (payloads(&t.read_all(OUTPUT).await).len() >= 4).then_some(())
    })
    .await;
    assert_eq!(payloads(&t.read_all(OUTPUT).await), ["a", "b", "c", "d"]);
    let poison: u64 = at("poison").parse().unwrap();
    assert_eq!(t.spec().await.skips, BTreeSet::from([poison]));

    // The same skip again changes nothing, the workload no longer failed.
    assert!(
        t.run(ID, &module, INPUT, &["--skip", &at("poison")])
            .success()
    );
    let letters: Vec<dead::DeadLetter> = t
        .read_all(&names::dead_letter_stream(ID))
        .await
        .iter()
        .map(|(_, r)| dead::decode(r).unwrap())
        .collect();
    assert_eq!(
        letters,
        [dead::DeadLetter {
            step: poison,
            source: INPUT.to_owned(),
            source_offset: poison,
            payload: b"poison".to_vec(),
        }]
    );

    // A plain run keeps the skip: it is history.
    assert!(
        t.run(ID, &module, INPUT, &["--snapshot-every", "3"])
            .success()
    );
    assert_eq!(t.spec().await.skips, BTreeSet::from([poison]));
    let (ok, report) = t.check(&["--id", ID, "--complete"]);
    assert!(ok, "{report}");
    let (ok, report) = t.replay(&["--id", ID, "--diff"]);
    assert!(ok && report.contains("outputs match"), "{report}");

    // A replay past the skip passes over it too.
    let (ok, report) = t.replay(&["--id", ID, "--to", &at("c")]);
    assert!(ok, "{report}");

    // The skipped input still fails the module that skipped it, and runs
    // under one that handles it: the skips are a regression corpus (#101).
    let (ok, report) = t.replay(&["--id", ID, "--skipped"]);
    assert!(!ok, "{report}");
    assert!(
        report.starts_with(&format!("input {poison}: fails: "))
            && report.contains("asked to poison")
            && report.contains("started from the snapshot of input"),
        "{report}"
    );
    let fixed = std::env::temp_dir().join(format!("felixd-{}-fixed.wasm", t.settings.namespace));
    std::fs::write(&fixed, felixd_testkit::workload("counter")).unwrap();
    let (ok, report) = t.replay(&["--id", ID, "--skipped", "--module", fixed.to_str().unwrap()]);
    assert!(ok, "{report}");
    assert!(
        report.starts_with(&format!("input {poison}: runs, 1 output")),
        "{report}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_running_workload_cannot_skip() {
    let Some(t) = test_felix().await else { return };
    let module = t.submit("faulty", &[]).await;
    t.publish_all(INPUT, [b"a".to_vec(), b"b".to_vec()]).await;
    let _agent = t.start_agent();
    eventually("the outputs", Duration::from_secs(60), || async {
        (payloads(&t.read_all(OUTPUT).await).len() >= 2).then_some(())
    })
    .await;
    let tail = t.felix.tail(INPUT).await.unwrap();
    assert!(
        !t.run(ID, &module, INPUT, &["--skip", &(tail + 5).to_string()])
            .success(),
        "only a failed workload skips"
    );
    assert!(t.spec().await.skips.is_empty());
    let (ok, report) = t.replay(&["--id", ID, "--skipped"]);
    assert!(
        ok && report == format!("{ID} has skipped no input"),
        "{report}"
    );
}
