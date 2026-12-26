//! A workload that starts from another workload's state (#480): a seed is
//! taken of the source after one of its steps, a copy starts from it on
//! inputs of its own, and the copy's own `check` and replay start from the
//! seed too, so they need nothing of the source.
//!
//! Needs a Felix broker; see `common`.

mod common;

use std::process::Stdio;
use std::time::Duration;

use common::{ID, INPUT, OUTPUT, eventually, replication_factor, test_felix};
use felixd_agent::admin::{StreamKind, ensure_stream};
use felixd_core::names;
use felixd_core::output::{self, Record};

const COPY: &str = "copy";
const COPY_IN: &str = "copy-in";

fn count(i: u64) -> Vec<u8> {
    i.to_be_bytes().to_vec()
}

/// The totals `counter` wrote on `stream`, once there are `n`.
async fn totals(t: &common::TestFelix, stream: &str, n: usize) -> Vec<u64> {
    eventually("the outputs", Duration::from_secs(60), || async {
        let totals: Vec<u64> = t
            .outputs(stream)
            .await
            .iter()
            .filter_map(|(_, r)| match output::decode(r) {
                Ok(Record::Output(_, out)) => {
                    Some(u64::from_be_bytes(out.payload.try_into().ok()?))
                }
                _ => None,
            })
            .collect();
        (totals.len() >= n).then_some(totals)
    })
    .await
}

#[tokio::test(flavor = "multi_thread")]
async fn a_copy_starts_from_the_sources_state_and_needs_nothing_of_it_after() {
    let Some(t) = test_felix().await else { return };
    let module = t.submit("counter", &["--snapshot-every", "100"]).await;
    let _agent = t.start_agent();
    let first = t.first_offset(INPUT).await;
    t.publish_all(INPUT, (0..5).map(count)).await;
    assert_eq!(totals(&t, OUTPUT, 5).await, [1, 2, 3, 4, 5]);

    // A seed after the third step: the count was 3. Its chunks are kept
    // under the namespace's chunk secret, which `felixd init` makes.
    let kind = StreamKind {
        replication_factor: replication_factor(),
    };
    felixd_agent::admin::ensure_chunk_secret(&t.settings, &t.felix, kind)
        .await
        .unwrap();
    let at = first + 2;
    let mut seed = t.felixd(&["seed", ID, "--at", &at.to_string()]);
    let out = seed
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let seeded: felixd_core::seed::Seed = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!((seeded.workload.as_str(), seeded.at), (ID, at));
    assert_eq!(seeded.module, felixd_core::module::hash(&module));

    ensure_stream(&t.settings, COPY_IN, kind).await.unwrap();
    let from = format!("{ID}@{at}");
    assert!(
        t.run(COPY, &module, COPY_IN, &["--start-from", &from])
            .success()
    );
    let spec = t.spec_of(COPY).await;
    assert_eq!(spec.start_from.as_ref().map(|s| s.at), Some(at));
    assert_eq!(
        spec.reads_needed().map(|(level, _)| level),
        Some(felixd_core::seed::READS)
    );
    t.publish_all(COPY_IN, (0..2).map(count)).await;
    let copy_out = names::output_stream(COPY);
    assert_eq!(totals(&t, &copy_out, 2).await, [4, 5]);

    // The source goes on from its own state.
    t.publish_all(INPUT, [count(5)]).await;
    assert_eq!(totals(&t, OUTPUT, 6).await, [1, 2, 3, 4, 5, 6]);

    // Only a new workload starts from another's state.
    let again = format!("{ID}@{}", at - 1);
    assert!(
        !t.run(COPY, &module, COPY_IN, &["--start-from", &again])
            .success()
    );

    // The copy's check and replay start from the seed.
    let (ok, report) = t.check(&["--id", COPY]);
    assert!(ok, "{report}");
    let (ok, report) = t.replay(&["--id", COPY, "--diff"]);
    assert!(ok && report.contains("match"), "{report}");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_copy_must_run_the_module_its_seed_was_taken_with() {
    let Some(t) = test_felix().await else { return };
    t.submit("counter", &[]).await;
    let _agent = t.start_agent();
    let first = t.first_offset(INPUT).await;
    t.publish_all(INPUT, (0..2).map(count)).await;
    totals(&t, OUTPUT, 2).await;
    let kind = StreamKind {
        replication_factor: replication_factor(),
    };
    ensure_stream(&t.settings, COPY_IN, kind).await.unwrap();
    felixd_agent::admin::ensure_chunk_secret(&t.settings, &t.felix, kind)
        .await
        .unwrap();
    let other = felixd_testkit::workload("window");
    let path = std::env::temp_dir().join(format!("felixd-{}-window.wasm", t.settings.namespace));
    std::fs::write(&path, &other).unwrap();
    let replicas = replication_factor().to_string();
    let from = format!("{ID}@{}", first + 1);
    let path = path.to_str().unwrap();
    let args = [
        "run",
        "--id",
        COPY,
        "--input",
        COPY_IN,
        "--replication-factor",
        &replicas,
        "--start-from",
        &from,
        path,
    ];
    let out = t.felixd(&args).stderr(Stdio::piped()).output().unwrap();
    let said = String::from_utf8_lossy(&out.stderr);
    assert!(!out.status.success(), "{said}");
    assert!(said.contains("its spec runs module"), "{said}");
}

/// The source asked for an effect, and its holder was lost after starting
/// it and before the answer. A seed taken after that step carries the
/// request, and the copy is answered `unknown` for it: the copy never
/// performs it, and its own requests are asked at later epochs.
#[tokio::test(flavor = "multi_thread")]
async fn a_copy_is_answered_unknown_for_what_the_source_was_waiting_on() {
    use felixd_agent::executor::fencing::{Entry, TEST_ACTUATE, TestTarget};
    use felixd_core::output::EffectId;

    let Some(t) = test_felix().await else { return };
    let target = TestTarget::for_namespace(&t.settings.namespace);
    let _ = std::fs::remove_dir_all(target.dir());
    let module = t
        .submit(
            "faulty",
            &["--snapshot-every", "1000", "--effect", TEST_ACTUATE],
        )
        .await;
    let mut frozen = t.start_agent_with_faults("test-target=1,freeze-after-effect-started=1");
    let ask = format!("request:{TEST_ACTUATE}::");
    t.publish_all(INPUT, [b"a".to_vec(), ask.clone().into_bytes()])
        .await;
    eventually("the freeze", Duration::from_secs(60), || async {
        frozen.stopped().then_some(())
    })
    .await;
    frozen.kill();
    let request: EffectId = t
        .outputs(OUTPUT)
        .await
        .iter()
        .find_map(|(_, r)| output::decode(r).ok()?.request().map(|(id, _)| id))
        .expect("the request on .out");

    let kind = StreamKind {
        replication_factor: replication_factor(),
    };
    felixd_agent::admin::ensure_chunk_secret(&t.settings, &t.felix, kind)
        .await
        .unwrap();
    // A workload that asks steps its merge log, so the step is the one
    // that asked.
    let at = request.header.input_offset;
    let out = t
        .felixd(&["seed", ID, "--at", &at.to_string()])
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let seeded: felixd_core::seed::Seed = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(seeded.requests().collect::<Vec<_>>(), [request]);

    // A copy that asks for nothing would never be given the answer.
    ensure_stream(&t.settings, COPY_IN, kind).await.unwrap();
    let from = format!("{ID}@{at}");
    assert!(
        !t.run(COPY, &module, COPY_IN, &["--start-from", &from])
            .success()
    );
    assert!(
        t.run(
            COPY,
            &module,
            COPY_IN,
            &["--effect", TEST_ACTUATE, "--start-from", &from]
        )
        .success()
    );
    let _agent = t.start_agent_with_faults("test-target=1");
    t.publish_all(COPY_IN, [b"b".to_vec(), ask.into_bytes()])
        .await;
    let copy_out = names::output_stream(COPY);
    let unknown = format!(
        "response:{}:{}:{}:unknown",
        request.header.input_offset, request.header.index, request.epoch
    );
    let mine = eventually("the copy's answers", Duration::from_secs(60), || async {
        let records = t.outputs(&copy_out).await;
        let payloads: Vec<String> = records
            .iter()
            .filter_map(|(_, r)| match output::decode(r) {
                Ok(Record::Output(_, out)) => Some(String::from_utf8_lossy(out.payload).into()),
                _ => None,
            })
            .collect();
        let asked = records
            .iter()
            .find_map(|(_, r)| output::decode(r).ok()?.request().map(|(id, _)| id))?;
        let answered = payloads.iter().any(|p| {
            p.starts_with(&format!(
                "response:{}:{}:{}:",
                asked.header.input_offset, asked.header.index, asked.epoch
            ))
        });
        (payloads.contains(&unknown) && payloads.contains(&"b".to_owned()) && answered)
            .then_some(asked)
    })
    .await;
    assert!(mine.epoch > request.epoch, "{mine:?} after {request:?}");
    assert_eq!(
        payloads_of(&t, &copy_out)
            .await
            .iter()
            .filter(|p| **p == unknown)
            .count(),
        1,
        "answered once"
    );
    // The target acted for the copy only on its own request.
    let domain = format!("{}/{COPY}", t.settings.namespace);
    let acted: Vec<u64> = target
        .log()
        .unwrap()
        .into_iter()
        .filter_map(|entry| match entry {
            Entry::Performed {
                domain: d, epoch, ..
            } if d == domain => Some(epoch),
            _ => None,
        })
        .collect();
    assert_eq!(acted, [mine.epoch]);

    let (ok, report) = t.check(&["--id", COPY]);
    assert!(ok, "{report}");
    let (ok, report) = t.replay(&["--id", COPY, "--diff"]);
    assert!(ok && report.contains("match"), "{report}");
}

async fn payloads_of(t: &common::TestFelix, stream: &str) -> Vec<String> {
    t.outputs(stream)
        .await
        .iter()
        .filter_map(|(_, r)| match output::decode(r) {
            Ok(Record::Output(_, out)) => Some(String::from_utf8_lossy(out.payload).into()),
            _ => None,
        })
        .collect()
}
