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

    // A trial on a module that can't read the seed is refused in words, not
    // run from its own empty state.
    let other = felixd_testkit::workload("window");
    let path = std::env::temp_dir().join(format!("felixd-{}-trial.wasm", t.settings.namespace));
    std::fs::write(&path, &other).unwrap();
    let trial = t
        .felixd(&["replay", "--id", COPY, "--diff", "--module"])
        .arg(&path)
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .output()
        .unwrap();
    let said = String::from_utf8_lossy(&trial.stderr);
    assert!(!trial.status.success(), "{said}");
    assert!(
        said.contains("a state module") && said.contains("can't read"),
        "{said}"
    );
}

/// Before a copy's first input there is a state to carry over all the same, the
/// seed's.
#[tokio::test(flavor = "multi_thread")]
async fn a_copy_that_is_changed_before_its_first_input_keeps_its_seed() {
    let Some(t) = test_felix().await else { return };
    let module = t.submit("counter", &[]).await;
    let _agent = t.start_agent();
    let first = t.first_offset(INPUT).await;
    t.publish_all(INPUT, (0..3).map(count)).await;
    assert_eq!(totals(&t, OUTPUT, 3).await, [1, 2, 3]);
    let kind = StreamKind {
        replication_factor: replication_factor(),
    };
    felixd_agent::admin::ensure_chunk_secret(&t.settings, &t.felix, kind)
        .await
        .unwrap();
    ensure_stream(&t.settings, COPY_IN, kind).await.unwrap();
    let from = format!("{ID}@{}", first + 2);
    let start = ["--start-from", &from];
    assert!(t.run(COPY, &module, COPY_IN, &start).success());

    let next = ["--upgrade-at", "next"];
    let other = felixd_testkit::padded(&module, module.len() + 100);
    assert!(t.run(COPY, &other, COPY_IN, &next).success());
    let spec = t.spec_of(COPY).await;
    assert!(spec.start_from.is_some());
    assert_eq!((spec.change, spec.upgrades[0].at), (None, 0));
    t.publish_all(COPY_IN, (0..2).map(count)).await;
    let copy_out = names::output_stream(COPY);
    assert_eq!(totals(&t, &copy_out, 2).await, [4, 5]);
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
    answered_unknown(false).await;
}

/// The same, with the copy asked of admission by a seeder: admission's
/// projector answers the seed's requests before it records the spec, as
/// `felixd run` does for an operator, or the copy would wait on them for
/// good.
#[tokio::test(flavor = "multi_thread")]
async fn a_copy_admission_accepts_is_answered_unknown_too() {
    answered_unknown(true).await;
}

async fn answered_unknown(through_admission: bool) {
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

    // Admission, with the tests' principal as a seeder, once the source's
    // holder is gone; `felixd run` then asks it for the copy.
    let _agent = if through_admission {
        let dir = std::env::temp_dir().join(format!("felixd-{}", t.settings.namespace));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("admission-types.wasm");
        std::fs::write(&path, felixd_testkit::workload("admission-types")).unwrap();
        let replicas = replication_factor().to_string();
        let status = t
            .felixd(&["init", "--replication-factor", &replicas])
            .arg(&path)
            .status()
            .unwrap();
        assert!(status.success(), "felixd init failed");
        Some(t.start_agent_with_faults("test-target=1"))
    } else {
        None
    };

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
    if through_admission {
        let decided = t
            .read_all(&names::output_stream(names::ADMISSION))
            .await
            .into_iter()
            .filter_map(|(_, r)| felixd_agent::admission::decision_of(&r).ok())
            .any(|d| d.id == COPY && d.accepted().is_some_and(|s| s.start_from.is_some()));
        assert!(decided, "admission accepted no copy with its seed");
    }
    let _agent = _agent.unwrap_or_else(|| t.start_agent_with_faults("test-target=1"));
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

/// The source set an alarm before the seed was taken. The copy's alarm from
/// the seed fires, then the copy's own step at the same offset and index
/// sets another, which fires as well: the seed's goes by an index no step
/// of the copy's has, so neither firing is taken for the other's.
#[tokio::test(flavor = "multi_thread")]
async fn a_seeds_alarm_and_the_copys_own_both_fire() {
    use felixd_core::alarm::KIND;
    use felixd_core::output::EffectId;
    use felixd_core::response;

    fn alarm_at(due: u64) -> Vec<u8> {
        let mut payload = format!("request:{KIND}::").into_bytes();
        payload.extend(due.to_be_bytes());
        payload
    }
    fn now() -> u64 {
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_micros() as u64
    }
    async fn firings(t: &common::TestFelix, id: &str) -> Vec<EffectId> {
        t.read_readable(&names::response_stream(id))
            .await
            .into_iter()
            .filter_map(|(_, r)| match response::decode(&r) {
                Ok(response::Record::Response { response, .. })
                    if matches!(response.outcome, response::Outcome::Fired { .. }) =>
                {
                    Some(response.request)
                }
                _ => None,
            })
            .collect()
    }

    let Some(t) = test_felix().await else { return };
    let module = t
        .submit("faulty", &["--snapshot-every", "1000", "--effect", KIND])
        .await;
    // Due once the copy runs; the source's holder is gone before then.
    let mut agent = t.start_agent();
    t.publish_all(INPUT, [b"a".to_vec(), alarm_at(now() + 15_000_000)])
        .await;
    let request: EffectId = eventually("the alarm's request", Duration::from_secs(60), || async {
        t.outputs(OUTPUT)
            .await
            .iter()
            .find_map(|(_, r)| output::decode(r).ok()?.request().map(|(id, _)| id))
    })
    .await;
    agent.kill();

    let kind = StreamKind {
        replication_factor: replication_factor(),
    };
    felixd_agent::admin::ensure_chunk_secret(&t.settings, &t.felix, kind)
        .await
        .unwrap();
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
    let alarm = seeded.alarm.expect("the alarm in force");
    assert_eq!(
        (alarm.input_offset, alarm.index),
        (request.header.input_offset, request.header.index)
    );

    ensure_stream(&t.settings, COPY_IN, kind).await.unwrap();
    let from = format!("{ID}@{at}");
    assert!(
        t.run(
            COPY,
            &module,
            COPY_IN,
            &["--effect", KIND, "--start-from", &from]
        )
        .success()
    );
    let _agent = t.start_agent();
    let first = eventually("the seed's alarm", Duration::from_secs(60), || async {
        let fired = firings(&t, COPY).await;
        (!fired.is_empty()).then_some(fired)
    })
    .await;
    assert_eq!(first.len(), 1, "{first:?}");
    assert_eq!(
        first[0].header,
        felixd_core::output::OutputHeader {
            input_offset: at,
            index: felixd_core::seed::ALARM_INDEX
        }
    );
    // Wait for the copy to step the firing, then put its own alarm at the
    // seed's offset, where its steps allow.
    let merge = names::merge_stream(COPY);
    eventually("the firing stepped", Duration::from_secs(60), || async {
        (!t.outputs(&names::output_stream(COPY)).await.is_empty()).then_some(())
    })
    .await;
    let tail = t.felix.tail(&merge).await.unwrap();
    let pads = at.saturating_sub(tail);
    t.publish_all(
        COPY_IN,
        (0..pads)
            .map(|_| b"pad".to_vec())
            .chain([alarm_at(now() + 1_000_000)]),
    )
    .await;
    let second = eventually("the copy's own alarm", Duration::from_secs(60), || async {
        let fired = firings(&t, COPY).await;
        (fired.len() >= 2).then_some(fired)
    })
    .await;
    assert_eq!(second.len(), 2, "{second:?}");
    assert_ne!(second[1].header, second[0].header);
    if tail <= at {
        assert_eq!(second[1].header.input_offset, at, "the same step offset");
    }
    let (ok, report) = t.check(&["--id", COPY]);
    assert!(ok, "{report}");
    let (ok, report) = t.replay(&["--id", COPY, "--diff"]);
    assert!(ok && report.contains("match"), "{report}");
}
