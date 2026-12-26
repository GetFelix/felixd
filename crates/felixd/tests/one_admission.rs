//! One admission decides for another namespace (NineLives' decision 0036):
//! a workload asked for in `felixd-oa` goes to the first namespace's
//! admission, its projector records the spec in `felixd-oa`, and that
//! namespace's node runs it, and runs nothing its own admission didn't
//! decide, since it has none.
//!
//! Needs a Felix broker; see `common`.

mod common;

use std::time::{Duration, SystemTime, UNIX_EPOCH};

use common::{eventually, replication_factor, test_felix, test_felix_in};
use felixd_agent::admin::{StreamKind, ensure_cache, ensure_stream};
use felixd_core::names;
use felixd_core::spec::SpecRecord;

/// The namespace `admission-types` decides for beside its own.
const OTHER: &str = "felixd-oa";

fn count(i: u64) -> Vec<u8> {
    i.to_be_bytes().to_vec()
}

#[tokio::test(flavor = "multi_thread")]
async fn a_workload_of_another_namespace_runs_on_its_admissions_decision() {
    let Some(t) = test_felix().await else { return };
    let Some(other) = test_felix_in(Some(OTHER)).await else {
        return;
    };
    let kind = StreamKind {
        replication_factor: replication_factor(),
    };
    // The namespace without an admission has the caches and streams a
    // workload's namespace has, and no admission.
    for cache in [
        names::WORKLOADS,
        names::MODULES,
        names::CHUNKS,
        names::LEASES,
        names::EPOCHS,
        names::NODES,
        names::DRAINS,
        names::VIEWS,
    ] {
        ensure_cache(&other.settings, cache, kind).await.unwrap();
    }
    for stream in [names::SPECS, names::FACTS] {
        ensure_stream(&other.settings, stream, kind).await.unwrap();
    }
    // Its own ids, since the namespace outlives a run.
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let id = format!("oa{nanos:x}");
    let input = format!("in-{id}");
    ensure_stream(&other.settings, &input, kind).await.unwrap();

    let dir = std::env::temp_dir().join(format!("felixd-{}", t.settings.namespace));
    std::fs::create_dir_all(&dir).unwrap();
    let admission = dir.join("admission-types.wasm");
    std::fs::write(&admission, felixd_testkit::workload("admission-types")).unwrap();
    let replicas = replication_factor().to_string();
    let status = t
        .felixd(&["init", "--replication-factor", &replicas])
        .arg(&admission)
        .status()
        .unwrap();
    assert!(status.success(), "felixd init failed");
    let _admission = t.start_node_with_args(
        "oa-admission",
        "",
        Duration::from_secs(3),
        &["--admission-for", OTHER],
    );
    let _node = other.start_node_with_args(
        &format!("oa-node-{nanos:x}"),
        "",
        Duration::from_secs(3),
        &["--admission-namespace", &t.settings.namespace],
    );

    let counter = dir.join("counter.wasm");
    std::fs::write(&counter, felixd_testkit::workload("counter")).unwrap();
    let status = other
        .felixd(&["run", "--id", &id, "--input", &input])
        .args(["--replication-factor", &replicas])
        .args(["--admission-namespace", &t.settings.namespace])
        .arg(&counter)
        .status()
        .unwrap();
    assert!(
        status.success(),
        "the run through the other admission failed"
    );

    // The spec is recorded where the workload runs, naming the decision.
    let records: Vec<SpecRecord> = other
        .read_all(names::SPECS)
        .await
        .into_iter()
        .filter_map(|(_, r)| SpecRecord::decode(&r).ok())
        .filter(|r| r.id == id)
        .collect();
    assert_eq!(records.len(), 1, "{records:?}");
    assert_eq!(
        records[0].admitted_in.as_deref(),
        Some(t.settings.namespace.as_str())
    );
    assert!(
        !t.read_all(names::SPECS)
            .await
            .into_iter()
            .filter_map(|(_, r)| SpecRecord::decode(&r).ok())
            .any(|r| r.id == id),
        "the spec was recorded in admission's own namespace too"
    );

    other.publish_all(&input, (0..3).map(count)).await;
    eventually("the outputs", Duration::from_secs(60), || async {
        (other.outputs(&names::output_stream(&id)).await.len() >= 3).then_some(())
    })
    .await;

    // A spec written straight into the namespace, which no decision
    // accepted, never runs there.
    let unasked = format!("{id}-x");
    let unasked_in = format!("in-{unasked}");
    ensure_stream(&other.settings, &unasked_in, kind)
        .await
        .unwrap();
    let status = other
        .felixd(&["run", "--id", &unasked, "--input", &unasked_in])
        .args(["--replication-factor", &replicas])
        .arg(&counter)
        .status()
        .unwrap();
    assert!(status.success(), "an operator's run failed");
    other.publish_all(&unasked_in, (0..3).map(count)).await;
    tokio::time::sleep(Duration::from_secs(10)).await;
    assert!(
        other
            .outputs(&names::output_stream(&unasked))
            .await
            .is_empty(),
        "a spec no decision accepted ran"
    );
}
