//! `felixd gc --modules` (#77, piece 1): what no spec names is deleted once
//! it has waited, unnamed and unchanged, for the grace period.
//!
//! Needs a Felix broker; see `common`.

mod common;

use std::process::Stdio;

use bytes::Bytes;
use common::{TestFelix, test_felix};
use felixd_agent::module_store::{self, Fetched};
use felixd_core::admission::Request;
use felixd_core::spec::WorkloadSpec;
use felixd_core::{module, names};

fn gc(t: &TestFelix, args: &[&str]) -> String {
    let out = t
        .felixd(&["gc", "--modules", "--grace-secs", "0"])
        .args(args)
        .stdout(Stdio::piped())
        .output()
        .unwrap();
    assert!(out.status.success());
    String::from_utf8_lossy(&out.stdout).into_owned()
}

async fn held(t: &TestFelix, key: &str) -> bool {
    t.felix
        .cache_get(names::MODULES, key)
        .await
        .unwrap()
        .is_some()
}

#[tokio::test(flavor = "multi_thread")]
async fn gc_deletes_what_no_spec_names_on_a_later_run() {
    let Some(t) = test_felix().await else { return };
    let running = t.submit("counter", &[]).await;
    let running = module::hash(&running);
    // A module no spec names, as admission refusing it would leave, and a
    // chunk of a put that failed part way.
    let stray = module_store::put(&t.felix, &felixd_testkit::workload("faulty"))
        .await
        .unwrap();
    let orphan = format!("{}/0", "c".repeat(64));
    t.felix
        .cache_put(
            names::MODULES,
            &orphan,
            Bytes::from_static(b"part of a module"),
        )
        .await
        .unwrap();

    // A dry run says what waits, and writes nothing.
    let said = gc(&t, &["--dry-run"]);
    assert!(said.contains(&format!("waiting {stray}")), "{said}");
    assert!(
        !held(&t, felixd_agent::gc::RECORD).await,
        "a dry run recorded"
    );
    // The first run records them; nothing waited yet.
    let said = gc(&t, &[]);
    assert!(said.contains("0 deleted, 2 waiting"), "{said}");
    assert!(held(&t, &stray).await && held(&t, &orphan).await);
    // The stray module is put again meanwhile, as a submit would: kept.
    module_store::put(&t.felix, &felixd_testkit::workload("faulty"))
        .await
        .unwrap();
    let said = gc(&t, &[]);
    assert!(said.contains(&format!("deleted {orphan}")), "{said}");
    assert!(said.contains(&format!("waiting {stray}")), "{said}");
    assert!(!held(&t, &orphan).await);
    assert!(held(&t, &stray).await);
    let said = gc(&t, &[]);
    assert!(said.contains(&format!("deleted {stray}")), "{said}");
    assert!(!held(&t, &stray).await);
    // What the spec names is untouched.
    assert!(matches!(
        module_store::fetch(&t.felix, &running).await.unwrap(),
        Fetched::Found(_)
    ));
    let said = gc(&t, &[]);
    assert!(said.contains("0 deleted, 0 waiting"), "{said}");
}

/// A request still waiting in `sys.intake` names its module, which a submit
/// put before asking, so the module is kept until admission decides it.
#[tokio::test(flavor = "multi_thread")]
async fn gc_keeps_the_module_of_a_request_admission_has_not_decided() {
    let Some(t) = test_felix().await else { return };
    // Admission set up and recorded, with no agent to run it, so a request
    // waits.
    let dir = std::env::temp_dir().join(format!("felixd-{}", t.settings.namespace));
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join("admission.wasm");
    std::fs::write(&path, felixd_testkit::workload("admission")).unwrap();
    let replicas = common::replication_factor().to_string();
    let status = t
        .felixd(&["init", "--replication-factor", &replicas])
        .arg(&path)
        .status()
        .unwrap();
    assert!(status.success(), "felixd init failed");

    let bytes = felixd_testkit::workload("faulty");
    let asked = module_store::put(&t.felix, &bytes).await.unwrap();
    let spec: WorkloadSpec = serde_json::from_value(serde_json::json!({
        "module": asked,
        "input": "in",
        "output": names::output_stream("waits"),
        "state": "running",
    }))
    .unwrap();
    let request = Request::new("waits", spec, bytes.len() as u64, 1);
    t.publish_all(names::INTAKE, [request.encode()]).await;

    let said = gc(&t, &[]);
    assert!(!said.contains(&format!("waiting {asked}")), "{said}");
    let said = gc(&t, &[]);
    assert!(!said.contains(&format!("deleted {asked}")), "{said}");
    assert!(held(&t, &asked).await);
}
