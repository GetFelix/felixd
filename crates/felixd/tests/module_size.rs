//! A module larger than one write to Felix (#21) is stored in chunks, joined
//! and checked when read, and runs like any other. A corrupt or missing chunk
//! is an error and a re-put repairs it.
//!
//! A value over Felix's frame limit is refused before it is sent, with an
//! error that names the key and the limit (#196), where Felix alone would
//! drop the connection.
//!
//! `measure_cache_values` prints how long Felix takes over cache values of
//! several sizes and is skipped unless `FELIXD_MEASURE_MODULES` is set; run it
//! with `--nocapture`. Needs a Felix broker; see `common`.

mod common;

use std::time::{Duration, Instant};

use bytes::Bytes;
use common::{ID, INPUT, OUTPUT, SNAPSHOTS, assert_uninterrupted, replication_factor, test_felix};
use felixd_agent::admin::{StreamKind, ensure_cache, ensure_stream};
use felixd_agent::felix::{Lookup, TooLarge};
use felixd_agent::module_store::{self, Fetched};
use felixd_core::class::OperatorReason;
use felixd_core::module::{self, CHUNK_BYTES, Corrupt};
use felixd_core::names;
use felixd_core::spec::{Limits, WorkloadSpec, WorkloadState};

const MIB: usize = 1 << 20;

/// Bytes that do not compress and differ per size.
fn noise(len: usize, seed: u8) -> Bytes {
    let mut state = u64::from(seed) + 1;
    (0..len)
        .map(|_| {
            state = state.wrapping_mul(6364136223846793005).wrapping_add(1);
            (state >> 56) as u8
        })
        .collect::<Vec<u8>>()
        .into()
}

#[tokio::test(flavor = "multi_thread")]
async fn measure_cache_values() {
    if std::env::var_os("FELIXD_MEASURE_MODULES").is_none() {
        eprintln!("skipping: FELIXD_MEASURE_MODULES is not set");
        return;
    }
    let Some(t) = test_felix().await else { return };
    let kind = StreamKind {
        replication_factor: replication_factor(),
    };
    ensure_cache(&t.settings, "measure", kind).await.unwrap();
    for (n, mib) in [1, 5, 20].into_iter().enumerate() {
        let value = noise(mib * MIB, n as u8);
        let key = format!("v{mib}");
        let started = Instant::now();
        let put = tokio::time::timeout(
            Duration::from_secs(90),
            t.felix.cache_put("measure", &key, value.clone()),
        )
        .await;
        let put_took = started.elapsed();
        match put {
            Ok(Ok(())) => {}
            Ok(Err(error)) => {
                println!("MEASURE {mib} MiB put refused after {put_took:?}: {error:#}");
                continue;
            }
            Err(_) => {
                println!("MEASURE {mib} MiB put timed out after {put_took:?}");
                continue;
            }
        }
        let started = Instant::now();
        let got = t.felix.cache_get("measure", &key).await;
        let get_took = started.elapsed();
        match got {
            Ok(Some(found)) => println!(
                "MEASURE {mib} MiB put {put_took:?} get {get_took:?} intact {}",
                found == value
            ),
            Ok(None) => println!("MEASURE {mib} MiB put {put_took:?} get found nothing"),
            Err(error) => println!("MEASURE {mib} MiB put {put_took:?} get failed: {error:#}"),
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_value_over_the_frame_limit_is_refused_before_it_is_sent() {
    let Some(t) = test_felix().await else { return };
    let kind = StreamKind {
        replication_factor: replication_factor(),
    };
    ensure_cache(&t.settings, "toolarge", kind).await.unwrap();
    let error = t
        .felix
        .cache_put("toolarge", "big", noise(20 * MIB, 7))
        .await
        .unwrap_err();
    let refused = error.downcast_ref::<TooLarge>().expect("a typed refusal");
    let message = error.to_string();
    assert!(
        message.contains("`big`") && message.contains("`toolarge`"),
        "{message}"
    );
    assert!(message.contains(&refused.limit().to_string()), "{message}");
    // Nothing was sent, so the connection carries on.
    let small = noise(MIB, 8);
    t.felix
        .cache_put("toolarge", "small", small.clone())
        .await
        .unwrap();
    let got = t.felix.cache_get("toolarge", "small").await.unwrap();
    assert_eq!(got, Some(small));
    assert_eq!(t.felix.cache_get("toolarge", "big").await.unwrap(), None);
}

/// The `modules` cache; `felixd run` creates it, but a test that stores a
/// module itself has to.
async fn modules_cache(t: &common::TestFelix) {
    let kind = StreamKind {
        replication_factor: replication_factor(),
    };
    ensure_cache(&t.settings, names::MODULES, kind)
        .await
        .unwrap();
}

/// A real component of `len` bytes, more than one write to Felix holds when
/// `len` is over 8 MiB.
fn counter_of(len: usize) -> Vec<u8> {
    felixd_testkit::padded(&felixd_testkit::workload("counter"), len)
}

fn count(i: u64) -> Vec<u8> {
    i.to_be_bytes().to_vec()
}

#[tokio::test(flavor = "multi_thread")]
async fn a_module_over_one_write_runs_and_is_checked() {
    let Some(t) = test_felix().await else { return };
    let module = counter_of(9 * MIB + 17);
    ensure_stream(
        &t.settings,
        INPUT,
        StreamKind {
            replication_factor: replication_factor(),
        },
    )
    .await
    .unwrap();
    assert!(t.run(ID, &module, INPUT, &[]).success());
    let key = module::hash(&module);
    let manifest = t.felix.cache_get(names::MODULES, &key).await.unwrap();
    assert!(
        manifest.is_some_and(|m| !m.starts_with(b"\0asm")),
        "a module this size is stored as a manifest"
    );
    for n in 0..3 {
        let chunk = module::chunk_key(&key, n);
        assert!(
            t.felix
                .cache_get(names::MODULES, &chunk)
                .await
                .unwrap()
                .is_some()
        );
    }
    let _agent = t.start_agent();
    t.publish_all(INPUT, (0..5).map(count)).await;
    assert_uninterrupted(&t, &module, 5).await;
    let (ok, report) = t.replay(&["--id", ID, "--diff"]);
    assert!(ok, "{report}");
    assert_eq!(t.outputs(OUTPUT).await.len(), 5);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_corrupt_or_missing_chunk_is_an_error_and_a_re_put_repairs_it() {
    let Some(t) = test_felix().await else { return };
    modules_cache(&t).await;
    let module = counter_of(CHUNK_BYTES * 2 + 100);
    let felix = &t.felix;
    let key = module_store::put(felix, &module).await.unwrap().key;
    assert_eq!(key, module::hash(&module));
    let Fetched::Found(found) = module_store::fetch(felix, &key).await.unwrap() else {
        panic!("not found");
    };
    assert_eq!(&found[..], &module[..]);

    let chunk = module::chunk_key(&key, 1);
    let mut flipped = module[CHUNK_BYTES..2 * CHUNK_BYTES].to_vec();
    flipped[5] ^= 1;
    felix
        .cache_put(names::MODULES, &chunk, flipped.into())
        .await
        .unwrap();
    match module_store::fetch(felix, &key).await.unwrap() {
        Fetched::Corrupt(Corrupt::ChunkHash { n: 1, .. }) => {}
        other => panic!("{other:?}"),
    }

    felix.cache_delete(names::MODULES, &chunk).await.unwrap();
    match module_store::fetch(felix, &key).await.unwrap() {
        Fetched::Missing(what) => assert_eq!(what, format!("chunk 1 of module {key}, in modules")),
        other => panic!("{other:?}"),
    }

    // The same module put again, as `felixd run` does, writes it all back.
    assert_eq!(module_store::put(felix, &module).await.unwrap().key, key);
    assert!(matches!(
        module_store::fetch(felix, &key).await.unwrap(),
        Fetched::Found(_)
    ));
    assert_eq!(module_store::put(felix, &module).await.unwrap().key, key);

    // A manifest whose chunks were never written is missing them, not a panic.
    let lone = counter_of(2 * CHUNK_BYTES + 4000);
    let lone_key = module::hash(&lone);
    let parts = module::split(&lone);
    felix
        .cache_put(names::MODULES, &lone_key, parts.head.to_vec().into())
        .await
        .unwrap();
    assert!(matches!(
        module_store::fetch(felix, &lone_key).await.unwrap(),
        Fetched::Missing(_)
    ));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_module_over_the_limit_is_refused_before_anything_is_stored() {
    let Some(t) = test_felix().await else { return };
    let module = vec![0u8; module::MAX_MODULE_BYTES as usize + 1];
    let error = module_store::put(&t.felix, &module).await.unwrap_err();
    assert_eq!(
        error.to_string(),
        "the module is 67108865 bytes, not 1 to 67108864"
    );
}

/// Times `module_store::put` and `fetch` of modules of several sizes, which
/// are chunked above 4 MiB. Skipped unless `FELIXD_MEASURE_MODULES` is set.
#[tokio::test(flavor = "multi_thread")]
async fn measure_stored_modules() {
    if std::env::var_os("FELIXD_MEASURE_MODULES").is_none() {
        eprintln!("skipping: FELIXD_MEASURE_MODULES is not set");
        return;
    }
    let Some(t) = test_felix().await else { return };
    modules_cache(&t).await;
    for (n, mib) in [1, 5, 20, 64].into_iter().enumerate() {
        let mut module = noise(mib * MIB, 10 + n as u8).to_vec();
        module[..4].copy_from_slice(b"\0asm");
        let started = Instant::now();
        let key = module_store::put(&t.felix, &module).await.unwrap().key;
        let put_took = started.elapsed();
        let started = Instant::now();
        let fetched = module_store::fetch(&t.felix, &key).await.unwrap();
        let get_took = started.elapsed();
        let intact = matches!(&fetched, Fetched::Found(found) if found[..] == module[..]);
        println!("MEASURE module {mib} MiB put {put_took:?} fetch {get_took:?} intact {intact}");
    }
}

/// A workload spec running `module` on `INPUT`, with its streams created.
async fn spec_for(t: &common::TestFelix, module: &[u8]) -> WorkloadSpec {
    let kind = StreamKind {
        replication_factor: replication_factor(),
    };
    for stream in [INPUT, OUTPUT, SNAPSHOTS] {
        ensure_stream(&t.settings, stream, kind).await.unwrap();
    }
    WorkloadSpec {
        reads_output: Default::default(),
        start_from: None,
        names: Default::default(),
        settings: Default::default(),
        owner: None,
        on: Default::default(),
        labels: Default::default(),
        render: false,
        module: module::hash(module),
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
    }
}

/// A chunk that is gone is the missing-module reason, which waits for an
/// operator like a module that was never uploaded.
#[tokio::test(flavor = "multi_thread")]
async fn a_node_leaves_a_module_with_a_missing_chunk_to_an_operator() {
    let Some(t) = test_felix().await else { return };
    // Another workload, so the caches exist.
    t.submit_as("other", "window", &[]).await;
    let module = counter_of(9 * MIB);
    let key = module_store::put(&t.felix, &module).await.unwrap().key;
    t.felix
        .cache_delete(names::MODULES, &module::chunk_key(&key, 2))
        .await
        .unwrap();
    t.put_spec(&spec_for(&t, &module).await).await;
    let _agent = t.start_agent();
    t.publish_all(INPUT, [count(0)]).await;
    assert_eq!(
        t.needs_operator_recorded().await,
        OperatorReason::ModuleMissing
    );
    assert!(t.outputs(OUTPUT).await.is_empty());
}

/// A chunk that is wrong is not run: the workload fails, as for any module
/// that does not match its hash.
#[tokio::test(flavor = "multi_thread")]
async fn a_node_fails_a_workload_whose_module_has_a_corrupt_chunk() {
    let Some(t) = test_felix().await else { return };
    t.submit_as("other", "window", &[]).await;
    let module = counter_of(9 * MIB);
    let key = module_store::put(&t.felix, &module).await.unwrap().key;
    let mut flipped = module[CHUNK_BYTES..2 * CHUNK_BYTES].to_vec();
    flipped[9] ^= 1;
    t.felix
        .cache_put(names::MODULES, &module::chunk_key(&key, 1), flipped.into())
        .await
        .unwrap();
    t.put_spec(&spec_for(&t, &module).await).await;
    let _agent = t.start_agent();
    t.publish_all(INPUT, [count(0)]).await;
    let why = t.failure().await;
    assert!(why.contains("chunk 1 of module"), "{why}");
    assert!(t.outputs(OUTPUT).await.is_empty());
}

/// `felixd run` refuses a module over the limit before it creates anything.
#[tokio::test(flavor = "multi_thread")]
async fn felixd_run_refuses_a_module_over_the_limit_and_creates_nothing() {
    let Some(t) = test_felix().await else { return };
    ensure_stream(
        &t.settings,
        INPUT,
        StreamKind {
            replication_factor: replication_factor(),
        },
    )
    .await
    .unwrap();
    let module = counter_of(module::MAX_MODULE_BYTES as usize + 1);
    assert!(!t.run(ID, &module, INPUT, &[]).success());
    for cache in [names::MODULES, names::WORKLOADS] {
        let found = t.felix.cache_lookup(cache, ID).await.unwrap();
        assert_eq!(found, Lookup::NoCache, "{cache} was created");
    }
}

/// With the namespace's chunk secret, which `felixd init` makes, a large
/// module's chunks go to the `chunks` cache under keyed addresses (#77). The
/// workload runs from them, its spec needs the level that reads them, and a
/// changed chunk is caught by its hash as before.
#[tokio::test(flavor = "multi_thread")]
async fn a_large_module_is_stored_under_keyed_addresses_once_there_is_a_secret() {
    let Some(t) = test_felix().await else { return };
    let kind = StreamKind {
        replication_factor: replication_factor(),
    };
    ensure_stream(&t.settings, INPUT, kind).await.unwrap();
    assert!(
        felixd_agent::admin::ensure_chunk_secret(&t.settings, &t.felix, kind)
            .await
            .unwrap()
    );
    // A second `init` keeps it.
    assert!(
        !felixd_agent::admin::ensure_chunk_secret(&t.settings, &t.felix, kind)
            .await
            .unwrap()
    );
    let module = counter_of(9 * MIB + 17);
    assert!(t.run(ID, &module, INPUT, &[]).success());
    let key = module::hash(&module);
    let head = t
        .felix
        .cache_get(names::MODULES, &key)
        .await
        .unwrap()
        .unwrap();
    let Ok(module::Head::Chunked(manifest)) = module::read_head(&key, &head) else {
        panic!("not a manifest");
    };
    assert!(manifest.keyed());
    for n in 0..manifest.len() {
        assert!(
            t.felix
                .cache_get(names::MODULES, &module::chunk_key(&key, n))
                .await
                .unwrap()
                .is_none(),
            "no chunk in modules"
        );
        let (cache, address) = manifest.chunk_at(&key, n);
        assert_eq!(cache, names::CHUNKS);
        assert!(t.felix.cache_get(cache, &address).await.unwrap().is_some());
        // The address is not the chunk's plain hash.
        let chunk = &module[n * CHUNK_BYTES..((n + 1) * CHUNK_BYTES).min(module.len())];
        assert_ne!(address, module::hash(chunk));
    }
    let spec = t
        .felix
        .cache_get(names::WORKLOADS, ID)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        WorkloadSpec::decode(&spec).unwrap().reads,
        module::KEYED_READS
    );
    let _agent = t.start_agent();
    t.publish_all(INPUT, (0..5).map(count)).await;
    assert_uninterrupted(&t, &module, 5).await;
    // What the spec names is kept by a collection.
    let out = t
        .felixd(&["gc", "--modules", "--grace-secs", "0"])
        .stdout(std::process::Stdio::piped())
        .output()
        .unwrap();
    assert!(out.status.success());
    let said = String::from_utf8_lossy(&out.stdout);
    assert!(said.contains("0 waiting"), "{said}");
    // A changed chunk is caught by its hash.
    let (_, address) = manifest.chunk_at(&key, 1);
    let mut flipped = module[CHUNK_BYTES..2 * CHUNK_BYTES].to_vec();
    flipped[5] ^= 1;
    t.felix
        .cache_put(names::CHUNKS, &address, flipped.into())
        .await
        .unwrap();
    match module_store::fetch(&t.felix, &key).await.unwrap() {
        Fetched::Corrupt(Corrupt::ChunkHash { n: 1, .. }) => {}
        other => panic!("{other:?}"),
    }
}

/// A module a workload has run since before the secret keeps its chunks where
/// they are when another workload runs it, and neither spec needs the level: a
/// keyed manifest in its place would fail the first on a node of an older
/// build.
#[tokio::test(flavor = "multi_thread")]
async fn a_module_an_older_spec_names_stays_as_it_was_stored() {
    let Some(t) = test_felix().await else { return };
    let kind = StreamKind {
        replication_factor: replication_factor(),
    };
    ensure_stream(&t.settings, INPUT, kind).await.unwrap();
    let module = counter_of(9 * MIB + 23);
    assert!(t.run(ID, &module, INPUT, &[]).success());
    assert!(
        felixd_agent::admin::ensure_chunk_secret(&t.settings, &t.felix, kind)
            .await
            .unwrap()
    );
    assert!(t.run("second", &module, INPUT, &[]).success());
    let key = module::hash(&module);
    let head = t.felix.cache_get(names::MODULES, &key).await;
    let Ok(module::Head::Chunked(manifest)) = module::read_head(&key, &head.unwrap().unwrap())
    else {
        panic!("not a manifest");
    };
    assert!(!manifest.keyed());
    for id in [ID, "second"] {
        let spec = t.felix.cache_get(names::WORKLOADS, id).await.unwrap();
        let spec = WorkloadSpec::decode(&spec.unwrap()).unwrap();
        assert!(spec.reads < module::KEYED_READS, "{id}: {}", spec.reads);
    }
    // One nothing named is stored under keyed addresses.
    let other = counter_of(9 * MIB + 29);
    let stored = module_store::put(&t.felix, &other).await.unwrap();
    assert!(stored.keyed);
}
