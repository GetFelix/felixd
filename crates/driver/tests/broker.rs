//! Claims and the action log against a Felix broker, with the environment
//! felixd's own broker tests use (`FELIX_BROKERS` and the rest). Skipped
//! without it.

use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use felix_client::{Client, ClientConfig, ReconnectPolicy};
use felixd_agent::admin::{StreamKind, ensure_cache, ensure_namespace, ensure_stream};
use felixd_agent::settings::{Secret, Settings};
use felixd_core::lease::LeaseTiming;
use felixd_driver::actions::{self, ActionLog, Fenced, Intent, Verdict};
use felixd_driver::claim::{self, Claimer};

async fn connect() -> Option<(Settings, Arc<Client>)> {
    let Ok(brokers) = std::env::var("FELIX_BROKERS") else {
        if std::env::var_os("FELIXD_REQUIRE_FELIX").is_some() {
            panic!("FELIXD_REQUIRE_FELIX is set but FELIX_BROKERS is not");
        }
        eprintln!("skipping: FELIX_BROKERS is not set");
        return None;
    };
    let var = |name: &str| std::env::var(name).unwrap_or_else(|_| panic!("{name} is not set"));
    let read = |name: &str| Secret::new(std::fs::read_to_string(var(name)).unwrap().trim());
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let settings = Settings {
        brokers: brokers.split(',').map(|b| b.parse().unwrap()).collect(),
        server_name: "localhost".into(),
        tenant: var("FELIX_AUTH_TENANT"),
        namespace: format!("d{nanos:x}"),
        token: read("FELIX_AUTH_TOKEN_FILE").into(),
        ca_file: Some(PathBuf::from(var("FELIX_CA_FILE"))),
        client_cert: None,
        controlplane_url: var("FELIX_CONTROLPLANE_URL"),
        controlplane_tls: Default::default(),
        controlplane_token: Some(read("FELIX_CONTROLPLANE_TOKEN_FILE").into()),
    };
    ensure_namespace(&settings).await.unwrap();
    let quic = felixd_agent::tls::broker_quic_config(settings.ca_file.as_deref(), None).unwrap();
    let config = ClientConfig {
        auth_tenant_id: Some(settings.tenant.clone()),
        token_provider: Some(Arc::new(settings.token.clone())),
        ..ClientConfig::optimized_defaults(quic)
    };
    let client = Client::connect_seeds(
        &settings.brokers,
        &settings.server_name,
        config,
        ReconnectPolicy::default(),
    )
    .await
    .unwrap();
    Some((settings, Arc::new(client)))
}

fn replicas() -> StreamKind {
    StreamKind {
        replication_factor: std::env::var("FELIXD_TEST_REPLICATION_FACTOR")
            .ok()
            .and_then(|r| r.parse().ok())
            .unwrap_or(1),
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn claims_take_rising_epochs_and_a_second_driver_fences_the_first_on_the_log() {
    let Some((settings, client)) = connect().await else {
        return;
    };
    for cache in [felixd_driver::DRIVER_LEASES, felixd_driver::DRIVER_EPOCHS] {
        ensure_cache(&settings, cache, replicas()).await.unwrap();
    }
    let store = claim::Felix {
        client: client.clone(),
        tenant: settings.tenant.clone(),
        namespace: settings.namespace.clone(),
    };
    let claimer = |owner: &str| Claimer {
        store: store.clone(),
        owner: owner.to_owned(),
        prefix: "vm-qemu.".to_owned(),
        leases: felixd_driver::DRIVER_LEASES.to_owned(),
        epochs: felixd_driver::DRIVER_EPOCHS.to_owned(),
        timing: LeaseTiming {
            ttl: Duration::from_secs(6),
        },
    };
    // A new cache's shard answers once its leader is ready.
    for cache in [felixd_driver::DRIVER_LEASES, felixd_driver::DRIVER_EPOCHS] {
        let mut tries = 0;
        while let Err(error) = claim::Store::get(&store, cache, "ready").await {
            tries += 1;
            assert!(tries < 100, "{cache} never answered: {error:#}");
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }
    let (a, b) = (claimer("host-a"), claimer("host-b"));
    let vm = "vm-qemu.vm.vm-7f3c";
    let mut held = a.claim(vm).await.unwrap().expect("a free key is claimed");
    assert_eq!(held.epoch, 1);
    assert!(b.claim(vm).await.unwrap().is_none());
    assert!(a.renew(&mut held).await.unwrap());
    a.release(held).await.unwrap();
    let taken = b
        .claim(vm)
        .await
        .unwrap()
        .expect("a released key is claimed");
    assert_eq!(taken.epoch, 2);
    assert!(b.raise(vm, 40).await.unwrap());
    b.release(taken).await.unwrap();
    assert_eq!(a.claim(vm).await.unwrap().unwrap().epoch, 41);

    let stream = actions::stream("h1", "vm-qemu");
    ensure_stream(&settings, &stream, replicas()).await.unwrap();
    let log = actions::Felix {
        client,
        tenant: settings.tenant.clone(),
        namespace: settings.namespace.clone(),
        stream,
    };
    let start = Intent {
        resource: vm.to_owned(),
        epoch: 41,
        desired_version: 3,
        step: "start".to_owned(),
    };
    // So does a new stream's.
    let mut tries = 0;
    while let Err(error) = actions::Log::tail(&log).await {
        tries += 1;
        assert!(tries < 100, "the action log never answered: {error:#}");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let (mut first, open) = ActionLog::open(log.clone(), 1, "host-a").await.unwrap();
    assert!(open.is_empty());
    let done = first.intent(start.clone()).await.unwrap();
    first.outcome(done, Verdict::Done, "").await.unwrap();
    let pending = first.intent(start.clone()).await.unwrap();
    let (mut second, open) = ActionLog::open(log, 2, "host-b").await.unwrap();
    assert_eq!(open, vec![(pending, start.clone())]);
    let refused = first.intent(start.clone()).await.unwrap_err();
    assert!(refused.is::<Fenced>(), "{refused:#}");
    second
        .outcome(pending, Verdict::Unknown, "probed after a restart")
        .await
        .unwrap();
}
