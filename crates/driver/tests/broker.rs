//! Claims, and the action log's stream calls, against a Felix broker, with the environment
//! felixd's own broker tests use (`FELIX_BROKERS` and the rest). Skipped
//! without it.

use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use felix_client::{Client, ClientConfig, ConditionalWrite, ReconnectPolicy};
use felixd_agent::admin::{StreamKind, ensure_cache, ensure_namespace, ensure_stream};
use felixd_agent::settings::{Secret, Settings};
use felixd_core::lease::LeaseTiming;
use felixd_driver::actions::{self, Log};
use felixd_driver::claim::{self, Claimer, Tokens};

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
async fn claims_take_rising_epochs_without_a_lease_template() {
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
        // The test's broker has no lease template for this cache.
        tokens: Tokens::Optional,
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
    // One that needs a token is refused, and leaves the key free.
    let strict = Claimer {
        tokens: Tokens::Required,
        ..claimer("host-c")
    };
    assert!(strict.claim(vm).await.is_err());
    let mut held = a.claim(vm).await.unwrap().expect("a free key is claimed");
    assert_eq!(held.epoch, 2);
    assert!(b.claim(vm).await.unwrap().is_none());
    assert!(a.renew(&mut held).await.unwrap());
    a.release(held).await.unwrap();
    let taken = b
        .claim(vm)
        .await
        .unwrap()
        .expect("a released key is claimed");
    assert_eq!(taken.epoch, 3);
    assert!(b.raise(vm, 40).await.unwrap());
    b.release(taken).await.unwrap();
    assert_eq!(a.claim(vm).await.unwrap().unwrap().epoch, 41);
}

/// Through the test's own client: opening the log takes a host claim's lease
/// token, which this broker has no template for.
#[tokio::test(flavor = "multi_thread")]
async fn the_action_log_appends_at_its_tail_and_reads_back_only_records() {
    let Some((settings, client)) = connect().await else {
        return;
    };
    let stream = actions::stream("h1", "vm-qemu");
    ensure_stream(&settings, &stream, replicas()).await.unwrap();
    let log = actions::Felix {
        client,
        tenant: settings.tenant.clone(),
        namespace: settings.namespace.clone(),
        stream,
    };
    // A new stream's shard answers once its leader is ready.
    let mut tries = 0;
    let tail = loop {
        match log.tail().await {
            Ok(tail) => break tail,
            Err(error) => {
                tries += 1;
                assert!(tries < 100, "the action log never answered: {error:#}");
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        }
    };
    let ConditionalWrite::Written { offset } = log.append_if(b"one".to_vec(), tail).await.unwrap()
    else {
        panic!("an append at the tail is refused");
    };
    assert_eq!(offset, tail);
    let stale = log.append_if(b"two".to_vec(), tail).await.unwrap();
    assert!(
        matches!(stale, ConditionalWrite::Refused { tail: now } if now > offset),
        "{stale:?}"
    );
    let now = log.tail().await.unwrap();
    assert!(now > offset);
    // What comes before the first record, a leader's own entry, is left out.
    let read = log.read(0, now).await.unwrap();
    assert_eq!(read, vec![(offset, b"one".to_vec())]);
}
