//! The grants docs/design.md gives felixd's roles hold: a node runs a
//! workload whose input it may read but not publish to, and one without
//! `stream.trim` runs a `keep_snapshots` workload without deleting;
//! `felixd init` writes
//! the roles' grants, once however often it runs; a submitter and a node are
//! refused on `sys.specs` and on creating streams; and with each principal
//! holding only its role, admission records an accepted spec and the
//! workload runs. `felixd init` refuses, granting nothing, when a felixd role
//! already holds more than it should or an old `sys.*` stream is in the
//! workload namespace, and so does an agent for the old streams.
//!
//! Needs a Felix broker; see `common`. The restricted node's token comes from
//! `FELIXD_RESTRICTED_TOKEN_FILE`, which `tests/felix/compose.yaml` mints for
//! namespace `restricted` only. The roles' refresh tokens come from
//! `FELIXD_GRANTS_DIR`: compose mints them before `felixd init` has granted
//! anything, and a refresh re-reads the grants.

mod common;

use std::path::{Path, PathBuf};
use std::sync::OnceLock;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use common::{INPUT, OUTPUT, SNAPSHOTS, TestFelix, eventually, replication_factor, test_felix_in};
use felix_client::{BrokerError, ErrorCode};
use felixd_agent::admin::{StreamKind, ensure_stream};
use felixd_agent::admission;
use felixd_agent::felix::Felix;
use felixd_agent::settings::{Secret, Settings};
use felixd_core::grants::{self, Policy};
use felixd_core::names;
use felixd_core::output;
use felixd_core::spec::SpecRecord;

const NAMESPACE: &str = "restricted";

/// The namespace `felixd init` grants the roles in, as compose assigns them.
const GRANTED: &str = "granted";

#[tokio::test(flavor = "multi_thread")]
async fn a_node_without_publish_on_its_input_runs_the_workload() {
    let Ok(token) = std::env::var("FELIXD_RESTRICTED_TOKEN_FILE") else {
        if std::env::var_os("FELIXD_REQUIRE_FELIX").is_some() {
            panic!("FELIXD_REQUIRE_FELIX is set but FELIXD_RESTRICTED_TOKEN_FILE is not");
        }
        eprintln!("skipping: FELIXD_RESTRICTED_TOKEN_FILE is not set");
        return;
    };
    let Some(t) = test_felix_in(Some(NAMESPACE)).await else {
        return;
    };
    t.submit(
        "counter",
        &["--snapshot-every", "5", "--keep-snapshots", "2"],
    )
    .await;
    // The namespace outlives a run against the same stack, so count from
    // what is already there.
    let before = t.read_all(INPUT).await.len();
    t.publish_all(INPUT, (0..3u64).map(|i| i.to_be_bytes().to_vec()))
        .await;

    // The subscription also goes below the workload's position once, which
    // reads the input's tail again.
    let faults = format!("restart-input-after={}", before + 1);
    let mut agent = t.start_node_with_token("restricted-node", &token, &faults);
    let want = before + 3;
    eventually("the outputs", Duration::from_secs(60), || async {
        (t.outputs(OUTPUT).await.len() >= want).then_some(())
    })
    .await;
    assert!(agent.alive());
    assert_eq!(t.needs_operator().await.0, []);

    // The token has no `stream.trim`, which is what `init` without
    // `--grant-trim` leaves a node with. The holder records the floors it
    // would delete to and carries on: no error, nothing deleted.
    t.publish_all(INPUT, (3..40u64).map(|i| i.to_be_bytes().to_vec()))
        .await;
    let want = before + 40;
    eventually("a trim record", Duration::from_secs(60), || async {
        let records = t.read_all(OUTPUT).await;
        let trimmed = records
            .iter()
            .any(|(_, r)| output::decode(r).is_ok_and(|r| r.trim().is_some()));
        (trimmed && t.outputs(OUTPUT).await.len() >= want).then_some(())
    })
    .await;
    assert!(agent.alive());
    assert_eq!(t.needs_operator().await.0, []);
    assert_eq!(
        t.readable_from(SNAPSHOTS).await,
        0,
        "a node without the grant deleted"
    );
}

/// Each role's tokens, after `felixd init` has granted the roles.
struct Roles {
    dir: PathBuf,
}

impl Roles {
    /// File holding the broker token of `role`, or its control plane token
    /// with `cp`.
    fn token_file(&self, role: &str, cp: bool) -> PathBuf {
        let cp = if cp { "-cp" } else { "" };
        self.dir.join(format!("felixd-{role}{cp}.jwt"))
    }

    fn token(&self, role: &str, cp: bool) -> Secret {
        Secret::new(std::fs::read_to_string(self.token_file(role, cp)).unwrap())
    }

    /// `t`'s settings with only `role`'s tokens.
    fn settings(&self, t: &TestFelix, role: &str) -> Settings {
        Settings {
            token: self.token(role, false).into(),
            controlplane_token: Some(self.token(role, true).into()),
            ..t.settings.clone()
        }
    }
}

const ROLES: [&str; 4] = ["node", "admission", "submitter", "viewer"];

/// Runs `felixd init` in [`GRANTED`] twice as the operator, checks the second
/// writes no grant again, then refreshes each role's tokens so they carry
/// what init granted. Once per test binary: a refresh token is spent when
/// used, so the new one is written back for the next run against the stack.
async fn roles() -> Option<(TestFelix, &'static Roles)> {
    let Ok(dir) = std::env::var("FELIXD_GRANTS_DIR") else {
        if std::env::var_os("FELIXD_REQUIRE_FELIX").is_some() {
            panic!("FELIXD_REQUIRE_FELIX is set but FELIXD_GRANTS_DIR is not");
        }
        eprintln!("skipping: FELIXD_GRANTS_DIR is not set");
        return None;
    };
    let t = test_felix_in(Some(GRANTED)).await?;
    static ROLES_ONCE: OnceLock<Roles> = OnceLock::new();
    let roles = ROLES_ONCE.get_or_init(|| init_and_refresh(&t, Path::new(&dir)));
    Some((t, roles))
}

fn init_and_refresh(t: &TestFelix, from: &Path) -> Roles {
    let dir = std::env::temp_dir().join(format!("felixd-grants-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let module = dir.join("admission.wasm");
    std::fs::write(&module, felixd_testkit::workload("admission")).unwrap();
    let replicas = replication_factor().to_string();
    for run in ["the first", "a second"] {
        let status = t
            .felixd(&["init", "--replication-factor", &replicas])
            .arg(&module)
            .status()
            .unwrap();
        assert!(status.success(), "{run} felixd init failed");
    }
    let held = list_policies(&t.settings);
    for policy in grants::policies(&t.settings.tenant, GRANTED) {
        let times = held.iter().filter(|p| **p == policy).count();
        assert_eq!(times, 1, "{policy:?} is held {times} times");
    }
    for role in ROLES {
        for cp in ["", "-cp"] {
            let refresh = from.join(format!("felixd-{role}{cp}-refresh.jwt"));
            let (access, next) = refreshed(&t.settings, &refresh);
            std::fs::write(&refresh, next).unwrap();
            std::fs::write(dir.join(format!("felixd-{role}{cp}.jwt")), access).unwrap();
        }
    }
    Roles { dir }
}

/// The tenant's RBAC policies, as the operator sees them.
fn list_policies(settings: &Settings) -> Vec<Policy> {
    let url = format!(
        "{}/v1/tenants/{}/rbac/policies",
        settings.controlplane_url.trim_end_matches('/'),
        settings.tenant
    );
    let token = settings.controlplane_token.as_ref().unwrap().current();
    let token = token.expose();
    ureq::get(&url)
        .header("Authorization", &format!("Bearer {token}"))
        .call()
        .unwrap()
        .body_mut()
        .read_json()
        .unwrap()
}

/// Spends the refresh token in `file` for a new access token and a new
/// refresh token.
fn refreshed(settings: &Settings, file: &Path) -> (String, String) {
    let token = std::fs::read_to_string(file).unwrap();
    let url = format!(
        "{}/v1/tenants/{}/token/refresh",
        settings.controlplane_url.trim_end_matches('/'),
        settings.tenant
    );
    let answer: serde_json::Value = ureq::post(&url)
        .send_json(serde_json::json!({"refresh_token": token.trim()}))
        .unwrap_or_else(|e| panic!("refreshing {}: {e}", file.display()))
        .body_mut()
        .read_json()
        .unwrap();
    let field = |name: &str| answer[name].as_str().unwrap().to_owned();
    (field("felix_token"), field("refresh_token"))
}

fn forbidden(error: &anyhow::Error) -> bool {
    error
        .chain()
        .filter_map(|e| e.downcast_ref::<BrokerError>())
        .any(|e| e.code == ErrorCode::Forbidden)
}

fn kind() -> StreamKind {
    StreamKind {
        replication_factor: replication_factor(),
    }
}

/// Checks that `settings` may not append to `sys.specs` or create a stream.
async fn refused_specs_and_streams(role: &str, settings: &Settings) {
    let felix = Felix::connect(settings).await.unwrap();
    let tail = felix.read_tail(names::SPECS).await.unwrap();
    let forged = admission::running("forged", &"0".repeat(64), vec![INPUT.to_owned()]);
    let record = SpecRecord::new("forged", forged).encode();
    match felix.publish_if(names::SPECS, vec![record], tail).await {
        Err(error) => assert!(forbidden(&error), "{role}: {error:#}"),
        Ok(written) => panic!("{role} appended to {}: {written:?}", names::SPECS),
    }
    let created = ensure_stream(settings, "wl.forged.out", kind()).await;
    let error = created.expect_err(&format!("{role} created a stream"));
    assert!(
        format!("{error:#}").contains("HTTP 403"),
        "{role}: {error:#}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_submitter_is_refused_on_specs_and_on_creating_streams() {
    let Some((t, roles)) = roles().await else {
        return;
    };
    let submitter = roles.settings(&t, "submitter");
    refused_specs_and_streams("the submitter", &submitter).await;
    // What it may do: ask sys.intake's tail. It may not read the stream, so
    // the read is refused and the tail comes from a refused conditional
    // write, which its publish grant allows.
    let felix = Felix::connect(&submitter).await.unwrap();
    felix.tail(names::INTAKE).await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn a_node_is_refused_on_specs_and_on_creating_streams() {
    let Some((t, roles)) = roles().await else {
        return;
    };
    let node = roles.settings(&t, "node");
    refused_specs_and_streams("the node", &node).await;
    // What it may do: ask the tail of a stream it may read but not publish
    // to, which is asked with a read and writes nothing.
    let felix = Felix::connect(&node).await.unwrap();
    let before = felix.read_tail(names::SPECS).await.unwrap();
    let tail = felix.tail(names::SPECS).await.unwrap();
    assert!(tail >= before, "the tail went back from {before} to {tail}");
    // Nor, with its own token, may it write a workload's output: that takes
    // the lease token of the workload's holder.
    let out = names::output_stream(names::ADMISSION);
    let tail = felix.read_tail(&out).await.unwrap();
    match felix.publish_if(&out, vec![b"forged".to_vec()], tail).await {
        Err(error) => assert!(forbidden(&error), "the node: {error:#}"),
        Ok(written) => panic!("the node appended to {out}: {written:?}"),
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn with_only_its_role_each_principal_runs_a_submitted_workload() {
    let Some((t, roles)) = roles().await else {
        return;
    };
    // The node's role writes a workload's streams only with a lease token,
    // and holders mint one only from a TTL of `TOKENS_FROM_TTL`.
    let ttl = "3000";
    let (id, input, mut agent) = submitted(&t, roles, &["--lease-ttl-ms", ttl]).await;

    let recorded = t.read_all(names::SPECS).await.into_iter().any(|(_, r)| {
        SpecRecord::decode(&r).is_ok_and(|r| r.id == id && r.admitted.is_some() && !r.skipped)
    });
    assert!(recorded, "no admitted spec record for {id}");
    // The decision names the submitter, not the node that runs admission.
    let decisions = t
        .read_all(&names::output_stream(names::ADMISSION))
        .await
        .into_iter()
        .filter_map(|(_, r)| felixd_agent::admission::decision_of(&r).ok())
        .filter(|d| d.id == id)
        .collect::<Vec<_>>();
    let [decision] = &decisions[..] else {
        panic!("not one decision for {id}: {decisions:?}");
    };
    assert_eq!(decision.requester.as_deref(), Some("p:felixd-submitter"));
    t.publish_all(&input, (0..3u64).map(|i| i.to_be_bytes().to_vec()))
        .await;
    eventually("the outputs", Duration::from_secs(60), || async {
        (t.outputs(&names::output_stream(&id)).await.len() >= 3).then_some(())
    })
    .await;
    assert!(agent.alive());
}

/// A viewer, with only the role `init` writes for it (#452), runs `ps`,
/// `check` and `replay`, and is refused a publish, a cache write, a lease and
/// the chunk secret.
#[tokio::test(flavor = "multi_thread")]
async fn a_viewer_runs_ps_check_and_replay_and_writes_nothing() {
    let Some((t, roles)) = roles().await else {
        return;
    };
    let (id, input, mut agent) = submitted(&t, roles, &["--lease-ttl-ms", "3000"]).await;
    t.publish_all(&input, (0..3u64).map(|i| i.to_be_bytes().to_vec()))
        .await;
    eventually("the outputs", Duration::from_secs(60), || async {
        (t.outputs(&names::output_stream(&id)).await.len() >= 3).then_some(())
    })
    .await;
    let as_viewer = |args: &[&str]| {
        let out = t
            .felixd(args)
            .env("FELIX_AUTH_TOKEN_FILE", roles.token_file("viewer", false))
            .env_remove("FELIX_CONTROLPLANE_TOKEN_FILE")
            .stdout(std::process::Stdio::piped())
            .output()
            .unwrap();
        assert!(out.status.success(), "the viewer's felixd {args:?} failed");
        String::from_utf8_lossy(&out.stdout).into_owned()
    };
    let ps = as_viewer(&["ps"]);
    assert!(ps.contains(&id), "{ps}");
    as_viewer(&["check", "--id", &id]);
    let replayed = as_viewer(&["replay", "--id", &id, "--diff"]);
    assert!(replayed.contains("outputs match"), "{replayed}");

    let viewer = Felix::connect(&roles.settings(&t, "viewer")).await.unwrap();
    let refused = |what: &str, result: anyhow::Result<()>| match result {
        Err(error) => assert!(forbidden(&error), "{what}: {error:#}"),
        Ok(()) => panic!("the viewer could {what}"),
    };
    refused(
        "publish",
        viewer.publish(&input, b"x".to_vec()).await.map(|_| ()),
    );
    refused(
        "write a spec",
        viewer
            .cache_put(names::WORKLOADS, &id, bytes::Bytes::from_static(b"x"))
            .await,
    );
    refused(
        "take a lease",
        viewer
            .cache_put_if(
                names::LEASES,
                &id,
                bytes::Bytes::from_static(b"x"),
                Some(3000),
                felix_client::CacheCondition::Absent,
            )
            .await
            .map(|_| ()),
    );
    refused(
        "read the chunk secret",
        viewer
            .cache_lookup(names::SECRETS, names::CHUNK_SECRET)
            .await
            .map(|_| ()),
    );
    assert!(agent.alive());
}

/// With leases long enough to carry one (#74), the holder writes its
/// workload's streams with the lease token the brokers minted for its
/// claim. The node's own grants are not used for those writes, so outputs
/// appearing shows the token's grants are enough. With 3 s leases a token
/// lives under 3 s, so the writes after an idle spell come well after the
/// token the holder's streams were first opened with expired.
#[tokio::test(flavor = "multi_thread")]
async fn a_holder_writes_its_streams_with_the_lease_token() {
    let Some((t, roles)) = roles().await else {
        return;
    };
    let addr = free_addr();
    let (id, input, mut agent) = submitted(
        &t,
        roles,
        &["--lease-ttl-ms", "3000", "--metrics-bind", &addr],
    )
    .await;
    t.publish_all(&input, (0..3u64).map(|i| i.to_be_bytes().to_vec()))
        .await;
    eventually("the outputs", Duration::from_secs(60), || async {
        (t.outputs(&names::output_stream(&id)).await.len() >= 3).then_some(())
    })
    .await;
    tokio::time::sleep(Duration::from_secs(6)).await;
    t.publish_all(&input, (3..6u64).map(|i| i.to_be_bytes().to_vec()))
        .await;
    eventually(
        "the outputs after idling",
        Duration::from_secs(60),
        || async { (t.outputs(&names::output_stream(&id)).await.len() >= 6).then_some(()) },
    )
    .await;
    let held = scrape(&addr, "felixd_holds_total{token=\"lease\"}").await;
    assert!(
        held.is_some_and(|n| n >= 1.0),
        "no hold with a lease token: {held:?}"
    );
    assert!(agent.alive());
}

/// Starts a node with `args` holding only the node's and admission's
/// credentials, and has the submitter run its own `counter` workload on its
/// own input. Returns the workload's id, its input and the node.
async fn submitted(t: &TestFelix, roles: &Roles, args: &[&str]) -> (String, String, common::Agent) {
    // Its own workload and input, since the namespace outlives a run.
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let id = format!("g{nanos:x}");
    let input = format!("in-{id}");
    ensure_stream(&t.settings, &input, kind()).await.unwrap();

    // A node, holding admission's credential beside its own token.
    let node = format!("node-{id}");
    let child = t
        .felixd(&["agent", "--node-id", &node])
        .args(args)
        .env("FELIX_AUTH_TOKEN_FILE", roles.token_file("node", false))
        .env(
            "FELIX_CONTROLPLANE_TOKEN_FILE",
            roles.token_file("admission", true),
        )
        .env(
            "FELIXD_ADMISSION_TOKEN_FILE",
            roles.token_file("admission", false),
        )
        .spawn()
        .unwrap();
    let agent = common::Agent::new(child, &node);

    // A submitter, with no control plane token.
    let module = felixd_testkit::workload("counter");
    let wasm = roles.dir.join(format!("{id}.wasm"));
    std::fs::write(&wasm, &module).unwrap();
    let status = t
        .felixd(&["run", "--id", &id, "--input", &input])
        .args(["--replication-factor", &replication_factor().to_string()])
        .env(
            "FELIX_AUTH_TOKEN_FILE",
            roles.token_file("submitter", false),
        )
        .env_remove("FELIX_CONTROLPLANE_TOKEN_FILE")
        .arg(&wasm)
        .status()
        .unwrap();
    assert!(status.success(), "the submitter's felixd run failed");
    (id, input, agent)
}

/// A port nothing listens on, for the agent to bind.
fn free_addr() -> String {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    listener.local_addr().unwrap().to_string()
}

/// The value of the series that starts with `series`, from a scrape of `addr`.
async fn scrape(addr: &str, series: &str) -> Option<f64> {
    let url = format!("http://{addr}/metrics");
    let body = tokio::task::spawn_blocking(move || {
        ureq::get(&url)
            .call()
            .ok()?
            .body_mut()
            .read_to_string()
            .ok()
    })
    .await
    .unwrap()?;
    body.lines()
        .find(|l| l.starts_with(series))
        .and_then(|l| l.rsplit(' ').next())
        .and_then(|v| v.parse().ok())
}

/// POSTs `body` to the control plane as the operator.
fn operator_post(settings: &Settings, path: &str, body: serde_json::Value) {
    let url = format!(
        "{}/v1/tenants/{}/{path}",
        settings.controlplane_url.trim_end_matches('/'),
        settings.tenant
    );
    let token = settings.controlplane_token.as_ref().unwrap().current();
    let token = token.expose();
    let sent = ureq::post(&url)
        .config()
        .http_status_as_error(false)
        .build()
        .header("Authorization", &format!("Bearer {token}"))
        .send_json(&body)
        .unwrap();
    let status = sent.status().as_u16();
    assert!(
        (200..300).contains(&status) || status == 409,
        "POST {path}: HTTP {status}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn init_refuses_a_felixd_role_that_holds_more_than_its_grants() {
    let Some(t) = test_felix_in(Some("seeded")).await else {
        return;
    };
    let wider = Policy {
        subject: grants::Role::Node.subject("seeded"),
        object: format!("stream:{}/seeded.sys/*", t.settings.tenant),
        action: "stream.publish".to_owned(),
    };
    operator_post(
        &t.settings,
        "rbac/policies",
        serde_json::to_value(&wider).unwrap(),
    );
    let dir = std::env::temp_dir().join(format!("felixd-seeded-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let module = dir.join("admission.wasm");
    std::fs::write(&module, felixd_testkit::workload("admission")).unwrap();
    let status = t
        .felixd(&[
            "init",
            "--replication-factor",
            &replication_factor().to_string(),
        ])
        .arg(&module)
        .status()
        .unwrap();
    assert!(!status.success(), "init went on past a wider rule");
    let ours: Vec<Policy> = list_policies(&t.settings)
        .into_iter()
        .filter(|p| p.subject.starts_with("role:felixd.seeded."))
        .collect();
    assert_eq!(
        ours,
        [wider],
        "init granted something beside the wider rule"
    );
    std::fs::remove_dir_all(&dir).unwrap();
}

/// `felixd init` leaves `stream.trim` out unless asked, and `--grant-trim`
/// adds the node's two rules (the namespace and `sys.facts`) once each, however often it runs and whether or not a later
/// run repeats the flag.
#[tokio::test(flavor = "multi_thread")]
async fn init_grants_trim_only_with_the_flag() {
    // A namespace of its own, so a rule from an earlier run is not there.
    let Some(t) = test_felix_in(None).await else {
        return;
    };
    let trims = grants::trim_policies(&t.settings.tenant, &t.settings.namespace);
    let dir = std::env::temp_dir().join(format!("felixd-trim-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let module = dir.join("admission.wasm");
    std::fs::write(&module, felixd_testkit::workload("admission")).unwrap();
    let replicas = replication_factor().to_string();
    let trim_rules = |t: &TestFelix| {
        list_policies(&t.settings)
            .iter()
            .filter(|p| trims.contains(p))
            .count()
    };
    for (flags, want) in [
        (&[][..], 0),
        (&["--grant-trim"], 2),
        (&["--grant-trim"], 2),
        (&[], 2),
    ] {
        let status = t
            .felixd(&["init", "--replication-factor", &replicas])
            .args(flags)
            .arg(&module)
            .status()
            .unwrap();
        assert!(status.success(), "felixd init {flags:?} failed");
        assert_eq!(trim_rules(&t), want, "after felixd init {flags:?}");
    }
    std::fs::remove_dir_all(&dir).unwrap();
}

/// `felixd init --grant-driver vm-qemu` writes the plugin's driver role's rules, lease
/// templates included, once however often it runs, and creates the claim
/// caches; plain `init` writes none of them.
#[tokio::test(flavor = "multi_thread")]
async fn init_grants_drivers_only_with_the_flag() {
    let Some(t) = test_felix_in(None).await else {
        return;
    };
    let drivers = grants::driver_policies(&t.settings.tenant, &t.settings.namespace, "vm-qemu");
    let dir = std::env::temp_dir().join(format!("felixd-drivers-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let module = dir.join("admission.wasm");
    std::fs::write(&module, felixd_testkit::workload("admission")).unwrap();
    let replicas = replication_factor().to_string();
    let driver_rules = |t: &TestFelix| {
        list_policies(&t.settings)
            .iter()
            .filter(|p| drivers.contains(p))
            .count()
    };
    for (flags, want) in [
        (&[][..], 0),
        (&["--grant-driver", "vm-qemu"], drivers.len()),
        (&["--grant-driver", "vm-qemu"], drivers.len()),
        (&[], drivers.len()),
    ] {
        let status = t
            .felixd(&["init", "--replication-factor", &replicas])
            .args(flags)
            .arg(&module)
            .status()
            .unwrap();
        assert!(status.success(), "felixd init {flags:?} failed");
        assert_eq!(driver_rules(&t), want, "after felixd init {flags:?}");
    }
    for cache in [names::DRIVER_LEASES, names::DRIVER_HOSTS, names::OBSERVED] {
        assert!(
            felixd_agent::admin::cache_exists(&t.settings, cache)
                .await
                .unwrap(),
            "{cache}"
        );
    }
    std::fs::remove_dir_all(&dir).unwrap();
}

/// A namespace an earlier `init` set up holds the node's write on
/// `workloads`, which builds before #238 need to mark a workload failed.
/// `init` neither refuses it nor takes it back, and never writes it.
#[tokio::test(flavor = "multi_thread")]
async fn init_keeps_the_nodes_retired_workloads_write_and_never_writes_it() {
    let Some(t) = test_felix_in(None).await else {
        return;
    };
    let retired = grants::retired_policies(&t.settings.tenant, &t.settings.namespace);
    let dir = std::env::temp_dir().join(format!("felixd-retired-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let module = dir.join("admission.wasm");
    std::fs::write(&module, felixd_testkit::workload("admission")).unwrap();
    let replicas = replication_factor().to_string();
    let init = |t: &TestFelix| {
        let status = t
            .felixd(&["init", "--replication-factor", &replicas])
            .arg(&module)
            .status()
            .unwrap();
        assert!(status.success(), "felixd init failed");
    };
    let held = |t: &TestFelix| {
        list_policies(&t.settings)
            .iter()
            .filter(|p| retired.contains(p))
            .count()
    };
    init(&t);
    assert_eq!(held(&t), 0, "init granted the retired write");
    operator_post(
        &t.settings,
        "rbac/policies",
        serde_json::to_value(&retired[0]).unwrap(),
    );
    init(&t);
    assert_eq!(held(&t), 1, "init took the retired write back");
    std::fs::remove_dir_all(&dir).unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn init_refuses_old_system_streams_in_the_namespace() {
    let Some(t) = test_felix_in(Some("legacy")).await else {
        return;
    };
    operator_post(
        &t.settings,
        "namespaces",
        serde_json::json!({"namespace": "legacy", "display_name": "legacy"}),
    );
    operator_post(
        &t.settings,
        "namespaces/legacy/streams",
        serde_json::json!({
            "stream": "sys.specs", "kind": "Stream", "shards": 1,
            "replication_factor": replication_factor(),
            "retention": {"max_age_seconds": null, "max_size_bytes": null},
            "consistency": if replication_factor() > 1 { "Quorum" } else { "Leader" },
            "delivery": "AtLeastOnce", "durable": true,
        }),
    );
    let dir = std::env::temp_dir().join(format!("felixd-legacy-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let module = dir.join("admission.wasm");
    std::fs::write(&module, felixd_testkit::workload("admission")).unwrap();
    let before = list_policies(&t.settings).len();
    let init = t
        .felixd(&[
            "init",
            "--replication-factor",
            &replication_factor().to_string(),
        ])
        .arg(&module)
        .stderr(std::process::Stdio::piped())
        .output()
        .unwrap();
    assert!(!init.status.success(), "init went on past an old sys.specs");
    assert!(
        String::from_utf8_lossy(&init.stderr).contains("legacy/sys.specs"),
        "{}",
        String::from_utf8_lossy(&init.stderr)
    );
    assert_eq!(
        list_policies(&t.settings).len(),
        before,
        "init granted something"
    );

    std::fs::remove_dir_all(&dir).unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn admission_is_refused_in_the_system_namespace() {
    let Some((t, roles)) = roles().await else {
        return;
    };
    let admission = roles.settings(&t, "admission");
    let created = ensure_stream(&admission, "sys.forged", kind()).await;
    let error = created.expect_err("admission created a stream in the system namespace");
    assert!(format!("{error:#}").contains("HTTP 403"), "{error:#}");
    let felix = Felix::connect(&admission).await.unwrap();
    // It publishes to sys.intake, where it hands itself the tenant's rules
    // and revocations, and nowhere else there. A request it published would
    // be decided like any other; it writes sys.specs itself anyway.
    for stream in [names::FACTS] {
        let error = felix
            .publish(stream, vec![0])
            .await
            .expect_err(&format!("admission published to {stream}"));
        assert!(forbidden(&error), "{stream}: {error:#}");
    }
}

/// The submitter owns the workload it created, so a request from another
/// principal to stop it is refused, and its own is accepted (#380).
#[tokio::test(flavor = "multi_thread")]
async fn only_the_principal_that_created_a_workload_may_stop_it() {
    let Some((t, roles)) = roles().await else {
        return;
    };
    let (id, input, _agent) = submitted(&t, roles, &[]).await;
    let module = felixd_testkit::workload("counter");
    let mut stop = admission::running(&id, &felixd_core::module::hash(&module), vec![input]);
    stop.state = felixd_core::spec::WorkloadState::Stopped;
    let ask = |felix: Felix, spec| {
        let (id, module) = (id.clone(), module.clone());
        async move {
            admission::request(
                &felix,
                &id,
                module,
                spec,
                replication_factor(),
                Duration::from_secs(60),
            )
            .await
            .unwrap()
        }
    };
    let other = Felix::connect(&t.settings).await.unwrap();
    match ask(other, stop.clone()).await {
        admission::Submitted::Rejected { reason, detail, .. } => {
            assert_eq!(reason, felixd_core::admission::Reason::NotOwner, "{detail}");
            assert!(detail.contains("p:felixd-submitter"), "{detail}");
        }
        other => panic!("another principal's stop was not refused: {other}"),
    }
    let owner = Felix::connect(&roles.settings(&t, "submitter"))
        .await
        .unwrap();
    let stopped = ask(owner, stop).await;
    assert!(
        matches!(stopped, admission::Submitted::Accepted { .. }),
        "{stopped}"
    );
    let owners: Vec<Option<String>> = t
        .read_all(names::SPECS)
        .await
        .into_iter()
        .filter_map(|(_, r)| SpecRecord::decode(&r).ok())
        .filter(|r| r.id == id && r.admitted.is_some())
        .map(|r| r.spec.owner)
        .collect();
    assert_eq!(
        owners,
        vec![Some("p:felixd-submitter".to_owned()); 2],
        "the spec records of {id}"
    );
}

/// With `felixd init --grant-driver vm-qemu`, host h1's vm-qemu driver
/// claims its own host and no other, and writes that host's action log only
/// through the host claim's lease token. Its resource claims are its
/// plugin's keys alone.
#[tokio::test(flavor = "multi_thread")]
async fn a_hosts_driver_writes_its_own_action_log_through_its_host_claim() {
    use felixd_driver::actions::{self, ActionLog, Intent, Verdict};
    use felixd_driver::claim::{self, Claimer, Tokens};
    use felixd_driver::observed::{self, Reporter};

    let Some((t, _roles)) = roles().await else {
        return;
    };
    let refresh = PathBuf::from(std::env::var("FELIXD_GRANTS_DIR").unwrap())
        .join("felixd-driver-refresh.jwt");
    if !refresh.exists() {
        assert!(
            std::env::var_os("FELIXD_REQUIRE_FELIX").is_none(),
            "FELIXD_REQUIRE_FELIX is set but the test stack minted no driver token"
        );
        eprintln!("skipping: the test stack minted no driver token");
        return;
    }
    let dir = std::env::temp_dir().join(format!("felixd-driver-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let module = dir.join("admission.wasm");
    std::fs::write(&module, felixd_testkit::workload("admission")).unwrap();
    let status = t
        .felixd(&[
            "init",
            "--replication-factor",
            &replication_factor().to_string(),
            "--grant-driver",
            "vm-qemu=vm-placement",
        ])
        .arg(&module)
        .status()
        .unwrap();
    assert!(status.success(), "felixd init --grant-driver failed");
    for host in ["h1", "h2"] {
        ensure_stream(&t.settings, &actions::stream(host, "vm-qemu"), kind())
            .await
            .unwrap();
    }
    // The controller's output stream, which its holder writes.
    ensure_stream(&t.settings, &names::output_stream("vm-placement"), kind())
        .await
        .unwrap();
    // The driver's token, refreshed now that init has granted its role.
    let (access, next) = refreshed(&t.settings, &refresh);
    std::fs::write(&refresh, next).unwrap();
    let quic = felixd_agent::tls::broker_quic_config(t.settings.ca_file.as_deref(), None).unwrap();
    let config = felix_client::ClientConfig {
        auth_tenant_id: Some(t.settings.tenant.clone()),
        token_provider: Some(std::sync::Arc::new(
            felixd_agent::settings::TokenSource::from(Secret::new(&access)),
        )),
        ..felix_client::ClientConfig::optimized_defaults(quic)
    };
    let client = std::sync::Arc::new(
        felix_client::Client::connect_seeds(
            &t.settings.brokers,
            &t.settings.server_name,
            config,
            felix_client::ReconnectPolicy::default(),
        )
        .await
        .unwrap(),
    );
    let store = claim::Felix {
        client: client.clone(),
        tenant: t.settings.tenant.clone(),
        namespace: GRANTED.to_owned(),
    };
    let claimer = |prefix: &str, leases: &str, epochs: &str| Claimer {
        store: store.clone(),
        owner: "h1".to_owned(),
        prefix: prefix.to_owned(),
        leases: leases.to_owned(),
        epochs: epochs.to_owned(),
        timing: felixd_core::lease::LeaseTiming {
            ttl: Duration::from_secs(6),
        },
        tokens: Tokens::Required,
    };
    let hosts = claimer("", names::DRIVER_HOSTS, names::DRIVER_HOST_EPOCHS);
    // A new cache's shard answers once its leader is ready.
    eventually("the driver caches", Duration::from_secs(30), || async {
        claim::Store::get(&store, names::DRIVER_HOSTS, "h1.vm-qemu")
            .await
            .ok()
    })
    .await;
    let host = hosts
        .claim("h1.vm-qemu")
        .await
        .unwrap()
        .expect("h1's own host key is free");
    assert!(host.token.is_some(), "the host claim carries a lease token");
    // Another host's key is not this driver's to claim.
    let refused = hosts.claim("h2.vm-qemu").await.unwrap_err();
    assert!(forbidden(&refused), "{refused:#}");

    let log = actions::Felix::under(&client, &t.settings.tenant, GRANTED, &host)
        .await
        .unwrap();
    let (mut opened, open) = ActionLog::open(log, &host, "h1").await.unwrap();
    assert!(open.is_empty());
    let start = Intent {
        resource: "vm-qemu.vm.a".to_owned(),
        epoch: 1,
        desired_version: 1,
        step: "start".to_owned(),
    };
    let at = opened.intent(start).await.unwrap();
    opened.outcome(at, Verdict::Done, "").await.unwrap();
    // The driver's own grants reach no host's action log: only the claim's
    // token does.
    let own = client
        .publish_if(
            &t.settings.tenant,
            GRANTED,
            &actions::stream("h1", "vm-qemu"),
            None,
            vec![b"not through the claim".to_vec()],
            opened.tail(),
        )
        .await
        .unwrap_err();
    assert!(forbidden(&own), "{own:#}");

    // Resource claims: the plugin's keys, not another plugin's.
    let resources = claimer("vm-qemu.", names::DRIVER_LEASES, names::DRIVER_EPOCHS);
    let vm = resources
        .claim("vm-qemu.vm.a")
        .await
        .unwrap()
        .expect("a free resource key is claimed");
    assert!(vm.token.is_some());
    let other = claimer("ctr-runc.", names::DRIVER_LEASES, names::DRIVER_EPOCHS);
    let refused = other.claim("ctr-runc.ctr.a").await.unwrap_err();
    assert!(forbidden(&refused), "{refused:#}");

    // Observed state: the resource claim's token writes its entry, and the
    // driver its event on the plugin's one stream, which init made.
    let tenant = &t.settings.tenant;
    let reporter = Reporter {
        host: "h1".to_owned(),
        events: observed::FelixEvents::of(&client, tenant, GRANTED, &host).unwrap(),
    };
    // The stream outlives a run against the same broker: only this run's
    // events count.
    let before = t.felix.tail(&observed::events("vm-qemu")).await.unwrap();
    let entry = observed::Felix::under(&client, tenant, GRANTED, &vm)
        .await
        .unwrap();
    let wrote = reporter
        .report(&entry, &vm, 1, serde_json::json!({"state": "running"}))
        .await
        .unwrap();
    assert_eq!(
        Reporter::<observed::FelixEvents>::floor(&entry)
            .await
            .unwrap(),
        1
    );
    let events = t
        .read_readable(&observed::events("vm-qemu"))
        .await
        .into_iter()
        .filter(|(at, _)| *at >= before)
        .map(|(at, payload)| {
            observed::Event::decode(&payload)
                .unwrap_or_else(|e| panic!("{at}: {e:#}: {:?}", String::from_utf8_lossy(&payload)))
        })
        .collect::<Vec<_>>();
    assert_eq!(
        events,
        [observed::Event {
            resource: "vm-qemu.vm.a".to_owned(),
            observed: wrote,
        }]
    );
    // The driver's own grants write no entry, and a resource's token writes
    // no other resource's.
    let own = client
        .cache_put(
            tenant,
            GRANTED,
            names::OBSERVED,
            "vm-qemu.vm.a",
            bytes::Bytes::from_static(b"{}"),
            None,
        )
        .await
        .unwrap_err();
    assert!(forbidden(&own), "{own:#}");
    let vm_b = resources
        .claim("vm-qemu.vm.b")
        .await
        .unwrap()
        .expect("a free resource key is claimed");
    let under_b = client
        .with_identity(tenant, vm_b.token.clone().unwrap())
        .await
        .unwrap();
    let refused = under_b
        .cache_put(
            tenant,
            GRANTED,
            names::OBSERVED,
            "vm-qemu.vm.a",
            bytes::Bytes::from_static(b"{}"),
            None,
        )
        .await
        .unwrap_err();
    assert!(forbidden(&refused), "{refused:#}");

    // Desired state: the driver follows its resource's entry, which the
    // controllers write, and reads no other plugin's.
    use felixd_driver::desired::{self, Desired, Tracker, Watch};
    let source = desired::Felix {
        client: client.clone(),
        tenant: tenant.clone(),
        namespace: GRANTED.to_owned(),
        place: desired::Place::Cache,
    };
    t.felix
        .cache_delete(names::DESIRED, "vm-qemu.vm.a")
        .await
        .unwrap();
    let mut watch = Watch::open(source.clone(), Tracker::new("vm-qemu.vm.a"))
        .await
        .unwrap();
    t.felix
        .cache_put(
            names::DESIRED,
            "vm-qemu.vm.a",
            bytes::Bytes::from_static(b"one"),
        )
        .await
        .unwrap();
    let Desired::Set {
        version: first,
        value,
    } = next_desired(&mut watch).await
    else {
        panic!("the entry was set")
    };
    assert_eq!(value, b"one");
    t.felix
        .cache_put(
            names::DESIRED,
            "vm-qemu.vm.a",
            bytes::Bytes::from_static(b"two"),
        )
        .await
        .unwrap();
    let Desired::Set {
        version: second,
        value,
    } = next_desired(&mut watch).await
    else {
        panic!("the entry was set again")
    };
    assert_eq!(value, b"two");
    assert!(second > first, "{second} after {first}");
    t.felix
        .cache_delete(names::DESIRED, "vm-qemu.vm.a")
        .await
        .unwrap();
    assert!(matches!(
        next_desired(&mut watch).await,
        Desired::Deleted { .. }
    ));
    let refused = desired::Source::get(&source, "ctr-runc.ctr.a")
        .await
        .unwrap_err();
    assert!(forbidden(&refused), "{refused:#}");

    // A controller's view: the version is the output's offset, a deleted key
    // is a delete at once, and no entry is nothing to act on. An entry is
    // checked against the output it names.
    let view = desired::Felix {
        place: desired::Place::View {
            controller: "vm-placement".to_owned(),
            view: "desired".to_owned(),
        },
        ..source.clone()
    };
    let controller = names::output_stream("vm-placement");
    let key = format!("vm-qemu.vm.{}", std::process::id());
    let entry_key = felixd_core::views::entry_key("vm-placement", "desired", &key);
    let output = |payload: &[u8]| {
        felixd_core::output::encode_addressed(
            felixd_core::output::OutputHeader {
                input_offset: 0,
                index: 0,
            },
            1,
            felixd_core::output::Addressed {
                name: "desired",
                key: Some(key.as_bytes()),
                payload,
            },
        )
        .unwrap()
    };
    let put_entry = |at: u64, value: felixd_core::views::Value| {
        let felix = &t.felix;
        let entry_key = entry_key.clone();
        async move {
            felix
                .cache_put(
                    names::VIEWS,
                    &entry_key,
                    bytes::Bytes::from(felixd_core::views::Entry { at, value }.encode()),
                )
                .await
                .unwrap()
        }
    };
    assert_eq!(
        desired::Source::get(&view, &key).await.unwrap(),
        desired::Found::NotYet
    );
    let mut watch = Watch::open(view.clone(), Tracker::new(&key)).await.unwrap();
    let set_at = t.felix.tail(&controller).await.unwrap();
    t.felix.publish(&controller, output(b"one")).await.unwrap();
    put_entry(set_at, felixd_core::views::Value::Payload(b"one".to_vec())).await;
    assert_eq!(
        next_desired(&mut watch).await,
        Desired::Set {
            version: set_at,
            value: b"one".to_vec()
        }
    );
    let found = desired::Source::get(&view, &key).await.unwrap();
    // An entry the controller never wrote, as any node of the namespace
    // could put there, is never handed out: one that says other than its
    // output, one naming an offset past the stream's end, and one naming a
    // record that is not this resource's output.
    put_entry(
        set_at,
        felixd_core::views::Value::Payload(b"forged".to_vec()),
    )
    .await;
    assert_eq!(
        desired::Source::get(&view, &key).await.unwrap(),
        desired::Found::NotYet
    );
    put_entry(
        u64::MAX,
        felixd_core::views::Value::Payload(b"forged".to_vec()),
    )
    .await;
    assert_eq!(
        desired::Source::get(&view, &key).await.unwrap(),
        desired::Found::NotYet
    );
    // Too large for the cache: read from the output it names.
    put_entry(set_at, felixd_core::views::Value::Elsewhere).await;
    assert_eq!(found, desired::Source::get(&view, &key).await.unwrap());
    let deleted_at = t.felix.tail(&controller).await.unwrap();
    t.felix.publish(&controller, output(b"")).await.unwrap();
    put_entry(deleted_at, felixd_core::views::Value::Deleted).await;
    assert_eq!(
        next_desired(&mut watch).await,
        Desired::Deleted {
            version: Some(deleted_at)
        }
    );
    let found = desired::Source::get(&view, &key).await.unwrap();
    assert_eq!(
        found,
        desired::Found::Deleted {
            version: deleted_at
        }
    );
    // Not another plugin's keys of the view.
    let refused = desired::Source::get(&view, "ctr-runc.ctr.a")
        .await
        .unwrap_err();
    assert!(forbidden(&refused), "{refused:#}");
    std::fs::remove_dir_all(&dir).unwrap();
}

/// The next thing a driver's desired watch hands out, within 30 s.
async fn next_desired(
    watch: &mut felixd_driver::desired::Watch,
) -> felixd_driver::desired::Desired {
    tokio::time::timeout(Duration::from_secs(30), watch.next())
        .await
        .expect("a desired change in time")
        .unwrap()
}

/// Another principal cannot have a workload of its own read the submitter's
/// output, which the node would otherwise read for it with its own grant on
/// the namespace; the submitter can.
#[tokio::test(flavor = "multi_thread")]
async fn only_the_owner_may_have_a_workload_read_its_workloads_output() {
    let Some((t, roles)) = roles().await else {
        return;
    };
    let (id, _input, _agent) = submitted(&t, roles, &[]).await;
    let module = felixd_testkit::workload("counter");
    let ask = |felix: Felix, reader: String| {
        let module = module.clone();
        let reads = admission::running(
            &reader,
            &felixd_core::module::hash(&module),
            vec![names::output_stream(&id)],
        );
        async move {
            admission::request(
                &felix,
                &reader,
                module,
                reads,
                replication_factor(),
                Duration::from_secs(60),
            )
            .await
            .unwrap()
        }
    };
    let other = Felix::connect(&t.settings).await.unwrap();
    match ask(other, format!("{id}-other")).await {
        admission::Submitted::Rejected { reason, detail, .. } => {
            assert_eq!(
                reason,
                felixd_core::admission::Reason::NotReader,
                "{detail}"
            );
            assert!(detail.contains(&names::output_stream(&id)), "{detail}");
        }
        other => panic!("another principal's workload may read the output: {other}"),
    }
    let owner = Felix::connect(&roles.settings(&t, "submitter"))
        .await
        .unwrap();
    // Under an id of its own: the refused request made the other principal
    // the owner of the first.
    let accepted = ask(owner, format!("{id}-reader")).await;
    assert!(
        matches!(accepted, admission::Submitted::Accepted { .. }),
        "{accepted}"
    );
}
