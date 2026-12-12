//! `felixd agent --refresh-token-file` against Felix's control plane: an
//! agent given only a refresh token refreshes its node token before it
//! connects, runs a workload on it and writes the next refresh token back,
//! and never logs a token. One given an unusable refresh token and no node
//! token exits 1.
//!
//! Needs a Felix broker; see `common`. The refresh token comes from
//! `FELIXD_TEST_REFRESH_TOKEN_FILE`, which `tests/felix/compose.yaml` mints
//! with `client.jwt`'s grants. The agent writes the next one back to the same
//! file, so the test runs again against the same stack.

mod common;

use std::fs::File;
use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use base64::Engine as _;
use common::{INPUT, LEASE_TTL, assert_uninterrupted, test_felix};

fn refresh_token_file() -> Option<PathBuf> {
    match std::env::var("FELIXD_TEST_REFRESH_TOKEN_FILE") {
        Ok(path) => Some(PathBuf::from(path)),
        Err(_) if std::env::var_os("FELIXD_REQUIRE_FELIX").is_some() => {
            panic!("FELIXD_REQUIRE_FELIX is set but FELIXD_TEST_REFRESH_TOKEN_FILE is not")
        }
        Err(_) => {
            eprintln!("skipping: FELIXD_TEST_REFRESH_TOKEN_FILE is not set");
            None
        }
    }
}

fn scratch(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("felixd-refresh-{name}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

fn read(path: &Path) -> String {
    std::fs::read_to_string(path).unwrap().trim().to_owned()
}

/// A JWT's claims, unchecked.
fn claims(token: &str) -> serde_json::Value {
    let payload = token.split('.').nth(1).expect("a JWT");
    let bytes = base64::engine::general_purpose::URL_SAFE_NO_PAD
        .decode(payload)
        .unwrap();
    serde_json::from_slice(&bytes).unwrap()
}

fn count(i: u64) -> Vec<u8> {
    i.to_be_bytes().to_vec()
}

#[tokio::test(flavor = "multi_thread")]
async fn an_agent_with_only_a_refresh_token_refreshes_and_runs() {
    let Some(refresh_file) = refresh_token_file() else {
        return;
    };
    let Some(t) = test_felix().await else { return };
    let dir = scratch("runs");
    let token_file = dir.join("node.jwt");
    let log = dir.join("agent.log");
    let first_refresh = read(&refresh_file);
    let module = t.submit("counter", &["--snapshot-every", "5"]).await;

    let out = File::create(&log).unwrap();
    let err = out.try_clone().unwrap();
    let ttl = LEASE_TTL.as_millis().to_string();
    let child = t
        .felixd(&["agent", "--node-id", "refresher", "--lease-ttl-ms", &ttl])
        .arg("--refresh-token-file")
        .arg(&refresh_file)
        .env("FELIX_AUTH_TOKEN_FILE", &token_file)
        .env("RUST_LOG", "debug")
        // felixd logs to stdout; stderr carries a panic.
        .stdout(out)
        .stderr(err)
        .spawn()
        .expect("start felixd agent");
    let mut agent = common::Agent::new(child, "refresher");
    t.publish_all(INPUT, (0..10).map(count)).await;
    assert_uninterrupted(&t, &module, 10).await;

    let access = read(&token_file);
    let claims = claims(&access);
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs() as i64;
    let left = claims["exp"].as_i64().expect("exp") - now;
    assert!(
        // The test stack mints tokens for a day
        // (FELIX_EXCHANGE_TOKEN_TTL_SECONDS in compose.yaml), not Felix's
        // default 900 s.
        (60..=86_400).contains(&left),
        "the node token has {left}s left"
    );
    assert!(
        claims["aud"].to_string().contains("felix-broker"),
        "audience {}",
        claims["aud"]
    );
    let next_refresh = read(&refresh_file);
    assert_ne!(
        next_refresh, first_refresh,
        "the refresh token was not replaced"
    );
    #[cfg(unix)]
    for path in [&token_file, &refresh_file] {
        use std::os::unix::fs::PermissionsExt as _;
        let mode = std::fs::metadata(path).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode, 0o600, "{}", path.display());
    }

    agent.terminate();
    assert!(agent.exited(Duration::from_secs(30)).await.success());
    let logged = std::fs::read_to_string(&log).unwrap();
    assert!(logged.contains("node token"), "nothing logged:\n{logged}");
    for (what, token) in [
        ("spent refresh token", &first_refresh),
        ("new refresh token", &next_refresh),
        ("node token", &access),
    ] {
        assert!(!logged.contains(token.as_str()), "the {what} is in the log");
        // The signature alone is enough to forge nothing, but is still
        // a token's bytes.
        if let Some(signature) = token.rsplit('.').next().filter(|s| s.len() > 16) {
            assert!(
                !logged.contains(signature),
                "the {what}'s signature is in the log"
            );
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn an_agent_with_no_usable_token_exits() {
    let Some(_) = refresh_token_file() else {
        return;
    };
    let Some(t) = test_felix().await else { return };
    let dir = scratch("unusable");
    let refresh_file = dir.join("refresh.jwt");
    std::fs::write(&refresh_file, "not-a-refresh-token\n").unwrap();
    let output = t
        .felixd(&["agent", "--node-id", "unusable"])
        .arg("--refresh-token-file")
        .arg(&refresh_file)
        .env("FELIX_AUTH_TOKEN_FILE", dir.join("node.jwt"))
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .output()
        .unwrap();
    let stderr = String::from_utf8_lossy(&output.stderr);
    let logged = String::from_utf8_lossy(&output.stdout);
    assert_eq!(output.status.code(), Some(1), "{stderr}");
    assert!(stderr.contains("no usable node token"), "{stderr}");
    assert!(stderr.contains("403"), "{stderr}");
    assert!(!stderr.contains("not-a-refresh-token"), "{stderr}");
    assert!(!logged.contains("not-a-refresh-token"), "{logged}");
    assert_eq!(read(&refresh_file), "not-a-refresh-token");
    assert!(!dir.join("node.jwt").exists());
}
