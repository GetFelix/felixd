//! Keeps the broker token file current from a refresh token (#276).
//!
//! A node token lives 900 s by default. `felixd agent --refresh-token-file`
//! spends the refresh token at the control plane's `/token/refresh` before the
//! node token runs out, and writes the new node token over the token file,
//! which [`TokenSource`](crate::settings::TokenSource) reads on every use.
//! Refresh tokens are single use, so the new one is written back over the old
//! before anything else happens.
//!
//! The pattern is the Felix broker's own refresher
//! (`felix-broker-service/src/cluster/credential/refresh.rs`): refresh two
//! thirds of the way through the token's remaining life, back off on failure
//! but never past that point, and persist the refresh half first.

use std::io::Write as _;
use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use anyhow::{Context, Result, bail};
use serde::Deserialize;

use crate::metrics;
use crate::settings::{Secret, read_token};
use crate::tls::ControlPlaneTls;

/// The broker's audience. A token for the control plane's own API would be
/// refused by the brokers.
const AUDIENCE: &str = "felix-broker";

/// Shortest wait between refreshes, so a token that is already late is
/// retried soon but not in a tight loop.
const FLOOR: Duration = Duration::from_secs(5);

/// Most time a refresh request may take. The refresh runs to the end even
/// when felixd is stopping, so this also bounds how long a stop can wait.
const REQUEST_TIMEOUT: Duration = Duration::from_secs(30);

/// How soon to refresh again after a token that does not say when it expires.
const UNKNOWN_EXPIRY: Duration = Duration::from_secs(60);

/// A node token with less than this left at startup is refreshed before the
/// agent connects, so the first connection does not race the expiry.
const STARTUP_MARGIN: i64 = 30;

/// Spends the refresh token in one file to keep the token in another current.
pub struct Refresher {
    url: String,
    tls: ControlPlaneTls,
    token_file: PathBuf,
    refresh_file: PathBuf,
    /// When the node token in `token_file` expires, in seconds since the
    /// epoch, if it says.
    expires_at: Option<i64>,
    failures: u32,
}

impl std::fmt::Debug for Refresher {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Refresher")
            .field("url", &self.url)
            .field("token_file", &self.token_file)
            .field("refresh_file", &self.refresh_file)
            .finish_non_exhaustive()
    }
}

#[derive(Deserialize)]
struct Refreshed {
    felix_token: String,
    refresh_token: String,
}

impl Refresher {
    /// A refresher against the control plane at `controlplane_url`, for
    /// `tenant`. Nothing is read until [`Refresher::prepare`].
    pub fn new(
        controlplane_url: &str,
        tenant: &str,
        tls: ControlPlaneTls,
        token_file: impl Into<PathBuf>,
        refresh_file: impl Into<PathBuf>,
    ) -> Refresher {
        Refresher {
            url: format!(
                "{}/v1/tenants/{}/token/refresh",
                controlplane_url.trim_end_matches('/'),
                tenant
            ),
            tls,
            token_file: token_file.into(),
            refresh_file: refresh_file.into(),
            expires_at: None,
            failures: 0,
        }
    }

    /// Run before the agent connects. Refreshes now if the token file is
    /// missing, unreadable, or expires within half a minute; otherwise only
    /// notes when it expires. An error means there is no usable token.
    pub async fn prepare(&mut self) -> Result<()> {
        let now = now_secs();
        let current = read_token(&self.token_file).ok();
        self.expires_at = current.as_ref().and_then(|t| expiry(t.expose()));
        metrics::token_expires_at(self.expires_at);
        let usable = match (&current, self.expires_at) {
            (None, _) => false,
            (Some(_), Some(exp)) => exp - now > STARTUP_MARGIN,
            // Not a JWT, or no `exp`: nothing says it has expired.
            (Some(_), None) => true,
        };
        if usable {
            return Ok(());
        }
        match self.refresh().await {
            Ok(()) => {
                tracing::info!(expires_at = ?self.expires_at, "refreshed the node token at startup");
                Ok(())
            }
            Err(e) if current.is_some() && self.expires_at.is_some_and(|exp| exp > now) => {
                tracing::warn!(
                    "could not refresh the node token at startup, starting on the current one: {e:#}"
                );
                Ok(())
            }
            Err(e) => Err(e.context(format!(
                "{} has no usable node token and it could not be refreshed from {}",
                self.token_file.display(),
                self.refresh_file.display()
            ))),
        }
    }

    /// Refreshes before each token expires, for as long as the task runs.
    /// Stop it by aborting the task. A refresh already sent finishes on a
    /// blocking thread, so an abort never leaves a token file half written.
    pub async fn run(mut self) {
        loop {
            tokio::time::sleep(self.next_wait(now_secs())).await;
            match self.refresh().await {
                Ok(()) => {
                    self.failures = 0;
                    tracing::info!(expires_at = ?self.expires_at, "refreshed the node token");
                }
                Err(e) => {
                    self.failures = self.failures.saturating_add(1);
                    let left = self.expires_at.map(|exp| exp - now_secs());
                    if left.is_some_and(|left| left <= 0) {
                        tracing::error!(
                            failures = self.failures,
                            "the node token has expired and could not be refreshed; the brokers \
                             refuse this node until a refresh succeeds: {e:#}"
                        );
                    } else {
                        tracing::warn!(
                            failures = self.failures,
                            seconds_left = ?left,
                            "could not refresh the node token, retrying: {e:#}"
                        );
                    }
                }
            }
        }
    }

    /// How long to wait before the next refresh, at `now`.
    fn next_wait(&self, now: i64) -> Duration {
        let due = match self.expires_at {
            Some(exp) => refresh_delay(now, exp),
            None => UNKNOWN_EXPIRY,
        };
        if self.failures == 0 {
            due
        } else {
            // Never past the point the refresh was due: close to expiry every
            // attempt counts.
            backoff(self.failures).min(due)
        }
    }

    /// One refresh: spend the refresh token, save its replacement, then write
    /// the new node token.
    async fn refresh(&mut self) -> Result<()> {
        let agent = self.tls.agent()?;
        let url = self.url.clone();
        let token_file = self.token_file.clone();
        let refresh_file = self.refresh_file.clone();
        // On a blocking thread to the end, so that an abort or a runtime
        // shutdown between the request and the writes cannot lose the
        // replacement refresh token: the runtime waits for blocking work.
        let result = tokio::task::spawn_blocking(move || {
            refresh_blocking(&agent, &url, &token_file, &refresh_file)
        })
        .await
        .context("the refresh thread stopped")?;
        let outcome = match result {
            Ok(access) => {
                self.expires_at = expiry(access.expose());
                if self.expires_at.is_none() {
                    tracing::warn!(
                        "the refreshed node token does not say when it expires, refreshing \
                         again in {}s",
                        UNKNOWN_EXPIRY.as_secs()
                    );
                }
                Ok(())
            }
            Err(e) => Err(e),
        };
        metrics::token_refreshed(outcome.is_ok());
        metrics::token_expires_at(self.expires_at);
        outcome
    }
}

fn refresh_blocking(
    agent: &ureq::Agent,
    url: &str,
    token_file: &Path,
    refresh_file: &Path,
) -> Result<Secret> {
    // Read each time, so a refresh token re-provisioned by hand is used
    // without a restart.
    let refresh = read_token(refresh_file)
        .with_context(|| format!("read the refresh token from {}", refresh_file.display()))?;
    let body = serde_json::json!({
        "refresh_token": refresh.expose(),
        "audience": AUDIENCE,
    });
    let mut response = agent
        .post(url)
        .config()
        .timeout_global(Some(REQUEST_TIMEOUT))
        .build()
        .send_json(&body)
        .with_context(|| format!("POST {url}"))?;
    let status = response.status().as_u16();
    if !(200..300).contains(&status) {
        let text = response
            .body_mut()
            .with_config()
            .limit(64 * 1024)
            .read_to_string()
            .unwrap_or_default();
        bail!("POST {url} answered {status}{}", explain(&text));
    }
    // The body holds both tokens, so no error below quotes it.
    let refreshed: Refreshed = response
        .body_mut()
        .with_config()
        .limit(64 * 1024)
        .read_json()
        .map_err(|_| {
            anyhow::anyhow!("POST {url} answered {status} with a body that is not a token pair")
        })?;
    let access = checked(refreshed.felix_token, "node token")?;
    let next = checked(refreshed.refresh_token, "refresh token")?;
    // The refresh token first. The one sent is spent, so a restart that found
    // the old one would present a spent token and Felix would end the chain.
    // A crash between the two writes costs only this node token: the next
    // start finds the old one and refreshes past it.
    persist(refresh_file, &next)
        .with_context(|| format!("save the new refresh token to {}", refresh_file.display()))?;
    persist(token_file, &access)
        .with_context(|| format!("save the new node token to {}", token_file.display()))?;
    Ok(access)
}

/// A token from the control plane, as the token files must hold it: one
/// word, so [`TokenSource`](crate::settings::TokenSource) reads it back.
fn checked(token: String, what: &str) -> Result<Secret> {
    if token.is_empty() || token.contains(char::is_whitespace) {
        bail!("the control plane returned an empty or malformed {what}");
    }
    Ok(Secret::new(token))
}

/// What an error body says, without the body: only the `code` and `message`
/// (or `error`) fields of a JSON object, cut short. A proxy that echoed the
/// request would otherwise put the refresh token in a log line.
fn explain(body: &str) -> String {
    let Ok(serde_json::Value::Object(fields)) = serde_json::from_str::<serde_json::Value>(body)
    else {
        return String::new();
    };
    let field = |name: &str| {
        fields
            .get(name)
            .and_then(|v| v.as_str())
            .map(|s| s.chars().take(200).collect::<String>())
    };
    let parts: Vec<String> = [field("code"), field("message").or_else(|| field("error"))]
        .into_iter()
        .flatten()
        .collect();
    if parts.is_empty() {
        String::new()
    } else {
        format!(": {}", parts.join(": "))
    }
}

/// Writes `token` to `path` through a temporary and a rename, so the file
/// holds the old token or the new one and never half of either. The file is
/// readable by its owner only.
fn persist(path: &Path, token: &Secret) -> std::io::Result<()> {
    let mut name = path.file_name().unwrap_or_default().to_os_string();
    name.push(".tmp");
    let temporary = path.with_file_name(name);
    // The mode applies only to a file being created, so a temporary left by a
    // crash is not reused with whatever mode it has.
    let _ = std::fs::remove_file(&temporary);
    {
        let mut options = std::fs::OpenOptions::new();
        options.write(true).create_new(true);
        #[cfg(unix)]
        std::os::unix::fs::OpenOptionsExt::mode(&mut options, 0o600);
        let mut file = options.open(&temporary)?;
        file.write_all(token.expose().as_bytes())?;
        file.write_all(b"\n")?;
        // Durable before the rename, or a crash could leave the name pointing
        // at an empty file.
        file.sync_all()?;
    }
    std::fs::rename(&temporary, path)?;
    // The rename itself, durable. Best effort: the new token is in place
    // either way.
    #[cfg(unix)]
    if let Some(dir) = path.parent() {
        let dir = if dir.as_os_str().is_empty() {
            Path::new(".")
        } else {
            dir
        };
        if let Err(e) = std::fs::File::open(dir).and_then(|d| d.sync_all()) {
            tracing::debug!(dir = %dir.display(), "could not sync the directory: {e}");
        }
    }
    Ok(())
}

/// The `exp` claim of a JWT, unchecked: the brokers check the signature, and
/// this only decides when to refresh.
fn expiry(token: &str) -> Option<i64> {
    use base64::Engine as _;
    let mut parts = token.split('.');
    let (_header, payload, _signature) = (parts.next()?, parts.next()?, parts.next()?);
    if parts.next().is_some() {
        return None;
    }
    let bytes = base64::engine::general_purpose::URL_SAFE_NO_PAD
        .decode(payload)
        .ok()?;
    let claims: serde_json::Value = serde_json::from_slice(&bytes).ok()?;
    claims["exp"].as_i64()
}

/// Two thirds of the way through what is left, and no sooner than [`FLOOR`].
/// The last third is room to retry: five minutes at the default 900 s.
fn refresh_delay(now: i64, exp: i64) -> Duration {
    let left = exp.saturating_sub(now);
    if left <= 0 {
        return FLOOR;
    }
    Duration::from_secs(left as u64 * 2 / 3).max(FLOOR)
}

/// 1 s doubling to 60 s.
fn backoff(failures: u32) -> Duration {
    Duration::from_secs(1u64 << failures.saturating_sub(1).min(6)).min(Duration::from_secs(60))
}

fn now_secs() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_secs() as i64)
}

#[cfg(test)]
mod tests;
