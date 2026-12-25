//! The service's configuration: its ceilings, the targets that may be called
//! on private addresses or in the clear, and the credentials.
//!
//! It is JSON, read once at start. A credential's file is read when a call
//! needs it, so a rotated secret needs no restart.

use std::collections::BTreeMap;
use std::net::IpAddr;
use std::path::{Path, PathBuf};

use anyhow::{Context, Result, bail, ensure};
use serde::Deserialize;

use felixd_core::guest_names::within;

use crate::target::{Target, is_token};

/// What the service is set up with.
#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    #[serde(default)]
    pub limits: Limits,
    /// Targets that may be called on private and unique-local addresses, such
    /// as a NAS at home.
    #[serde(default)]
    pub private: Vec<String>,
    /// Targets that may be called over `http`.
    #[serde(default)]
    pub plain: Vec<String>,
    /// Targets whose calls may take longer than `limits.call_ms`, each with
    /// its own ceiling in milliseconds, up to ten minutes, such as a model
    /// that answers at length. The agent must wait as long: its
    /// `--executor-service-finish-ms`.
    #[serde(default)]
    pub slow: BTreeMap<String, u64>,
    /// Addresses and ranges the cluster itself uses, such as `10.0.0.0/24`.
    /// Never called, whatever `private` says.
    #[serde(default)]
    pub cluster: Vec<String>,
    /// Roots to trust beside the system's, for a private CA.
    #[serde(default)]
    pub ca_file: Option<PathBuf>,
    #[serde(default)]
    pub credential: BTreeMap<String, Credential>,
}

/// The largest answer body a response record holds beside its head and the
/// record's own fields.
pub const MAX_ANSWER_BYTES: u64 =
    (felixd_core::MAX_WRITE_BYTES - felixd_core::web::MAX_HEAD - 4096) as u64;

/// The ceilings, which a request may lower and never raise.
#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields, default)]
pub struct Limits {
    /// The longest a call takes, from resolving the host to the answer's
    /// last byte.
    pub call_ms: u64,
    /// The largest request body sent.
    pub request_bytes: u64,
    /// The largest answer body taken.
    pub answer_bytes: u64,
    /// Calls at a time.
    pub calls: usize,
    /// Calls at a time to one host and port.
    pub per_target: usize,
}

impl Default for Limits {
    fn default() -> Self {
        Limits {
            call_ms: 60_000,
            request_bytes: 8 << 20,
            answer_bytes: 4 << 20,
            calls: 32,
            per_target: 8,
        }
    }
}

/// One credential: where the secret is, how it is sent, and to whom.
#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Credential {
    pub file: PathBuf,
    /// The header it goes in, such as `authorization`.
    pub header: String,
    /// What goes before the secret, such as `Bearer `.
    #[serde(default)]
    pub prefix: String,
    /// The targets it is sent to, whatever a spec says.
    pub targets: Vec<String>,
    /// The tenants it is sent for.
    pub tenants: Vec<String>,
}

/// An address or a range, as `cluster` lists it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Range {
    pub base: IpAddr,
    pub bits: u8,
}

impl Range {
    pub fn parse(text: &str) -> Result<Range> {
        let (base, bits) = match text.split_once('/') {
            Some((base, bits)) => (base, Some(bits)),
            None => (text, None),
        };
        let base: IpAddr = base
            .parse()
            .with_context(|| format!("{text:?} is not an address"))?;
        let most = if base.is_ipv4() { 32 } else { 128 };
        let bits = match bits {
            Some(bits) => bits
                .parse()
                .ok()
                .filter(|b| *b <= most)
                .with_context(|| format!("{text:?} has no prefix length up to {most}"))?,
            None => most,
        };
        Ok(Range { base, bits })
    }

    pub fn contains(&self, ip: IpAddr) -> bool {
        match (self.base, ip) {
            (IpAddr::V4(base), IpAddr::V4(ip)) => prefix(
                u128::from(u32::from(base)) << 96,
                u128::from(u32::from(ip)) << 96,
                self.bits,
            ),
            (IpAddr::V6(base), IpAddr::V6(ip)) => {
                prefix(u128::from(base), u128::from(ip), self.bits)
            }
            _ => false,
        }
    }
}

fn prefix(a: u128, b: u128, bits: u8) -> bool {
    bits == 0 || (a ^ b) >> (128 - u32::from(bits)) == 0
}

/// Headers a credential can't go in, since the service writes them itself or
/// they would change how the call is made.
const NOT_FOR_A_CREDENTIAL: [&str; 6] = [
    "host",
    "content-length",
    "connection",
    "transfer-encoding",
    "idempotency-key",
    "cookie",
];

impl Config {
    pub fn read(path: &Path) -> Result<Config> {
        let text = std::fs::read(path).with_context(|| format!("reading {}", path.display()))?;
        let config: Config =
            serde_json::from_slice(&text).with_context(|| format!("reading {}", path.display()))?;
        config.check()?;
        Ok(config)
    }

    /// Refuses a configuration that would send a secret in the clear, or that
    /// has no use.
    pub fn check(&self) -> Result<()> {
        let l = self.limits;
        ensure!(
            l.call_ms > 0 && l.calls > 0 && l.per_target > 0 && l.answer_bytes > 0,
            "limits must be above 0"
        );
        ensure!(
            l.answer_bytes <= MAX_ANSWER_BYTES,
            "answer_bytes is at most {MAX_ANSWER_BYTES}, what a response record holds with its head"
        );
        for (list, targets) in [("private", &self.private), ("plain", &self.plain)] {
            for target in targets {
                Target::parse_prefix(target)
                    .with_context(|| format!("{list} target {target:?}"))?;
            }
        }
        for target in &self.plain {
            ensure!(
                target.starts_with("http://"),
                "plain target {target:?} is not http"
            );
        }
        let most = felixd_core::service::MOST_FINISH.as_millis() as u64;
        for (target, &call_ms) in &self.slow {
            Target::parse_prefix(target).with_context(|| format!("slow target {target:?}"))?;
            ensure!(
                call_ms > 0 && call_ms <= most,
                "slow target {target:?} takes 1 to {most} ms, not {call_ms}"
            );
        }
        for range in &self.cluster {
            Range::parse(range)?;
        }
        for (name, credential) in &self.credential {
            let context = || format!("credential {name}");
            ensure!(
                is_token(&credential.header)
                    && credential.header == credential.header.to_ascii_lowercase()
                    && !NOT_FOR_A_CREDENTIAL.contains(&credential.header.as_str())
                    && !credential.header.starts_with("proxy-"),
                "credential {name}'s header {:?} is not a lower-case header it can go in",
                credential.header
            );
            ensure!(
                credential
                    .prefix
                    .bytes()
                    .all(|b| b == b' ' || b.is_ascii_graphic()),
                "credential {name}'s prefix holds a byte a header can't"
            );
            ensure!(
                !credential.targets.is_empty(),
                "credential {name} has no targets"
            );
            ensure!(
                !credential.tenants.is_empty(),
                "credential {name} has no tenants"
            );
            for target in &credential.targets {
                let parsed = Target::parse_prefix(target).with_context(context)?;
                if !parsed.tls {
                    bail!("credential {name} would be sent in the clear to {target:?}");
                }
            }
        }
        Ok(())
    }

    /// Whether `private` lists `target`, as a name's binding is checked
    /// (#454): the same, or below one that ends in `/`, with no dot segment
    /// or encoded separator on the way.
    pub fn is_private(&self, target: &str) -> bool {
        self.private.iter().any(|p| within(p, target))
    }

    pub fn is_plain(&self, target: &str) -> bool {
        self.plain.iter().any(|p| within(p, target))
    }

    /// The longest a call to `target` may take: the longest of `slow` for
    /// the targets that list it, or `limits.call_ms`.
    pub fn call_ms(&self, target: &str) -> u64 {
        self.slow
            .iter()
            .filter(|(slow, _)| within(slow, target))
            .map(|(_, &ms)| ms)
            .max()
            .unwrap_or(self.limits.call_ms)
    }

    pub fn cluster(&self) -> Vec<Range> {
        self.cluster
            .iter()
            .filter_map(|r| Range::parse(r).ok())
            .collect()
    }
}
