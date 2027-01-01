//! Multi-workload key sharding for `felixd-sdk` services (#458).
//!
//! A service that outgrows one workload runs as a fixed number of workloads,
//! such as `customers-0` to `customers-15`, each running the same module with
//! `shard` and `shards` in its settings. A key belongs to the shard its
//! SHA-256 names ([`shard_for_key`]), and a sharded workload refuses calls for
//! keys that belong to another shard with [`crate::code::WRONG_SHARD`].

use sha2::{Digest, Sha256};

use crate::{Refused, code};

/// The default number of shards when a workload sets `shard` without `shards`.
pub const DEFAULT_SHARDS: u32 = 16;

/// Deterministically maps `key` to a shard in `0..total_shards` using SHA-256.
///
/// # Panics
///
/// Panics if `total_shards == 0`.
pub fn shard_for_key(key: &str, total_shards: u32) -> u32 {
    assert!(total_shards > 0, "total_shards must be at least 1");
    let hash = Sha256::digest(key.as_bytes());
    let prefix = u64::from_be_bytes([
        hash[0], hash[1], hash[2], hash[3], hash[4], hash[5], hash[6], hash[7],
    ]);
    (prefix % u64::from(total_shards)) as u32
}

/// The workload id for `key` under a sharded `service`, such as `customers-7`.
///
/// # Panics
///
/// Panics if `total_shards == 0`.
pub fn shard_workload_id(service: &str, key: &str, total_shards: u32) -> String {
    format!("{service}-{}", shard_for_key(key, total_shards))
}

/// Which shard of a sharded service this workload serves.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ShardConfig {
    /// Zero-based index of this workload's shard (`0..total`).
    pub shard: u32,
    /// Total number of shards (`>= 1`).
    pub total: u32,
}

impl ShardConfig {
    /// Builds a validated [`ShardConfig`], refusing `total == 0` or
    /// `shard >= total`.
    pub fn new(shard: u32, total: u32) -> Result<ShardConfig, String> {
        if total == 0 {
            return Err("shards must be at least 1".to_owned());
        }
        if shard >= total {
            return Err(format!(
                "shard {shard} is out of range for shards={total} (expected 0..{total})"
            ));
        }
        Ok(ShardConfig { shard, total })
    }

    /// Parses optional `shard` and `shards` settings from a workload's
    /// configured key-value settings.
    ///
    /// - Neither present: returns `Ok(None)` (unsharded workload).
    /// - `shard` present without `shards`: defaults `total` to
    ///   [`DEFAULT_SHARDS`].
    /// - `shards` present without `shard`: returns an error.
    /// - Unrelated settings are ignored so callers can combine sharding with
    ///   their own settings.
    pub fn from_settings<'a>(
        settings: impl IntoIterator<Item = (&'a str, &'a str)>,
    ) -> Result<Option<ShardConfig>, String> {
        let mut shard: Option<u32> = None;
        let mut total: Option<u32> = None;
        for (name, value) in settings {
            match name {
                "shard" => {
                    let parsed = value.parse::<u32>().map_err(|_| {
                        format!("setting `shard` must be an integer, got {value:?}")
                    })?;
                    shard = Some(parsed);
                }
                "shards" => {
                    let parsed = value.parse::<u32>().map_err(|_| {
                        format!("setting `shards` must be an integer, got {value:?}")
                    })?;
                    total = Some(parsed);
                }
                _ => {}
            }
        }
        match (shard, total) {
            (None, None) => Ok(None),
            (None, Some(_)) => Err("setting `shards` requires `shard`".to_owned()),
            (Some(shard), total) => {
                ShardConfig::new(shard, total.unwrap_or(DEFAULT_SHARDS)).map(Some)
            }
        }
    }

    /// Whether `key` belongs to this shard.
    pub fn owns(&self, key: &str) -> bool {
        shard_for_key(key, self.total) == self.shard
    }

    /// Checks that `key` belongs to this shard, returning a typed
    /// [`code::WRONG_SHARD`] refusal otherwise.
    pub fn check(&self, key: &str) -> Result<(), Refused> {
        let expected = shard_for_key(key, self.total);
        if expected == self.shard {
            Ok(())
        } else {
            Err(Refused::new(
                code::WRONG_SHARD,
                format!(
                    "key {key:?} belongs to shard {expected}, not shard {} of {}",
                    self.shard, self.total
                ),
            ))
        }
    }
}
