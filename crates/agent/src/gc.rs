//! `felixd gc --modules` (#77, piece 1): deletes what the `modules` cache
//! holds that no workload's spec names, such as the chunks of a put that
//! failed part way, or a module admission refused, or one only a workload
//! since deleted ran.
//!
//! What is live is found by marking, not counted: every spec in `workloads`
//! names its module and the module of each upgrade, and a chunk is live when
//! its module is. A Felix cache cannot update a count in the same step as a
//! write to another key, and a mark is wrong only by keeping too much.
//!
//! A key is deleted only once it has been found unnamed, at the same
//! version, for the grace period. Cache entries carry no time, so each run
//! records the keys it found unnamed, with their versions and when it first
//! saw them, under [`RECORD`] in the `modules` cache, and a later run deletes
//! those that have waited long enough. A put rewrites a module's keys, so a
//! module put again while it waits, as a submit always does, has a new
//! version and is kept: the delete is conditional on the version recorded.

use std::collections::{BTreeMap, BTreeSet};

use anyhow::{Context, Result, bail};
use bytes::Bytes;
use felix_client::{CacheCondition, CacheConditionResult};
use felixd_core::names;
use felixd_core::spec::WorkloadSpec;
use serde::{Deserialize, Serialize};

use crate::felix::Felix;

/// The key the candidates are recorded under. Not a module's key, which is
/// lowercase hex, so no module is ever stored there.
pub const RECORD: &str = "gc.modules";

/// How long a key waits, unnamed and unchanged, before it is deleted: longer
/// than a put and the admission of the module it put take.
pub const DEFAULT_GRACE_SECS: u64 = 3600;

/// The keys a run found unnamed: for each, the version it had and when a run
/// first found it unnamed at that version, in milliseconds since the Unix
/// epoch.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Recorded {
    pub keys: BTreeMap<String, Seen>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Seen {
    pub version: u64,
    pub since_ms: u64,
}

/// What a run decided.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Plan {
    /// Keys to delete, if still at these versions.
    pub delete: Vec<(String, u64)>,
    /// What to record for the next run: unnamed keys still waiting.
    pub record: Recorded,
}

/// What a run did.
#[derive(Debug, Default)]
pub struct Report {
    /// Module and chunk keys a spec names.
    pub live: usize,
    /// Keys deleted, or that would be with `--dry-run`.
    pub deleted: Vec<String>,
    /// Keys left because they changed since they were recorded.
    pub changed: Vec<String>,
    /// Unnamed keys waiting out the grace period, with how long is left, in
    /// seconds.
    pub waiting: Vec<(String, u64)>,
}

/// The module a key of the `modules` cache belongs to: the key itself for a
/// module, the part before the slash for one of its chunks. `None` for a key
/// that is neither, such as [`RECORD`]: those are left alone.
pub fn module_of(key: &str) -> Option<&str> {
    let (module, chunk) = match key.split_once('/') {
        Some((module, chunk)) => (module, Some(chunk)),
        None => (key, None),
    };
    let hex = module.len() == 64
        && module
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b));
    let chunk = chunk.is_none_or(|n| !n.is_empty() && n.bytes().all(|b| b.is_ascii_digit()));
    (hex && chunk).then_some(module)
}

/// The modules `specs` name: each spec's module and its upgrades'.
pub fn named<'a>(specs: impl IntoIterator<Item = &'a WorkloadSpec>) -> BTreeSet<String> {
    let mut named = BTreeSet::new();
    for spec in specs {
        named.insert(spec.module.clone());
        named.extend(spec.upgrades.iter().map(|u| u.module.clone()));
    }
    named
}

/// Decides a run: of `unnamed`, the module and chunk keys no spec names with
/// their versions now, those `recorded` at the same version at least
/// `grace_ms` before `now_ms` are deleted, and the rest are recorded, keeping
/// when each was first seen at its version.
pub fn plan(
    unnamed: &BTreeMap<String, u64>,
    recorded: &Recorded,
    now_ms: u64,
    grace_ms: u64,
) -> Plan {
    let mut plan = Plan::default();
    for (key, version) in unnamed {
        let seen = match recorded.keys.get(key) {
            Some(seen) if seen.version == *version => *seen,
            _ => Seen {
                version: *version,
                since_ms: now_ms,
            },
        };
        if now_ms.saturating_sub(seen.since_ms) >= grace_ms && seen.since_ms < now_ms {
            plan.delete.push((key.clone(), *version));
        } else {
            plan.record.keys.insert(key.clone(), seen);
        }
    }
    plan
}

/// Runs a collection of the `modules` cache: marks what the specs in
/// `workloads` name, deletes what has waited out `grace_ms` unnamed and
/// unchanged, and records the rest. With `dry_run` it reads only.
pub async fn modules(felix: &Felix, grace_ms: u64, dry_run: bool) -> Result<Report> {
    let mut specs = Vec::new();
    for (id, value) in felix.entries(names::WORKLOADS).await? {
        // A spec that cannot be read might name anything, so nothing is
        // deleted.
        let spec = WorkloadSpec::decode(&value).with_context(|| {
            format!("the spec of workload {id} does not read, so nothing is collected")
        })?;
        specs.push(spec);
    }
    let named = named(&specs);
    let mut report = Report::default();
    let mut unnamed = BTreeMap::new();
    for (key, _) in felix.entries(names::MODULES).await? {
        let Some(module) = module_of(&key) else {
            continue;
        };
        if named.contains(module) {
            report.live += 1;
            continue;
        }
        // The version, read after the specs: a spec written since that names
        // it came with a put, which changed it.
        if let Some(found) = felix.cache_get_versioned(names::MODULES, &key).await? {
            unnamed.insert(key, found.version);
        }
    }
    let record = felix.cache_get_versioned(names::MODULES, RECORD).await?;
    let recorded: Recorded = match &record {
        Some(found) => serde_json::from_slice(&found.value)
            .with_context(|| format!("{RECORD} in {} does not read", names::MODULES))?,
        None => Recorded::default(),
    };
    let now_ms = now_ms();
    let plan = plan(&unnamed, &recorded, now_ms, grace_ms);
    for (key, seen) in &plan.record.keys {
        let left = (seen.since_ms + grace_ms)
            .saturating_sub(now_ms)
            .div_ceil(1000);
        report.waiting.push((key.clone(), left));
    }
    if dry_run {
        report.deleted = plan.delete.iter().map(|(key, _)| key.clone()).collect();
        return Ok(report);
    }
    // Recorded first, so a run that stops part way leaves the waiting keys'
    // times, and a key it did not get to delete is found again next time.
    let condition = match &record {
        Some(found) => CacheCondition::Version(found.version),
        None => CacheCondition::Absent,
    };
    let value = Bytes::from(serde_json::to_vec(&plan.record)?);
    match felix
        .cache_put_if(names::MODULES, RECORD, value, None, condition)
        .await?
    {
        CacheConditionResult { applied: true, .. } => {}
        _ => bail!(
            "another collection of {} ran at the same time; run it again",
            names::MODULES
        ),
    }
    for (key, version) in plan.delete {
        let deleted = felix
            .cache_delete_if(names::MODULES, &key, version)
            .await
            .with_context(|| format!("deleting {key} from {}", names::MODULES))?;
        if deleted.applied {
            report.deleted.push(key);
        } else {
            report.changed.push(key);
        }
    }
    Ok(report)
}

fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

#[cfg(test)]
mod tests;
