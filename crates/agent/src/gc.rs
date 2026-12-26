//! `felixd gc --modules` (#77, piece 1): deletes what the `modules` cache
//! holds that no workload's spec names, such as the chunks of a put that
//! failed part way, or a module admission refused, or one only a workload
//! since deleted ran.
//!
//! What is live is found by marking, not counted: every spec in `workloads`,
//! and in each request still waiting in `sys.intake`, names its module and
//! the module of each upgrade, a chunk in `modules` is live when its module
//! is, and a chunk in `chunks` when the manifest of a live module, a
//! manifest on a live workload's archive, or the seed a live spec starts
//! from names its address (#77, #480). A Felix
//! cache cannot update a count in the same step as a write to another key,
//! and a mark is wrong only by keeping too much.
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
use felixd_core::admission::{Decision, Request};
use felixd_core::module::{self, Head};
use felixd_core::snapshot;
use felixd_core::spec::{SpecRecord, WorkloadSpec};
use felixd_core::{keyed, names, output};
use serde::{Deserialize, Serialize};

use crate::felix::{Felix, Lookup};

/// The key the candidates are recorded under. Not a module's key, which is
/// lowercase hex, so no module is ever stored there.
pub const RECORD: &str = "gc.modules";
/// The same, in the `chunks` cache, whose keys are addresses.
pub const CHUNK_RECORD: &str = "gc.chunks";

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

/// Runs a collection of the `modules` cache and the `chunks` cache: marks
/// what the specs in `workloads` name, deletes what has waited out
/// `grace_ms` unnamed and unchanged, and records the rest. With `dry_run` it
/// reads only. A chunk in `chunks` is reported as `chunks:<address>`.
pub async fn modules(felix: &Felix, grace_ms: u64, dry_run: bool) -> Result<Report> {
    let mut specs = Vec::new();
    // Requests wait in `sys.intake` only where admission runs. Where they
    // start is read before `workloads`: a request admission's projector
    // records after this is still read as one waiting, whether or not its
    // spec was in `workloads` by then.
    let waits = match felix
        .cache_lookup(names::WORKLOADS, names::ADMISSION)
        .await?
    {
        Lookup::Value(Some(_)) => Some(waiting_from(felix).await?),
        Lookup::Value(None) | Lookup::NoCache => None,
    };
    let mut ids = Vec::new();
    for (id, value) in felix.entries(names::WORKLOADS).await? {
        // A spec that cannot be read might name anything, so nothing is
        // deleted.
        let spec = WorkloadSpec::decode(&value).with_context(|| {
            format!("the spec of workload {id} does not read, so nothing is collected")
        })?;
        specs.push(spec);
        ids.push(id);
    }
    if let Some(from) = waits {
        specs.extend(waiting(felix, from).await?);
    }
    let named = named(&specs);
    let mut report = Report::default();
    let mut unnamed = BTreeMap::new();
    let mut addresses = BTreeSet::new();
    for (key, value) in felix.entries(names::MODULES).await? {
        let Some(module) = module_of(&key) else {
            continue;
        };
        if named.contains(module) {
            report.live += 1;
            if module == key {
                match module::read_head(&key, &value) {
                    Ok(Head::Chunked(manifest)) => {
                        addresses.extend(manifest.addresses().iter().cloned());
                    }
                    Ok(Head::Whole) => {}
                    // Which chunks it names cannot be told, so none is
                    // collected.
                    Err(corrupt) => bail!("{corrupt}, so nothing is collected"),
                }
            }
            continue;
        }
        // The version, read after the specs: a spec written since that names
        // it came with a put, which changed it.
        if let Some(found) = felix.cache_get_versioned(names::MODULES, &key).await? {
            unnamed.insert(key, found.version);
        }
    }
    // The chunks of the seeds live specs and waiting requests start from
    // (#480).
    for spec in &specs {
        if let Some(seed) = &spec.start_from {
            addresses.extend(seed.chunks.iter().map(|c| c.address.clone()));
        }
    }
    // The chunks the archived snapshots of each workload name (#77).
    for id in &ids {
        addresses.extend(archived_addresses(felix, &names::archive_stream(id)).await?);
    }
    let mut chunks = BTreeMap::new();
    // Its values are whole states: only the keys are held.
    for key in felix.keys(names::CHUNKS).await? {
        if !keyed::is_address(&key) {
            continue;
        }
        if addresses.contains(&key) {
            report.live += 1;
            continue;
        }
        if let Some(found) = felix.cache_get_versioned(names::CHUNKS, &key).await? {
            chunks.insert(key, found.version);
        }
    }
    let run = Run {
        felix,
        grace_ms,
        dry_run,
    };
    run.collect(names::MODULES, RECORD, &unnamed, "", &mut report)
        .await?;
    // A namespace without the cache has nothing in it to collect.
    if !chunks.is_empty()
        || felix
            .cache_lookup(names::CHUNKS, CHUNK_RECORD)
            .await
            .is_ok_and(|found| matches!(found, crate::felix::Lookup::Value(Some(_))))
    {
        run.collect(names::CHUNKS, CHUNK_RECORD, &chunks, "chunks:", &mut report)
            .await?;
    }
    Ok(report)
}

/// The addresses in the `chunks` cache that the manifests on archive
/// `stream` name. None when the workload never archived.
async fn archived_addresses(felix: &Felix, stream: &str) -> Result<BTreeSet<String>> {
    let mut found = BTreeSet::new();
    let tail = match felix.tail(stream).await {
        Ok(tail) => tail,
        Err(error) if crate::felix::not_found(&error) => return Ok(found),
        Err(error) => return Err(error),
    };
    let mut next = felix.oldest_held(stream).await?;
    while next < tail {
        let (page, after) = felix.read_page(stream, next, tail).await?;
        for record in page {
            // An archive that cannot be read might name anything, so nothing
            // is collected.
            let decoded = snapshot::decode(&record.payload).with_context(|| {
                format!(
                    "{stream}:{} does not read, so nothing is collected",
                    record.offset
                )
            })?;
            if let snapshot::Record::Manifest(manifest) = decoded {
                found.extend(manifest.addresses.iter().map(|a| crate::snapshots::hex(a)));
            }
        }
        if after <= next {
            break;
        }
        next = after;
    }
    Ok(found)
}

struct Run<'a> {
    felix: &'a Felix,
    grace_ms: u64,
    dry_run: bool,
}

impl Run<'_> {
    /// Deletes from `cache` those of `unnamed` that waited out the grace
    /// period, as recorded under `record_key`, and records the rest.
    /// Reports each key with `prefix` before it.
    async fn collect(
        &self,
        cache: &str,
        record_key: &str,
        unnamed: &BTreeMap<String, u64>,
        prefix: &str,
        report: &mut Report,
    ) -> Result<()> {
        let felix = self.felix;
        let record = felix.cache_get_versioned(cache, record_key).await?;
        let recorded: Recorded = match &record {
            Some(found) => serde_json::from_slice(&found.value)
                .with_context(|| format!("{record_key} in {cache} does not read"))?,
            None => Recorded::default(),
        };
        let now_ms = now_ms();
        let plan = plan(unnamed, &recorded, now_ms, self.grace_ms);
        for (key, seen) in &plan.record.keys {
            let left = (seen.since_ms + self.grace_ms)
                .saturating_sub(now_ms)
                .div_ceil(1000);
            report.waiting.push((format!("{prefix}{key}"), left));
        }
        if self.dry_run {
            report
                .deleted
                .extend(plan.delete.iter().map(|(key, _)| format!("{prefix}{key}")));
            return Ok(());
        }
        // Recorded first, so a run that stops part way leaves the waiting
        // keys' times, and a key it did not get to delete is found again
        // next time.
        let condition = match &record {
            Some(found) => CacheCondition::Version(found.version),
            None => CacheCondition::Absent,
        };
        let value = Bytes::from(serde_json::to_vec(&plan.record)?);
        match felix
            .cache_put_if(cache, record_key, value, None, condition)
            .await?
        {
            CacheConditionResult { applied: true, .. } => {}
            _ => bail!("another collection of {cache} ran at the same time; run it again"),
        }
        for (key, version) in plan.delete {
            let deleted = felix
                .cache_delete_if(cache, &key, version)
                .await
                .with_context(|| format!("deleting {key} from {cache}"))?;
            if deleted.applied {
                report.deleted.push(format!("{prefix}{key}"));
            } else {
                report.changed.push(format!("{prefix}{key}"));
            }
        }
        Ok(())
    }
}

/// How far back each read of `sys.specs` looks for the projector's latest
/// record.
const SPECS_WINDOW: u64 = 64;

/// The `sys.intake` offset of the first request that may still become a
/// workload, or change one, without `workloads` naming it yet: the one whose
/// accepted spec admission's projector recorded last. The projector writes a
/// record on `sys.specs` first and points `workloads` at it after, so if it
/// stopped between the two, that request's module is named nowhere else. It
/// handles one decision at a time, so every earlier one is in `workloads`.
/// 0 when no such record or decision is held.
async fn waiting_from(felix: &Felix) -> Result<u64> {
    match projected(felix).await? {
        Some(decision) => Ok(decided_request(felix, decision).await?.unwrap_or(0)),
        None => Ok(0),
    }
}

/// The specs of the requests in `sys.intake` from `from` on
/// ([`waiting_from`]): the one projected last, those admission has not
/// decided, and those it accepted that the projector has not recorded yet.
/// It also keeps the modules of requests refused since, until the projector
/// records a later one: a mark is wrong only by keeping too much. A request
/// that does not decode can never be admitted, so it names nothing.
async fn waiting(felix: &Felix, from: u64) -> Result<Vec<WorkloadSpec>> {
    let tail = felix.tail(names::INTAKE).await?;
    if from >= tail {
        return Ok(Vec::new());
    }
    let (records, _) = felix.read_back(names::INTAKE, from, tail).await?;
    Ok(records
        .iter()
        .filter_map(|r| Request::decode(&r.payload).ok())
        .map(|r| r.spec)
        .collect())
}

/// The `wl.admission.out` offset of the decision named by the newest record
/// admission's projector wrote on `sys.specs`, `None` when it wrote none that
/// Felix still holds.
async fn projected(felix: &Felix) -> Result<Option<u64>> {
    let mut end = felix.tail(names::SPECS).await?;
    while end > 0 {
        let from = end.saturating_sub(SPECS_WINDOW);
        let (records, ended) = felix.read_back(names::SPECS, from, end).await?;
        let newest = records
            .iter()
            .rev()
            .find_map(|r| SpecRecord::decode(&r.payload).ok()?.admitted);
        if newest.is_some() {
            return Ok(newest);
        }
        // Nothing older is held.
        if ended {
            break;
        }
        end = from;
    }
    Ok(None)
}

/// The `sys.intake` offset of the request decision `at` answers, `None` when
/// Felix no longer holds the decision, so every request held is marked.
async fn decided_request(felix: &Felix, at: u64) -> Result<Option<u64>> {
    let stream = names::output_stream(names::ADMISSION);
    let (found, _) = felix.read_back(&stream, at, at + 1).await?;
    let Some(record) = found.iter().find(|r| r.offset == at) else {
        return Ok(None);
    };
    let decision = match output::decode(&record.payload) {
        Ok(output::Record::Output(_, addressed)) => Decision::decode(addressed.payload).ok(),
        _ => None,
    };
    match decision {
        Some(decision) => Ok(Some(decision.request)),
        // Without it, which requests wait cannot be told, so none is
        // collected rather than one waiting.
        None => bail!(
            "the decision at {stream}:{at}, which {} names, does not read, so nothing is \
             collected",
            names::SPECS
        ),
    }
}

fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

#[cfg(test)]
mod tests;
