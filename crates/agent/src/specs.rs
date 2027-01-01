//! Spec records on `sys.specs`: appending one, reading one back, and folding
//! a workload's history.

use std::time::Duration;

use anyhow::{Context, Result, anyhow, bail};
use bytes::Bytes;
use felix_client::{CacheCondition, CacheConditionResult, ConditionalWrite, VersionedValue};
use felixd_core::class::OperatorReason;
use felixd_core::names;
use felixd_core::output::{self, Record};
use felixd_core::spec::{SpecRecord, WorkloadSpec, WorkloadState, moves_forward};
use tokio::time::Instant;

use crate::admission::{self, Gate};
use crate::felix::{self, Felix, Trimmed};
use crate::runner::NeedsOperator;

/// Appends `record` at the tail of `sys.specs` and returns its offset, which
/// is the spec's version.
pub(crate) async fn append(felix: &Felix, record: &SpecRecord) -> Result<u64> {
    let payload = record.encode();
    let mut tail = felix.tail(names::SPECS).await?;
    loop {
        match felix
            .publish_if_ready(names::SPECS, vec![payload.clone()], tail)
            .await?
        {
            ConditionalWrite::Written { offset } => return Ok(offset),
            // Another submitter appended first; ours goes after it.
            ConditionalWrite::Refused { tail: now } => tail = now,
        }
    }
}

/// A spec record offset at or past the tail of `sys.specs`. Briefly it can
/// be a read that lands before the append is visible; for longer, the stream
/// was recreated or the cache was written by hand.
#[derive(Debug)]
pub(crate) struct PastTail(pub(crate) String);

impl std::fmt::Display for PastTail {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for PastTail {}

/// The spec record at `offset`, which must be workload `id`'s. One that is
/// unreadable or another workload's is [`NeedsOperator`], one past the tail
/// is [`PastTail`].
pub(crate) async fn read(felix: &Felix, id: &str, offset: u64) -> Result<WorkloadSpec> {
    Ok(read_record(felix, id, offset).await?.spec)
}

/// As [`read`], the whole record.
pub(crate) async fn read_record(felix: &Felix, id: &str, offset: u64) -> Result<SpecRecord> {
    let at = format!("{}:{offset}", names::SPECS);
    let found = felix
        .read_range(names::SPECS, offset, offset + 1)
        .await?
        .into_iter()
        .find(|r| r.offset == offset);
    let Some(found) = found else {
        // A read, so a node needs no publish grant on sys.specs.
        if offset >= felix.read_tail(names::SPECS).await? {
            return Err(PastTail(format!("no spec record at {at}, past the tail")).into());
        }
        bail!("no spec record at {at}");
    };
    let record = SpecRecord::decode(&found.payload)
        .map_err(|e| unrecorded(format!("the spec record at {at}: {e}")))?;
    if record.id != id {
        return Err(unrecorded(format!(
            "the spec record at {at} is workload {}'s",
            record.id
        ))
        .into());
    }
    if record.skipped {
        return Err(unrecorded(format!("the record at {at} is a skip record, not a spec")).into());
    }
    Ok(record)
}

/// Checks that `spec`, a `workloads` value, is what its spec record says, so
/// an agent runs only specs in the history, and that admission accepted the
/// record ([`admission::check_admitted`]). A mismatch is [`NeedsOperator`].
pub(crate) async fn check_record(
    felix: &Felix,
    gate: &Gate,
    id: &str,
    spec: &WorkloadSpec,
) -> Result<()> {
    let Some(offset) = spec.record else {
        return Err(unrecorded("its workloads entry names no spec record; submit it again").into());
    };
    let record = read_record(felix, id, offset).await?;
    if !spec.matches_record(&record.spec) {
        return Err(unrecorded(format!(
            "its workloads entry differs from its spec record at {}:{offset}",
            names::SPECS
        ))
        .into());
    }
    admission::check_admitted(felix, gate, id, offset, &record).await
}

fn unrecorded(detail: impl Into<String>) -> NeedsOperator {
    NeedsOperator::new(OperatorReason::SpecUnrecorded, detail)
}

/// Writes `spec`, the cache value of the record at `spec.record`, into
/// `workloads`, unless the entry already names that record or a later one
/// ([`moves_forward`]). For [`WorkloadState::Removed`], deletes the entry
/// from `workloads` with `cache_delete_if` instead whenever the cached entry
/// is older than `spec.record` (and succeeds if it is already absent).
/// Returns `None` once the entry reflects that record, whether this write or
/// another applied it, or the later record the entry names.
///
/// A put or delete whose answer was lost, as when the shard's leader moved
/// before a quorum held it, may or may not have landed. The entry is read
/// again and the write sent under the new condition, so one that landed is
/// found there and one that did not is made, until [`felix::RESEND_WITHIN`].
pub(crate) async fn project(felix: &Felix, id: &str, spec: &WorkloadSpec) -> Result<Option<u64>> {
    let ours = spec.record.context("a projected spec names its record")?;
    if spec.state == WorkloadState::Removed {
        return remove_with(
            ours,
            || felix.cache_get_versioned(names::WORKLOADS, id),
            |version| felix.cache_delete_if(names::WORKLOADS, id, version),
            felix::RESEND_WITHIN,
        )
        .await;
    }
    let value = Bytes::from(spec.encode());
    project_with(
        ours,
        || felix.cache_get_versioned(names::WORKLOADS, id),
        |condition| felix.cache_put_if(names::WORKLOADS, id, value.clone(), None, condition),
        felix::RESEND_WITHIN,
    )
    .await
}

/// [`project`] for [`WorkloadState::Removed`] over `get`, which reads the
/// entry, and `delete`, which conditionally deletes it at its version,
/// resending for `within`.
async fn remove_with<G, GF, D, DF>(
    ours: u64,
    mut get: G,
    mut delete: D,
    within: Duration,
) -> Result<Option<u64>>
where
    G: FnMut() -> GF,
    GF: Future<Output = Result<Option<VersionedValue>>>,
    D: FnMut(u64) -> DF,
    DF: Future<Output = Result<CacheConditionResult>>,
{
    let deadline = Instant::now() + within;
    loop {
        let Some(found) = get().await? else {
            return Ok(None);
        };
        let current = WorkloadSpec::decode(&found.value)
            .ok()
            .and_then(|c| c.record);
        if current.is_some_and(|c| c > ours) {
            return Ok(current);
        }
        match delete(found.version).await {
            Ok(deleted) if deleted.applied => return Ok(None),
            Ok(_) => {}
            Err(error) if Instant::now() < deadline && felix::resendable(&error) => {
                tracing::info!(
                    error = %format!("{error:#}"),
                    "a workloads entry delete was not answered; reading it again"
                );
                tokio::time::sleep(felix::RESEND_PAUSE).await;
            }
            Err(error) => return Err(error),
        }
    }
}

/// [`project`] over `get`, which reads the entry, and `put`, which writes it
/// under a condition, resending for `within`.
async fn project_with<G, GF, P, PF>(
    ours: u64,
    mut get: G,
    mut put: P,
    within: Duration,
) -> Result<Option<u64>>
where
    G: FnMut() -> GF,
    GF: Future<Output = Result<Option<VersionedValue>>>,
    P: FnMut(CacheCondition) -> PF,
    PF: Future<Output = Result<CacheConditionResult>>,
{
    let deadline = Instant::now() + within;
    loop {
        let found = get().await?;
        let condition = match &found {
            Some(found) => {
                let current = WorkloadSpec::decode(&found.value)
                    .ok()
                    .and_then(|c| c.record);
                if current == Some(ours) {
                    return Ok(None);
                }
                if !moves_forward(current, ours) {
                    return Ok(current);
                }
                CacheCondition::Version(found.version)
            }
            None => CacheCondition::Absent,
        };
        match put(condition).await {
            Ok(put) if put.applied => return Ok(None),
            Ok(_) => {}
            Err(error) if Instant::now() < deadline && felix::resendable(&error) => {
                tracing::info!(error = %format!("{error:#}"), "a workloads entry write was not answered; reading it again");
                tokio::time::sleep(felix::RESEND_PAUSE).await;
            }
            Err(error) => return Err(error),
        }
    }
}

/// Records a backward or forward look at an output stream reads at once, so
/// memory stays bounded however long the stream or large its records.
const LOOK_RECORDS: u64 = 16;

/// The spec whose module and input workload `id`'s output stream was written
/// under. Owners refuse a spec whose module or input differ from the first
/// claim's, so that is everything on the stream. `None` for a stream with no
/// claim, or whose first claim or output predates spec records.
///
/// When Felix has deleted the stream's head, the first claim is gone. A trim
/// record carries the first claim's spec forward, and any claim that
/// survives names a spec with the same module and input, so the answer is
/// the first of those.
pub(crate) async fn written_under(felix: &Felix, id: &str) -> Result<Option<WorkloadSpec>> {
    let stream = names::output_stream(id);
    let tail = felix.tail(&stream).await?;
    written_under_below(felix, id, tail).await
}

/// [`written_under`], reading the output stream below `end`.
async fn written_under_below(felix: &Felix, id: &str, end: u64) -> Result<Option<WorkloadSpec>> {
    match written_record_below(felix, &names::output_stream(id), end).await? {
        Some(spec) => Ok(Some(read(felix, id, spec).await?)),
        None => Ok(None),
    }
}

/// The spec record [`written_under`] reads, from the records below `end`.
/// An owner passes its own tail, which saves the [`Felix::tail`] round trip.
pub(crate) async fn written_record_below(
    felix: &Felix,
    stream: &str,
    end: u64,
) -> Result<Option<u64>> {
    written_record_in(stream, end, |from, end| page_of(felix, stream, from, end)).await
}

/// [`written_record_below`] over `read`, which returns the page of records
/// starting at `from` and below `end`, as [`Felix::read_page`] does.
async fn written_record_in<F, Fut>(stream: &str, tail: u64, mut read: F) -> Result<Option<u64>>
where
    F: FnMut(u64, u64) -> Fut,
    Fut: Future<Output = Result<Page>>,
{
    let (first, cut) = first_held(0, tail, ran_something, &mut read).await?;
    let Some((offset, record)) = first else {
        return Ok(None);
    };
    let mut named = spec_named(&record).map_err(|e| anyhow!("{stream}:{offset}: {e}"))?;
    if named.is_none() && cut {
        let carrier = |record: &[u8]| spec_named(record).is_ok_and(|spec| spec.is_some());
        if let (Some((at, record)), _) = first_held(offset, tail, carrier, &mut read).await? {
            named = spec_named(&record).map_err(|e| anyhow!("{stream}:{at}: {e}"))?;
        }
    }
    Ok(named)
}

/// The spec record a claim names, or a trim record carries as the first
/// claim's.
fn spec_named(record: &[u8]) -> Result<Option<u64>, felixd_core::DecodeError> {
    Ok(output::decode(record)?.names_spec())
}

/// The first record on `stream` that Felix still holds and that is not a
/// needs-operator, degraded or divergence record, with its offset. Each ran
/// nothing, and the first two can be written before any claim, so none says
/// what the stream was written under. It is judged from its header, so a
/// reason this build cannot read counts too: a newer build may have written
/// it, and the way out is to submit a new spec.
pub(crate) async fn first_run_record(felix: &Felix, stream: &str) -> Result<Option<(u64, Bytes)>> {
    let tail = felix.tail(stream).await?;
    let read = |from, end| page_of(felix, stream, from, end);
    Ok(first_held(0, tail, ran_something, read).await?.0)
}

/// A page of `(offset, payload)` records and the offset the next one starts at.
type Page = (Vec<(u64, Bytes)>, u64);

async fn page_of(felix: &Felix, stream: &str, from: u64, end: u64) -> Result<Page> {
    let (page, after) = felix.read_page(stream, from, end).await?;
    Ok((
        page.into_iter().map(|r| (r.offset, r.payload)).collect(),
        after,
    ))
}

/// The first record at `from..tail` that `wanted` accepts, and whether Felix
/// had deleted the stream's head, so that the search began at the oldest
/// record it keeps. `read` is as for [`written_record_in`].
async fn first_held<F, Fut>(
    from: u64,
    tail: u64,
    wanted: impl Fn(&[u8]) -> bool,
    mut read: F,
) -> Result<(Option<(u64, Bytes)>, bool)>
where
    F: FnMut(u64, u64) -> Fut,
    Fut: Future<Output = Result<Page>>,
{
    let mut next = from;
    let mut cut = false;
    let mut look = LOOK_RECORDS;
    while next < tail {
        let end = tail.min(next.saturating_add(look));
        let (page, after) = match read(next, end).await {
            Ok(read) => read,
            // History below the oldest offset Felix holds is gone.
            Err(error) => match Trimmed::of(&error).map(|t| t.oldest) {
                Some(oldest) if oldest > next => {
                    next = oldest;
                    cut = true;
                    continue;
                }
                _ => return Err(error),
            },
        };
        // A page with no record says how far the empty offsets go, if asked
        // for all: a shard formed again leaves a million of them.
        look = match page.is_empty() {
            true => tail,
            false => LOOK_RECORDS,
        };
        if let Some(found) = page.into_iter().find(|(_, payload)| wanted(payload)) {
            return Ok((Some(found), cut));
        }
        next = after;
    }
    Ok((None, cut))
}

/// Whether `record` is anything but a needs-operator, degraded, host trap or
/// divergence record. Judged from its header alone, so a reason, class or field this
/// build does not know still counts as one.
fn ran_something(record: &[u8]) -> bool {
    !is_system_note(record)
}

/// Whether `record` is a needs-operator, degraded, host trap or divergence
/// record, by its header.
fn is_system_note(record: &[u8]) -> bool {
    output::needs_operator_spec_of(record).is_some()
        || output::degraded_spec_of(record).is_some()
        || output::host_trap_spec_of(record).is_some()
        || output::divergence_spec_of(record).is_some()
}

/// Whether `record` is a needs-operator, degraded, host trap or divergence
/// record that this build cannot read, as a newer build writes one with a reason, class
/// or field this build has no name for.
fn unreadable_park(record: &[u8]) -> bool {
    output::decode(record).is_err() && is_system_note(record)
}

/// Refuses to run `spec` over workload `id`'s output stream when the stream
/// was written under another module or input, which `spec` would not
/// reproduce, or when the floor ([`claim_floor`]) is above `spec`'s record,
/// which means a later spec has been claimed or recorded and this node's view
/// is stale. Called
/// before the lease claim and again once this owner's claim is on the
/// stream, when the last claim is its own and its floor still says whether a
/// later spec was claimed before it. Both are [`NeedsOperator`]; a stale node
/// is restarted by its watch when it catches up.
///
/// `owned_tail` is the owner's tail once its claim is on, and `None` before
/// the lease claim, when the stream's tail is asked for.
pub(crate) async fn refuse_stale_or_foreign(
    felix: &Felix,
    id: &str,
    spec: &WorkloadSpec,
    owned_tail: Option<u64>,
) -> Result<()> {
    let stream = names::output_stream(id);
    let tail = match owned_tail {
        Some(tail) => tail,
        None => felix.tail(&stream).await?,
    };
    if let Some(written) = written_under_below(felix, id, tail).await?
        && let Some(conflict) = written.conflicts_with_history(spec)
    {
        return Err(NeedsOperator::new(
            OperatorReason::SpecConflict,
            format!(
                "the workload already has output, and {conflict}; submit the change under a new id"
            ),
        )
        .into());
    }
    let ours = spec.record.context("the spec names no spec record")?;
    // The claim would take this record for poison and fail the spec, which
    // never ran. A node of the build that wrote it takes the workload instead.
    if let Some(last) = felix.last_record(&stream, tail).await?
        && unreadable_park(&last.payload)
    {
        bail!(
            "{stream}:{}: a needs-operator, degraded or divergence record this build cannot read",
            last.offset
        );
    }
    if let Some(floor) = claim_floor(felix, &stream, tail)
        .await?
        .filter(|&floor| floor > ours)
    {
        return Err(NeedsOperator::new(
            OperatorReason::SpecStale,
            format!("spec record {floor} has already been claimed, and this node has {ours}"),
        )
        .into());
    }
    Ok(())
}

/// The highest spec record claimed on `stream` below `end`: the floor of
/// the last claim, raised by any needs-operator record after it, since that
/// record's writer passed the same refusals a claimer does. A trim record
/// carries the same floor, so the walk also stops at the last one that does.
/// `None` if there is neither, or the last claim predates spec records and
/// no needs-operator record follows it. It pages back from `end` a few
/// records at a time, so it reads every output since the last takeover or
/// trim but holds only one page, and ends at the oldest record Felix holds.
pub(crate) async fn claim_floor(felix: &Felix, stream: &str, end: u64) -> Result<Option<u64>> {
    claim_floor_in(end, |from, end| async move {
        let (records, ended) = felix.read_back(stream, from, end).await?;
        Ok((records.into_iter().map(|r| r.payload).collect(), ended))
    })
    .await
}

/// [`claim_floor`] over `read`, which returns the payloads at `from..end`
/// and whether there is nothing older to read. Never asks for more than
/// [`LOOK_RECORDS`] offsets at once.
async fn claim_floor_in<F, Fut, P>(end: u64, mut read: F) -> Result<Option<u64>>
where
    F: FnMut(u64, u64) -> Fut,
    Fut: Future<Output = Result<(Vec<P>, bool)>>,
    P: AsRef<[u8]>,
{
    let mut end = end;
    let mut recorded = None;
    while end > 0 {
        let from = end.saturating_sub(LOOK_RECORDS);
        let (records, ended) = read(from, end).await?;
        for record in records.iter().rev() {
            match output::decode(record.as_ref()) {
                Ok(Record::Claim {
                    floor: Some(floor), ..
                }) => return Ok(Some(floor).max(recorded)),
                Ok(Record::Claim { floor: None, .. }) => {
                    // An older kind-1 claim carries no floor (#119): keep
                    // looking past it so a mixed-version cluster cannot reset
                    // an earlier claim's floor to zero and let a stale spec
                    // through.
                }
                Ok(found) => {
                    if let Some(claimed) = found.trim().and_then(|t| t.claimed) {
                        return Ok(Some(claimed).max(recorded));
                    }
                    recorded = recorded.max(found.needs_operator_spec());
                }
                // A reason this build cannot read still names the spec it parks.
                Err(_) => recorded = recorded.max(output::needs_operator_spec_of(record.as_ref())),
            }
        }
        if ended {
            break;
        }
        end = from;
    }
    Ok(recorded)
}

/// The spec whose module and input workload `id`'s output stream was written
/// under: the first claim's, or `cached`, the `workloads` value, for a stream
/// that predates claims naming one. `felixd check` and replay run its module
/// and input, never a later spec's an owner refused.
pub(crate) async fn lineage(felix: &Felix, id: &str, cached: WorkloadSpec) -> Result<WorkloadSpec> {
    Ok(written_under(felix, id).await?.unwrap_or(cached))
}

#[cfg(test)]
mod tests;
