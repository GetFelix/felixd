use std::sync::Arc;

use anyhow::{Result, anyhow};
use felix_client::{ConditionalWrite, StreamRecord};
use felixd_core::output::{self, Abi, Diverged, OutputHeader, Reconciled, Record};
use felixd_core::{class, status};

use crate::faults;
use crate::felix::{Felix, TooLarge};
use crate::lease::Fence;
use crate::metrics::WorkloadMetrics;
use crate::runner::{
    Divergence, FailedOnStream, LostLease, NeedsOperator, NeedsOperatorOnStream, Superseded,
    diverged, from_newer, newer, poison,
};
use crate::specs;

/// Consecutive failed attempts to write one batch before giving up.
const MAX_ATTEMPTS: u32 = 5;

/// Appends batches to a workload's output stream so that each lands once.
pub(crate) struct OutputLog<'a> {
    felix: &'a Felix,
    stream: &'a str,
    fence: &'a Fence,
    /// The version of the spec this owner runs. A failure record under it,
    /// or a later one, ends the run.
    spec_version: u64,
    /// The spec record it runs. A needs-operator record under it ends the
    /// claim.
    spec_record: u64,
    tail: u64,
    /// Counts this log's appends when metrics are on.
    pub(crate) metrics: Option<Arc<WorkloadMetrics>>,
    /// The input offset of the snapshot this run restored, for a divergence.
    pub(crate) snapshot: Option<u64>,
}

/// How [`record_failure`], [`record_needs_operator`], [`record_degraded`] or
/// [`record_divergence`] ended.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Recorded {
    /// The failure record landed, or was already there: under this spec
    /// version, for this reason.
    Failed {
        spec_version: u64,
        failure: class::Failure,
    },
    /// The needs-operator record landed, or one for the same spec record and
    /// reason was already there.
    NeedsOperator,
    /// The degraded record landed, or one for the same spec record was
    /// already last.
    Degraded,
    /// The divergence record landed, or the same one was already last.
    Diverged,
    /// A later owner has written, so this node must not fail the workload.
    Superseded(u64),
}

/// Appends a failure record at `epoch` under `spec_version` at the tail,
/// unless the last record there is from a later epoch or already a failure.
/// `epoch` is the holder's own, or the later one it found when epochs went
/// backwards.
///
/// Records below a later owner's claim are all earlier, so a record that
/// lands where the last one was no later than `epoch` lands before any
/// later owner has begun. That owner then finds the failure and
/// stops, and the spec's `failed` follows from the record.
pub(crate) async fn record_failure(
    felix: &Felix,
    stream: &str,
    fence: &Fence,
    epoch: u64,
    spec_version: u64,
    failure: &class::Failure,
) -> Result<Recorded> {
    let record = output::encode_failure(epoch, spec_version, failure.class, &failure.detail);
    let ours = Recorded::Failed {
        spec_version,
        failure: failure.clone(),
    };
    append_last(
        felix,
        stream,
        fence,
        epoch,
        record,
        ours,
        |found| match found {
            Record::Failure {
                spec_version: found,
                class,
                reason,
                ..
            } if *found >= spec_version => Some(Recorded::Failed {
                spec_version: *found,
                failure: class::Failure {
                    class: *class,
                    detail: String::from_utf8_lossy(reason).into_owned(),
                },
            }),
            _ => None,
        },
    )
    .await
}

/// Appends a record at `epoch` saying that spec record `spec` needs an
/// operator, fenced like [`record_failure`]. One already last for the same
/// spec record and reason is not written again, and a failure last under
/// `spec_version` or a later one ends the run instead.
pub(crate) async fn record_needs_operator(
    felix: &Felix,
    stream: &str,
    fence: &Fence,
    epoch: u64,
    (spec_version, spec): (u64, u64),
    problem: &NeedsOperator,
) -> Result<Recorded> {
    let record = output::encode_needs_operator(epoch, spec, problem.reason, &problem.detail);
    append_last(
        felix,
        stream,
        fence,
        epoch,
        record,
        Recorded::NeedsOperator,
        |found| needs_operator_found(found, (spec_version, spec), problem.reason),
    )
    .await
}

/// What [`record_needs_operator`] makes of `found`, the last record: a
/// failure under `spec_version` or later is the outcome, and a needs-operator
/// record for spec record `spec` and `reason` means it is already written.
/// One for another reason is not, so each reason is written once.
fn needs_operator_found(
    found: &Record<'_>,
    (spec_version, spec): (u64, u64),
    reason: class::OperatorReason,
) -> Option<Recorded> {
    match found {
        Record::Failure {
            spec_version: found,
            class,
            reason,
            ..
        } if *found >= spec_version => Some(Recorded::Failed {
            spec_version: *found,
            failure: class::Failure {
                class: *class,
                detail: String::from_utf8_lossy(reason).into_owned(),
            },
        }),
        found => {
            (found.needs_operator_under(spec) == Some(reason)).then_some(Recorded::NeedsOperator)
        }
    }
}

/// Appends a record at `epoch` saying the holder let go of spec record
/// `spec` for being stuck on an error of `class`, fenced like
/// [`record_failure`]. One already last for the same spec record is not
/// written again. A failure last under `spec_version` or later ends the run
/// instead, and so does a needs-operator record for `spec`: a degraded
/// record after either would hide it from the nodes that read the last
/// record.
pub(crate) async fn record_degraded(
    felix: &Felix,
    stream: &str,
    fence: &Fence,
    epoch: u64,
    (spec_version, spec): (u64, u64),
    (class, detail): (class::ErrorClass, &str),
) -> Result<Recorded> {
    let record = output::encode_degraded(epoch, spec, class, fence.node(), detail);
    append_last(
        felix,
        stream,
        fence,
        epoch,
        record,
        Recorded::Degraded,
        |found| degraded_found(found, (spec_version, spec)),
    )
    .await
}

/// What [`record_degraded`] makes of `found`, the last record.
fn degraded_found(found: &Record<'_>, (spec_version, spec): (u64, u64)) -> Option<Recorded> {
    match found {
        Record::Failure {
            spec_version: found,
            class,
            reason,
            ..
        } if *found >= spec_version => Some(Recorded::Failed {
            spec_version: *found,
            failure: class::Failure {
                class: *class,
                detail: String::from_utf8_lossy(reason).into_owned(),
            },
        }),
        found if found.needs_operator_under(spec).is_some() => Some(Recorded::NeedsOperator),
        found => found.degraded_under(spec).map(|_| Recorded::Degraded),
    }
}

/// Appends a record saying this holder trapped at step `step` of spec record
/// `spec` in a way that can depend on the host, fenced like
/// [`record_failure`], so the next holder tries that step once more (#98).
/// One already last for the same step is not written again, and a failure
/// or needs-operator record last ends the run instead, as for
/// [`record_degraded`].
pub(crate) async fn record_host_trap(
    felix: &Felix,
    stream: &str,
    fence: &Fence,
    (spec_version, spec): (u64, u64),
    (step, detail): (u64, &str),
) -> Result<Recorded> {
    let record = output::encode_host_trap(fence.epoch(), spec, step, fence.node(), detail);
    append_last(
        felix,
        stream,
        fence,
        fence.epoch(),
        record,
        Recorded::Degraded,
        |found| host_trap_found(found, (spec_version, spec), step),
    )
    .await
}

/// What [`record_host_trap`] makes of `found`, the last record: the same
/// trap means it is already written, and a failure or needs-operator record
/// ends the run as for [`record_degraded`]. A degraded record does not stand
/// in for the trap, which the next holder must find.
fn host_trap_found(
    found: &Record<'_>,
    (spec_version, spec): (u64, u64),
    step: u64,
) -> Option<Recorded> {
    match found.host_trap_at(spec, step) {
        Some(_) => Some(Recorded::Degraded),
        None => degraded_found(found, (spec_version, spec))
            .filter(|recorded| *recorded != Recorded::Degraded),
    }
}

/// The node that trapped at step `step` of spec record `spec` before, from
/// the output stream's records at `..end`, if a host trap record says so
/// among those after the last record a step produced. A step's records come
/// before any trap at a later step, so the walk stops at the first.
pub(crate) async fn earlier_host_trap(
    felix: &Felix,
    stream: &str,
    end: u64,
    (spec, step): (u64, u64),
) -> Result<Option<String>> {
    let mut end = end;
    let mut window = 16;
    while end > 0 {
        let from = end.saturating_sub(window);
        let (records, ended) = felix.read_back(stream, from, end).await?;
        let newest_first = records.iter().rev().map(|r| r.payload.as_ref());
        if let Some(found) = host_trap_among(newest_first, (spec, step)) {
            return Ok(found);
        }
        if ended || records.is_empty() && from == 0 {
            return Ok(None);
        }
        end = records.first().map_or(from, |r| r.offset);
        window = (window * 4).min(4096);
    }
    Ok(None)
}

/// [`earlier_host_trap`] over `records`, newest first: `Some(Some(node))`
/// for a host trap at `step` of `spec`, `Some(None)` once a record a step
/// produced ends the walk, and `None` to read further back. A record this
/// build cannot read is passed over.
pub(crate) fn host_trap_among<'a>(
    records: impl Iterator<Item = &'a [u8]>,
    (spec, step): (u64, u64),
) -> Option<Option<String>> {
    for record in records {
        let Ok(found) = output::decode(record) else {
            continue;
        };
        if found.written().is_some() {
            return Some(None);
        }
        if let Some(node) = found.host_trap_at(spec, step) {
            return Some(Some(String::from_utf8_lossy(node).into_owned()));
        }
    }
    None
}

/// Appends a record at `epoch` saying that this holder's replay of spec
/// record `spec` differs from the stream at `found.header`, fenced like
/// [`record_failure`]. The same finding already last is not written again.
/// A failure last under `spec_version` or later ends the run instead, and so
/// does a needs-operator record for `spec`.
pub(crate) async fn record_divergence(
    felix: &Felix,
    stream: &str,
    fence: &Fence,
    (spec_version, spec): (u64, u64),
    (found, detail): (&Divergence, &str),
    abi: Abi<'_>,
) -> Result<Recorded> {
    let ours = Diverged {
        spec,
        header: found.header,
        snapshot: found.snapshot,
        node: fence.node().as_bytes(),
        abi,
        expected: found.expected.as_ref(),
        actual: found.actual.as_ref(),
        detail: detail.as_bytes(),
    };
    let record = output::encode_divergence(fence.epoch(), &ours);
    append_last(
        felix,
        stream,
        fence,
        fence.epoch(),
        record,
        Recorded::Diverged,
        |last| divergence_found(last, (spec_version, spec), &ours),
    )
    .await
}

/// What [`record_divergence`] makes of `last`, the last record: a failure
/// under `spec_version` or later, or a needs-operator record for `spec`, is
/// the outcome, and the same finding means it is already written.
fn divergence_found(
    last: &Record<'_>,
    (spec_version, spec): (u64, u64),
    ours: &Diverged<'_>,
) -> Option<Recorded> {
    match last {
        Record::Failure {
            spec_version: found,
            class,
            reason,
            ..
        } if *found >= spec_version => Some(Recorded::Failed {
            spec_version: *found,
            failure: class::Failure {
                class: *class,
                detail: String::from_utf8_lossy(reason).into_owned(),
            },
        }),
        last if last.needs_operator_under(spec).is_some() => Some(Recorded::NeedsOperator),
        last => last
            .divergence_under(spec)
            .filter(|found| {
                (found.header, found.expected, found.actual)
                    == (ours.header, ours.expected, ours.actual)
            })
            .map(|_| Recorded::Diverged),
    }
}

/// Appends `record`, the last of this run, at the tail unless the last record
/// there is from a later epoch or is what `already` recognises. Returns
/// `ours` once it lands.
async fn append_last(
    felix: &Felix,
    stream: &str,
    fence: &Fence,
    epoch: u64,
    record: Vec<u8>,
    ours: Recorded,
    already: impl Fn(&Record<'_>) -> Option<Recorded>,
) -> Result<Recorded> {
    let mut failures = 0;
    loop {
        if !fence.held().await {
            return Err(LostLease.into());
        }
        let tail = felix.tail(stream).await?;
        if let Some(last) = felix.last_record(stream, tail).await?
            && let Ok(found) = output::decode(&last.payload)
        {
            if found.epoch() > epoch {
                return Ok(Recorded::Superseded(found.epoch()));
            }
            if let Some(recorded) = already(&found) {
                return Ok(recorded);
            }
        }
        faults::before_failure_append();
        match send(
            felix,
            stream,
            vec![record.clone()],
            tail,
            faults::Write::Failure,
        )
        .await
        {
            Ok(ConditionalWrite::Written { .. }) => return Ok(ours),
            Ok(ConditionalWrite::Refused { .. }) => {}
            Err(error) => {
                failures += 1;
                if failures >= MAX_ATTEMPTS {
                    return Err(error.context(format!("append the last record on {stream}")));
                }
                tracing::warn!(stream, %error, "last record failed, checking the tail");
            }
        }
    }
}

/// `publish_if`, or the dropped request or lost answer a test fault asks for.
async fn send(
    felix: &Felix,
    stream: &str,
    records: Vec<Vec<u8>>,
    at: u64,
    write: faults::Write,
) -> Result<ConditionalWrite> {
    match faults::answer(write) {
        faults::Answer::Sent => felix.publish_if(stream, records, at).await,
        faults::Answer::Dropped => Err(anyhow!("injected: the request was dropped")),
        faults::Answer::Lost => {
            felix.publish_if(stream, records, at).await?;
            Err(anyhow!("injected: the answer was lost"))
        }
    }
}

/// Whether a node passes over `last`, the last record on `stream`, once
/// ([`status::passes_over`]): it records that spec record `record` needs an
/// operator because an input was unreadable, and no node has run it again
/// since without getting further.
pub(crate) async fn passes_over(
    felix: &Felix,
    stream: &str,
    last: &StreamRecord,
    record: u64,
) -> Result<bool> {
    if output::decode(&last.payload)
        .map_or(true, |found| found.needs_operator_under(record).is_none())
    {
        return Ok(false);
    }
    let (before, _) = felix
        .read_back(stream, last.offset.saturating_sub(16), last.offset)
        .await?;
    let before: Vec<&[u8]> = before.iter().map(|r| r.payload.as_ref()).collect();
    Ok(status::passes_over(&last.payload, &before, record))
}

impl<'a> OutputLog<'a> {
    pub(crate) fn new(
        felix: &'a Felix,
        stream: &'a str,
        fence: &'a Fence,
        (spec_version, spec_record): (u64, u64),
        tail: u64,
    ) -> Self {
        OutputLog {
            felix,
            stream,
            fence,
            spec_version,
            spec_record,
            tail,
            metrics: None,
            snapshot: None,
        }
    }

    /// Claims the stream for this owner: appends a claim record naming the
    /// spec record it runs with `publish_if`, so any later append of a lower epoch is refused, and
    /// returns a log at the tail after it.
    ///
    /// `from` is the tail read with the epoch floor when the lease was
    /// claimed. Writing there rather than at a fresh tail means that anything
    /// appended since, such as a later owner's claim, refuses this one. A
    /// refused claim reads the records past the tail: a later epoch means this
    /// owner is superseded, its own claim means an earlier attempt landed, and
    /// anything else is claimed after. Once the claim is on the stream `from`
    /// is cleared, and later resumes only check that no later owner wrote.
    /// A failure record under this owner's spec, or a needs-operator record
    /// under its spec record, last before the tail or among the records past
    /// it, ends the claim instead, so that each is acted on once.
    pub(crate) async fn claim(
        felix: &'a Felix,
        stream: &'a str,
        fence: &'a Fence,
        (spec_version, spec_record): (u64, u64),
        from: &mut Option<u64>,
    ) -> Result<OutputLog<'a>> {
        let start = match *from {
            Some(start) => start,
            None => felix.tail(stream).await?,
        };
        let mut log = OutputLog::new(felix, stream, fence, (spec_version, spec_record), start);
        if let Some(last) = felix.last_record(stream, start).await? {
            if passes_over(felix, stream, &last, spec_record).await? {
                tracing::info!(
                    stream,
                    offset = last.offset,
                    "running again past a record that an input was unreadable, which this build may read"
                );
            } else {
                log.check_found(&last.payload, last.offset)?;
            }
        }
        if from.is_none() {
            return Ok(log);
        }
        // The highest spec claimed before this claim, which it carries
        // forward even if its owner then refuses its own older spec.
        let mut floor = specs::claim_floor(felix, stream, start).await?.unwrap_or(0);
        let mut failures = 0;
        loop {
            if !fence.held().await {
                return Err(LostLease.into());
            }
            faults::before_claim();
            let claim = vec![output::encode_claim_under(
                fence.epoch(),
                spec_record,
                floor,
                fence.node(),
            )];
            let sent = send(felix, stream, claim, log.tail, faults::Write::Claim).await;
            let seen_tail = match sent {
                Ok(ConditionalWrite::Written { offset }) if offset == log.tail => {
                    log.tail += 1;
                    *from = None;
                    return Ok(log);
                }
                Ok(ConditionalWrite::Written { offset }) => {
                    return Err(poison(format!(
                        "{stream} wrote a claim at {offset}, expected {}",
                        log.tail
                    )));
                }
                Ok(ConditionalWrite::Refused { tail }) => tail,
                Err(error) => {
                    failures += 1;
                    if failures >= MAX_ATTEMPTS {
                        return Err(error.context(format!("claim {stream}")));
                    }
                    tracing::warn!(stream, %error, "claim failed, checking the tail");
                    felix.tail(stream).await?
                }
            };
            if seen_tail < log.tail {
                return Err(poison(format!(
                    "{stream} ends at {seen_tail}, before the {} already read",
                    log.tail
                )));
            }
            let mut ours = false;
            for record in felix.read_range(stream, log.tail, seen_tail).await? {
                let found = log.check_found(&record.payload, record.offset)?;
                if let Record::Claim {
                    floor: Some(claimed),
                    ..
                } = found
                {
                    floor = floor.max(claimed);
                }
                floor = floor.max(found.needs_operator_spec().unwrap_or(0));
                // An earlier attempt that landed may carry an older floor.
                ours |= matches!(found, Record::Claim { epoch, node, spec, .. }
                    if epoch == fence.epoch()
                        && node == fence.node().as_bytes()
                        && spec == Some(spec_record));
            }
            log.tail = seen_tail;
            if ours {
                *from = None;
                return Ok(log);
            }
        }
    }

    fn decode<'r>(&self, record: &'r [u8], offset: u64) -> Result<Record<'r>> {
        output::decode(record).map_err(|e| {
            let unreadable = poison(format!("output at {}:{offset}: {e}", self.stream));
            match from_newer(&e) {
                true => newer(unreadable),
                false => unreadable,
            }
        })
    }

    /// Decodes a record found while claiming. One from a later epoch means
    /// this owner is superseded; a failure under this owner's spec, or a
    /// later one, means the workload has failed. Earlier failures belong to
    /// a run before the spec was written again, and are passed over.
    fn check_found<'r>(&self, record: &'r [u8], offset: u64) -> Result<Record<'r>> {
        let found = self.decode(record, offset)?;
        if found.epoch() > self.fence.epoch() {
            tracing::info!(
                stream = self.stream,
                epoch = found.epoch(),
                "a later owner claimed first"
            );
            return Err(Superseded(found.epoch()).into());
        }
        if let Record::Failure {
            spec_version,
            class,
            reason,
            ..
        } = found
            && spec_version >= self.spec_version
        {
            return Err(FailedOnStream {
                spec_version,
                failure: class::Failure {
                    class,
                    detail: String::from_utf8_lossy(reason).into_owned(),
                },
            }
            .into());
        }
        if let Record::NeedsOperator { reason, detail, .. } = found
            && found.needs_operator_under(self.spec_record).is_some()
        {
            let detail = String::from_utf8_lossy(detail).into_owned();
            return Err(NeedsOperatorOnStream(NeedsOperator::new(reason, detail)).into());
        }
        Ok(found)
    }

    /// The stream's next offset, as far as this owner knows.
    pub(crate) fn tail(&self) -> u64 {
        self.tail
    }

    /// Notes that Felix's own trim record landed at `at`. On Felix 0.8 a trim
    /// past a shard's offset-rule marker takes no offset, so the next record
    /// lands at `at` too; one before the marker still takes `at`. The answer
    /// does not say which, so the tail stays at `at`: when the trim took the
    /// offset, the next append is refused with the tail past it, and the
    /// reconcile finds no record there and moves on.
    pub(crate) fn trim_landed(&mut self, at: u64) {
        self.tail = self.tail.max(at);
    }

    /// Appends `batch` at the tail.
    ///
    /// A refused write, or one whose answer was lost, means someone else may
    /// have appended first. The stream is read at the tail we expected and
    /// [`output::reconcile`] decides: skip records an earlier owner (or this
    /// one) already wrote, stop if a later owner wrote, resume if an earlier
    /// owner got further than this batch, and fail on anything else.
    pub(crate) async fn append(&mut self, mut batch: Vec<Vec<u8>>) -> Result<()> {
        let mut failures = 0;
        let mut first = true;
        while !batch.is_empty() {
            let mut refused = false;
            if !self.fence.held().await {
                return Err(LostLease.into());
            }
            // A retry of the same batch is not another append, so a test
            // that freezes before the Nth append freezes before the same
            // output whether or not a write before it was retried.
            if first {
                faults::before_append();
                first = false;
            }
            let sent = match faults::append_prefix(&batch) {
                Some(prefix) => self
                    .felix
                    .publish_if(self.stream, prefix, self.tail)
                    .await
                    .and_then(|_| Err(anyhow!("injected: the rest of the batch was lost"))),
                None => {
                    let write = faults::Write::Append;
                    send(self.felix, self.stream, batch.clone(), self.tail, write).await
                }
            };
            faults::after_append_sent();
            let seen_tail = match sent {
                Ok(ConditionalWrite::Written { offset }) if offset == self.tail => {
                    self.tail += batch.len() as u64;
                    if let Some(m) = &self.metrics {
                        m.output_written(batch.len());
                    }
                    return Ok(());
                }
                Ok(ConditionalWrite::Written { offset }) => {
                    return Err(poison(format!(
                        "{} wrote at {offset}, expected {}",
                        self.stream, self.tail
                    )));
                }
                Ok(ConditionalWrite::Refused { tail }) => {
                    refused = true;
                    tail
                }
                // The same batch will not fit on the next try either.
                Err(error) if error.is::<TooLarge>() => {
                    return Err(poison(format!("append to {}: {error}", self.stream)));
                }
                Err(error) => {
                    failures += 1;
                    if failures >= MAX_ATTEMPTS {
                        return Err(error.context(format!("append to {}", self.stream)));
                    }
                    tracing::warn!(stream = self.stream, %error, "append failed, checking the tail");
                    self.felix.tail(self.stream).await?
                }
            };
            let settled = self.skip_written(&mut batch, seen_tail).await;
            if refused && let Some(m) = &self.metrics {
                // Fenced when what was found ends this holder, reconciled
                // when it was this holder's own earlier write or a race.
                let fenced = settled.as_ref().is_err_and(|e| e.is::<Superseded>());
                m.output_refused(fenced);
            }
            settled?;
        }
        Ok(())
    }

    /// Appends a trim record at the tail. A refused write reads the records
    /// past the tail: one from a later epoch means this owner is superseded,
    /// and the same record from this owner means an earlier attempt landed.
    /// Anything else is an earlier owner's, and the record goes after it.
    pub(crate) async fn append_trim(&mut self, record: Vec<u8>) -> Result<()> {
        let mut failures = 0;
        loop {
            if !self.fence.held().await {
                return Err(LostLease.into());
            }
            faults::before_trim();
            let sent = self
                .felix
                .publish_if(self.stream, vec![record.clone()], self.tail)
                .await;
            faults::after_trim_sent();
            let seen_tail = match sent {
                Ok(ConditionalWrite::Written { offset }) if offset == self.tail => {
                    self.tail += 1;
                    return Ok(());
                }
                Ok(ConditionalWrite::Written { offset }) => {
                    return Err(poison(format!(
                        "{} wrote at {offset}, expected {}",
                        self.stream, self.tail
                    )));
                }
                Ok(ConditionalWrite::Refused { tail }) => tail,
                Err(error) => {
                    failures += 1;
                    if failures >= MAX_ATTEMPTS {
                        return Err(error.context(format!("trim record on {}", self.stream)));
                    }
                    tracing::warn!(stream = self.stream, %error, "trim record failed, checking the tail");
                    self.felix.tail(self.stream).await?
                }
            };
            if seen_tail <= self.tail {
                continue;
            }
            let found = self
                .felix
                .read_range(self.stream, self.tail, seen_tail)
                .await?;
            let mut landed = false;
            for existing in &found {
                let decoded = self.decode(&existing.payload, existing.offset)?;
                if decoded.epoch() > self.fence.epoch() {
                    return Err(Superseded(decoded.epoch()).into());
                }
                landed |= existing.payload.as_ref() == record.as_slice();
            }
            self.tail = seen_tail;
            if landed {
                return Ok(());
            }
        }
    }

    async fn skip_written(&mut self, batch: &mut Vec<Vec<u8>>, seen_tail: u64) -> Result<()> {
        if seen_tail < self.tail {
            return Err(poison(format!(
                "{} ends at {seen_tail}, before the {} already written",
                self.stream, self.tail
            )));
        }
        if seen_tail == self.tail {
            return Ok(());
        }
        let existing = self
            .felix
            .read_range(self.stream, self.tail, seen_tail)
            .await?;
        let found: Vec<&[u8]> = existing.iter().map(|r| r.payload.as_ref()).collect();
        let differs = || {
            format!(
                "{} holds records at {}..{} that differ from this workload's output",
                self.stream, self.tail, seen_tail
            )
        };
        match output::reconcile(self.fence.epoch(), batch, &found) {
            Reconciled::Skip(n) => {
                batch.drain(..n);
                self.tail = seen_tail;
                Ok(())
            }
            Reconciled::Superseded { epoch } => {
                tracing::info!(
                    stream = self.stream,
                    epoch,
                    "a later owner wrote to the output stream"
                );
                Err(Superseded(epoch).into())
            }
            Reconciled::Behind => Err(anyhow!(
                "an earlier owner wrote past {} on {}, resuming",
                self.tail,
                self.stream
            )),
            Reconciled::Failed {
                spec_version,
                class,
                reason,
            } if spec_version >= self.spec_version => Err(FailedOnStream {
                spec_version,
                failure: class::Failure {
                    class,
                    detail: reason,
                },
            }
            .into()),
            Reconciled::Failed { .. } => Err(poison(differs())),
            Reconciled::Diverged { found: held, ours } => Err(diverged(
                differs(),
                divergence_in(batch, &found, (held, ours), self.snapshot),
            )),
        }
    }
}

/// Where `batch`, what this owner meant to write, and `existing`, what the
/// stream holds there, disagree: at `existing[held]`, against `batch[ours]`.
/// A record past the batch has no place in it, so it is named after the
/// batch's last record, the last output compared, and digests nothing of ours.
fn divergence_in(
    batch: &[Vec<u8>],
    existing: &[&[u8]],
    (held, ours): (usize, Option<usize>),
    snapshot: Option<u64>,
) -> Divergence {
    let placed = ours.and_then(|at| batch.get(at)).map(Vec::as_slice);
    let named = placed.or_else(|| batch.last().map(Vec::as_slice));
    let header = named
        .and_then(|record| output::decode(record).ok())
        .and_then(|record| record.written())
        .map_or(
            OutputHeader {
                input_offset: 0,
                index: 0,
            },
            |written| written.header,
        );
    Divergence::of(header, snapshot, (existing.get(held).copied(), placed))
}

#[cfg(test)]
mod tests;
