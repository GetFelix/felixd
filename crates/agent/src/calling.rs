//! The callee's side of a call between workloads (#457): its holder copies
//! the calls other workloads ask of it to its calls stream, which it merges
//! into its input ([`felixd_core::calls::copies`]).
//!
//! It finds the askers in cache `workloads`: every workload whose spec binds
//! a name to this one with [`copies::KIND`]. It follows each asker's output
//! stream and copies each call to this workload there, once, with the asker's
//! id. Only the asker's holder can have written a record on its output, so
//! the copy says who asked.
//!
//! The calls stream is fenced as the response stream is: a claim at the tail,
//! with how far each asker was copied, before any copy, and each copy a
//! conditional append at the tail it expects. A later holder's claim stops
//! this one.
//!
//! A call whose `by` has passed is not copied: no copy of it may be taken up,
//! and the asker's executor settles it `timeout` from this stream. A call
//! copied again after its claim was trimmed is the same call again, which
//! the workload takes up once ([`felixd_core::calls`], the SDK keeps the ids).

use std::collections::{BTreeMap, BTreeSet};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use anyhow::{Context, Result, bail};
use felix_client::{CacheWatchItem, ConditionalWrite};
use felixd_core::calls::{Call, copies};
use felixd_core::names;
use felixd_core::output::{self, Record};
use felixd_core::spec::WorkloadSpec;
use tokio::sync::mpsc;
use tokio::task::{JoinHandle, JoinSet};

use crate::felix::{Felix, Trimmed};
use crate::lease::Fence;
use crate::runner::{LostLease, Superseded};

/// How long the copier waits before it starts again after an error, and
/// before it opens the workloads watch again when one ends.
const RETRY: Duration = Duration::from_secs(1);

/// The longest a follower of one asker waits before it tries that asker's
/// output again: its wait doubles from [`RETRY`] with each failure in a row.
const MOST_RETRY: Duration = Duration::from_secs(60);

/// The copier of workload `id`, running until dropped.
pub(crate) struct Calling(JoinHandle<()>);

impl Drop for Calling {
    fn drop(&mut self) {
        self.0.abort();
    }
}

/// Starts copying the calls asked of workload `id`, held under `fence`,
/// with `felix`, the holder's handle. It stops once the lease is lost or a
/// later holder has claimed the calls stream, and starts again after any
/// other error.
pub(crate) fn start(felix: Felix, id: String, owner: Option<String>, fence: Fence) -> Calling {
    Calling(tokio::spawn(async move {
        // Doubles with each failure in a row, so a holder that can't write
        // the calls stream, as when `felixd init` hasn't been run again for
        // `.calls`, says so and tries again now and then, not every second.
        let mut wait = RETRY;
        loop {
            let began = tokio::time::Instant::now();
            match copy(&felix, &id, owner.as_deref(), &fence).await {
                Ok(()) => return,
                Err(error) if error.is::<LostLease>() || error.is::<Superseded>() => {
                    tracing::info!(workload = id, %error, "copying calls stopped");
                    return;
                }
                Err(error) => {
                    if began.elapsed() > MOST_RETRY {
                        wait = RETRY;
                    }
                    tracing::warn!(
                        workload = id,
                        error = format!("{error:#}"),
                        retry_s = wait.as_secs(),
                        "copying calls failed, starting again"
                    );
                    tokio::time::sleep(wait).await;
                    wait = (wait * 2).min(MOST_RETRY);
                }
            }
        }
    }))
}

/// Whether `spec` binds a name to `callee` with [`copies::KIND`], under any
/// of the names it runs. For a prefix target (`orders/`), when both the asker
/// and `callee` carry recorded owners, their owners must match so a workload
/// another principal adds under the same prefix is never called (#457).
pub(crate) fn asks(spec: &WorkloadSpec, callee: &str, callee_owner: Option<&str>) -> bool {
    std::iter::once(&spec.names)
        .chain(spec.upgrades.iter().filter_map(|u| u.names.as_ref()))
        .flat_map(|names| names.asks())
        .any(|ask| {
            ask.kind == copies::KIND
                && ask.target.as_deref().is_some_and(|target| {
                    if !copies::binds(target, callee) {
                        return false;
                    }
                    if target.ends_with('/')
                        && let (Some(asker_owner), Some(callee_owner)) =
                            (spec.owner.as_deref(), callee_owner)
                    {
                        return asker_owner == callee_owner;
                    }
                    true
                })
        })
}

/// A call found on an asker's output stream.
struct Found {
    asker: String,
    offset: u64,
    copy: copies::Copy,
}

async fn copy(felix: &Felix, id: &str, owner: Option<&str>, fence: &Fence) -> Result<()> {
    let stream = names::calls_stream(id);
    let mut writer = Writer::claim(felix, &stream, fence).await?;
    let (found_tx, mut found) = mpsc::channel::<Found>(64);
    let mut followers: BTreeMap<String, tokio::task::AbortHandle> = BTreeMap::new();
    let mut ended = JoinSet::new();
    let mut askers = BTreeSet::new();
    let mut watch = felix
        .watch_retained(names::WORKLOADS)
        .await
        .context("watching the workloads for askers")?;
    loop {
        tokio::select! {
            item = watch.recv() => match item {
                Some(CacheWatchItem::Change(change)) => {
                    let binds = change
                        .value
                        .as_deref()
                        .and_then(|bytes| WorkloadSpec::decode(bytes).ok())
                        .is_some_and(|spec| asks(&spec, id, owner));
                    let asker = change.key;
                    if binds && asker != id && askers.insert(asker.clone()) {
                        let from = writer.reached.get(&asker).copied();
                        let handle = ended.spawn(follow_again(
                            felix.clone(),
                            id.to_owned(),
                            asker.clone(),
                            from,
                            found_tx.clone(),
                        ));
                        followers.insert(asker, handle);
                    } else if !binds && askers.remove(&asker)
                        && let Some(follower) = followers.remove(&asker)
                    {
                        follower.abort();
                    }
                }
                // The watch ended: a new one delivers every workload again,
                // after a moment, so one that ends at once doesn't spin.
                _ => {
                    tokio::time::sleep(RETRY).await;
                    watch = felix
                        .watch_retained(names::WORKLOADS)
                        .await
                        .context("watching the workloads for askers")?;
                }
            },
            Some(found) = found.recv() => {
                if writer.reached.get(&found.asker).is_some_and(|&r| found.offset < r) {
                    continue;
                }
                writer.append(found).await?;
                crate::faults::after_call_copy();
            }
            Some(done) = ended.join_next(), if !ended.is_empty() => {
                match done {
                    Ok(Ok(())) => {}
                    Ok(Err(error)) => return Err(error),
                    Err(error) if error.is_cancelled() => {}
                    Err(error) => bail!("following an asker: {error}"),
                }
            }
        }
    }
}

/// Follows `asker` as [`follow`] does, and starts that follower again alone
/// after an error, from past the last call it found, waiting longer each
/// time in a row: one asker whose output can't be read, such as one just
/// removed or with no grant, stops no other asker's calls.
async fn follow_again(
    felix: Felix,
    callee: String,
    asker: String,
    from: Option<u64>,
    found: mpsc::Sender<Found>,
) -> Result<()> {
    let next = std::sync::Arc::new(std::sync::atomic::AtomicU64::new(0));
    let mut wait = RETRY;
    let mut said = false;
    loop {
        let reached = next.load(std::sync::atomic::Ordering::Relaxed);
        let from = match (from, reached) {
            (from, 0) => from,
            (from, reached) => Some(from.unwrap_or(0).max(reached)),
        };
        let before = reached;
        match follow(&felix, &callee, &asker, from, &found, &next).await {
            Ok(()) => return Ok(()),
            Err(error) => {
                if !said {
                    tracing::warn!(
                        workload = callee,
                        asker,
                        error = format!("{error:#}"),
                        "could not follow an asker's calls; trying it again, alone"
                    );
                    said = true;
                }
                if next.load(std::sync::atomic::Ordering::Relaxed) > before {
                    wait = RETRY;
                }
                tokio::time::sleep(wait).await;
                wait = (wait * 2).min(MOST_RETRY);
            }
        }
    }
}

/// Follows `asker`'s output stream from `from`, or from the oldest record
/// Felix holds, for calls to `callee`, and keeps in `next` the offset past
/// the last call it found.
async fn follow(
    felix: &Felix,
    callee: &str,
    asker: &str,
    from: Option<u64>,
    found: &mpsc::Sender<Found>,
    next: &std::sync::atomic::AtomicU64,
) -> Result<()> {
    let output = names::output_stream(asker);
    let oldest = felix.oldest_held(&output).await?;
    let from = from.unwrap_or(oldest).max(oldest);
    let mut events = match felix.subscribe_from(&output, from).await {
        Ok(events) => events,
        Err(error) if error.is::<Trimmed>() => {
            let oldest = felix.oldest_held(&output).await?;
            felix.subscribe_from(&output, oldest).await?
        }
        Err(error) => return Err(error),
    };
    loop {
        let event = events
            .next_event()
            .await?
            .with_context(|| format!("{output} closed"))?;
        let Some(offset) = event.offset else { continue };
        let Ok(Record::Request(written, requested)) = output::decode(&event.payload) else {
            continue;
        };
        if requested.kind != copies::KIND
            || requested.held
            || requested.credential.is_some()
            || requested.target.and_then(copies::callee).as_deref() != Some(callee)
        {
            continue;
        }
        // The asker's executor answers one that is no call itself.
        let Ok((call, _)) = Call::decode(requested.body) else {
            continue;
        };
        if call.by < now_micros() {
            continue;
        }
        let copy = copies::Copy {
            epoch: 0,
            asker: asker.to_owned(),
            offset,
            input_offset: written.header.input_offset,
            index: written.header.index,
            asker_epoch: written.epoch,
            call: requested.body.to_vec(),
        };
        let found_one = Found {
            asker: asker.to_owned(),
            offset,
            copy,
        };
        if found.send(found_one).await.is_err() {
            return Ok(());
        }
        next.fetch_max(offset + 1, std::sync::atomic::Ordering::Relaxed);
    }
}

/// The calls stream as this holder writes it.
struct Writer<'a> {
    felix: &'a Felix,
    stream: &'a str,
    fence: &'a Fence,
    tail: u64,
    /// For each asker, the offset on its output from which nothing is copied.
    reached: BTreeMap<String, u64>,
}

impl<'a> Writer<'a> {
    /// Claims the stream at its tail with how far each asker was copied, as
    /// the last claim and the copies after it say. A claim of this holder's
    /// already last is not written again.
    async fn claim(felix: &'a Felix, stream: &'a str, fence: &'a Fence) -> Result<Writer<'a>> {
        loop {
            if !fence.held().await {
                return Err(LostLease.into());
            }
            let tail = felix.tail(stream).await?;
            let mut writer = Writer {
                felix,
                stream,
                fence,
                tail,
                reached: BTreeMap::new(),
            };
            let head = felix.oldest_held(stream).await?;
            let last = writer.read(head, tail).await?;
            if last == Some(fence.epoch()) {
                return Ok(writer);
            }
            let claim = copies::encode(&copies::Record::Claim(copies::Claim {
                epoch: fence.epoch(),
                reached: writer.reached.clone(),
            }));
            match felix.publish_if(stream, vec![claim], tail).await? {
                ConditionalWrite::Written { offset } if offset == tail => {
                    writer.tail = tail + 1;
                    return Ok(writer);
                }
                ConditionalWrite::Written { offset } => {
                    bail!("{stream} wrote a claim at {offset}, expected {tail}");
                }
                ConditionalWrite::Refused { .. } => {}
            }
        }
    }

    /// Reads `from..end` for how far each asker was copied, and returns the
    /// last record's epoch. A later epoch than this holder's is
    /// [`Superseded`].
    async fn read(&mut self, from: u64, end: u64) -> Result<Option<u64>> {
        let mut last = None;
        let mut next = from;
        while next < end {
            let (page, after) = self.felix.read_page(self.stream, next, end).await?;
            for record in page {
                let decoded = copies::decode(&record.payload).with_context(|| {
                    format!("{}:{} is not a calls record", self.stream, record.offset)
                })?;
                if decoded.epoch() > self.fence.epoch() {
                    return Err(Superseded(decoded.epoch()).into());
                }
                match &decoded {
                    copies::Record::Claim(claim) => {
                        for (asker, &at) in &claim.reached {
                            let reached = self.reached.entry(asker.clone()).or_default();
                            *reached = (*reached).max(at);
                        }
                    }
                    copies::Record::Copy(copy) => {
                        let reached = self.reached.entry(copy.asker.clone()).or_default();
                        *reached = (*reached).max(copy.offset + 1);
                    }
                }
                last = Some(decoded.epoch());
            }
            if after <= next {
                break;
            }
            next = after;
        }
        Ok(last)
    }

    /// Appends the copy of `found` at the tail. A refused write reads what
    /// was written past the tail: this holder's own copy of it means the
    /// write landed and its answer was lost.
    async fn append(&mut self, found: Found) -> Result<()> {
        let mut copy = found.copy;
        copy.epoch = self.fence.epoch();
        let record = copies::encode(&copies::Record::Copy(copy));
        loop {
            if !self.fence.held().await {
                return Err(LostLease.into());
            }
            match self
                .felix
                .publish_if(self.stream, vec![record.clone()], self.tail)
                .await?
            {
                ConditionalWrite::Written { offset } if offset == self.tail => {
                    self.tail += 1;
                    self.reached.insert(found.asker, found.offset + 1);
                    return Ok(());
                }
                ConditionalWrite::Written { offset } => {
                    bail!(
                        "{} wrote a copy at {offset}, expected {}",
                        self.stream,
                        self.tail
                    );
                }
                ConditionalWrite::Refused { tail } => {
                    let from = self.tail;
                    self.read(from, tail).await?;
                    self.tail = tail;
                    if self
                        .reached
                        .get(&found.asker)
                        .is_some_and(|&r| found.offset < r)
                    {
                        return Ok(());
                    }
                }
            }
        }
    }
}

fn now_micros() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_micros() as u64
}

#[cfg(test)]
mod tests {
    use super::*;
    use felixd_core::guest_names::GuestNames;

    fn spec_binding(target: &str, kind: &str) -> WorkloadSpec {
        let names: GuestNames = serde_json::from_value(serde_json::json!({
            "in": {"read": "orders"},
            "desk": {"ask": {"kind": kind, "target": target}},
        }))
        .unwrap();
        let mut spec: WorkloadSpec = serde_json::from_value(serde_json::json!({
            "module": "00".repeat(32),
            "input": "orders",
            "output": "wl.a.out",
            "snapshot_every": 10,
            "state": "running",
        }))
        .unwrap();
        spec.names = names;
        spec
    }

    #[test]
    fn an_asker_is_a_workload_whose_names_bind_the_callee() {
        assert!(asks(&spec_binding("desk", copies::KIND), "desk", None));
        assert!(asks(
            &spec_binding("orders/", copies::KIND),
            "orders-3",
            None
        ));
        assert!(!asks(&spec_binding("desk", copies::KIND), "desk-2", None));
        assert!(!asks(
            &spec_binding("desk", "felixd:http/fetch@0.1.0"),
            "desk",
            None
        ));

        // Prefix bindings isolate owners: Alice's prefix asker reaches Alice's
        // shards (and unowned operator shards) but never Bob's shard added
        // under the same prefix.
        let mut alice_prefix = spec_binding("orders/", copies::KIND);
        alice_prefix.owner = Some("p:alice".to_owned());
        assert!(asks(&alice_prefix, "orders-0", Some("p:alice")));
        assert!(asks(&alice_prefix, "orders-0", None));
        assert!(!asks(&alice_prefix, "orders-2", Some("p:bob")));

        // An exact binding relies on admission's check (e.g. policy-shared
        // calls stream), so cross-owner exact bindings still copy.
        let mut alice_exact = spec_binding("desk", copies::KIND);
        alice_exact.owner = Some("p:alice".to_owned());
        assert!(asks(&alice_exact, "desk", Some("p:bob")));
    }
}
