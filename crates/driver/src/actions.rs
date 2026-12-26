//! The action log: what a driver meant to do on its host and what came of
//! it, on `drv.<host>.<plugin>.actions` ([`stream`]).
//!
//! Before each step that changes something outside, a driver appends an
//! [`Intent`]; after it, an [`Outcome`] naming the intent's offset. The
//! step's idempotency key, [`ActionKey`], ends with that offset, so a retry
//! of an open intent reuses its key and a new attempt gets a new one.
//!
//! A driver opens the log under its host claim ([`ActionLog::open`]): it
//! refuses a log that a later claim on the host has opened, then appends a
//! [`Record::Claim`] with its claim's epoch. Every later append is a
//! `publish_if` at the tail this log last wrote, through a client that
//! presents the host claim's lease token ([`Felix::under`]). So once a later
//! claim has opened the log, a driver that lost its claim without knowing
//! cannot append: its write is refused, and [`ActionLog`] says it was
//! [`Fenced`]. A [`Record::Checkpoint`] says every intent before an offset
//! has its outcome, so opening reads from the last one, not the start.

use std::collections::BTreeMap;
use std::future::Future;
use std::sync::Arc;

use anyhow::{Context, Result, bail};
use felix_client::{Client, ConditionalWrite, CursorErrorReason, StreamPage, SubscribeCursorError};
use felixd_core::gaps;
use serde::{Deserialize, Serialize};

use crate::claim::Claim;

/// The format of every record this build writes and reads.
pub const FORMAT: u32 = 1;

/// The records one backward look reads while finding the last checkpoint.
const LOOK_BACK: u64 = 256;

/// How many times opening, or an append, tries again past offsets that hold
/// no record, such as a new shard leader's, before it gives up.
const TRIES: u32 = 8;

/// The action log of `plugin`'s driver on `host`. A plugin's name holds no
/// `.`, so the host is everything before the last one.
pub fn stream(host: &str, plugin: &str) -> String {
    log_of(&format!("{host}.{plugin}"))
}

/// The action log of the host claim `key`, `<host>.<plugin>`: the stream its
/// lease token's template names.
pub fn log_of(key: &str) -> String {
    format!("drv.{key}.actions")
}

/// One record of an action log, as JSON.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum Record {
    /// A driver opened the log under its host claim.
    Claim {
        epoch: u64,
        owner: String,
    },
    Intent(Intent),
    Outcome(Outcome),
    /// Every intent before `next` has its outcome. `epoch` and `owner` are
    /// the host claim's that wrote it, so a reader that starts here still
    /// knows the newest claim.
    Checkpoint {
        next: u64,
        epoch: u64,
        owner: String,
    },
}

#[derive(Serialize, Deserialize)]
struct Envelope {
    format: u32,
    #[serde(flatten)]
    record: Record,
}

impl Record {
    pub fn encode(&self) -> Vec<u8> {
        serde_json::to_vec(&Envelope {
            format: FORMAT,
            record: self.clone(),
        })
        .expect("an action record encodes")
    }

    pub fn decode(bytes: &[u8]) -> Result<Record> {
        let envelope: Envelope = serde_json::from_slice(bytes).context("an action record")?;
        if envelope.format != FORMAT {
            bail!("action record format {}, not {FORMAT}", envelope.format);
        }
        Ok(envelope.record)
    }
}

/// What a driver is about to do to one resource.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Intent {
    /// The resource's claim key.
    pub resource: String,
    /// The resource claim's epoch: the fencing token the step carries.
    pub epoch: u64,
    /// The version of the desired entry the step acts on.
    pub desired_version: u64,
    /// Which step, in the plugin's own words, such as `start`.
    pub step: String,
}

/// What came of an intent.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Outcome {
    /// The intent's offset.
    pub intent: u64,
    pub result: Verdict,
    /// For people.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub detail: String,
}

/// Whether a step was done.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Verdict {
    Done,
    Failed,
    /// The target cannot tell whether it happened.
    Unknown,
}

/// A step's idempotency key: the same for a retry of an open intent, new for
/// every new intent.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ActionKey {
    pub resource: String,
    pub desired_version: u64,
    pub step: String,
    pub intent: u64,
}

impl std::fmt::Display for ActionKey {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "{}/{}/{}/{}",
            self.resource, self.desired_version, self.step, self.intent
        )
    }
}

impl Intent {
    /// The key of this intent, appended at `offset`.
    pub fn key(&self, offset: u64) -> ActionKey {
        ActionKey {
            resource: self.resource.clone(),
            desired_version: self.desired_version,
            step: self.step.clone(),
            intent: offset,
        }
    }
}

/// The stream calls an action log makes, so the rules here are tested
/// without a broker.
pub trait Log: Send + Sync {
    /// The offset the next record lands at.
    fn tail(&self) -> impl Future<Output = Result<u64>> + Send;
    /// The records at `from..end`, with their offsets. Offsets that hold no
    /// record are left out. A `from` below what retention kept fails with
    /// [`Trimmed`].
    fn read(&self, from: u64, end: u64)
    -> impl Future<Output = Result<Vec<(u64, Vec<u8>)>>> + Send;
    /// The offset of the first record at `from..end` that the stream still
    /// holds. One that can read less than all of them does.
    fn first(&self, from: u64, end: u64) -> impl Future<Output = Result<Option<u64>>> + Send {
        async move {
            let page = match self.read(from, end).await {
                Err(error) => match error.downcast_ref::<Trimmed>() {
                    Some(trimmed) if trimmed.oldest >= end => return Ok(None),
                    Some(trimmed) => self.read(trimmed.oldest, end).await?,
                    None => return Err(error),
                },
                Ok(page) => page,
            };
            Ok(page.first().map(|(at, _)| *at))
        }
    }
    /// Appends `payload` if the stream's tail is `expected`.
    fn append_if(
        &self,
        payload: Vec<u8>,
        expected: u64,
    ) -> impl Future<Output = Result<ConditionalWrite>> + Send;
}

/// Retention removed the log below `oldest`.
#[derive(Debug)]
pub struct Trimmed {
    pub oldest: u64,
}

impl std::fmt::Display for Trimmed {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "the action log holds nothing below {}", self.oldest)
    }
}

impl std::error::Error for Trimmed {}

/// A [`Log`] on a Felix stream. Appends authenticate as `client` does.
#[derive(Clone)]
pub struct Felix {
    pub client: Arc<Client>,
    pub tenant: String,
    pub namespace: String,
    pub stream: String,
}

impl Felix {
    /// The action log of host claim `host`, written through a client that
    /// presents the claim's lease token, never the driver's own grants. A
    /// claim with no token, as from [`crate::claim::Tokens::Optional`], is
    /// refused.
    pub async fn under(
        client: &Client,
        tenant: &str,
        namespace: &str,
        host: &Claim,
    ) -> Result<Felix> {
        let Some(token) = &host.token else {
            bail!(
                "host claim {} has no lease token; claim hosts with Tokens::Required",
                host.key
            );
        };
        let client = client
            .with_identity(tenant, token.clone())
            .await
            .context("open streams with the host claim's lease token")?;
        Ok(Felix {
            client: Arc::new(client),
            tenant: tenant.to_owned(),
            namespace: namespace.to_owned(),
            stream: log_of(&host.key),
        })
    }
}

impl Felix {
    /// One page of at most `max` records at `from..end`, or as many as the
    /// broker gives for 0. The next one starts past `from`.
    async fn page(&self, from: u64, end: u64, max: u32) -> Result<StreamPage> {
        let page = self
            .client
            .read(
                &self.tenant,
                &self.namespace,
                &self.stream,
                0,
                from,
                Some(end),
                max,
            )
            .await;
        let page = match page {
            Ok(page) => page,
            Err(error) => match error.downcast_ref::<SubscribeCursorError>() {
                Some(refused) if matches!(refused.reason, CursorErrorReason::TooOld) => {
                    return Err(Trimmed {
                        oldest: refused.available,
                    }
                    .into());
                }
                _ => return Err(error),
            },
        };
        if page.next_offset <= from {
            bail!("reading {} from {from} did not move on", self.stream);
        }
        Ok(page)
    }
}

impl Log for Felix {
    async fn tail(&self) -> Result<u64> {
        let read = self
            .client
            .read(
                &self.tenant,
                &self.namespace,
                &self.stream,
                0,
                u64::MAX,
                None,
                1,
            )
            .await;
        match read {
            Err(error) => match error.downcast_ref::<SubscribeCursorError>() {
                Some(refused) if matches!(refused.reason, CursorErrorReason::InFuture) => {
                    Ok(refused.available)
                }
                _ => Err(error),
            },
            Ok(page) => bail!(
                "reading {} past its end answered with a page to {}",
                self.stream,
                page.next_offset
            ),
        }
    }

    async fn read(&self, from: u64, end: u64) -> Result<Vec<(u64, Vec<u8>)>> {
        let mut records = Vec::new();
        let mut next = from;
        while next < end {
            let page = self.page(next, end, 0).await?;
            records.extend(
                page.records
                    .into_iter()
                    .map(|record| (record.offset, record.payload.to_vec())),
            );
            next = page.next_offset;
        }
        Ok(records)
    }

    async fn first(&self, from: u64, end: u64) -> Result<Option<u64>> {
        let mut next = from;
        while next < end {
            match self.page(next, end, 1).await {
                Ok(page) => match page.records.first() {
                    Some(record) => return Ok(Some(record.offset)),
                    None => next = page.next_offset,
                },
                Err(error) => match error.downcast_ref::<Trimmed>() {
                    Some(trimmed) if trimmed.oldest > next => next = trimmed.oldest,
                    _ => return Err(error),
                },
            }
        }
        Ok(None)
    }

    async fn append_if(&self, payload: Vec<u8>, expected: u64) -> Result<ConditionalWrite> {
        self.client
            .publish_if(
                &self.tenant,
                &self.namespace,
                &self.stream,
                None,
                vec![payload],
                expected,
            )
            .await
    }
}

/// Another driver appended to the log after this one: this one lost its
/// host claim and must not act.
#[derive(Debug)]
pub struct Fenced {
    pub tail: u64,
}

impl std::fmt::Display for Fenced {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "another driver appended to the action log (its tail is {}); this one no longer holds the host",
            self.tail
        )
    }
}

impl std::error::Error for Fenced {}

/// The log was opened under a later host claim than the one asked with: a
/// claim with a higher epoch, or the same epoch held by another owner.
#[derive(Debug)]
pub struct Superseded {
    /// The newest epoch on the log. A holder whose own claim is current but
    /// below it lost the epochs cache: raise it past this, then claim again.
    pub epoch: u64,
    pub owner: String,
}

impl std::fmt::Display for Superseded {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "the action log was opened under host claim epoch {} by {}",
            self.epoch, self.owner
        )
    }
}

impl std::error::Error for Superseded {}

/// An action log this driver opened.
pub struct ActionLog<L> {
    log: L,
    /// The host claim's epoch and owner, written into checkpoints.
    epoch: u64,
    owner: String,
    /// Where this driver's next record lands, as far as it knows.
    tail: u64,
    /// Intents with no outcome yet, by offset.
    open: BTreeMap<u64, Intent>,
    /// A record whose append was sent and not answered: it may have landed.
    unsure: Option<Vec<u8>>,
}

impl<L: Log> ActionLog<L> {
    /// Opens the log under host claim `host`, held by `owner`: reads it from
    /// the last checkpoint, refuses it if a later claim opened it
    /// ([`Superseded`]), appends a claim record, and returns the intents
    /// with no outcome, oldest first, with their offsets. The driver probes
    /// each target by the intent's key and appends what it finds before it
    /// acts on anything new.
    pub async fn open(log: L, host: &Claim, owner: &str) -> Result<(Self, Vec<(u64, Intent)>)> {
        anyhow::ensure!(
            host.token.is_some(),
            "host claim {} has no lease token; claim hosts with Tokens::Required",
            host.key
        );
        let claim = Record::Claim {
            epoch: host.epoch,
            owner: owner.to_owned(),
        }
        .encode();
        for _ in 0..TRIES {
            let tail = log.tail().await?;
            let (from, checkpointed) = last_checkpoint(&log, tail).await?;
            let read = Read::of(&log.read(from, tail).await?, checkpointed)?;
            if let Some((epoch, by)) = &read.newest
                && (*epoch > host.epoch || (*epoch == host.epoch && by != owner))
            {
                return Err(Superseded {
                    epoch: *epoch,
                    owner: by.clone(),
                }
                .into());
            }
            match log.append_if(claim.clone(), tail).await? {
                ConditionalWrite::Written { offset } => {
                    let open = read.open.clone().into_iter().collect();
                    return Ok((
                        ActionLog {
                            log,
                            epoch: host.epoch,
                            owner: owner.to_owned(),
                            tail: offset + 1,
                            open: read.open,
                            unsure: None,
                        },
                        open,
                    ));
                }
                // Something landed meanwhile: read it too.
                ConditionalWrite::Refused { .. } => {}
            }
        }
        bail!("the action log kept moving while it was being opened")
    }

    /// Appends `intent` and returns its offset, which ends its key. The same
    /// intent as one still open is a retry of it, and returns its offset: so
    /// after an error it finds the first one if that landed, also when the
    /// driver wrote about its other resources in between.
    pub async fn intent(&mut self, intent: Intent) -> Result<u64> {
        if self.unsure.is_some() {
            self.settle().await?;
        }
        if let Some(at) = self.open_at(&intent) {
            // Nothing is appended, so look for a later claim here.
            self.settle().await?;
            return Ok(at);
        }
        let at = self.append(Record::Intent(intent.clone())).await?;
        self.open.insert(at, intent);
        Ok(at)
    }

    fn open_at(&self, intent: &Intent) -> Option<u64> {
        let mut open = self.open.iter();
        open.find(|(_, open)| *open == intent).map(|(at, _)| *at)
    }

    /// Appends the outcome of the intent at `intent`.
    pub async fn outcome(&mut self, intent: u64, result: Verdict, detail: &str) -> Result<u64> {
        let at = self
            .append(Record::Outcome(Outcome {
                intent,
                result,
                detail: detail.to_owned(),
            }))
            .await?;
        self.open.remove(&intent);
        Ok(at)
    }

    /// Records that every intent before the oldest still open, or before the
    /// tail when none is, has its outcome, so the next open reads from there.
    pub async fn checkpoint(&mut self) -> Result<u64> {
        self.settle().await?;
        let next = self.open.keys().next().copied().unwrap_or(self.tail);
        self.append(Record::Checkpoint {
            next,
            epoch: self.epoch,
            owner: self.owner.clone(),
        })
        .await
    }

    /// The intents with no outcome yet, oldest first.
    pub fn open_intents(&self) -> impl Iterator<Item = (u64, &Intent)> {
        self.open.iter().map(|(at, intent)| (*at, intent))
    }

    /// Where the next record lands, as far as this log knows.
    pub fn tail(&self) -> u64 {
        self.tail
    }

    async fn append(&mut self, record: Record) -> Result<u64> {
        let bytes = record.encode();
        // The same record again after an error is already there if it
        // landed.
        if let Some((at, landed)) = self.settle().await?
            && landed == bytes
        {
            return Ok(at);
        }
        for _ in 0..TRIES {
            self.unsure = Some(bytes.clone());
            match self.log.append_if(bytes.clone(), self.tail).await? {
                ConditionalWrite::Written { offset } => {
                    self.unsure = None;
                    self.tail = offset + 1;
                    return Ok(offset);
                }
                // Ours, if the answer to an earlier send was lost, or
                // offsets that hold no record, such as a new leader's: settle
                // moves past both. Anything else is another driver's.
                ConditionalWrite::Refused { .. } => {
                    if let Some((at, _)) = self.settle().await? {
                        return Ok(at);
                    }
                }
            }
        }
        bail!("the action log's tail kept moving with no record to show for it")
    }

    /// Reads what landed past `tail`. Moves on past offsets that hold no
    /// record, and past this log's own unanswered record, which it returns
    /// with its offset, adding it to the open intents if it is one. Fails
    /// with [`Fenced`] on any other record, since another driver writes a
    /// claim first.
    async fn settle(&mut self) -> Result<Option<(u64, Vec<u8>)>> {
        let now = self.log.tail().await?;
        if now <= self.tail {
            return Ok(None);
        }
        let landed = self.log.read(self.tail, now).await?;
        let mut ours = None;
        for (at, bytes) in landed {
            if ours.is_none() && self.unsure.as_deref() == Some(bytes.as_slice()) {
                if let Ok(Record::Intent(intent)) = Record::decode(&bytes) {
                    self.open.insert(at, intent);
                }
                ours = Some((at, bytes));
            } else {
                return Err(Fenced { tail: now }.into());
            }
        }
        self.unsure = None;
        self.tail = now;
        Ok(ours)
    }
}

/// What opening found between the last checkpoint and the tail.
struct Read {
    /// The newest host claim epoch, and who holds it.
    newest: Option<(u64, String)>,
    open: BTreeMap<u64, Intent>,
}

impl Read {
    /// Refuses a record it cannot read, naming its offset: it may be a newer
    /// build's intent, whose step would be forgotten.
    fn of(records: &[(u64, Vec<u8>)], checkpointed: Option<(u64, String)>) -> Result<Read> {
        let mut newest = checkpointed;
        let mut open = BTreeMap::new();
        for (offset, bytes) in records {
            let record = Record::decode(bytes)
                .with_context(|| format!("the action log's record at {offset}"))?;
            let mut newer = |epoch: u64, owner: String| {
                if newest.as_ref().is_none_or(|(at, _)| epoch >= *at) {
                    newest = Some((epoch, owner));
                }
            };
            match record {
                Record::Claim { epoch, owner } => newer(epoch, owner),
                Record::Checkpoint { epoch, owner, .. } => newer(epoch, owner),
                Record::Intent(intent) => {
                    open.insert(*offset, intent);
                }
                Record::Outcome(outcome) => {
                    open.remove(&outcome.intent);
                }
            }
        }
        Ok(Read { newest, open })
    }
}

/// Where the last checkpoint before `tail` says to read from, with the
/// epoch it was written under, or the start of what the log holds when
/// there is none. Reads backward a page at a time.
async fn last_checkpoint(log: &impl Log, tail: u64) -> Result<(u64, Option<(u64, String)>)> {
    let mut end = tail;
    while end > 0 {
        let from = end.saturating_sub(LOOK_BACK);
        let page = match log.read(from, end).await {
            Ok(page) => page,
            Err(error) => match error.downcast_ref::<Trimmed>() {
                // What is left below `end`, from the oldest record held.
                Some(trimmed) if trimmed.oldest < end => {
                    let oldest = trimmed.oldest;
                    let page = log.read(oldest, end).await?;
                    return Ok(find(&page).unwrap_or((oldest, None)));
                }
                Some(trimmed) => return Ok((trimmed.oldest.min(tail), None)),
                None => return Err(error),
            },
        };
        if let Some(found) = find(&page) {
            return Ok(found);
        }
        // Offsets with no record at all: the shard was formed again.
        end = match page.is_empty() {
            true => gaps::after_last(from, |at| log.first(at, from)).await?,
            false => from,
        };
    }
    Ok((0, None))
}

fn find(page: &[(u64, Vec<u8>)]) -> Option<(u64, Option<(u64, String)>)> {
    page.iter()
        .rev()
        .find_map(|(_, bytes)| match Record::decode(bytes) {
            Ok(Record::Checkpoint { next, epoch, owner }) => Some((next, Some((epoch, owner)))),
            _ => None,
        })
}

#[cfg(test)]
mod tests;
