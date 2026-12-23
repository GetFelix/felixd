//! The action log: what a driver meant to do on its host and what came of
//! it, on `drv.<host>.<plugin>.actions` ([`stream`]).
//!
//! Before each step that changes something outside, a driver appends an
//! [`Intent`]; after it, an [`Outcome`] naming the intent's offset. The
//! step's idempotency key, [`ActionKey`], ends with that offset, so a retry
//! of an open intent reuses its key and a new attempt gets a new one.
//!
//! Every append is a `publish_if` at the tail this log last wrote, and a
//! driver that opens the log first appends a [`Record::Claim`] with its host
//! claim's epoch. So once another driver has opened it, a driver that lost
//! the host claim without knowing cannot append: its next write is refused,
//! and [`ActionLog`] says it was fenced. A [`Record::Checkpoint`] says every
//! intent before an offset has its outcome, so opening reads from the last
//! one, not the start.

use std::future::Future;
use std::sync::Arc;

use anyhow::{Context, Result, bail};
use felix_client::{Client, ConditionalWrite, CursorErrorReason, SubscribeCursorError};
use serde::{Deserialize, Serialize};

/// The format of every record this build writes and reads.
pub const FORMAT: u32 = 1;

/// The records one backward look reads while finding the last checkpoint.
const LOOK_BACK: u64 = 256;

/// How many times opening tries again when another append lands first.
const OPEN_TRIES: u32 = 3;

/// The action log of `plugin`'s driver on `host`. A plugin's name holds no
/// `.`, so the host is everything before the last one.
pub fn stream(host: &str, plugin: &str) -> String {
    format!("drv.{host}.{plugin}.actions")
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
    /// Every intent before `next` has its outcome.
    Checkpoint {
        next: u64,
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
    /// record are left out.
    fn read(&self, from: u64, end: u64)
    -> impl Future<Output = Result<Vec<(u64, Vec<u8>)>>> + Send;
    /// Appends `payload` if the stream's tail is `expected`.
    fn append_if(
        &self,
        payload: Vec<u8>,
        expected: u64,
    ) -> impl Future<Output = Result<ConditionalWrite>> + Send;
}

/// A [`Log`] on a Felix stream. Appends authenticate as `client` does, so a
/// driver gives it a client that presents its host claim's lease token.
#[derive(Clone)]
pub struct Felix {
    pub client: Arc<Client>,
    pub tenant: String,
    pub namespace: String,
    pub stream: String,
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
            let page = self
                .client
                .read(
                    &self.tenant,
                    &self.namespace,
                    &self.stream,
                    0,
                    next,
                    Some(end),
                    0,
                )
                .await?;
            if page.next_offset <= next {
                bail!("reading {} from {next} did not move on", self.stream);
            }
            records.extend(
                page.records
                    .into_iter()
                    .map(|record| (record.offset, record.payload.to_vec())),
            );
            next = page.next_offset;
        }
        Ok(records)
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

/// An action log this driver opened, and the intents it found open.
pub struct ActionLog<L> {
    log: L,
    /// Where this driver's next record lands.
    tail: u64,
}

impl<L: Log> ActionLog<L> {
    /// Opens the log under a host claim with `epoch`, held by `owner`: reads
    /// it from the last checkpoint, appends a claim record, and returns the
    /// intents with no outcome, oldest first, each with its offset. The
    /// driver probes each target by the intent's key and appends what it
    /// finds before it acts on anything new.
    pub async fn open(log: L, epoch: u64, owner: &str) -> Result<(Self, Vec<(u64, Intent)>)> {
        let claim = Record::Claim {
            epoch,
            owner: owner.to_owned(),
        }
        .encode();
        for _ in 0..OPEN_TRIES {
            let tail = log.tail().await?;
            let from = last_checkpoint(&log, tail).await?;
            let open = open_intents(&log.read(from, tail).await?);
            match log.append_if(claim.clone(), tail).await? {
                ConditionalWrite::Written { offset } => {
                    return Ok((
                        ActionLog {
                            log,
                            tail: offset + 1,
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

    /// Appends `intent` and returns its offset, which ends its key.
    pub async fn intent(&mut self, intent: Intent) -> Result<u64> {
        self.append(Record::Intent(intent)).await
    }

    /// Appends the outcome of the intent at `intent`.
    pub async fn outcome(&mut self, intent: u64, result: Verdict, detail: &str) -> Result<u64> {
        self.append(Record::Outcome(Outcome {
            intent,
            result,
            detail: detail.to_owned(),
        }))
        .await
    }

    /// Records that every intent before `next` has its outcome, so the next
    /// open reads from there.
    pub async fn checkpoint(&mut self, next: u64) -> Result<u64> {
        self.append(Record::Checkpoint { next }).await
    }

    /// Where the next record lands.
    pub fn tail(&self) -> u64 {
        self.tail
    }

    async fn append(&mut self, record: Record) -> Result<u64> {
        match self.log.append_if(record.encode(), self.tail).await? {
            ConditionalWrite::Written { offset } => {
                self.tail = offset + 1;
                Ok(offset)
            }
            ConditionalWrite::Refused { tail } => Err(Fenced { tail }.into()),
        }
    }
}

/// Where the last checkpoint before `tail` says to read from, or 0 when
/// there is none. Reads backward a page at a time.
async fn last_checkpoint(log: &impl Log, tail: u64) -> Result<u64> {
    let mut end = tail;
    while end > 0 {
        let from = end.saturating_sub(LOOK_BACK);
        let page = log.read(from, end).await?;
        let found = page
            .iter()
            .rev()
            .find_map(|(_, bytes)| match Record::decode(bytes) {
                Ok(Record::Checkpoint { next }) => Some(next),
                _ => None,
            });
        if let Some(next) = found {
            return Ok(next);
        }
        end = from;
    }
    Ok(0)
}

/// The intents among `records` with no outcome after them.
fn open_intents(records: &[(u64, Vec<u8>)]) -> Vec<(u64, Intent)> {
    let mut open = Vec::new();
    for (offset, bytes) in records {
        match Record::decode(bytes) {
            Ok(Record::Intent(intent)) => open.push((*offset, intent)),
            Ok(Record::Outcome(outcome)) => open.retain(|(at, _)| *at != outcome.intent),
            // A record this build cannot read answers no intent.
            _ => {}
        }
    }
    open
}

#[cfg(test)]
mod tests;
