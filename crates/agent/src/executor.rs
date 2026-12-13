//! The executor (#71): performs the effect requests of a workload its node
//! holds, and appends each answer to the workload's response stream, which
//! the holder merges into its input like another input stream.
//!
//! It runs beside the holder's steps for as long as the holder runs. Like
//! the merge log, the response stream is fenced: the executor appends a
//! claim before it answers anything, at the tail it reads, once the last
//! record there is from no later epoch, and every append after that is a
//! `publish_if` at the tail it expects. A stale holder's executor is
//! refused once the new claim is on, and stops when it finds a later epoch.
//!
//! On a claim it reads the response stream for the requests already
//! answered, then reads the output stream from the oldest record Felix holds
//! and answers every request without a response, in the order they were
//! written. A request an earlier executor performed and did not answer
//! before it was lost is performed again, so each kind is at least once for
//! now; answering such a request `unknown` is #71's next part.

use std::collections::HashSet;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use anyhow::{Context, Result};
use felix_client::ConditionalWrite;
use felixd_core::names;
use felixd_core::output::{self, EffectId, Record, Requested};
use felixd_core::response::{self, Outcome, Response};
use tokio::task::JoinHandle;

use crate::felix::Felix;
use crate::lease::Fence;
use crate::runner::{LostLease, Superseded};

/// The current time: `ok` with the executor's clock, in microseconds since
/// the Unix epoch, as 8 bytes big endian. It takes no body and no
/// credential. Each request is answered once with the time it was performed,
/// and a replay reads the recorded answer.
pub const NOW: &str = "felixd:time/now@0.1.0";

/// The kinds this build's executor performs.
pub const SERVED: [&str; 1] = [NOW];

/// The `error` code for a request of a kind no executor on the node
/// performs.
pub const NOT_SERVED: u32 = 1;
/// The `error` code for a request that names a credential its kind takes
/// none of.
pub const NO_CREDENTIAL: u32 = 2;

/// How long the executor waits before it starts again after an error.
const RETRY: Duration = Duration::from_secs(1);

/// The executor of workload `id`, running until dropped.
pub(crate) struct Executor(JoinHandle<()>);

impl Drop for Executor {
    fn drop(&mut self) {
        self.0.abort();
    }
}

/// Starts the executor of workload `id`, held under `fence`. It writes with
/// `felix`, the holder's handle. It stops once the lease is lost or a later
/// holder has claimed the response stream, and starts again after any other
/// error.
pub(crate) fn start(felix: Felix, id: String, fence: Fence) -> Executor {
    Executor(tokio::spawn(async move {
        loop {
            match serve(&felix, &id, &fence).await {
                Ok(()) => return,
                Err(error) if error.is::<LostLease>() || error.is::<Superseded>() => {
                    tracing::info!(workload = id, %error, "the executor stopped");
                    return;
                }
                Err(error) => {
                    tracing::warn!(
                        workload = id,
                        error = format!("{error:#}"),
                        "the executor failed, starting it again"
                    );
                    tokio::time::sleep(RETRY).await;
                }
            }
        }
    }))
}

async fn serve(felix: &Felix, id: &str, fence: &Fence) -> Result<()> {
    let stream = names::response_stream(id);
    let mut writer = Writer::claim(felix, &stream, fence).await?;
    let output = names::output_stream(id);
    let from = felix.oldest_held(&output).await?;
    let mut events = felix.subscribe_from(&output, from).await?;
    loop {
        let event = events
            .next_event()
            .await?
            .context("the output stream closed")?;
        let Ok(Record::Request(written, requested)) = output::decode(&event.payload) else {
            continue;
        };
        let request = EffectId {
            header: written.header,
            epoch: written.epoch,
        };
        if writer.answered.contains(&request) {
            continue;
        }
        let outcome = perform(&requested);
        writer.append(Response { request, outcome }).await?;
    }
}

/// Performs `requested` and returns how it ended.
pub fn perform(requested: &Requested<'_>) -> Outcome {
    match requested.kind {
        NOW if requested.credential.is_some() => Outcome::Error {
            code: NO_CREDENTIAL,
            detail: format!("{NOW} takes no credential"),
        },
        NOW => {
            let now = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap_or_default()
                .as_micros() as u64;
            Outcome::Ok(now.to_be_bytes().to_vec())
        }
        kind => Outcome::Error {
            code: NOT_SERVED,
            detail: format!("no executor on this node performs {kind}"),
        },
    }
}

/// The response stream as this holder's executor writes it.
struct Writer<'a> {
    felix: &'a Felix,
    stream: &'a str,
    fence: &'a Fence,
    tail: u64,
    /// The requests a response on the stream answers.
    answered: HashSet<EffectId>,
}

impl<'a> Writer<'a> {
    /// Claims the stream at its tail, as the merge log is claimed, and reads
    /// what it already answers. A claim of this holder's already last, from
    /// an earlier run under the same lease, is not written again.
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
                tail: 0,
                answered: HashSet::new(),
            };
            let last = writer.read(0, tail).await?;
            if last.is_some_and(|epoch| epoch == fence.epoch()) {
                return Ok(writer);
            }
            let claim = response::encode_claim(fence.epoch(), fence.node());
            match felix.publish_if(stream, vec![claim], tail).await? {
                ConditionalWrite::Written { offset } if offset == tail => {
                    writer.tail = tail + 1;
                    return Ok(writer);
                }
                ConditionalWrite::Written { offset } => {
                    anyhow::bail!("{stream} wrote a claim at {offset}, expected {tail}");
                }
                // Read again: the records past the tail decide.
                ConditionalWrite::Refused { .. } => {}
            }
        }
    }

    /// Reads the records at `from..end`, noting each request they answer,
    /// moves the tail to `end` and returns the last record's epoch. A later
    /// epoch than this holder's is [`Superseded`].
    async fn read(&mut self, from: u64, end: u64) -> Result<Option<u64>> {
        let mut last = None;
        let mut next = from;
        while next < end {
            let (page, after) = self.felix.read_page(self.stream, next, end).await?;
            for record in page {
                let decoded = response::decode(&record.payload).with_context(|| {
                    format!("{}:{} is not a response record", self.stream, record.offset)
                })?;
                if decoded.epoch() > self.fence.epoch() {
                    return Err(Superseded(decoded.epoch()).into());
                }
                if let Some(response) = decoded.response() {
                    self.answered.insert(response.request);
                }
                last = Some(decoded.epoch());
            }
            next = after;
        }
        self.tail = end;
        Ok(last)
    }

    /// Appends `response` at the tail. A refused write reads the records
    /// past the tail, and is not tried again if they already answer the
    /// request: the write landed and its answer was lost.
    async fn append(&mut self, response: Response) -> Result<()> {
        let record = response::encode(self.fence.epoch(), &response);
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
                    self.answered.insert(response.request);
                    return Ok(());
                }
                ConditionalWrite::Written { offset } => {
                    anyhow::bail!("{} wrote at {offset}, expected {}", self.stream, self.tail);
                }
                ConditionalWrite::Refused { tail } => {
                    self.read(self.tail, tail).await?;
                    if self.answered.contains(&response.request) {
                        return Ok(());
                    }
                }
            }
        }
    }
}

#[cfg(test)]
mod tests;
