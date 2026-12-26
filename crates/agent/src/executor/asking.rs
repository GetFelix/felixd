//! The asker's side of a call to another workload (#457): the executor's
//! kind [`copies::KIND`].
//!
//! The request is on the asker's output stream, and the callee's holder
//! copies it to the callee's calls stream ([`crate::calling`]). The executor
//! only waits: it reads the answer where the callee's holder keeps it, in
//! cache `views` under the asker's caller key, and answers the request `ok`
//! with it. Waiting is safe to do again, so the request has no start, and a
//! new holder's executor waits again.
//!
//! Once `by` and [`GRACE`] have passed with no answer, it settles the
//! request from the callee's calls stream: `timeout` when the call is not
//! there, a later record was appended after `by`, so no copy of it can be
//! taken up, and the stream is held from before the request was made, so a
//! copy can't have been trimmed away; `unknown` otherwise, since the callee
//! may have taken it up, or may still.
//!
//! Whatever goes wrong reading the answer or the stream is this call's
//! alone: the wait tries again until `by` and [`GRACE`] have passed, and then
//! answers this call, so one callee can't stop the asker's other requests.

use std::time::{Duration, SystemTime, UNIX_EPOCH};

use anyhow::{Context, Result, bail};
use felixd_core::calls::{self, Call, copies};
use felixd_core::names;
use felixd_core::output::{self, EffectId, Record, Requested};
use felixd_core::response::Outcome;
use felixd_core::views::{self, Entry, Value};

use crate::felix::{Felix, Lookup};

/// How long after `by` the callee may still answer a call it took up.
pub const GRACE: Duration = Duration::from_secs(5);

/// How often the answer is looked for, at first and at most.
const FIRST_POLL: Duration = Duration::from_millis(100);
const MOST_POLL: Duration = Duration::from_secs(2);

/// A request of [`copies::KIND`], owned, so it can be waited on beside the
/// executor's other requests.
#[derive(Clone, Debug)]
pub(crate) struct Ask {
    pub request: EffectId,
    /// When the request was appended to the asker's output, in microseconds.
    pub asked_at: Option<u64>,
    pub target: Option<String>,
    pub credential: Option<String>,
    pub body: Vec<u8>,
}

impl Ask {
    pub(crate) fn new(request: EffectId, asked_at: Option<u64>, requested: &Requested<'_>) -> Ask {
        Ask {
            request,
            asked_at,
            target: requested.target.map(str::to_owned),
            credential: requested.credential.map(str::to_owned),
            body: requested.body.to_vec(),
        }
    }
}

/// What the request comes to: the callee's answer, or why there is none.
pub(crate) async fn wait(felix: &Felix, asker: &str, ask: &Ask) -> Result<Outcome> {
    let error = |code, detail: String| Ok(Outcome::Error { code, detail });
    if ask.credential.is_some() {
        return error(
            copies::error::CREDENTIAL,
            format!("{} takes no credential", copies::KIND),
        );
    }
    let Some(callee) = ask.target.as_deref().and_then(copies::callee) else {
        return error(
            copies::error::NO_CALLEE,
            format!(
                "{:?} names no workload",
                ask.target.as_deref().unwrap_or("")
            ),
        );
    };
    let call = match Call::decode(&ask.body) {
        Ok((call, _)) => call,
        Err(e) => return error(copies::error::NOT_A_CALL, e.to_string()),
    };
    let key = views::entry_key(
        &callee,
        calls::ANSWER,
        &calls::answer_key(&calls::workload_caller(asker), &call.id),
    );
    let output = names::output_stream(&callee);
    let give_up = Duration::from_micros(call.by).saturating_add(GRACE);
    let mut poll = FIRST_POLL;
    let mut unreadable = None;
    loop {
        match answer(felix, &output, &key).await {
            Ok(Some(answer)) => return Ok(Outcome::Ok(answer)),
            Ok(None) => unreadable = None,
            Err(error) => {
                if unreadable.is_none() {
                    tracing::warn!(
                        asker,
                        callee,
                        error = format!("{error:#}"),
                        "the answer to a call can't be read yet; trying again"
                    );
                }
                unreadable = Some(format!("{error:#}"));
            }
        }
        if since_epoch() >= give_up {
            break;
        }
        tokio::time::sleep(poll.min(give_up.saturating_sub(since_epoch()))).await;
        poll = (poll * 2).min(MOST_POLL);
    }
    // There is an answer, and it can't be read: say so, for this call alone.
    if let Some(detail) = unreadable {
        return error(copies::error::UNREADABLE_ANSWER, detail);
    }
    match settle(felix, &callee, asker, ask, call.by).await {
        Ok(outcome) => Ok(outcome),
        Err(error) => {
            tracing::warn!(
                asker,
                callee,
                error = format!("{error:#}"),
                "can't tell whether a call was taken up; answering it unknown"
            );
            Ok(Outcome::Unknown)
        }
    }
}

/// `timeout` when the call is not on the callee's calls stream, a later
/// record there was appended after `by`, and the stream is held from its
/// start or from a record appended before the request; `unknown` otherwise.
async fn settle(felix: &Felix, callee: &str, asker: &str, ask: &Ask, by: u64) -> Result<Outcome> {
    let stream = names::calls_stream(callee);
    let Some(tail) = felix.read_tail_if_exists(&stream).await? else {
        return Ok(Outcome::Unknown);
    };
    let mut from = felix.oldest_held(&stream).await?;
    let mut settling = Settling::new(from, asker, ask, by);
    while from < tail {
        let (records, next) = felix.read_page(&stream, from, tail).await?;
        for record in records {
            if let Some(outcome) = settling.see(record.timestamp_micros, &record.payload) {
                return Ok(outcome);
            }
        }
        if next <= from {
            break;
        }
        from = next;
    }
    Ok(settling.outcome())
}

/// What a callee's calls stream, read from the oldest record it holds,
/// says of one call.
struct Settling<'a> {
    asker: &'a str,
    ask: &'a Ask,
    by: u64,
    /// The scan starts where no copy of the call can have been trimmed away:
    /// at the stream's start, or at a record appended before the request.
    /// A copy trimmed away looks like one that never came.
    whole: bool,
    first: bool,
    past_by: bool,
}

impl<'a> Settling<'a> {
    fn new(oldest: u64, asker: &'a str, ask: &'a Ask, by: u64) -> Settling<'a> {
        Settling {
            asker,
            ask,
            by,
            whole: oldest == 0,
            first: true,
            past_by: false,
        }
    }

    /// The next record, appended at `appended`: `unknown` at once if it is
    /// a copy of the call.
    fn see(&mut self, appended: u64, payload: &[u8]) -> Option<Outcome> {
        if self.first {
            self.whole |= self.ask.asked_at.is_some_and(|asked| appended < asked);
            self.first = false;
        }
        if let Ok(copies::Record::Copy(copy)) = copies::decode(payload)
            && copy.asker == self.asker
            && copy.request() == self.ask.request
        {
            return Some(Outcome::Unknown);
        }
        self.past_by |= appended > self.by;
        None
    }

    /// Once every record is seen: `timeout` only when the call can't be on
    /// the stream and can't come.
    fn outcome(&self) -> Outcome {
        if self.past_by && self.whole {
            Outcome::Timeout
        } else {
            Outcome::Unknown
        }
    }
}

/// The payload of the output under `key` in cache `views`, if the holder of
/// the workload writing `output` has folded it: read from the output itself
/// when it was too large for the cache.
pub(crate) async fn answer(felix: &Felix, output: &str, key: &str) -> Result<Option<Vec<u8>>> {
    let Lookup::Value(Some(bytes)) = felix.cache_lookup(names::VIEWS, key).await? else {
        return Ok(None);
    };
    let entry = Entry::decode(&bytes).context("an answer's entry")?;
    match entry.value {
        Value::Payload(payload) => Ok(Some(payload)),
        Value::Deleted => Ok(None),
        Value::Elsewhere => {
            let (records, _) = felix
                .read_page(output, entry.at, entry.at + 1)
                .await
                .with_context(|| {
                    format!(
                        "the answer is too large for the cache, and reading it from {output} \
                         needs stream.subscribe on that stream"
                    )
                })?;
            let record = records
                .into_iter()
                .find(|r| r.offset == entry.at)
                .context("the answer's output is no longer on the stream")?;
            match output::decode(&record.payload)? {
                Record::Output(_, addressed) => Ok(Some(addressed.payload.to_vec())),
                _ => bail!("the answer's offset holds no output"),
            }
        }
    }
}

fn since_epoch() -> Duration {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
}

#[cfg(test)]
mod tests {
    use super::*;
    use felixd_core::output::OutputHeader;

    fn ask(asked_at: u64) -> Ask {
        Ask {
            request: EffectId {
                header: OutputHeader {
                    input_offset: 4,
                    index: 0,
                },
                epoch: 1,
            },
            asked_at: Some(asked_at),
            target: Some("wl:callee".to_owned()),
            credential: None,
            body: Vec::new(),
        }
    }

    fn claim() -> Vec<u8> {
        copies::encode(&copies::Record::Claim(copies::Claim {
            epoch: 1,
            reached: Default::default(),
        }))
    }

    /// No copy, a record past `by`: `timeout` only when the stream is held
    /// from before the request, since a trimmed copy looks like none.
    #[test]
    fn timeout_only_when_nothing_before_the_request_was_trimmed() {
        let ask = ask(1_000);
        let by = 2_000;
        let settle = |oldest: u64, times: &[u64]| {
            let mut settling = Settling::new(oldest, "asker", &ask, by);
            for time in times {
                assert_eq!(settling.see(*time, &claim()), None);
            }
            settling.outcome()
        };
        // From the stream's start, or from a record before the request.
        assert_eq!(settle(0, &[1_500, 2_500]), Outcome::Timeout);
        assert_eq!(settle(7, &[900, 1_500, 2_500]), Outcome::Timeout);
        // Trimmed past the request: a copy may have been there.
        assert_eq!(settle(7, &[1_500, 2_500]), Outcome::Unknown);
        // Nothing past `by`: a copy may still come.
        assert_eq!(settle(0, &[1_500]), Outcome::Unknown);
    }
}
