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
//! there and a later record was appended after `by`, so no copy of it can
//! be taken up; `unknown` otherwise, since the callee may have taken it up,
//! or may still.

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
    pub target: Option<String>,
    pub credential: Option<String>,
    pub body: Vec<u8>,
}

impl Ask {
    pub(crate) fn new(request: EffectId, requested: &Requested<'_>) -> Ask {
        Ask {
            request,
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
    let mut poll = FIRST_POLL;
    loop {
        if let Some(answer) = answer(felix, &output, &key).await? {
            return Ok(Outcome::Ok(answer));
        }
        let give_up = Duration::from_micros(call.by).saturating_add(GRACE);
        if since_epoch() >= give_up {
            return settle(felix, &callee, asker, ask.request, call.by).await;
        }
        tokio::time::sleep(poll.min(give_up.saturating_sub(since_epoch()))).await;
        poll = (poll * 2).min(MOST_POLL);
    }
}

/// `timeout` when the call is not on the callee's calls stream and a later
/// record there was appended after `by`; `unknown` otherwise.
async fn settle(
    felix: &Felix,
    callee: &str,
    asker: &str,
    request: EffectId,
    by: u64,
) -> Result<Outcome> {
    let stream = names::calls_stream(callee);
    let Some(tail) = felix.read_tail_if_exists(&stream).await? else {
        return Ok(Outcome::Unknown);
    };
    let mut from = felix.oldest_held(&stream).await?;
    let mut past_by = false;
    while from < tail {
        let (records, next) = felix.read_page(&stream, from, tail).await?;
        for record in records {
            match copies::decode(&record.payload) {
                Ok(copies::Record::Copy(copy))
                    if copy.asker == asker && copy.request() == request =>
                {
                    return Ok(Outcome::Unknown);
                }
                _ => {}
            }
            past_by |= record.timestamp_micros > by;
        }
        if next <= from {
            break;
        }
        from = next;
    }
    Ok(if past_by {
        Outcome::Timeout
    } else {
        Outcome::Unknown
    })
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
