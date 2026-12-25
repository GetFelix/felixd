//! `felixd call`: publishes a call to a workload, waits for its answer, and
//! asks again with the same id while none has come (#457).
//!
//! The answer is read from cache `views`, where the workload's holder keeps
//! it ([`felixd_core::calls`]), under the caller the broker records for this
//! client's token.

use std::time::{Duration, SystemTime, UNIX_EPOCH};

use anyhow::{Context, Result, bail};
use felixd_core::calls::{self, Answer, Call};
use felixd_core::output::{self, Record};
use felixd_core::views::{self, Entry, Value};
use felixd_core::{names, spec::WorkloadSpec};

use crate::felix::{Felix, Lookup};
use crate::settings::Settings;

/// How often the answer is looked for.
const POLL: Duration = Duration::from_millis(200);

/// What to ask.
#[derive(Clone, Debug)]
pub struct Asked {
    pub workload: String,
    pub what: String,
    pub key: Option<String>,
    pub body: Vec<u8>,
    /// The call's id; a new one when `None`.
    pub id: Option<String>,
    /// The call's `by`, in microseconds since the Unix epoch, to send a call
    /// that was sent before again byte for byte; `within` from now when
    /// `None`.
    pub by: Option<u64>,
    /// How long the call may still be taken up.
    pub within: Duration,
    /// How often to send the same call again while no answer has come.
    pub again: Duration,
    /// The stream to publish to; the workload's first input when `None`.
    pub input: Option<String>,
}

/// What came back.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Answered {
    pub id: String,
    pub answer: Answer,
    pub body: Vec<u8>,
    /// How many times the call was sent.
    pub sent: u32,
}

/// Sends `asked` and waits for its answer until its `by` has passed and a
/// little more, in which time the workload may still answer it.
pub async fn call(settings: &Settings, asked: &Asked) -> Result<Answered> {
    let felix = Felix::connect(settings).await?;
    let spec = spec_of(&felix, &asked.workload).await?;
    if spec.answers.is_none() {
        bail!(
            "workload {} takes no calls: its spec has no answers",
            asked.workload
        );
    }
    let input = match &asked.input {
        Some(input) => input.clone(),
        None => spec
            .inputs
            .first()
            .cloned()
            .context("the workload reads no input")?,
    };
    let caller = calls::publisher_caller(&principal(settings)?);
    let id = asked.id.clone().unwrap_or_else(new_id);
    let key = views::entry_key(
        &asked.workload,
        calls::ANSWER,
        &calls::answer_key(&caller, &id),
    );
    // A call asked for again may have its answer already: read it before
    // sending anything, so a call that was answered isn't sent again.
    if asked.id.is_some()
        && let Some((answer, body)) = answer(&felix, &spec, &key).await?
    {
        return Ok(Answered {
            id,
            answer,
            body,
            sent: 0,
        });
    }
    // A call sent again keeps the `by` it was first sent with, as printed
    // then: the same id with another `by` is another call, which a workload
    // that keeps ids refuses as id_reused.
    let by = asked
        .by
        .unwrap_or_else(|| now_micros() + asked.within.as_micros() as u64);
    let call = Call {
        call: calls::VERSION,
        id: id.clone(),
        what: asked.what.clone(),
        key: asked.key.clone(),
        by,
        on_behalf: None,
        as_groups: None,
        web: None,
    };
    call.validate()?;
    let record = call.encode(&asked.body);
    eprintln!("call {id}, by {by}");
    let within = Duration::from_micros(by.saturating_sub(now_micros()));
    // The workload may take a call up to `by`, and answer it after.
    let give_up = within + Duration::from_secs(5);
    let started = tokio::time::Instant::now();
    let mut sent = 0;
    let mut next_send = started;
    loop {
        if tokio::time::Instant::now() >= next_send && started.elapsed() < within {
            felix.publish(&input, record.clone()).await?;
            sent += 1;
            next_send += asked.again;
        }
        if let Some((answer, body)) = answer(&felix, &spec, &key).await? {
            return Ok(Answered {
                id,
                answer,
                body,
                sent,
            });
        }
        if started.elapsed() >= give_up {
            bail!(
                "no answer to call {id} from workload {} by {} s after it was sent; it may \
                 still have been taken up. Ask for it again with --id {id} --by {by}",
                asked.workload,
                give_up.as_secs()
            );
        }
        tokio::time::sleep(POLL).await;
    }
}

async fn spec_of(felix: &Felix, workload: &str) -> Result<WorkloadSpec> {
    let bytes = match felix.cache_lookup(names::WORKLOADS, workload).await? {
        Lookup::Value(Some(bytes)) => bytes,
        _ => bail!("no workload {workload}"),
    };
    WorkloadSpec::decode(&bytes).with_context(|| format!("workload {workload}'s spec"))
}

/// The answer under `key`, if the holder has folded it.
async fn answer(
    felix: &Felix,
    spec: &WorkloadSpec,
    key: &str,
) -> Result<Option<(Answer, Vec<u8>)>> {
    let Lookup::Value(Some(bytes)) = felix.cache_lookup(names::VIEWS, key).await? else {
        return Ok(None);
    };
    let entry = Entry::decode(&bytes).context("an answer's entry")?;
    let payload = match entry.value {
        Value::Payload(payload) => payload,
        Value::Deleted => return Ok(None),
        // Too large for the cache: read the output itself.
        Value::Elsewhere => {
            let (records, _) = felix
                .read_page(&spec.output, entry.at, entry.at + 1)
                .await
                .with_context(|| {
                    format!(
                        "the answer is too large for the cache, and reading it from {} needs \
                         stream.subscribe on that stream",
                        spec.output
                    )
                })?;
            let record = records
                .into_iter()
                .find(|r| r.offset == entry.at)
                .context("the answer's output is no longer on the stream")?;
            match output::decode(&record.payload)? {
                Record::Output(_, addressed) => addressed.payload.to_vec(),
                _ => bail!("the answer's offset holds no output"),
            }
        }
    };
    let (answer, body) = Answer::decode(&payload).context("an answer")?;
    Ok(Some((answer, body.to_vec())))
}

/// The principal this client's token is for, as the broker records it as a
/// publisher: the token's `sub`. The signature is not checked: the broker
/// does that, and a wrong one only means the answer is looked for elsewhere.
fn principal(settings: &Settings) -> Result<String> {
    use base64::Engine as _;
    let token = settings.token.current();
    let payload = token
        .expose()
        .split('.')
        .nth(1)
        .context("the broker token is not a JWT")?;
    let bytes = base64::engine::general_purpose::URL_SAFE_NO_PAD
        .decode(payload)
        .context("the broker token's claims")?;
    let claims: serde_json::Value =
        serde_json::from_slice(&bytes).context("the broker token's claims")?;
    claims["sub"]
        .as_str()
        .map(str::to_owned)
        .context("the broker token names no subject")
}

fn new_id() -> String {
    let mut bytes = [0u8; 12];
    getrandom::fill(&mut bytes).expect("the system has randomness");
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

fn now_micros() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_micros() as u64
}
