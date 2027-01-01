//! What a call is given to ask for effects, wait on durable timers, and call
//! other workloads (#456, #457, #458).
//!
//! A call that asks for something or sleeps is run again when its answer or
//! firing comes, from the state it began with, with every answer it has so
//! far. Each operation is numbered in the order the call makes them, so a
//! call run again gets each past answer back at once; only the new ones go
//! out.

use std::cell::RefCell;
use std::collections::BTreeMap;
use std::fmt;
use std::future::Future;
use std::pin::Pin;
use std::task::{Context, Poll};

use felixd_core::{alarm, calls};
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::Refused;

/// How an effect ended, as the workload contract's `outcome` names it.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Outcome {
    /// Done, with the result the effect kind defines.
    Ok(Vec<u8>),
    /// Refused or failed, with a code a program compares and detail for
    /// people.
    Error { code: u32, detail: String },
    /// Not done in the time the executor allows; nothing more will happen.
    Timeout,
    /// The executor was lost after it may have acted.
    Unknown,
    /// Nothing was done: the executor's queue was full, or the workload had
    /// as many requests outstanding as its spec allows.
    Backpressure,
}

/// A request for an effect: its kind (or bound name on contracts 0.6+), and
/// its body.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Asked {
    pub kind: String,
    pub body: Vec<u8>,
}

/// Why a call to another workload (#457) did not return a typed answer.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum CallError {
    /// The callee refused the call, and nothing was done.
    Refused(Refused),
    /// The callee saw the call after its `by` and answered `expired`;
    /// nothing was done.
    Expired,
    /// The executor proved the call never reached the callee before `by`;
    /// nothing happened and nothing will.
    Timeout,
    /// The call may or may not have happened: either the callee answered
    /// `unknown` because its own request was lost, or the platform could not
    /// tell whether the callee took it up.
    Unknown(String),
    /// The executor's queue was full or the workload had as many requests
    /// outstanding as its spec allows; nothing was done.
    Backpressure,
    /// The executor returned an error (such as no callee, malformed call, or
    /// an unreadable answer).
    Error { code: u32, detail: String },
    /// The callee answered, but the answer head or JSON body could not be
    /// decoded into the expected type.
    Decode(String),
}

impl CallError {
    /// Whether the callee may or may not have acted.
    pub fn is_unknown(&self) -> bool {
        matches!(self, CallError::Unknown(_))
    }
}

impl fmt::Display for CallError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            CallError::Refused(refused) => {
                write!(f, "refused ({}): {}", refused.code, refused.detail)
            }
            CallError::Expired => f.write_str("call expired before the callee took it up"),
            CallError::Timeout => f.write_str("call timed out before reaching the callee"),
            CallError::Unknown(detail) => write!(f, "unknown: {detail}"),
            CallError::Backpressure => f.write_str("backpressure"),
            CallError::Error { code, detail } => write!(f, "error ({code}): {detail}"),
            CallError::Decode(detail) => write!(f, "could not decode answer: {detail}"),
        }
    }
}

impl std::error::Error for CallError {}

/// One operation a call made during its run, in order.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Op {
    Effect(Asked),
    Sleep { until: u64 },
}

#[derive(Default)]
struct Run {
    /// The answers so far, by the number of the operation they answer.
    answers: BTreeMap<u32, Outcome>,
    /// Every operation this run of the call made, in order.
    made: Vec<Op>,
}

/// What a call is given to ask for effects, wait on timers, and call other
/// workloads.
pub struct Ctx {
    key: String,
    call: u64,
    caller: calls::CallerInfo,
    run: RefCell<Run>,
}

impl Ctx {
    pub(crate) fn new(
        key: String,
        call: u64,
        caller: calls::CallerInfo,
        answers: BTreeMap<u32, Outcome>,
    ) -> Ctx {
        Ctx {
            key,
            call,
            caller,
            run: RefCell::new(Run {
                answers,
                made: Vec::new(),
            }),
        }
    }

    /// The platform-authenticated caller key (`p/<publisher>` or
    /// `w/<workload>`), or empty for legacy unheaded records (#457).
    pub fn caller(&self) -> &str {
        &self.caller.caller
    }

    /// Full verified caller and gateway metadata for this call (#457).
    pub fn caller_info(&self) -> &calls::CallerInfo {
        &self.caller
    }

    /// The acting principal: `as` when supplied by a trusted gateway, else
    /// [`Self::caller`] (#457).
    pub fn effective_caller(&self) -> &str {
        self.caller.effective_caller()
    }

    /// The principal verified by a trusted gateway (`as`), if any (#457).
    pub fn on_behalf(&self) -> Option<&str> {
        self.caller.on_behalf.as_deref()
    }

    /// Groups supplied by a trusted gateway (`as_groups`) (#457).
    pub fn as_groups(&self) -> &[String] {
        &self.caller.as_groups
    }

    /// Web request metadata supplied by a trusted gateway (`web`), if any
    /// (#457).
    pub fn web(&self) -> Option<&calls::Web> {
        self.caller.web.as_ref()
    }

    /// Asks for an effect of `kind` (or bound name on contracts 0.6+), which
    /// the workload's spec binds, with `body`, and waits for its answer. The
    /// request goes out when the call next waits or ends, and cannot be taken
    /// back.
    pub fn ask(&self, kind: &str, body: Vec<u8>) -> Answer<'_> {
        let mut run = self.run.borrow_mut();
        let number = u32::try_from(run.made.len()).expect("fewer than 4 billion requests");
        run.made.push(Op::Effect(Asked {
            kind: kind.to_owned(),
            body,
        }));
        Answer { ctx: self, number }
    }

    /// The time, as the executor's clock has it, in microseconds since the
    /// Unix epoch: `felixd:time/now@0.1.0`, which the spec must bind.
    pub async fn now(&self) -> Result<u64, Outcome> {
        match self.ask(NOW, Vec::new()).await {
            Outcome::Ok(bytes) => <[u8; 8]>::try_from(bytes.as_slice())
                .map(u64::from_be_bytes)
                .map_err(|_| Outcome::Ok(bytes)),
            other => Err(other),
        }
    }

    /// Sleeps durably until `at_micros` (microseconds since the Unix epoch)
    /// using the workload's single `#456` alarm (`felixd:time/alarm@0.1.0`),
    /// multiplexed across all in-flight keys. Returns the actual wake time,
    /// guaranteed to be at least `at_micros`.
    ///
    /// Requires running with step offsets ([`crate::Workload::step_at`],
    /// workload contract 0.8) so out-of-order alarm firings can be told apart
    /// from other effect responses.
    pub fn sleep_until(&self, at_micros: u64) -> Sleep<'_> {
        let mut run = self.run.borrow_mut();
        let number = u32::try_from(run.made.len()).expect("fewer than 4 billion requests");
        run.made.push(Op::Sleep { until: at_micros });
        Sleep { ctx: self, number }
    }

    /// Asks the executor for the current time (`felixd:time/now@0.1.0`) and
    /// then sleeps durably for `duration_micros` via [`Ctx::sleep_until`],
    /// returning the actual wake time.
    pub async fn sleep(&self, duration_micros: u64) -> Result<u64, Outcome> {
        let now = self.now().await?;
        Ok(self.sleep_until(now.saturating_add(duration_micros)).await)
    }

    /// Calls another workload bound under `target` (a name bound to
    /// `felixd:workload/call@0.1.0` in the spec, #457), sending `call` as JSON
    /// for the callee's thing `key` with interface `what` and deadline `by`
    /// (microseconds since the Unix epoch), and awaits its typed answer `A`.
    ///
    /// A deterministic call id unique to this thing, call and request number
    /// is generated automatically so replay produces the exact same call.
    pub async fn call_workload<C, A>(
        &self,
        target: &str,
        what: &str,
        key: Option<&str>,
        call: &C,
        by: u64,
    ) -> Result<A, CallError>
    where
        C: Serialize,
        A: DeserializeOwned,
    {
        let number =
            u32::try_from(self.run.borrow().made.len()).expect("fewer than 4 billion requests");
        let head = calls::Call {
            call: calls::VERSION,
            id: call_id(&self.key, self.call, number),
            what: what.to_owned(),
            key: key.map(str::to_owned),
            by,
            on_behalf: None,
            as_groups: None,
            web: None,
        };
        self.call_workload_with(target, &head, call).await
    }

    /// Calls another workload bound under `target` with an explicit
    /// [`calls::Call`] header and serializable body, awaiting its typed
    /// answer `A`.
    pub async fn call_workload_with<C, A>(
        &self,
        target: &str,
        head: &calls::Call,
        call: &C,
    ) -> Result<A, CallError>
    where
        C: Serialize,
        A: DeserializeOwned,
    {
        head.validate().map_err(|e| CallError::Error {
            code: calls::copies::error::NOT_A_CALL,
            detail: e.to_string(),
        })?;
        let body = serde_json::to_vec(call).map_err(|e| CallError::Error {
            code: calls::copies::error::NOT_A_CALL,
            detail: e.to_string(),
        })?;
        decode_call_outcome(self.ask(target, head.encode(&body)).await)
    }

    pub(crate) fn made(self) -> Vec<Op> {
        self.run.into_inner().made
    }
}

fn decode_call_outcome<A: DeserializeOwned>(outcome: Outcome) -> Result<A, CallError> {
    match outcome {
        Outcome::Ok(bytes) => {
            let (answer, body) =
                calls::Answer::decode(&bytes).map_err(|e| CallError::Decode(e.to_string()))?;
            match answer {
                calls::Answer::Answered => {
                    serde_json::from_slice(body).map_err(|e| CallError::Decode(e.to_string()))
                }
                calls::Answer::Refused { code, detail } => {
                    Err(CallError::Refused(Refused::new(code, detail)))
                }
                calls::Answer::Expired => Err(CallError::Expired),
                calls::Answer::Unknown { detail } => Err(CallError::Unknown(detail)),
            }
        }
        Outcome::Timeout => Err(CallError::Timeout),
        Outcome::Unknown => Err(CallError::Unknown(
            "the platform could not tell whether the callee took up the call".to_owned(),
        )),
        Outcome::Backpressure => Err(CallError::Backpressure),
        Outcome::Error { code, detail } => Err(CallError::Error { code, detail }),
    }
}

/// A deterministic, 32-character lowercase hex call id derived from the
/// calling thing's key, call counter and request number.
fn call_id(key: &str, call: u64, number: u32) -> String {
    let mut hash = Sha256::new();
    hash.update((key.len() as u64).to_be_bytes());
    hash.update(key.as_bytes());
    hash.update(call.to_be_bytes());
    hash.update(number.to_be_bytes());
    let digest = hash.finalize();
    let mut out = String::with_capacity(32);
    for byte in &digest[..16] {
        use std::fmt::Write as _;
        let _ = write!(&mut out, "{byte:02x}");
    }
    out
}

/// The kind of the current time.
pub const NOW: &str = "felixd:time/now@0.1.0";

/// The kind of a workload's alarm (#456).
pub const ALARM: &str = alarm::KIND;

/// The kind of a call to another workload (#457).
pub const WORKLOAD_CALL: &str = calls::copies::KIND;

/// The answer to one request, once it has come.
pub struct Answer<'a> {
    ctx: &'a Ctx,
    number: u32,
}

impl Future for Answer<'_> {
    type Output = Outcome;

    fn poll(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<Outcome> {
        match self.ctx.run.borrow().answers.get(&self.number) {
            Some(outcome) => Poll::Ready(outcome.clone()),
            None => Poll::Pending,
        }
    }
}

/// A durable timer created by [`Ctx::sleep_until`], resolving to the actual
/// wake time (microseconds since the Unix epoch) once the alarm fires.
pub struct Sleep<'a> {
    ctx: &'a Ctx,
    number: u32,
}

impl Future for Sleep<'_> {
    type Output = u64;

    fn poll(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<u64> {
        match self.ctx.run.borrow().answers.get(&self.number) {
            Some(Outcome::Ok(bytes)) => {
                let at = <[u8; 8]>::try_from(bytes.as_slice())
                    .map(u64::from_be_bytes)
                    .expect("an alarm firing stores an 8-byte wake time");
                Poll::Ready(at)
            }
            Some(other) => panic!("a timer received a non-firing outcome: {other:?}"),
            None => Poll::Pending,
        }
    }
}

/// A digest of operations, to tell whether a call run again asks for the same
/// things in the same order.
pub(crate) fn digest(ops: &[Op]) -> [u8; 32] {
    let mut hash = Sha256::new();
    for op in ops {
        match op {
            Op::Effect(request) => {
                hash.update([0u8]);
                hash.update((request.kind.len() as u64).to_be_bytes());
                hash.update(request.kind.as_bytes());
                hash.update((request.body.len() as u64).to_be_bytes());
                hash.update(&request.body);
            }
            Op::Sleep { until } => {
                hash.update([1u8]);
                hash.update(until.to_be_bytes());
            }
        }
    }
    hash.finalize().into()
}
