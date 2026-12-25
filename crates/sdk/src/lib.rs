//! Write a felixd workload as many things kept by key, each with its own
//! state, that take calls one at a time and may wait for effects (#458,
//! docs/proposals/458-sdk.md).
//!
//! A call is an input record whose key names the thing and whose payload is
//! the call as JSON. A record published with no key, as a client publishes,
//! names the thing in its payload: `{"to": "<key>", "call": <call>}`. The
//! answer is an output under `out` with the thing's key: `{"ok": <answer>}`,
//! or `{"refused": {"code": .., "detail": ..}}` when the call refused.
//!
//! ```
//! use felixd_sdk::{Ctx, Refused, Service};
//! use serde::{Deserialize, Serialize};
//!
//! #[derive(Default, Serialize, Deserialize)]
//! struct Account {
//!     balance: u64,
//!     last: u64,
//! }
//!
//! #[derive(Serialize, Deserialize)]
//! enum Call {
//!     Deposit(u64),
//!     Withdraw(u64),
//! }
//!
//! impl Service for Account {
//!     type Call = Call;
//!     type Answer = u64;
//!
//!     async fn call(&mut self, ctx: &Ctx, _key: &str, call: Call) -> Result<u64, Refused> {
//!         match call {
//!             Call::Deposit(n) => self.balance += n,
//!             Call::Withdraw(n) if n > self.balance => {
//!                 return Err(Refused::new(1, "not enough"));
//!             }
//!             Call::Withdraw(n) => self.balance -= n,
//!         }
//!         // Waits for the executor's answer: the step ends here, and the
//!         // call goes on when the answer comes.
//!         self.last = ctx.now().await.map_err(|_| Refused::new(2, "no clock"))?;
//!         Ok(self.balance)
//!     }
//! }
//!
//! let mut test = felixd_sdk::test::Harness::<Account>::new();
//! test.answer_with(|_| felixd_sdk::Outcome::Ok(7u64.to_be_bytes().to_vec()));
//! assert_eq!(test.call("alice", &Call::Deposit(5)), Ok(5));
//! assert!(test.call("alice", &Call::Withdraw(9)).is_err());
//! assert_eq!(test.call("alice", &Call::Withdraw(2)), Ok(3));
//! ```
//!
//! Waiting is done by running again: a call that waits is not kept as a
//! suspended function. When the answer comes, the call runs again from the
//! state it began with, gets every answer it has back at once, and goes on
//! past where it waited; the requests it makes again are already on the
//! log and do not go out twice. So the call must be deterministic: it must
//! ask for the same things in the same order every time it runs, which a
//! `HashMap`'s order breaks. A call run again that asks for something else
//! fails the workload with "asked for something else the second time".
//!
//! A thing is held as bytes while no call uses it, and its state changes
//! only when a call ends: a call that refuses, or that is still waiting,
//! changes nothing. A thing takes one call at a time; the next ones wait
//! their turn, up to [`MAX_QUEUED`]. The state is encoded with postcard
//! behind a version byte, so it is part of the format on the log. The
//! harness ([`test`]) restores every step into a new instance and compares,
//! so the mistakes above show up in the author's own tests.

use std::collections::{BTreeMap, VecDeque};
use std::future::Future;
use std::marker::PhantomData;
use std::pin::pin;
use std::task::{Context, Poll, Waker};

use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};

mod ctx;
pub mod keyed;
pub mod test;

pub use ctx::{Answer, Asked, Ctx, NOW, Outcome};
pub use keyed::{GROUPS, Keyed, RestoreError, group_of};

/// The rejection and refusal codes the SDK uses itself, 1000 and up. A
/// service's own refusals use any code.
pub mod code {
    /// The record's key is not UTF-8, or a record with none names no thing.
    pub const NO_KEY: u32 = 1000;
    /// The payload is not a call this service takes.
    pub const NOT_A_CALL: u32 = 1001;
    /// The thing has as many calls waiting their turn as it may.
    pub const BUSY: u32 = 1002;
    /// The call waited for more answers than one call may.
    pub const TOO_MANY_ANSWERS: u32 = 1003;
}

/// The most calls a thing keeps waiting for their turn.
pub const MAX_QUEUED: usize = 64;

/// The most answers one call waits for. Longer work ends the call and sends
/// itself a new one.
pub const MAX_ANSWERS: usize = 1_000;

const STATE_VERSION: u8 = 1;
const META_VERSION: u8 = 2;

/// Why a call changed nothing: a code a program compares and detail for
/// people.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Refused {
    pub code: u32,
    pub detail: String,
}

impl Refused {
    pub fn new(code: u32, detail: impl Into<String>) -> Refused {
        Refused {
            code,
            detail: detail.into(),
        }
    }
}

/// One thing's state and the calls it takes. There is one per key, made
/// with [`Default`] on its first call.
pub trait Service: Default + Serialize + DeserializeOwned {
    /// What a call asks, read from the input record's payload as JSON.
    type Call: DeserializeOwned;
    /// What a call answers, written to the output record as JSON.
    type Answer: Serialize;

    /// Handles `call` for the thing with `key`. It may ask for effects
    /// through `ctx` and wait for them. An error leaves the thing as it was
    /// before the call.
    fn call(
        &mut self,
        ctx: &Ctx,
        key: &str,
        call: Self::Call,
    ) -> impl Future<Output = Result<Self::Answer, Refused>>;
}

/// An input record, or the answer to one of the workload's requests.
#[derive(Clone, Debug)]
pub enum Input<'a> {
    Record {
        key: Option<&'a [u8]>,
        payload: &'a [u8],
    },
    /// The answer to the request written as output `index` of its step.
    Response { index: u32, outcome: Outcome },
}

/// One of a step's outputs.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Out {
    /// A call's answer, as JSON, for an output under the thing's key.
    Answer { key: Vec<u8>, payload: Vec<u8> },
    /// A request for an effect.
    Request(Asked),
}

/// What a step gives back.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Stepped {
    Outputs(Vec<Out>),
    /// The input record is rejected, and nothing changed.
    Rejected(Refused),
    /// The workload cannot go on.
    Poison(String),
}

/// What a thing keeps beside its state: the call it is in and those waiting
/// their turn.
#[derive(Default, Serialize, Deserialize)]
struct Entry {
    /// The state, version byte and postcard. Empty for a thing no call has
    /// ended yet, which is `Default`.
    state: Vec<u8>,
    call: Option<Progress>,
    /// The calls waiting their turn, as JSON.
    queue: VecDeque<Vec<u8>>,
    /// How many calls this thing has begun, which names the one in progress.
    begun: u64,
}

/// A call in progress.
#[derive(Serialize, Deserialize)]
struct Progress {
    /// The call, as JSON.
    payload: Vec<u8>,
    /// The answers so far, by the number of the request they answer.
    answers: BTreeMap<u32, Outcome>,
    /// How many requests have gone out, and a digest of them.
    sent: u32,
    digest: [u8; 32],
}

/// A request that has gone out and has no answer yet. Answers come in the
/// order the requests were written, so the oldest is answered next.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
struct Waiter {
    key: String,
    /// The call that made it, by [`Entry::begun`].
    call: u64,
    number: u32,
    /// Its place among the outputs of its step, which the answer names.
    index: u32,
}

/// A workload of things of type `S`: what the host's `step`, `snapshot`,
/// `restore` and `inspect` call.
pub struct Workload<S: Service> {
    things: Keyed,
    waiting: VecDeque<Waiter>,
    service: PhantomData<fn() -> S>,
}

impl<S: Service> Default for Workload<S> {
    fn default() -> Workload<S> {
        Workload {
            things: Keyed::default(),
            waiting: VecDeque::new(),
            service: PhantomData,
        }
    }
}

/// Why a step cannot go on.
struct Poisoned(String);

impl<S: Service> Workload<S> {
    /// Handles one input.
    pub fn step(&mut self, input: Input<'_>) -> Stepped {
        let mut outs = Vec::new();
        let result = match input {
            Input::Record { key, payload } => match read_call::<S>(key, payload) {
                Ok((name, call)) => self.take(&name, call, &mut outs),
                Err(refused) => return Stepped::Rejected(refused),
            },
            Input::Response { index, outcome } => self.answered(index, outcome, &mut outs),
        };
        match result {
            Ok(Ok(())) => Stepped::Outputs(outs),
            Ok(Err(refused)) => Stepped::Rejected(refused),
            Err(Poisoned(reason)) => Stepped::Poison(reason),
        }
    }

    /// A call for `name`: begun now, or kept for its turn.
    fn take(
        &mut self,
        name: &str,
        call: Vec<u8>,
        outs: &mut Vec<Out>,
    ) -> Result<Result<(), Refused>, Poisoned> {
        let mut entry = self.entry(name)?;
        if entry.call.is_some() {
            if entry.queue.len() >= MAX_QUEUED {
                return Ok(Err(Refused::new(
                    code::BUSY,
                    format!("{name} has {MAX_QUEUED} calls waiting their turn"),
                )));
            }
            entry.queue.push_back(call);
        } else {
            begin(&mut entry, call);
            self.drive(name, &mut entry, outs)?;
        }
        self.keep(name, &entry);
        Ok(Ok(()))
    }

    /// The answer to the oldest request without one.
    fn answered(
        &mut self,
        index: u32,
        outcome: Outcome,
        outs: &mut Vec<Out>,
    ) -> Result<Result<(), Refused>, Poisoned> {
        let Some(waiter) = self.waiting.pop_front() else {
            return Err(Poisoned(
                "an answer came with no request waiting for it: is an effect bound that this \
                 SDK does not ask for, such as an alarm?"
                    .to_owned(),
            ));
        };
        if waiter.index != index {
            return Err(Poisoned(format!(
                "an answer names output {index}, and the oldest request waiting is output {}",
                waiter.index
            )));
        }
        let mut entry = self.entry(&waiter.key)?;
        let Some(progress) = entry.call.as_mut().filter(|_| entry.begun == waiter.call) else {
            // The call ended without waiting for this one.
            return Ok(Ok(()));
        };
        if progress.answers.len() >= MAX_ANSWERS {
            finish::<S>(
                &waiter.key,
                &mut entry,
                Err(Refused::new(
                    code::TOO_MANY_ANSWERS,
                    format!("a call waits for at most {MAX_ANSWERS} answers"),
                )),
                outs,
            );
            if start_next(&mut entry) {
                self.drive(&waiter.key, &mut entry, outs)?;
            }
        } else {
            progress.answers.insert(waiter.number, outcome);
            self.drive(&waiter.key, &mut entry, outs)?;
        }
        self.keep(&waiter.key, &entry);
        Ok(Ok(()))
    }

    /// Runs the call in progress until it waits or ends, and the next ones
    /// in turn after it.
    fn drive(
        &mut self,
        name: &str,
        entry: &mut Entry,
        outs: &mut Vec<Out>,
    ) -> Result<(), Poisoned> {
        loop {
            let begun = entry.begun;
            let progress = entry.call.as_mut().expect("a call is in progress");
            let mut thing = state_of::<S>(name, &entry.state)?;
            let call: S::Call = serde_json::from_slice(&progress.payload)
                .map_err(|e| Poisoned(format!("a call kept for {name} no longer reads: {e}")))?;
            let ctx = Ctx::new(progress.answers.clone());
            let polled = {
                let future = pin!(thing.call(&ctx, name, call));
                future.poll(&mut Context::from_waker(Waker::noop()))
            };
            let made = ctx.made();
            let sent = progress.sent as usize;
            if made.len() < sent || ctx::digest(&made[..sent]) != progress.digest {
                return Err(Poisoned(format!(
                    "a call for {name} asked for something else the second time it ran: it must \
                     ask for the same things in the same order every time, which a HashMap's \
                     order does not"
                )));
            }
            for asked in &made[sent..] {
                self.waiting.push_back(Waiter {
                    key: name.to_owned(),
                    call: begun,
                    number: progress.sent,
                    index: u32::try_from(outs.len()).expect("fewer than 4 billion outputs"),
                });
                progress.sent += 1;
                outs.push(Out::Request(asked.clone()));
            }
            progress.digest = ctx::digest(&made);
            match polled {
                Poll::Pending => return Ok(()),
                Poll::Ready(result) => {
                    let result = result.map(|answer| (thing, answer));
                    finish(name, entry, result, outs);
                    if !start_next(entry) {
                        return Ok(());
                    }
                }
            }
        }
    }

    fn entry(&self, name: &str) -> Result<Entry, Poisoned> {
        match self.things.get(name) {
            Some(bytes) => postcard::from_bytes(bytes)
                .map_err(|e| Poisoned(format!("what is kept for {name} does not read: {e}"))),
            None => Ok(Entry::default()),
        }
    }

    fn keep(&mut self, name: &str, entry: &Entry) {
        self.things.put(
            name,
            postcard::to_stdvec(entry).expect("what is kept for a thing encodes"),
        );
    }

    /// The snapshot's chunks: one for the requests waiting for answers,
    /// then the things' ([`keyed`]).
    pub fn snapshot(&mut self) -> Vec<Vec<u8>> {
        let mut meta = vec![META_VERSION];
        meta.extend(postcard::to_stdvec(&self.waiting).expect("the requests waiting encode"));
        let mut chunks = vec![meta];
        chunks.extend(self.things.snapshot());
        chunks
    }

    /// A workload holding what `chunks`, a snapshot, holds. Each thing is
    /// decoded, so one that no longer reads fails the restore here and not
    /// at its next call.
    pub fn restore<'a>(
        chunks: impl IntoIterator<Item = &'a [u8]>,
    ) -> Result<Workload<S>, RestoreError> {
        let mut chunks = chunks.into_iter();
        let waiting = match chunks.next() {
            None => VecDeque::new(),
            Some([META_VERSION, rest @ ..]) => {
                postcard::from_bytes(rest).map_err(|_| RestoreError::Head(0))?
            }
            Some(_) => return Err(RestoreError::Head(0)),
        };
        let things = Keyed::restore(chunks)?;
        let workload = Workload {
            things,
            waiting,
            service: PhantomData,
        };
        for (key, _) in workload.things.iter() {
            let readable = workload
                .entry(key)
                .ok()
                .is_some_and(|entry| state_of::<S>(key, &entry.state).is_ok());
            if !readable {
                return Err(RestoreError::Thing(key.to_owned()));
            }
        }
        Ok(workload)
    }

    /// Every thing as JSON, by key in key order: its state, and when a call
    /// is in progress the requests it waits for and how many calls wait
    /// their turn.
    pub fn inspect(&self) -> String {
        let mut all: Vec<(String, serde_json::Value)> = Vec::new();
        for (key, _) in self.things.iter() {
            let Ok(entry) = self.entry(key) else {
                all.push((key.to_owned(), serde_json::Value::Null));
                continue;
            };
            let state = state_of::<S>(key, &entry.state)
                .ok()
                .and_then(|thing| serde_json::to_value(thing).ok())
                .unwrap_or(serde_json::Value::Null);
            let mut value = serde_json::json!({ "state": state });
            if entry.call.is_some() {
                let waits: Vec<serde_json::Value> = self
                    .waiting
                    .iter()
                    .filter(|w| w.key == key && w.call == entry.begun)
                    .map(|w| serde_json::json!(w.number))
                    .collect();
                value["waits_for"] = serde_json::Value::Array(waits);
                value["queued"] = serde_json::json!(entry.queue.len());
            }
            all.push((key.to_owned(), value));
        }
        all.sort_by(|a, b| a.0.cmp(&b.0));
        serde_json::Value::Object(all.into_iter().collect()).to_string()
    }

    /// How many things there are.
    pub fn len(&self) -> usize {
        self.things.len()
    }

    pub fn is_empty(&self) -> bool {
        self.things.is_empty()
    }
}

fn begin(entry: &mut Entry, call: Vec<u8>) {
    entry.begun += 1;
    entry.call = Some(Progress {
        payload: call,
        answers: BTreeMap::new(),
        sent: 0,
        digest: ctx::digest(&[]),
    });
}

/// Begins the next call waiting its turn, if there is one.
fn start_next(entry: &mut Entry) -> bool {
    match entry.queue.pop_front() {
        Some(call) => {
            begin(entry, call);
            true
        }
        None => false,
    }
}

/// Ends the call in progress with `result`: its state is kept on success,
/// and its answer or refusal goes out.
fn finish<S: Service>(
    name: &str,
    entry: &mut Entry,
    result: Result<(S, S::Answer), Refused>,
    outs: &mut Vec<Out>,
) {
    let payload = match result {
        Ok((thing, answer)) => {
            entry.state = encode(&thing);
            serde_json::to_vec(&serde_json::json!({ "ok": answer }))
        }
        Err(refused) => serde_json::to_vec(&serde_json::json!({ "refused": refused })),
    };
    entry.call = None;
    outs.push(Out::Answer {
        key: name.as_bytes().to_vec(),
        payload: payload.expect("an answer encodes as JSON"),
    });
}

/// The thing a call is for and the call as JSON, checked to be one.
fn read_call<S: Service>(key: Option<&[u8]>, payload: &[u8]) -> Result<(String, Vec<u8>), Refused> {
    let not_a_call = |e: serde_json::Error| {
        Refused::new(code::NOT_A_CALL, format!("the payload is not a call: {e}"))
    };
    let (name, call) = match key {
        Some(key) => {
            let name = std::str::from_utf8(key).map_err(|_| {
                Refused::new(code::NO_KEY, "a call's key is UTF-8 and names its thing")
            })?;
            (name.to_owned(), payload.to_vec())
        }
        None => {
            let To { to, call } =
                serde_json::from_slice::<To<serde_json::Value>>(payload).map_err(not_a_call)?;
            (to, serde_json::to_vec(&call).expect("JSON encodes"))
        }
    };
    serde_json::from_slice::<S::Call>(&call).map_err(not_a_call)?;
    Ok((name, call))
}

/// A call in a record with no key, which names its thing itself.
#[derive(Deserialize)]
struct To<C> {
    to: String,
    call: C,
}

fn state_of<S: Service>(name: &str, bytes: &[u8]) -> Result<S, Poisoned> {
    if bytes.is_empty() {
        return Ok(S::default());
    }
    match bytes.split_first() {
        Some((&STATE_VERSION, rest)) => postcard::from_bytes(rest).ok(),
        _ => None,
    }
    .ok_or_else(|| {
        Poisoned(format!(
            "the state of {name:?} does not read back: keep to types postcard reads, with no \
             untagged enums or JSON values"
        ))
    })
}

fn encode<S: Service>(thing: &S) -> Vec<u8> {
    let mut bytes = vec![STATE_VERSION];
    postcard::to_io(thing, &mut bytes).expect("a thing encodes");
    bytes
}

#[cfg(test)]
mod tests;
