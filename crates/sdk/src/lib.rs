//! Write a felixd workload as many things kept by key, each with its own
//! state, that take calls one at a time and may wait for effects, durable
//! timers and calls to other workloads (#456, #457, #458,
//! docs/proposals/458-sdk.md).
//!
//! A call is a record with a call's head (#457, [`felixd_core::calls`]): its
//! `key` names the thing and its body is the call as JSON. The answer is an
//! output under `answer`, keyed by the caller the broker recorded and the
//! call's id, which the workload's holder keeps for its caller to read. The
//! SDK keeps each id it took up until the call has ended and its `by` is a
//! minute past ([`KEEP_AFTER_BY`]), so the same call sent again starts
//! nothing, late or not, and the same id with other contents is refused as
//! `id_reused`; a new call that comes after its `by` is answered `expired`.
//! Times are the latest append time taken, since a workload with two inputs
//! reads records whose own times can go back.
//!
//! A record without a head is a call too, as before #457: its key names the
//! thing and its payload is the call as JSON, or, with no key, it names the
//! thing itself, `{"to": "<key>", "call": <call>}`. Its answer is an output
//! under `out` with the thing's key: `{"ok": <answer>}`, or `{"refused":
//! {"code": .., "detail": ..}}` when the call refused.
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
//! Durable timers ([`Ctx::sleep_until`], [`Ctx::sleep`]) multiplex every
//! in-flight key's deadlines onto the workload's single `#456` alarm
//! (`felixd:time/alarm@0.1.0`), arming the earliest pending deadline and
//! clearing it when no timers remain. Running via [`Workload::step_at`]
//! (workload contract 0.8) tags every request and alarm with its
//! `(step_offset, index)` so out-of-order alarm firings and concurrent
//! workload-to-workload calls ([`Ctx::call_workload`]) match unambiguously.
//!
//! A thing is held as bytes while no call uses it, and its state changes
//! only when a call ends: a call that refuses, or that is still waiting,
//! changes nothing. A thing takes one call at a time; the next ones wait
//! their turn, up to [`MAX_QUEUED`]. The state is encoded with postcard
//! behind a version byte, so it is part of the format on the log. The
//! harness ([`test`]) restores every step into a new instance and compares,
//! so the mistakes above show up in the author's own tests.

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::future::Future;
use std::marker::PhantomData;
use std::pin::pin;
use std::task::{Context, Poll, Waker};

use felixd_core::calls;
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use sha2::Digest as _;

mod ctx;
mod export;
pub mod keyed;
mod sharding;
pub mod test;

pub use ctx::{ALARM, Answer, Asked, CallError, Ctx, NOW, Outcome, Sleep, WORKLOAD_CALL};
pub use felixd_core::calls::{CallerInfo, GATEWAYS_SETTING, TrustedGateways, Web};
pub use keyed::{GROUPS, Keyed, RestoreError, group_of};
pub use sharding::{DEFAULT_SHARDS, ShardConfig, shard_for_key, shard_workload_id};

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
    /// A call with a head and no publisher has no caller to answer.
    pub const NO_CALLER: u32 = 1004;
    /// What a call asked may or may not have happened: a request of its own
    /// came back `unknown`. A call that refuses with this code is answered
    /// `unknown` (#457), not `refused`. See [`crate::Refused::unknown`].
    pub const UNKNOWN: u32 = 1005;
    /// The call's key belongs to another shard of this service (#458).
    pub const WRONG_SHARD: u32 = 1006;
}

/// The most calls a thing keeps waiting for their turn.
pub const MAX_QUEUED: usize = 64;

/// The most answers one call waits for. Longer work ends the call and sends
/// itself a new one.
pub const MAX_ANSWERS: usize = 1_000;

const META_VERSION: u8 = 4;

/// Where the SDK keeps a call id it took up, beside the things: a key no
/// thing can have, since a thing's key never starts with NUL.
const ID_PREFIX: &str = "\0id/";

fn id_key(answer_key: &str) -> String {
    format!("{ID_PREFIX}{answer_key}")
}

/// Whether `key` is one the SDK keeps for itself, which no thing may have.
fn reserved(key: &str) -> bool {
    key.starts_with('\0')
}

/// The output that carries `payload` as the answer to a call that goes to
/// `reply`, for the thing `name`.
fn answer_out(reply: &Reply, name: &str, payload: Vec<u8>) -> Out {
    match reply {
        Reply::Out => Out::Answer {
            name: "out".to_owned(),
            key: name.as_bytes().to_vec(),
            payload,
        },
        Reply::Answer { caller, id } => Out::Answer {
            name: calls::ANSWER.to_owned(),
            key: calls::answer_key(caller, id).into_bytes(),
            payload,
        },
    }
}

/// A call's refusal as an answer with a head: `unknown` for
/// [`code::UNKNOWN`], `refused` for the rest.
fn refusal(refused: Refused) -> Vec<u8> {
    let answer = if refused.code == code::UNKNOWN {
        calls::Answer::Unknown {
            detail: refused.detail,
        }
    } else {
        calls::Answer::Refused {
            code: refused.code,
            detail: refused.detail,
        }
    };
    answer.encode(b"")
}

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

    /// The call was taken up and may or may not have happened: a request of
    /// its own came back `unknown`, and there is nobody left to ask. It is
    /// answered `unknown`, and the thing's state stays as it was.
    pub fn unknown(detail: impl Into<String>) -> Refused {
        Refused::new(code::UNKNOWN, detail)
    }
}

/// One thing's state and the calls it takes. There is one per key, made
/// with [`Default`] on its first call.
pub trait Service: Default + Serialize + DeserializeOwned {
    /// How long the spec keeps answers (`--answers-keep-s`), which is also
    /// how far off a call's `by` may be: the SDK keeps a call's id that long.
    const KEEP_S: u32 = 600;

    /// The layout version of this service's persisted state, written as the
    /// leading byte of each thing's encoded bytes (1 by default). Raise it
    /// when the state's shape changes and override [`Service::migrate`] to
    /// read earlier versions (#458).
    const STATE_VERSION: u8 = 1;

    /// What a call asks, read from the input record's payload as JSON.
    type Call: DeserializeOwned;
    /// What a call answers, written to the output record as JSON.
    type Answer: Serialize;

    /// Migrates a thing's persisted state stored under an older `version`
    /// (`version < Self::STATE_VERSION`) into the current state type. `bytes`
    /// are the postcard payload following the leading version byte.
    ///
    /// By default no older version is accepted (`None`), so restoring a
    /// snapshot from another layout fails rather than misreading it.
    fn migrate(_version: u8, _bytes: &[u8]) -> Option<Self> {
        None
    }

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
        /// The principal the broker recorded as its publisher.
        publisher: Option<&'a str>,
        /// The broker's append time, in microseconds since the Unix epoch.
        appended: u64,
    },
    /// The answer to the request written at `(input_offset, index)`.
    ///
    /// When running via [`Workload::step_at`] (contract 0.8), pass
    /// `input_offset: Some(response.request.input_offset)` so out-of-order
    /// alarm firings and workload-to-workload calls match unambiguously.
    /// Passing `None` falls back to FIFO matching by `index` alone for
    /// contracts below 0.8.
    Response {
        input_offset: Option<u64>,
        index: u32,
        outcome: Outcome,
    },
    /// A call another workload asked (#457), which the platform copied to
    /// this one's calls: contract 0.7+'s `call`.
    Call {
        /// The workload that asked, as the platform says.
        asker: &'a str,
        payload: &'a [u8],
        /// The broker's append time of the copy.
        appended: u64,
    },
}

/// One of a step's outputs.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Out {
    /// A call's answer: an output under `name` (`answer`, or `out` for a
    /// call without a head) with `key`.
    Answer {
        name: String,
        key: Vec<u8>,
        payload: Vec<u8>,
    },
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
    /// The calls waiting their turn.
    queue: VecDeque<Queued>,
    /// How many calls this thing has begun, which names the one in progress.
    begun: u64,
}

/// Postcard-safe serialization for [`calls::CallerInfo`]: `calls::CallerInfo`
/// and `calls::Web` use `skip_serializing_if` for JSON wire headers, which
/// non-self-describing binary formats like `postcard` cannot skip.
mod stored_caller {
    use felixd_core::calls::{CallerInfo, Web};
    use serde::{Deserialize, Deserializer, Serialize, Serializer};

    #[derive(Serialize, Deserialize)]
    struct StoredWeb {
        method: String,
        path: String,
        query: Option<String>,
        headers: Vec<(String, String)>,
    }

    #[derive(Serialize, Deserialize)]
    struct StoredCaller {
        caller: String,
        on_behalf: Option<String>,
        as_groups: Vec<String>,
        web: Option<StoredWeb>,
    }

    pub(super) fn serialize<S: Serializer>(info: &CallerInfo, s: S) -> Result<S::Ok, S::Error> {
        let stored = StoredCaller {
            caller: info.caller.clone(),
            on_behalf: info.on_behalf.clone(),
            as_groups: info.as_groups.clone(),
            web: info.web.as_ref().map(|w| StoredWeb {
                method: w.method.clone(),
                path: w.path.clone(),
                query: w.query.clone(),
                headers: w.headers.clone(),
            }),
        };
        stored.serialize(s)
    }

    pub(super) fn deserialize<'de, D: Deserializer<'de>>(d: D) -> Result<CallerInfo, D::Error> {
        let stored = StoredCaller::deserialize(d)?;
        Ok(CallerInfo {
            caller: stored.caller,
            on_behalf: stored.on_behalf,
            as_groups: stored.as_groups,
            web: stored.web.map(|w| Web {
                method: w.method,
                path: w.path,
                query: w.query,
                headers: w.headers,
            }),
        })
    }
}

/// A call waiting its turn.
#[derive(Serialize, Deserialize)]
struct Queued {
    /// The call, as JSON.
    payload: Vec<u8>,
    reply: Reply,
    #[serde(with = "stored_caller")]
    caller: calls::CallerInfo,
}

/// Where a call's answer goes.
#[derive(Clone, Debug, Serialize, Deserialize)]
enum Reply {
    /// Under `out`, keyed by the thing: a call without a head.
    Out,
    /// Under `answer`, keyed by the caller and the call's id (#457).
    Answer { caller: String, id: String },
}

/// A call in progress.
#[derive(Serialize, Deserialize)]
struct Progress {
    /// The call, as JSON.
    payload: Vec<u8>,
    reply: Reply,
    #[serde(with = "stored_caller")]
    caller: calls::CallerInfo,
    /// The answers so far, by the number of the operation they answer.
    answers: BTreeMap<u32, Outcome>,
    /// How many operations have been issued, and a digest of them.
    sent: u32,
    digest: [u8; 32],
}

/// A request that has gone out and has no answer yet.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
struct Waiter {
    key: String,
    /// The call that made it, by [`Entry::begun`].
    call: u64,
    number: u32,
    /// The step's output offset that emitted it, when stepped via
    /// [`Workload::step_at`]. `None` for legacy FIFO matching.
    input_offset: Option<u64>,
    /// Its place among the outputs of its step, which the answer names.
    index: u32,
}

/// A pending durable timer for one in-flight call. Ordered by deadline first,
/// then `(key, call, number)` for deterministic tie-breaking.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
struct Timer {
    due: u64,
    key: String,
    call: u64,
    number: u32,
}

/// The workload's single `#456` alarm currently armed on the host.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
struct ActiveAlarm {
    input_offset: u64,
    index: u32,
    due: u64,
}

/// What is kept of a call id taken up.
#[derive(Serialize, Deserialize)]
struct KeptId {
    /// The record's digest: the same call again is this.
    digest: [u8; 32],
    by: u64,
    /// The thing the call is for, to tell whether it has ended.
    thing: String,
}

/// How long after its `by` a call id is kept once its call has ended, in
/// microseconds: a copy of the call sent just before `by` can be appended
/// after it, and is the same call, not a late one.
pub const KEEP_AFTER_BY: u64 = 60_000_000;

/// A workload of things of type `S`: what the host's `step`, `snapshot`,
/// `restore` and `inspect` call.
pub struct Workload<S: Service> {
    things: Keyed,
    waiting: VecDeque<Waiter>,
    /// All pending durable timers across all keys, ordered by earliest due.
    timers: BTreeSet<Timer>,
    /// The single host alarm currently armed, if any.
    alarm: Option<ActiveAlarm>,
    /// The group whose expired call ids the next record clears.
    sweep: u16,
    /// The latest append time of any record taken, in microseconds. A
    /// workload with two inputs reads them merged, and each record carries
    /// its own stream's time, so the times can go back; calls are judged by
    /// this, so an id is forgotten only once every later copy is late.
    clock: u64,
    /// Optional multi-workload shard assignment from spec settings (#458).
    /// Not serialized in snapshots: configured by the host before `restore`.
    shard: Option<ShardConfig>,
    /// Publishers trusted to supply gateway fields (`as`, `as_groups`, `web`)
    /// on incoming `#457` calls. Not persisted in snapshots; configured from
    /// workload settings on start and restore.
    gateways: calls::TrustedGateways,
    service: PhantomData<fn() -> S>,
}

impl<S: Service> Default for Workload<S> {
    fn default() -> Workload<S> {
        Workload {
            things: Keyed::default(),
            waiting: VecDeque::new(),
            timers: BTreeSet::new(),
            alarm: None,
            sweep: 0,
            clock: 0,
            shard: None,
            gateways: calls::TrustedGateways::default(),
            service: PhantomData,
        }
    }
}

/// Why a step cannot go on.
struct Poisoned(String);

type Meta = (
    VecDeque<Waiter>,
    BTreeSet<Timer>,
    Option<ActiveAlarm>,
    u16,
    u64,
);

impl<S: Service> Workload<S> {
    /// Builds a workload restricted to keys belonging to `shard` (#458).
    pub fn with_shard(shard: ShardConfig) -> Workload<S> {
        Workload {
            shard: Some(shard),
            ..Workload::default()
        }
    }

    /// Sets or clears this workload's shard assignment (#458).
    pub fn set_shard(&mut self, shard: Option<ShardConfig>) {
        self.shard = shard;
    }

    /// The shard assignment configured for this workload, if any.
    pub fn shard(&self) -> Option<ShardConfig> {
        self.shard
    }

    fn check_shard(&self, key: &str) -> Result<(), Refused> {
        match self.shard {
            Some(shard) => shard.check(key),
            None => Ok(()),
        }
    }

    /// Configures the publishers trusted as gateways for `as`, `as_groups`,
    /// and `web` on incoming `#457` calls.
    pub fn with_gateways(mut self, gateways: calls::TrustedGateways) -> Self {
        self.gateways = gateways;
        self
    }

    /// Updates the publishers trusted as gateways for `as`, `as_groups`, and
    /// `web` on incoming `#457` calls.
    pub fn set_gateways(&mut self, gateways: calls::TrustedGateways) {
        self.gateways = gateways;
    }

    /// Returns the configured trusted gateways.
    pub fn gateways(&self) -> &calls::TrustedGateways {
        &self.gateways
    }

    /// Handles one input without a step offset (for contracts below 0.8 that
    /// do not report `step-offset`). Responses are matched in FIFO order by
    /// output index; durable timers require [`Workload::step_at`].
    pub fn step(&mut self, input: Input<'_>) -> Stepped {
        self.step_with(None, input)
    }

    /// Handles one input whose outputs are written under `step_offset`
    /// (`input.step_offset` in workload contract 0.8). Every request and
    /// alarm emitted in this step is tracked by `(step_offset, index)` so
    /// out-of-order alarm firings and workload-to-workload call responses
    /// match unambiguously.
    pub fn step_at(&mut self, step_offset: u64, input: Input<'_>) -> Stepped {
        self.step_with(Some(step_offset), input)
    }

    fn step_with(&mut self, step_offset: Option<u64>, input: Input<'_>) -> Stepped {
        let mut outs = Vec::new();
        let result = match input {
            Input::Record {
                key,
                payload,
                publisher,
                appended,
            } => {
                self.clock = self.clock.max(appended);
                let now = self.clock;
                self.sweep_ids(now);
                if let Ok((head, body)) = calls::Call::decode(payload) {
                    let Some(publisher) = publisher.filter(|p| !p.is_empty()) else {
                        return Stepped::Rejected(Refused::new(
                            code::NO_CALLER,
                            "a call with no publisher has no caller to answer",
                        ));
                    };
                    let caller = calls::publisher_caller(publisher);
                    self.called(
                        &head,
                        body,
                        payload,
                        Some(publisher),
                        caller,
                        now,
                        step_offset,
                        &mut outs,
                    )
                } else {
                    match read_call::<S>(key, payload) {
                        Ok((name, call)) => {
                            if let Err(refused) = self.check_shard(&name) {
                                return Stepped::Rejected(refused);
                            }
                            self.take(
                                &name,
                                call,
                                Reply::Out,
                                calls::CallerInfo::default(),
                                step_offset,
                                &mut outs,
                            )
                        }
                        Err(refused) => return Stepped::Rejected(refused),
                    }
                }
            }
            Input::Response {
                input_offset,
                index,
                outcome,
            } => self.answered(input_offset, index, outcome, step_offset, &mut outs),
            Input::Call {
                asker,
                payload,
                appended,
            } => {
                self.clock = self.clock.max(appended);
                let now = self.clock;
                self.sweep_ids(now);
                match calls::Call::decode(payload) {
                    Ok((head, body)) => {
                        let caller = calls::workload_caller(asker);
                        self.called(
                            &head,
                            body,
                            payload,
                            None,
                            caller,
                            now,
                            step_offset,
                            &mut outs,
                        )
                    }
                    Err(error) => {
                        return Stepped::Rejected(Refused::new(
                            code::NOT_A_CALL,
                            format!("a call from {asker} is not a head and a body: {error}"),
                        ));
                    }
                }
            }
        };
        match result {
            Ok(Ok(())) => match self.sync_alarm(step_offset, &mut outs) {
                Ok(()) => Stepped::Outputs(outs),
                Err(Poisoned(reason)) => Stepped::Poison(reason),
            },
            Ok(Err(refused)) => Stepped::Rejected(refused),
            Err(Poisoned(reason)) => Stepped::Poison(reason),
        }
    }

    /// A call with a head (#457), from `caller`, judged at `now`, the latest
    /// append time taken.
    #[allow(clippy::too_many_arguments)]
    fn called(
        &mut self,
        head: &calls::Call,
        body: &[u8],
        record: &[u8],
        publisher: Option<&str>,
        caller: String,
        now: u64,
        step_offset: Option<u64>,
        outs: &mut Vec<Out>,
    ) -> Result<Result<(), Refused>, Poisoned> {
        let reply = Reply::Answer {
            caller: caller.clone(),
            id: head.id.clone(),
        };
        let push_answer = |outs: &mut Vec<Out>, answer: calls::Answer| {
            outs.push(answer_out(&reply, "", answer.encode(b"")));
            Ok(Ok(()))
        };
        // Only publishers configured in trusted gateways may set `as`,
        // `as_groups`, or `web` (#457). Refuse untrusted spoof attempts
        // before keeping the call id.
        let caller_info = match head.verify_gateway(publisher, &caller, &self.gateways) {
            Ok(info) => info,
            Err(refused) => return push_answer(outs, refused),
        };
        // The id first: a call already taken up is answered once, whatever
        // a copy of it that comes late says, and the same id with other
        // contents is another call. Ids are kept until their call has ended
        // and `by` plus [`KEEP_AFTER_BY`] has passed ([`Self::sweep_ids`]).
        let digest: [u8; 32] = sha2::Sha256::digest(record).into();
        let id_key = id_key(&calls::answer_key(&caller, &head.id));
        if let Some(kept) = self
            .things
            .get(&id_key)
            .and_then(|bytes| postcard::from_bytes::<KeptId>(bytes).ok())
        {
            if kept.digest == digest {
                return Ok(Ok(()));
            }
            return push_answer(
                outs,
                calls::Answer::Refused {
                    code: calls::refused::ID_REUSED,
                    detail: format!("call {} came before with other contents", head.id),
                },
            );
        }
        if let Err(late) = head.take_up(now, S::KEEP_S) {
            return push_answer(outs, late);
        }
        let Some(name) = head.key.as_deref().filter(|name| !reserved(name)) else {
            return push_answer(
                outs,
                calls::Answer::Refused {
                    code: code::NO_KEY,
                    detail: "a call's key names its thing".to_owned(),
                },
            );
        };
        if let Err(refused) = self.check_shard(name) {
            return push_answer(
                outs,
                calls::Answer::Refused {
                    code: refused.code,
                    detail: refused.detail,
                },
            );
        }
        self.things.put(
            &id_key,
            postcard::to_stdvec(&KeptId {
                digest,
                by: head.by,
                thing: name.to_owned(),
            })
            .expect("an id encodes"),
        );
        if let Err(e) = serde_json::from_slice::<S::Call>(body) {
            return push_answer(
                outs,
                calls::Answer::Refused {
                    code: code::NOT_A_CALL,
                    detail: format!("the body is not a call: {e}"),
                },
            );
        }
        match self.take(
            name,
            body.to_vec(),
            reply.clone(),
            caller_info,
            step_offset,
            outs,
        ) {
            Ok(Ok(())) => Ok(Ok(())),
            Ok(Err(refused)) => {
                outs.push(answer_out(&reply, name, refusal(refused)));
                Ok(Ok(()))
            }
            Err(poisoned) => Err(poisoned),
        }
    }

    /// Forgets the call ids of one group, a group per record in turn, so each
    /// is looked at once every [`GROUPS`] records: an id whose call has
    /// ended and whose `by` was [`KEEP_AFTER_BY`] or more before `now`.
    fn sweep_ids(&mut self, now: u64) {
        let group = self.sweep;
        self.sweep = (self.sweep + 1) % GROUPS;
        for key in self.things.keys_in(group) {
            if !key.starts_with(ID_PREFIX) {
                continue;
            }
            let Some(kept) = self
                .things
                .get(&key)
                .and_then(|bytes| postcard::from_bytes::<KeptId>(bytes).ok())
            else {
                self.things.remove(&key);
                continue;
            };
            let past = kept.by.saturating_add(KEEP_AFTER_BY) < now;
            if past && !self.in_progress(&kept.thing, &key) {
                self.things.remove(&key);
            }
        }
    }

    /// Whether the call whose id is kept under `id_key` is still with
    /// `thing`: in progress, or waiting its turn.
    fn in_progress(&self, thing: &str, id_key: &str) -> bool {
        let Ok(entry) = self.entry(thing) else {
            return false;
        };
        let is_it = |reply: &Reply| match reply {
            Reply::Answer { caller, id } => self::id_key(&calls::answer_key(caller, id)) == id_key,
            Reply::Out => false,
        };
        entry.call.as_ref().is_some_and(|call| is_it(&call.reply))
            || entry.queue.iter().any(|queued| is_it(&queued.reply))
    }

    /// A call for `name`: begun now, or kept for its turn.
    fn take(
        &mut self,
        name: &str,
        call: Vec<u8>,
        reply: Reply,
        caller: calls::CallerInfo,
        step_offset: Option<u64>,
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
            entry.queue.push_back(Queued {
                payload: call,
                reply,
                caller,
            });
        } else {
            begin(&mut entry, call, reply, caller);
            self.drive(name, &mut entry, step_offset, outs)?;
        }
        self.keep(name, &entry);
        Ok(Ok(()))
    }

    /// The answer to an effect request or a firing of the workload's alarm.
    fn answered(
        &mut self,
        input_offset: Option<u64>,
        index: u32,
        outcome: Outcome,
        step_offset: Option<u64>,
        outs: &mut Vec<Out>,
    ) -> Result<Result<(), Refused>, Poisoned> {
        let waiter = match input_offset {
            Some(req_offset) => {
                if self
                    .alarm
                    .is_some_and(|a| a.input_offset == req_offset && a.index == index)
                {
                    return self.alarm_fired(outcome, step_offset, outs);
                }
                let Some(pos) = self
                    .waiting
                    .iter()
                    .position(|w| w.input_offset == Some(req_offset) && w.index == index)
                else {
                    return Err(Poisoned(format!(
                        "an answer names ({req_offset}, {index}), which no request or alarm is \
                         waiting for"
                    )));
                };
                self.waiting.remove(pos).expect("position is in bounds")
            }
            None => {
                let Some(waiter) = self.waiting.pop_front() else {
                    return Err(Poisoned(
                        "an answer came with no request waiting for it: is an effect bound that \
                         this SDK does not ask for, such as an alarm?"
                            .to_owned(),
                    ));
                };
                if waiter.input_offset.is_some() {
                    return Err(Poisoned(format!(
                        "an answer without an input offset came for a request tracked at \
                         step offset {:?}",
                        waiter.input_offset
                    )));
                }
                if waiter.index != index {
                    return Err(Poisoned(format!(
                        "an answer names output {index}, and the oldest request waiting is \
                         output {}",
                        waiter.index
                    )));
                }
                waiter
            }
        };
        self.deliver_answer(
            &waiter.key,
            waiter.call,
            waiter.number,
            outcome,
            step_offset,
            outs,
        )?;
        Ok(Ok(()))
    }

    /// Wakes every timer due at or before the alarm's firing time, in
    /// deterministic order.
    fn alarm_fired(
        &mut self,
        outcome: Outcome,
        step_offset: Option<u64>,
        outs: &mut Vec<Out>,
    ) -> Result<Result<(), Refused>, Poisoned> {
        // The host clears the alarm in force when a firing is read
        // (`felixd_core::alarm::after`).
        self.alarm = None;
        let fired_at = match outcome {
            Outcome::Ok(bytes) => <[u8; 8]>::try_from(bytes.as_slice())
                .map(u64::from_be_bytes)
                .map_err(|_| {
                    Poisoned(format!(
                        "an alarm firing must carry an 8-byte wake time, got {} bytes",
                        bytes.len()
                    ))
                })?,
            other => {
                return Err(Poisoned(format!(
                    "an alarm firing must be ok with a time, got {other:?}"
                )));
            }
        };
        let mut due_timers = Vec::new();
        while let Some(first) = self.timers.first() {
            if first.due > fired_at {
                break;
            }
            due_timers.push(self.timers.pop_first().expect("first timer exists"));
        }
        let wake_bytes = fired_at.to_be_bytes().to_vec();
        for timer in due_timers {
            self.deliver_answer(
                &timer.key,
                timer.call,
                timer.number,
                Outcome::Ok(wake_bytes.clone()),
                step_offset,
                outs,
            )?;
        }
        Ok(Ok(()))
    }

    /// Delivers `outcome` for operation `number` of `(key, call)` and drives
    /// the call forward.
    fn deliver_answer(
        &mut self,
        key: &str,
        call: u64,
        number: u32,
        outcome: Outcome,
        step_offset: Option<u64>,
        outs: &mut Vec<Out>,
    ) -> Result<(), Poisoned> {
        let mut entry = self.entry(key)?;
        let Some(progress) = entry.call.as_mut().filter(|_| entry.begun == call) else {
            // The call ended without waiting for this one.
            return Ok(());
        };
        if progress.answers.len() >= MAX_ANSWERS {
            finish::<S>(
                key,
                &mut entry,
                Err(Refused::new(
                    code::TOO_MANY_ANSWERS,
                    format!("a call waits for at most {MAX_ANSWERS} answers"),
                )),
                outs,
            );
            self.cancel_timers(key, call);
            if start_next(&mut entry) {
                self.drive(key, &mut entry, step_offset, outs)?;
            }
        } else {
            progress.answers.insert(number, outcome);
            self.drive(key, &mut entry, step_offset, outs)?;
        }
        self.keep(key, &entry);
        Ok(())
    }

    /// Keeps the workload's single `#456` alarm aligned with the earliest
    /// pending timer across all keys: arms or replaces it when the earliest
    /// deadline changes, and clears it with an empty body when none remain.
    fn sync_alarm(
        &mut self,
        step_offset: Option<u64>,
        outs: &mut Vec<Out>,
    ) -> Result<(), Poisoned> {
        let want = self.timers.first().map(|t| t.due);
        if want == self.alarm.map(|a| a.due) {
            return Ok(());
        }
        match want {
            Some(due) => {
                let Some(at) = step_offset else {
                    return Err(Poisoned(
                        "timers require each step's offset (workload contract 0.8 via \
                         Workload::step_at)"
                            .to_owned(),
                    ));
                };
                let index = u32::try_from(outs.len()).expect("fewer than 4 billion outputs");
                outs.push(Out::Request(Asked {
                    kind: ALARM.to_owned(),
                    body: due.to_be_bytes().to_vec(),
                }));
                self.alarm = Some(ActiveAlarm {
                    input_offset: at,
                    index,
                    due,
                });
            }
            None => {
                outs.push(Out::Request(Asked {
                    kind: ALARM.to_owned(),
                    body: Vec::new(),
                }));
                self.alarm = None;
            }
        }
        Ok(())
    }

    /// Drops any pending timers belonging to `(name, call)` once that call
    /// ends.
    fn cancel_timers(&mut self, name: &str, call: u64) {
        self.timers.retain(|t| !(t.key == name && t.call == call));
    }

    /// Runs the call in progress until it waits or ends, and the next ones
    /// in turn after it.
    fn drive(
        &mut self,
        name: &str,
        entry: &mut Entry,
        step_offset: Option<u64>,
        outs: &mut Vec<Out>,
    ) -> Result<(), Poisoned> {
        loop {
            let begun = entry.begun;
            let progress = entry.call.as_mut().expect("a call is in progress");
            let mut thing = state_of::<S>(name, &entry.state)?;
            let call: S::Call = serde_json::from_slice(&progress.payload)
                .map_err(|e| Poisoned(format!("a call kept for {name} no longer reads: {e}")))?;
            let ctx = Ctx::new(
                name.to_owned(),
                begun,
                progress.caller.clone(),
                progress.answers.clone(),
            );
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
            for op in &made[sent..] {
                match op {
                    ctx::Op::Effect(asked) => {
                        self.waiting.push_back(Waiter {
                            key: name.to_owned(),
                            call: begun,
                            number: progress.sent,
                            input_offset: step_offset,
                            index: u32::try_from(outs.len()).expect("fewer than 4 billion outputs"),
                        });
                        outs.push(Out::Request(asked.clone()));
                    }
                    ctx::Op::Sleep { until } => {
                        self.timers.insert(Timer {
                            due: *until,
                            key: name.to_owned(),
                            call: begun,
                            number: progress.sent,
                        });
                    }
                }
                progress.sent += 1;
            }
            progress.digest = ctx::digest(&made);
            match polled {
                Poll::Pending => return Ok(()),
                Poll::Ready(result) => {
                    let result = result.map(|answer| (thing, answer));
                    finish(name, entry, result, outs);
                    self.cancel_timers(name, begun);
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

    /// The snapshot's chunks: one for the requests waiting for answers and
    /// pending timers, then the things' ([`keyed`]).
    pub fn snapshot(&mut self) -> Vec<Vec<u8>> {
        let mut meta = vec![META_VERSION];
        meta.extend(
            postcard::to_stdvec(&(
                &self.waiting,
                &self.timers,
                self.alarm,
                self.sweep,
                self.clock,
            ))
            .expect("the metadata encodes"),
        );
        let mut chunks = vec![meta];
        chunks.extend(self.things.snapshot());
        chunks
    }

    /// A workload holding what `chunks`, a snapshot, holds. Each thing is
    /// decoded (or migrated from an older [`Service::STATE_VERSION`]), and
    /// every call in progress is replayed against its recorded request history
    /// so an upgrade whose state layout or waiting handler changed fails the
    /// restore here instead of when an answer later arrives (#458).
    pub fn restore<'a>(
        chunks: impl IntoIterator<Item = &'a [u8]>,
    ) -> Result<Workload<S>, RestoreError> {
        let mut chunks = chunks.into_iter();
        let (waiting, timers, alarm, sweep, clock) = match chunks.next() {
            None => (VecDeque::new(), BTreeSet::new(), None, 0, 0),
            Some([META_VERSION, rest @ ..]) => postcard::from_bytes::<Meta>(rest)
                .ok()
                .filter(|(_, _, _, sweep, _)| *sweep < GROUPS)
                .ok_or(RestoreError::Head(0))?,
            Some(_) => return Err(RestoreError::Head(0)),
        };
        let things = Keyed::restore(chunks)?;
        let workload = Workload {
            things,
            waiting,
            timers,
            alarm,
            sweep,
            clock,
            shard: None,
            gateways: calls::TrustedGateways::default(),
            service: PhantomData,
        };
        for (key, _) in workload.things.iter().filter(|(key, _)| !reserved(key)) {
            let Ok(entry) = workload.entry(key) else {
                return Err(RestoreError::Thing(key.to_owned()));
            };
            let Ok(mut thing) = state_of::<S>(key, &entry.state) else {
                return Err(RestoreError::Thing(key.to_owned()));
            };
            for queued in &entry.queue {
                if let Err(error) = serde_json::from_slice::<S::Call>(&queued.payload) {
                    return Err(RestoreError::InFlight {
                        key: key.to_owned(),
                        reason: format!("a queued call no longer reads: {error}"),
                    });
                }
            }
            if let Some(progress) = &entry.call {
                let call: S::Call = serde_json::from_slice(&progress.payload).map_err(|error| {
                    RestoreError::InFlight {
                        key: key.to_owned(),
                        reason: format!("the call in progress no longer reads: {error}"),
                    }
                })?;
                let ctx = Ctx::new(
                    key.to_owned(),
                    entry.begun,
                    progress.caller.clone(),
                    progress.answers.clone(),
                );
                let polled = {
                    let future = pin!(thing.call(&ctx, key, call));
                    future.poll(&mut Context::from_waker(Waker::noop()))
                };
                let made = ctx.made();
                let sent = progress.sent as usize;
                if made.len() < sent || ctx::digest(&made[..sent]) != progress.digest {
                    return Err(RestoreError::InFlight {
                        key: key.to_owned(),
                        reason: "asked for something else the second time it ran".to_owned(),
                    });
                }
                if made.len() > sent || polled.is_ready() {
                    return Err(RestoreError::InFlight {
                        key: key.to_owned(),
                        reason: "did not stop at the same wait point when replayed".to_owned(),
                    });
                }
            }
        }
        Ok(workload)
    }

    /// Every thing as JSON, by key in key order: its state, and when a call
    /// is in progress the requests it waits for, any timer deadline it sleeps
    /// until, and how many calls wait their turn.
    pub fn inspect(&self) -> String {
        let mut all: Vec<(String, serde_json::Value)> = Vec::new();
        for (key, _) in self.things.iter().filter(|(key, _)| !reserved(key)) {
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
                if let Some(due) = self
                    .timers
                    .iter()
                    .find(|t| t.key == key && t.call == entry.begun)
                    .map(|t| t.due)
                {
                    value["sleeping_until"] = serde_json::json!(due);
                }
                value["queued"] = serde_json::json!(entry.queue.len());
            }
            all.push((key.to_owned(), value));
        }
        all.sort_by(|a, b| a.0.cmp(&b.0));
        serde_json::Value::Object(all.into_iter().collect()).to_string()
    }

    /// How many things there are.
    pub fn len(&self) -> usize {
        self.things.iter().filter(|(key, _)| !reserved(key)).count()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// How many call ids are kept until their `by`.
    pub fn ids_kept(&self) -> usize {
        self.things.iter().filter(|(key, _)| reserved(key)).count()
    }

    /// The deadline of the currently armed host alarm, if any.
    pub fn alarm_due(&self) -> Option<u64> {
        self.alarm.map(|a| a.due)
    }
}

fn begin(entry: &mut Entry, call: Vec<u8>, reply: Reply, caller: calls::CallerInfo) {
    entry.begun += 1;
    entry.call = Some(Progress {
        payload: call,
        reply,
        caller,
        answers: BTreeMap::new(),
        sent: 0,
        digest: ctx::digest(&[]),
    });
}

/// Begins the next call waiting its turn, if there is one.
fn start_next(entry: &mut Entry) -> bool {
    match entry.queue.pop_front() {
        Some(Queued {
            payload,
            reply,
            caller,
        }) => {
            begin(entry, payload, reply, caller);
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
    let reply = entry
        .call
        .take()
        .map_or(Reply::Out, |progress| progress.reply);
    let payload = match (&reply, result) {
        (Reply::Out, Ok((thing, answer))) => {
            entry.state = encode(&thing);
            serde_json::to_vec(&serde_json::json!({ "ok": answer }))
                .expect("an answer encodes as JSON")
        }
        (Reply::Out, Err(refused)) => {
            serde_json::to_vec(&serde_json::json!({ "refused": refused }))
                .expect("a refusal encodes as JSON")
        }
        (Reply::Answer { .. }, Ok((thing, answer))) => {
            entry.state = encode(&thing);
            let body = serde_json::to_vec(&answer).expect("an answer encodes as JSON");
            calls::Answer::Answered.encode(&body)
        }
        (Reply::Answer { .. }, Err(refused)) => refusal(refused),
    };
    outs.push(answer_out(&reply, name, payload));
}

/// The thing a call is for and the call as JSON, checked to be one.
fn read_call<S: Service>(key: Option<&[u8]>, payload: &[u8]) -> Result<(String, Vec<u8>), Refused> {
    let not_a_call = |e: serde_json::Error| {
        Refused::new(code::NOT_A_CALL, format!("the payload is not a call: {e}"))
    };
    let (name, call) = match key {
        Some(key) => {
            let name = std::str::from_utf8(key)
                .ok()
                .filter(|name| !reserved(name))
                .ok_or_else(|| {
                    Refused::new(code::NO_KEY, "a call's key is UTF-8 and names its thing")
                })?;
            (name.to_owned(), payload.to_vec())
        }
        None => {
            let To { to, call } =
                serde_json::from_slice::<To<serde_json::Value>>(payload).map_err(not_a_call)?;
            if reserved(&to) {
                return Err(Refused::new(code::NO_KEY, "a call's `to` names its thing"));
            }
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
    let Some((&version, rest)) = bytes.split_first() else {
        return Ok(S::default());
    };
    if version == S::STATE_VERSION {
        postcard::from_bytes(rest).map_err(|_| {
            Poisoned(format!(
                "the state of {name:?} does not read back: keep to types postcard reads, with no \
                 untagged enums or JSON values"
            ))
        })
    } else if version < S::STATE_VERSION {
        S::migrate(version, rest).ok_or_else(|| {
            Poisoned(format!(
                "the state of {name:?} is at version {version}, which this service (version {}) \
                 does not migrate",
                S::STATE_VERSION
            ))
        })
    } else {
        Err(Poisoned(format!(
            "the state of {name:?} is at version {version}, newer than this service's version {}",
            S::STATE_VERSION
        )))
    }
}

fn encode<S: Service>(thing: &S) -> Vec<u8> {
    let mut bytes = vec![S::STATE_VERSION];
    postcard::to_io(thing, &mut bytes).expect("a thing encodes");
    bytes
}

#[cfg(test)]
mod tests;
