//! Write a felixd workload as many things kept by key, each with its own
//! state, that take calls one at a time (#458, docs/proposals/458-sdk.md).
//!
//! This is the first slice: a call is an input record whose key names the
//! thing and whose payload is the call as JSON, and its answer is an output
//! under the same key. A record published with no key, as a client
//! publishes, names the thing in its payload: `{"to": "<key>", "call":
//! <call>}`. Nothing waits yet.
//!
//! ```
//! use felixd_sdk::{Refused, Service};
//! use serde::{Deserialize, Serialize};
//!
//! #[derive(Default, Serialize, Deserialize)]
//! struct Account {
//!     balance: u64,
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
//!     fn call(&mut self, _key: &str, call: Call) -> Result<u64, Refused> {
//!         match call {
//!             Call::Deposit(n) => self.balance += n,
//!             Call::Withdraw(n) if n > self.balance => {
//!                 return Err(Refused::new(1, "not enough"));
//!             }
//!             Call::Withdraw(n) => self.balance -= n,
//!         }
//!         Ok(self.balance)
//!     }
//! }
//!
//! let mut test = felixd_sdk::test::Harness::<Account>::new();
//! assert_eq!(test.call("alice", &Call::Deposit(5)), Ok(5));
//! assert!(test.call("alice", &Call::Withdraw(9)).is_err());
//! assert_eq!(test.call("alice", &Call::Withdraw(2)), Ok(3));
//! ```
//!
//! Each thing is held as bytes while no call uses it, and decoded when a
//! call begins. A call that returns an error changes nothing. The state is
//! encoded with postcard behind a version byte, so it is part of the format
//! on the log: change it through a new type, not in place. The guest must be
//! deterministic, which a `HashMap` in the state is not: its order differs
//! between instances. The harness ([`test`]) restores every step into a new
//! instance and compares, so such a mistake shows up in the author's tests.

use std::marker::PhantomData;

use serde::Serialize;
use serde::de::DeserializeOwned;

pub mod keyed;
pub mod test;

pub use keyed::{GROUPS, Keyed, RestoreError, group_of};

/// The rejection codes the SDK uses itself, below 1000. A service's own
/// refusals use any code.
pub mod code {
    /// The record's key is not UTF-8, or a record with none names no thing.
    pub const NO_KEY: u32 = 1000;
    /// The payload is not a call this service takes.
    pub const NOT_A_CALL: u32 = 1001;
}

const STATE_VERSION: u8 = 1;

/// Why a call changed nothing: a code a program compares and detail for
/// people. The input is rejected with it, and the workload carries on.
#[derive(Clone, Debug, PartialEq, Eq)]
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

    /// Handles `call` for the thing with `key`. An error leaves the thing as
    /// it was before the call.
    fn call(&mut self, key: &str, call: Self::Call) -> Result<Self::Answer, Refused>;
}

/// What a step gives back for an input record.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Stepped {
    /// The answer, as JSON, for an output under the thing's key.
    Answer { key: Vec<u8>, payload: Vec<u8> },
    /// The input is rejected, and nothing changed.
    Rejected(Refused),
    /// The workload cannot go on: a thing's state does not read back.
    Poison(String),
}

/// A workload of things of type `S`: what the host's `step`, `snapshot`,
/// `restore` and `inspect` call.
pub struct Workload<S: Service> {
    things: Keyed,
    service: PhantomData<fn() -> S>,
}

impl<S: Service> Default for Workload<S> {
    fn default() -> Workload<S> {
        Workload {
            things: Keyed::default(),
            service: PhantomData,
        }
    }
}

impl<S: Service> Workload<S> {
    /// Handles an input record with `key` and `payload`.
    pub fn step(&mut self, key: Option<&[u8]>, payload: &[u8]) -> Stepped {
        let (name, call) = match key {
            Some(key) => {
                let Ok(name) = std::str::from_utf8(key) else {
                    return Stepped::Rejected(Refused::new(
                        code::NO_KEY,
                        "a call's key is UTF-8 and names its thing",
                    ));
                };
                match serde_json::from_slice::<S::Call>(payload) {
                    Ok(call) => (name.to_owned(), call),
                    Err(error) => return not_a_call(&error),
                }
            }
            None => match serde_json::from_slice::<To<S::Call>>(payload) {
                Ok(To { to, call }) => (to, call),
                Err(error) => return not_a_call(&error),
            },
        };
        let name = name.as_str();
        let mut thing = match self.things.get(name) {
            Some(bytes) => match try_decode::<S>(bytes) {
                Some(thing) => thing,
                None => {
                    return Stepped::Poison(format!(
                        "the state of {name:?} does not read back: keep to types postcard \
                         reads, with no untagged enums or JSON values"
                    ));
                }
            },
            None => S::default(),
        };
        match thing.call(name, call) {
            Ok(answer) => {
                self.things.put(name, encode(&thing));
                Stepped::Answer {
                    key: name.as_bytes().to_vec(),
                    payload: serde_json::to_vec(&answer).expect("an answer encodes as JSON"),
                }
            }
            Err(refused) => Stepped::Rejected(refused),
        }
    }

    /// The snapshot's chunks ([`keyed`]).
    pub fn snapshot(&mut self) -> Vec<Vec<u8>> {
        self.things.snapshot()
    }

    /// A workload holding what `chunks`, a snapshot, holds. Each thing is
    /// decoded, so one that no longer reads fails the restore here and not
    /// at its next call.
    pub fn restore<'a>(
        chunks: impl IntoIterator<Item = &'a [u8]>,
    ) -> Result<Workload<S>, RestoreError> {
        let things = Keyed::restore(chunks)?;
        for (key, bytes) in things.iter() {
            if try_decode::<S>(bytes).is_none() {
                return Err(RestoreError::Thing(key.to_owned()));
            }
        }
        Ok(Workload {
            things,
            service: PhantomData,
        })
    }

    /// Every thing as JSON, by key in key order.
    pub fn inspect(&self) -> String {
        let mut all: Vec<(&str, serde_json::Value)> = self
            .things
            .iter()
            .map(|(key, bytes)| {
                let value = try_decode::<S>(bytes)
                    .and_then(|thing| serde_json::to_value(thing).ok())
                    .unwrap_or(serde_json::Value::Null);
                (key, value)
            })
            .collect();
        all.sort_by(|a, b| a.0.cmp(b.0));
        let map: serde_json::Map<String, serde_json::Value> = all
            .into_iter()
            .map(|(key, value)| (key.to_owned(), value))
            .collect();
        serde_json::Value::Object(map).to_string()
    }

    /// How many things there are.
    pub fn len(&self) -> usize {
        self.things.len()
    }

    pub fn is_empty(&self) -> bool {
        self.things.is_empty()
    }
}

/// A call in a record with no key, which names its thing itself.
#[derive(serde::Deserialize)]
struct To<C> {
    to: String,
    call: C,
}

fn not_a_call(error: &serde_json::Error) -> Stepped {
    Stepped::Rejected(Refused::new(
        code::NOT_A_CALL,
        format!("the payload is not a call: {error}"),
    ))
}

fn encode<S: Service>(thing: &S) -> Vec<u8> {
    let mut bytes = vec![STATE_VERSION];
    postcard::to_io(thing, &mut bytes).expect("a thing encodes");
    bytes
}

fn try_decode<S: Service>(bytes: &[u8]) -> Option<S> {
    match bytes.split_first() {
        Some((&STATE_VERSION, rest)) => postcard::from_bytes(rest).ok(),
        _ => None,
    }
}

#[cfg(test)]
mod tests;
