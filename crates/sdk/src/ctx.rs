//! What a call is given to ask for effects, and how it waits (#458).
//!
//! A call that asks for something and waits is run again when the answer
//! comes, from the state it began with, with every answer it has so far.
//! [`Ctx::ask`] numbers each request in the order the call makes them, so
//! a call run again makes the same requests and gets each answer back at
//! once; only the new ones go out.

use std::cell::RefCell;
use std::collections::BTreeMap;
use std::future::Future;
use std::pin::Pin;
use std::task::{Context, Poll};

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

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

/// A request for an effect: its kind, which the spec binds, and its body.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Asked {
    pub kind: String,
    pub body: Vec<u8>,
}

#[derive(Default)]
struct Run {
    /// The answers so far, by the number of the request they answer.
    answers: BTreeMap<u32, Outcome>,
    /// Every request this run of the call made, in order.
    made: Vec<Asked>,
}

/// What a call is given to ask for effects.
pub struct Ctx {
    run: RefCell<Run>,
}

impl Ctx {
    pub(crate) fn new(answers: BTreeMap<u32, Outcome>) -> Ctx {
        Ctx {
            run: RefCell::new(Run {
                answers,
                made: Vec::new(),
            }),
        }
    }

    /// Asks for an effect of `kind`, which the workload's spec binds, with
    /// `body`, and waits for its answer. The request goes out when the call
    /// next waits or ends, and cannot be taken back.
    pub fn ask(&self, kind: &str, body: Vec<u8>) -> Answer<'_> {
        let mut run = self.run.borrow_mut();
        let number = u32::try_from(run.made.len()).expect("fewer than 4 billion requests");
        run.made.push(Asked {
            kind: kind.to_owned(),
            body,
        });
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

    pub(crate) fn made(self) -> Vec<Asked> {
        self.run.into_inner().made
    }
}

/// The kind of the current time.
pub const NOW: &str = "felixd:time/now@0.1.0";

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

/// A digest of requests, to tell whether a call run again asks for the same
/// things.
pub(crate) fn digest(requests: &[Asked]) -> [u8; 32] {
    let mut hash = Sha256::new();
    for request in requests {
        hash.update((request.kind.len() as u64).to_be_bytes());
        hash.update(request.kind.as_bytes());
        hash.update((request.body.len() as u64).to_be_bytes());
        hash.update(&request.body);
    }
    hash.finalize().into()
}
