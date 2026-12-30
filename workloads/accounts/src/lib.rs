//! Accounts kept by key, written with `felixd-sdk` (#458). A record keyed by
//! an account's name whose payload is a call, `{"Deposit":5}`,
//! `{"Withdraw":2}` or `"Balance"`, or a record with no key such as
//! `{"to":"alice","call":{"Deposit":5}}`, is answered under `out` with the
//! account's name as the key: `{"ok":<balance>}`, or `{"refused":...}` with
//! code 1 for a withdrawal of more than the balance, which changes nothing.
//! A deposit or withdrawal asks the executor for the time
//! (`felixd:time/now@0.1.0`, which the spec binds) and waits for it, and the
//! account keeps it as the time of its last change.
//!
//! What follows the account's type is the glue every service has until the
//! SDK exports it itself.

use std::cell::RefCell;

use felixd_sdk::{Ctx, Out, Outcome, Refused, Service, Stepped, Workload};
use serde::{Deserialize, Serialize};

wit_bindgen::generate!({
    path: "../../wit/0.5",
    world: "workload",
});

use exports::felixd::workload::settings::{self, Setting};
use exports::felixd::workload::state;
use exports::felixd::workload::step::{
    self, Addressed, EffectRequest, ErrorCode, Input, InputBody, Output, StepError,
};

#[used]
#[unsafe(link_section = "felixd.snapshot")]
static SNAPSHOT_LAYOUT: [u8; 25] = *br#"{"format":"felixd-sdk.1"}"#;

/// One account.
#[derive(Default, Serialize, Deserialize)]
pub struct Account {
    balance: u64,
    /// When the balance last changed, in microseconds since the Unix epoch.
    changed: u64,
}

#[derive(Serialize, Deserialize)]
pub enum Call {
    Deposit(u64),
    Withdraw(u64),
    Balance,
}

impl Service for Account {
    type Call = Call;
    type Answer = u64;

    async fn call(&mut self, ctx: &Ctx, _key: &str, call: Call) -> Result<u64, Refused> {
        match call {
            Call::Deposit(amount) => {
                self.balance = self
                    .balance
                    .checked_add(amount)
                    .ok_or_else(|| Refused::new(2, "the balance would overflow"))?;
            }
            Call::Withdraw(amount) if amount > self.balance => {
                return Err(Refused::new(1, "not enough in the account"));
            }
            Call::Withdraw(amount) => self.balance -= amount,
            Call::Balance => return Ok(self.balance),
        }
        self.changed = ctx
            .now()
            .await
            .map_err(|_| Refused::new(3, "the time could not be had"))?;
        Ok(self.balance)
    }
}

thread_local! {
    static WORKLOAD: RefCell<Workload<Account>> = RefCell::new(Workload::default());
    static SNAPSHOT: RefCell<Vec<Vec<u8>>> = const { RefCell::new(Vec::new()) };
    /// The chunks a restore has been given, and how many it has.
    static RESTORING: RefCell<(Vec<Vec<u8>>, u32)> = const { RefCell::new((Vec::new(), 0)) };
}

struct Accounts;

impl settings::Guest for Accounts {
    fn configure(settings: Vec<Setting>) -> Result<(), String> {
        match settings.first() {
            None => Ok(()),
            Some(setting) => Err(format!("accounts takes no settings, not {}", setting.name)),
        }
    }
}

fn outcome(outcome: &step::Outcome) -> Outcome {
    match outcome {
        step::Outcome::Ok(bytes) => Outcome::Ok(bytes.clone()),
        step::Outcome::Error(error) => Outcome::Error {
            code: error.code,
            detail: error.detail.clone(),
        },
        step::Outcome::Timeout => Outcome::Timeout,
        step::Outcome::Unknown => Outcome::Unknown,
        step::Outcome::Backpressure => Outcome::Backpressure,
    }
}

fn output(out: Out) -> Output {
    match out {
        Out::Answer { name, key, payload } => Output::Record(Addressed {
            name,
            key: Some(key),
            payload,
        }),
        Out::Request(asked) => Output::Request(EffectRequest {
            kind: asked.kind,
            credential: None,
            target: None,
            key: None,
            body: asked.body,
        }),
    }
}

impl step::Guest for Accounts {
    fn step(input: Input) -> Result<Vec<Output>, StepError> {
        let stepped = WORKLOAD.with_borrow_mut(|w| match &input.body {
            InputBody::Record(record) => w.step(felixd_sdk::Input::Record {
                key: record.key.as_deref(),
                payload: &record.payload,
                publisher: record.publisher.as_deref(),
                appended: input.timestamp_micros,
            }),
            InputBody::Response(response) => w.step(felixd_sdk::Input::Response {
                input_offset: None,
                index: response.request.index,
                outcome: outcome(&response.outcome),
            }),
        });
        match stepped {
            Stepped::Outputs(outs) => Ok(outs.into_iter().map(output).collect()),
            Stepped::Rejected(Refused { code, detail }) => {
                Err(StepError::Reject(ErrorCode { code, detail }))
            }
            Stepped::Poison(reason) => Err(StepError::Poison(reason)),
        }
    }
}

impl state::Guest for Accounts {
    fn snapshot() -> u32 {
        let chunks = WORKLOAD.with_borrow_mut(Workload::snapshot);
        let count = chunks.len() as u32;
        SNAPSHOT.set(chunks);
        count
    }

    fn snapshot_chunk(index: u32) -> Vec<u8> {
        SNAPSHOT.with_borrow_mut(|chunks| std::mem::take(&mut chunks[index as usize]))
    }

    fn restore(chunks: u32) {
        RESTORING.set((Vec::new(), chunks));
        if chunks == 0 {
            WORKLOAD.set(Workload::default());
        }
    }

    fn restore_chunk(index: u32, chunk: Vec<u8>) {
        let done = RESTORING.with_borrow_mut(|(given, count)| {
            given.push(chunk);
            index + 1 == *count
        });
        if done {
            let (chunks, _) = RESTORING.take();
            let restored = Workload::restore(chunks.iter().map(Vec::as_slice))
                .unwrap_or_else(|e| panic!("the snapshot does not restore: {e}"));
            WORKLOAD.set(restored);
        }
    }

    fn inspect() -> String {
        WORKLOAD.with_borrow(Workload::inspect)
    }
}

export!(Accounts);
