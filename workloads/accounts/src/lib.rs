//! Accounts kept by key, written with `felixd-sdk` (#458): the example of
//! its first slice. A record keyed by an account's name whose payload is a
//! call, `{"Deposit":5}`, `{"Withdraw":2}` or `"Balance"`, or a record with no
//! key such as `{"to":"alice","call":{"Deposit":5}}`, is answered under `out`
//! with the account's name as the key and the balance after it. A withdrawal of more
//! than the balance is rejected with code 1 and changes nothing.
//!
//! What follows the account's type is the glue every service has until the
//! SDK exports it itself.

use std::cell::RefCell;

use felixd_sdk::{Refused, Service, Stepped, Workload};
use serde::{Deserialize, Serialize};

wit_bindgen::generate!({
    path: "../../wit/0.5",
    world: "workload",
});

use exports::felixd::workload::settings::{self, Setting};
use exports::felixd::workload::state;
use exports::felixd::workload::step::{
    self, Addressed, ErrorCode, Input, InputBody, Output, StepError,
};

#[used]
#[unsafe(link_section = "felixd.snapshot")]
static SNAPSHOT_LAYOUT: [u8; 25] = *br#"{"format":"felixd-sdk.1"}"#;

/// One account.
#[derive(Default, Serialize, Deserialize)]
pub struct Account {
    balance: u64,
    calls: u64,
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

    fn call(&mut self, _key: &str, call: Call) -> Result<u64, Refused> {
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
            Call::Balance => {}
        }
        self.calls += 1;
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

impl step::Guest for Accounts {
    fn step(input: Input) -> Result<Vec<Output>, StepError> {
        let InputBody::Record(record) = input.body else {
            return Err(StepError::Poison("accounts asks for no effects".to_owned()));
        };
        let stepped = WORKLOAD.with_borrow_mut(|w| w.step(record.key.as_deref(), &record.payload));
        match stepped {
            Stepped::Answer { key, payload } => Ok(vec![Output::Record(Addressed {
                name: "out".to_owned(),
                key: Some(key),
                payload,
            })]),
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
