//! Accounts kept by key, written with `felixd-sdk` (#458). A record keyed by
//! an account's name whose payload is a call, `{"Deposit":5}`,
//! `{"Withdraw":2}` or `"Balance"`, or a record with no key such as
//! `{"to":"alice","call":{"Deposit":5}}`, is answered under `out` with the
//! account's name as the key: `{"ok":<balance>}`, or `{"refused":...}` with
//! code 1 for a withdrawal of more than the balance, which changes nothing.
//! A deposit or withdrawal asks the executor for the time
//! (`felixd:time/now@0.1.0`, which the spec binds) and waits for it, and the
//! account keeps it as the time of its last change.

use felixd_sdk::{Ctx, Refused, Service};
use serde::{Deserialize, Serialize};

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

felixd_sdk::export_service!(Account, contract = "0.5", wit = "../../wit/0.5");
