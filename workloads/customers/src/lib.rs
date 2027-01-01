//! One instance per customer, written with `felixd-sdk` on contract 0.8 (#458).
//!
//! A `Process { item, delay_ms }` call asks the bound `slow` service, sleeps
//! durably for `delay_ms` milliseconds via the workload's `#456` alarm, records
//! the result in that customer's state, and answers with a [`Receipt`]. A
//! `Status` call returns the customer's current receipt without waiting.
//!
//! Supports optional multi-workload key sharding via `--set shard=N --set shards=M`.

use felixd_sdk::{Ctx, Outcome, Refused, Service};
use serde::{Deserialize, Serialize};

/// One customer's durable state.
#[derive(Default, Serialize, Deserialize)]
pub struct Customer {
    processed: u64,
    last_receipt: String,
    last_woke_at: u64,
}

#[derive(Serialize, Deserialize)]
pub enum Call {
    /// Asks the bound `slow` service with `<key>:<item>`, sleeps for
    /// `delay_ms` milliseconds, updates the customer's state, and returns a
    /// receipt.
    Process { item: String, delay_ms: u64 },
    /// Returns the customer's latest receipt without waiting.
    Status,
}

#[derive(Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Receipt {
    pub count: u64,
    pub result: String,
    pub woke_at: u64,
}

impl Service for Customer {
    type Call = Call;
    type Answer = Receipt;

    async fn call(&mut self, ctx: &Ctx, key: &str, call: Call) -> Result<Receipt, Refused> {
        match call {
            Call::Status => Ok(Receipt {
                count: self.processed,
                result: self.last_receipt.clone(),
                woke_at: self.last_woke_at,
            }),
            Call::Process { item, delay_ms } => {
                let result = match ctx.ask("slow", format!("{key}:{item}").into_bytes()).await {
                    Outcome::Ok(bytes) => String::from_utf8(bytes)
                        .map_err(|_| Refused::new(1, "slow service returned non-UTF-8"))?,
                    Outcome::Unknown => {
                        return Err(Refused::unknown("slow service outcome unknown"));
                    }
                    other => {
                        return Err(Refused::new(1, format!("slow service failed: {other:?}")));
                    }
                };
                let woke_at = ctx
                    .sleep(delay_ms.saturating_mul(1_000))
                    .await
                    .map_err(|_| Refused::new(2, "clock unavailable"))?;
                self.processed += 1;
                self.last_receipt = result.clone();
                self.last_woke_at = woke_at;
                Ok(Receipt {
                    count: self.processed,
                    result,
                    woke_at,
                })
            }
        }
    }
}

felixd_sdk::export_service!(Customer, wit = "../../wit/0.8");
