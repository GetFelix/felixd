//! The value in the `leases` cache, and the timing rules a holder follows.
//!
//! A claim takes its epoch from the `epochs` cache, one more than the larger
//! of the last epoch handed out and the epoch on the output stream's tail. The
//! counter makes epochs unique and growing; the output tail keeps them above
//! everything already written if the counter is ever lost. Owners stamp their
//! epoch on every output record, which is how a stale owner learns it has been
//! replaced.

use std::time::Duration;

use serde::{Deserialize, Serialize};

use crate::{DecodeError, codec};

/// The `leases` and `epochs` value formats this build writes and reads.
const LEASE_FORMAT: u32 = 1;
const EPOCH_FORMAT: u32 = 1;

/// How long a lease lives without renewal unless the agent is told otherwise.
pub const DEFAULT_TTL: Duration = Duration::from_secs(10);

/// What [`LeaseTiming::renewed_within`] allows past a renewal interval for
/// the renewal's round trip, watch delivery and clock skew.
pub const FRESH_SLACK: Duration = Duration::from_secs(1);

/// The shortest TTL an agent accepts. A holder stops a third of a TTL before
/// anyone else may claim, and that margin has to cover a renewal's round trip
/// to a busy broker and the scheduler's delay in waking the holder.
pub const MIN_TTL: Duration = Duration::from_secs(2);

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Lease {
    pub owner: String,
    /// The holder's epoch. The claim itself writes 0, since the epoch is
    /// taken only once the claim has won; the holder then rewrites the lease
    /// with its epoch before it runs anything.
    pub epoch: u64,
    /// Next input step the holder has already processed, carried on lease
    /// renewals so readers observe accurate lag even when steps emit no
    /// outputs and no snapshot is due yet. `None` before the holder has
    /// resumed, for driver claims, or from an older holder.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub step: Option<u64>,
}

impl Lease {
    /// The value `owner` writes to claim a workload.
    pub fn claim(owner: &str) -> Lease {
        Lease {
            owner: owner.to_owned(),
            epoch: 0,
            step: None,
        }
    }

    /// The value the holder at `epoch` writes once it has its epoch, and on
    /// every renewal.
    pub fn held(owner: &str, epoch: u64) -> Lease {
        Lease {
            owner: owner.to_owned(),
            epoch,
            step: None,
        }
    }

    /// Stamps the next unprocessed input step onto a held lease renewal.
    pub fn with_step(mut self, step: Option<u64>) -> Lease {
        self.step = step;
        self
    }

    /// Whether this lease belongs to `owner` at `epoch`, ignoring any
    /// heartbeat metadata (`step`) that may advance between renewals.
    pub fn same_hold(&self, owner: &str, epoch: u64) -> bool {
        self.owner == owner && self.epoch == epoch
    }

    /// The epoch for a new claim, given the last one handed out and the epoch
    /// of the last record on the output stream.
    pub fn next_epoch(last_handed_out: u64, output_tail: u64) -> u64 {
        last_handed_out.max(output_tail) + 1
    }

    pub fn encode(&self) -> Vec<u8> {
        codec::encode_json(LEASE_FORMAT, self)
    }

    pub fn decode(bytes: &[u8]) -> Result<Lease, DecodeError> {
        codec::decode_json(LEASE_FORMAT, bytes)
    }
}

/// The value in the `epochs` cache: the last epoch handed out.
pub fn encode_epoch(epoch: u64) -> Vec<u8> {
    codec::encode_json(EPOCH_FORMAT, &epoch)
}

pub fn decode_epoch(bytes: &[u8]) -> Result<u64, DecodeError> {
    codec::decode_json(EPOCH_FORMAT, bytes)
}

/// When a holder renews and when it gives up.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct LeaseTiming {
    pub ttl: Duration,
}

impl LeaseTiming {
    /// How long after its last successful renewal a holder renews again.
    pub fn renew_after(&self) -> Duration {
        self.ttl / 3
    }

    /// How long after it sent its last successful renewal a holder stops
    /// running the workload if it has not renewed since. Counted from the
    /// send, which is no later than the broker set the expiry, so the holder
    /// stops a third of a TTL before any other node can claim.
    pub fn stop_after(&self) -> Duration {
        self.ttl * 2 / 3
    }

    /// How recently a holder must have renewed its lease, or a node its
    /// `nodes` entry, for another node to count on it still being there.
    /// One renewal interval plus [`FRESH_SLACK`] for the renewal's round
    /// trip, watch delay and clock skew, and never less than half a TTL. It
    /// stays below the TTL, so a lease that has merely not expired never
    /// counts.
    pub fn renewed_within(&self) -> Duration {
        let wanted = (self.renew_after() + FRESH_SLACK).max(self.ttl / 2);
        wanted.min(self.ttl - self.ttl / 6)
    }

    /// Whether a lease last seen expiring at `expires_at_millis` (broker
    /// time) was renewed within [`Self::renewed_within`] of `now_millis`,
    /// judged by the time it has left. A lease that never expires (0) is not:
    /// nothing renews it.
    pub fn renewed_lately(&self, expires_at_millis: u64, now_millis: u64) -> bool {
        let left = expires_at_millis.saturating_sub(now_millis);
        let since = self.ttl.saturating_sub(self.renewed_within());
        expires_at_millis != 0 && u128::from(left) > since.as_millis()
    }

    /// How long a node waits before claiming a workload again after losing
    /// it `losses` times in a row (at least 1). It starts at a sixth of the
    /// TTL and doubles with each loss up to one TTL, scaled by `random` in
    /// `[0, 1)` to between half and all of that.
    ///
    /// Leases lapse together when Felix is slow, and claiming them all back
    /// at once makes it slower still. Spreading the claims out, and backing
    /// off further while losses repeat, lets the cluster recover.
    pub fn after_loss(&self, losses: u32, random: f64) -> Duration {
        let doublings = losses.saturating_sub(1).min(8);
        let wait = (self.ttl / 6 * (1u32 << doublings)).min(self.ttl);
        wait.mul_f64(0.5 + random.clamp(0.0, 1.0) / 2.0)
    }

    pub fn ttl_millis(&self) -> u64 {
        u64::try_from(self.ttl.as_millis()).unwrap_or(u64::MAX)
    }

    /// How long a node waits before trying to claim a lease it last saw
    /// expiring at `expires_at_millis` (broker time, 0 for never).
    ///
    /// This only decides when to try. A claim succeeds only once the broker
    /// counts the lease as gone, so a wrong clock here costs a refused claim,
    /// never a second owner. The wait is never longer than a TTL, so a node
    /// whose clock runs behind still tries, and a delete it missed is still
    /// noticed.
    pub fn claim_wait(&self, expires_at_millis: u64, now_millis: u64) -> Duration {
        match expires_at_millis {
            0 => self.ttl,
            at => Duration::from_millis(at.saturating_sub(now_millis)).min(self.ttl),
        }
    }
}

impl Default for LeaseTiming {
    fn default() -> Self {
        LeaseTiming { ttl: DEFAULT_TTL }
    }
}

#[cfg(test)]
mod tests;
