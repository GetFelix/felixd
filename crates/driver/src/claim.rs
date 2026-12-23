//! Claims: a lease per resource or per host, fenced by an epoch.
//!
//! A claim is a conditional write on "absent" to the key in a lease cache, so
//! it wins only once the broker counts the last holder's lease as gone. The
//! winner takes the next epoch for the key from an epochs cache, also
//! conditionally, and writes it into the lease. The epoch is the claim's
//! fencing token: every claim's is above every earlier one's, it stays the
//! same for the whole hold, and it outlives the lease cache. A target that
//! refuses a token below the highest it has seen for the resource is what
//! stops a holder that lost its claim without knowing.
//!
//! The holder renews at a third of the TTL at the version it last wrote. A
//! refused renewal means the claim is lost. Renewals that do not land for two
//! thirds of a TTL put it in doubt: another holder cannot have it yet, but
//! may soon. What a driver does then is its own rule; for a VM, it keeps the
//! VM running and stops starting anything new (docs/driver-workloads.md,
//! "Losing the lease on a host").
//!
//! The lease and epoch formats are felixd's own ([`felixd_core::lease`]).

use std::future::Future;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use anyhow::{Context, Result};
use bytes::Bytes;
use felix_client::{
    BrokerError, CacheCondition, CacheConditionResult, Client, ErrorCode, LeaseToken,
    VersionedValue,
};
use felixd_core::lease::{self as rules, Lease, LeaseTiming};
use tokio::sync::watch;
use tokio::time::{Duration, Instant};

/// How soon a renewal that failed with an error is tried again.
const RETRY_RENEWAL: Duration = Duration::from_millis(250);

/// The highest floor [`Claimer::raise`] takes. Claims take epochs one at a
/// time, so no honest counter gets near it, and a counter raised to it still
/// has the rest of the range for claims.
pub const MAX_FLOOR: u64 = 1 << 48;

/// The cache calls a claim makes, so the rules here are tested without a
/// broker.
pub trait Store: Send + Sync {
    fn get(
        &self,
        cache: &str,
        key: &str,
    ) -> impl Future<Output = Result<Option<VersionedValue>>> + Send;

    fn put_if(
        &self,
        cache: &str,
        key: &str,
        value: Bytes,
        ttl_ms: Option<u64>,
        condition: CacheCondition,
    ) -> impl Future<Output = Result<CacheConditionResult>> + Send;

    /// [`Store::put_if`], asking for a lease token if the write applies.
    fn put_if_lease(
        &self,
        cache: &str,
        key: &str,
        value: Bytes,
        ttl_ms: Option<u64>,
        condition: CacheCondition,
    ) -> impl Future<Output = Result<(CacheConditionResult, Option<LeaseToken>)>> + Send;

    fn delete_if(
        &self,
        cache: &str,
        key: &str,
        version: u64,
    ) -> impl Future<Output = Result<CacheConditionResult>> + Send;
}

/// A [`Store`] on a Felix client, in one tenant's namespace.
#[derive(Clone)]
pub struct Felix {
    pub client: Arc<Client>,
    pub tenant: String,
    pub namespace: String,
}

impl Store for Felix {
    async fn get(&self, cache: &str, key: &str) -> Result<Option<VersionedValue>> {
        self.client
            .cache_get_versioned(&self.tenant, &self.namespace, cache, key)
            .await
    }

    async fn put_if(
        &self,
        cache: &str,
        key: &str,
        value: Bytes,
        ttl_ms: Option<u64>,
        condition: CacheCondition,
    ) -> Result<CacheConditionResult> {
        self.client
            .cache_put_if(
                &self.tenant,
                &self.namespace,
                cache,
                key,
                value,
                ttl_ms,
                condition,
            )
            .await
    }

    async fn put_if_lease(
        &self,
        cache: &str,
        key: &str,
        value: Bytes,
        ttl_ms: Option<u64>,
        condition: CacheCondition,
    ) -> Result<(CacheConditionResult, Option<LeaseToken>)> {
        let leased = self
            .client
            .cache_put_if_lease(
                &self.tenant,
                &self.namespace,
                cache,
                key,
                value.clone(),
                ttl_ms,
                condition,
            )
            .await;
        match leased {
            Ok(written) => {
                if let Some(reason) = &written.token_refused {
                    tracing::warn!(%cache, %key, %reason, "claimed without a lease token");
                }
                return Ok((written.result, written.token));
            }
            // A refused mint writes nothing: write without asking, and the
            // holder writes with its own token.
            Err(error) if mints_none(&error) => {
                if !NO_TOKENS_SAID.swap(true, Ordering::Relaxed) {
                    tracing::warn!(%cache, error = %format!("{error:#}"), "no lease token for this cache; claims hold without one, and the holder writes with its own token");
                }
            }
            Err(error) => return Err(error),
        }
        let written = self.put_if(cache, key, value, ttl_ms, condition).await?;
        Ok((written, None))
    }

    async fn delete_if(
        &self,
        cache: &str,
        key: &str,
        version: u64,
    ) -> Result<CacheConditionResult> {
        self.client
            .cache_delete_if(&self.tenant, &self.namespace, cache, key, version)
            .await
    }
}

/// Whether a claim was already said to hold without a lease token.
static NO_TOKENS_SAID: AtomicBool = AtomicBool::new(false);

/// The brokers minted no lease token and wrote nothing: they mint none, or
/// the caller's grants hold no lease template naming the cache.
fn mints_none(error: &anyhow::Error) -> bool {
    error
        .chain()
        .filter_map(|e| e.downcast_ref::<BrokerError>())
        .any(|broker| broker.code == ErrorCode::Forbidden)
        || format!("{error:#}").contains("does not mint lease tokens")
        || format!("{error:#}").contains("no lease template")
}

/// Claims keys of one lease cache, with epochs from one epochs cache, for one
/// owner and one plugin.
pub struct Claimer<S> {
    pub store: S,
    /// Who claims: the driver's own id, written into each lease.
    pub owner: String,
    /// The prefix every key this claimer takes starts with: `<plugin>.` for
    /// resource claims, whose keys the plugin shapes; empty for host claims,
    /// whose keys end in the plugin instead.
    pub prefix: String,
    /// The lease cache, such as [`crate::DRIVER_LEASES`].
    pub leases: String,
    /// The epochs cache, such as [`crate::DRIVER_EPOCHS`].
    pub epochs: String,
    pub timing: LeaseTiming,
}

/// A claim this owner holds.
#[derive(Clone, Debug)]
pub struct Claim {
    pub key: String,
    /// The fencing token: above every earlier claim's on this key.
    pub epoch: u64,
    /// The lease's version, which the next renewal is conditional on.
    pub version: u64,
    /// The lease token the brokers minted for the last write, if any. It
    /// grants what the owner's lease templates name for this key.
    pub token: Option<LeaseToken>,
    /// When the last write that applied was sent.
    pub renewed: Instant,
}

/// Where a held claim stands.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum State {
    /// Renewed in time.
    Held,
    /// No renewal has landed for two thirds of a TTL: another holder cannot
    /// have the claim yet, but may soon.
    InDoubt,
    /// A renewal was refused: another holder may have the claim. Final.
    Lost,
}

impl<S: Store> Claimer<S> {
    /// Claims `key`, if no one holds it. `None` when someone does, or the
    /// claim was taken from under this one before it had an epoch.
    pub async fn claim(&self, key: &str) -> Result<Option<Claim>> {
        self.check(key)?;
        let sent = Instant::now();
        let won = self
            .store
            .put_if(
                &self.leases,
                key,
                Bytes::from(Lease::claim(&self.owner).encode()),
                Some(self.timing.ttl_millis()),
                CacheCondition::Absent,
            )
            .await?;
        let (true, Some(claimed)) = (won.applied, won.version) else {
            return Ok(None);
        };
        let held = self.take_epoch(key, claimed, sent).await;
        if !matches!(held, Ok(Some(_))) {
            let _ = self.store.delete_if(&self.leases, key, claimed).await;
        }
        held
    }

    /// Takes the next epoch for `key` and writes it into the lease at
    /// `claimed`. Both writes are conditional, so an owner frozen after
    /// winning, whose claim lapsed meanwhile, gets no epoch or no lease.
    async fn take_epoch(&self, key: &str, claimed: u64, sent: Instant) -> Result<Option<Claim>> {
        let (last, condition) = match self.store.get(&self.epochs, key).await? {
            Some(found) => (
                rules::decode_epoch(&found.value)
                    .with_context(|| format!("the epoch of {key} in {}", self.epochs))?,
                CacheCondition::Version(found.version),
            ),
            None => (0, CacheCondition::Absent),
        };
        let epoch = Lease::next_epoch(last, 0);
        let taken = self
            .store
            .put_if(
                &self.epochs,
                key,
                Bytes::from(rules::encode_epoch(epoch)),
                None,
                condition,
            )
            .await?;
        if !taken.applied {
            return Ok(None);
        }
        let (written, token) = self
            .store
            .put_if_lease(
                &self.leases,
                key,
                Bytes::from(Lease::held(&self.owner, epoch).encode()),
                Some(self.timing.ttl_millis()),
                CacheCondition::Version(claimed),
            )
            .await?;
        Ok(match (written.applied, written.version) {
            (true, Some(version)) => Some(Claim {
                key: key.to_owned(),
                epoch,
                version,
                token,
                renewed: sent,
            }),
            _ => None,
        })
    }

    /// Raises `key`'s counter to `floor`, the highest epoch a target says it
    /// has seen for the resource, so the next claim takes one above it.
    /// For when the epochs cache was lost and a target refuses every new
    /// claim. Only moves the counter forward, conditionally, and refuses a
    /// floor above [`MAX_FLOOR`], so a wrong or hostile one cannot use it up.
    /// `false` when another write got there first: read and try again.
    pub async fn raise(&self, key: &str, floor: u64) -> Result<bool> {
        self.check(key)?;
        anyhow::ensure!(
            floor <= MAX_FLOOR,
            "an epoch floor of {floor} for {key} is above {MAX_FLOOR}, more than claims could have used"
        );
        let (last, condition) = match self.store.get(&self.epochs, key).await? {
            Some(found) => (
                rules::decode_epoch(&found.value)
                    .with_context(|| format!("the epoch of {key} in {}", self.epochs))?,
                CacheCondition::Version(found.version),
            ),
            None => (0, CacheCondition::Absent),
        };
        if last >= floor {
            return Ok(true);
        }
        tracing::warn!(%key, last, floor, "raising the epoch counter to the floor a target reported");
        let raised = self
            .store
            .put_if(
                &self.epochs,
                key,
                Bytes::from(rules::encode_epoch(floor)),
                None,
                condition,
            )
            .await?;
        Ok(raised.applied)
    }

    fn check(&self, key: &str) -> Result<()> {
        anyhow::ensure!(
            key.starts_with(&self.prefix) && key.len() > self.prefix.len(),
            "claim key {key} does not start with {}",
            self.prefix
        );
        Ok(())
    }

    /// Renews `claim` at the version it holds. `false` when the renewal was
    /// refused: the claim is lost.
    pub async fn renew(&self, claim: &mut Claim) -> Result<bool> {
        let sent = Instant::now();
        let (written, token) = self
            .store
            .put_if_lease(
                &self.leases,
                &claim.key,
                Bytes::from(Lease::held(&self.owner, claim.epoch).encode()),
                Some(self.timing.ttl_millis()),
                CacheCondition::Version(claim.version),
            )
            .await?;
        match (written.applied, written.version) {
            (true, Some(version)) => {
                claim.version = version;
                if token.is_some() {
                    claim.token = token;
                }
                claim.renewed = sent;
                Ok(true)
            }
            _ => Ok(false),
        }
    }

    /// Gives `claim` up, so another owner may claim the key at once. A claim
    /// already lost is left alone.
    pub async fn release(&self, claim: Claim) -> Result<()> {
        self.store
            .delete_if(&self.leases, &claim.key, claim.version)
            .await?;
        Ok(())
    }

    /// Renews `claim` until it is lost or `stop` is set, telling `state`
    /// where it stands after each try, and returns the claim as last renewed
    /// with its final state, so the caller can [`release`](Self::release) a
    /// claim still held.
    pub async fn hold(
        &self,
        mut claim: Claim,
        state: &watch::Sender<State>,
        stop: &mut watch::Receiver<bool>,
    ) -> (Claim, State) {
        loop {
            let renew_at = claim.renewed + self.timing.renew_after();
            tokio::select! {
                () = tokio::time::sleep_until(renew_at) => {}
                _ = stop.wait_for(|stop| *stop) => return (claim, state.borrow().clone()),
            }
            loop {
                match self.renew(&mut claim).await {
                    Ok(true) => {
                        state.send_replace(State::Held);
                        break;
                    }
                    Ok(false) => {
                        state.send_replace(State::Lost);
                        return (claim, State::Lost);
                    }
                    Err(error) => {
                        if claim.renewed.elapsed() >= self.timing.stop_after() {
                            state.send_if_modified(|current| {
                                let doubt = *current == State::Held;
                                if doubt {
                                    tracing::warn!(key = %claim.key, error = %format!("{error:#}"), "renewals are not landing; the claim is in doubt");
                                    *current = State::InDoubt;
                                }
                                doubt
                            });
                        }
                        tokio::select! {
                            () = tokio::time::sleep(RETRY_RENEWAL) => {}
                            _ = stop.wait_for(|stop| *stop) => return (claim, state.borrow().clone()),
                        }
                    }
                }
            }
        }
    }
}

#[cfg(test)]
mod tests;
