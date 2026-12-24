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
//! refused renewal means the claim is lost, unless what moved the version was
//! an earlier renewal of its own whose answer was lost, which it finds by
//! reading the lease back. Renewals that do not land, or are not answered, for
//! two thirds of a TTL put it in doubt: another holder cannot have it yet, but
//! may from a whole TTL on. What a driver does then is its own rule; for a VM, it keeps the
//! VM running and stops starting anything new (docs/driver-workloads.md,
//! "Losing the lease on a host").
//!
//! The lease and epoch formats are felixd's own ([`felixd_core::lease`]).

use std::future::Future;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use anyhow::{Context, Result};
use bytes::Bytes;
use felix_client::{
    BrokerError, CacheCondition, CacheConditionResult, Client, ErrorCode, LeaseToken, TokenFuture,
    TokenProvider, VersionedValue,
};
use felixd_core::lease::{self as rules, Lease, LeaseTiming};
use tokio::sync::watch;
use tokio::time::{Duration, Instant};

/// How soon a renewal that failed with an error is tried again.
const RETRY_RENEWAL: Duration = Duration::from_millis(250);

/// How many times [`Claimer::release`] deletes again at the version it reads
/// back, when renewals of its own keep landing under it.
const RELEASE_TRIES: usize = 3;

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
                    tracing::warn!(%cache, %key, %reason, "no lease token minted");
                }
                return Ok((written.result, written.token));
            }
            // A refused mint writes nothing: write without asking. Whether a
            // claim may be held without a token is the claimer's to say.
            Err(error) if mints_none(&error) => {
                if !NO_TOKENS_SAID.swap(true, Ordering::Relaxed) {
                    tracing::warn!(%cache, error = %format!("{error:#}"), "the brokers mint no lease token for this cache");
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

/// Whether it was already said that a cache's claims get no lease token.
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
    pub tokens: Tokens,
}

/// Whether a claim needs a lease token.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Tokens {
    /// A claim the brokers mint no token for is given up, with an error. For a
    /// claim whose token is what its holder writes streams or cache entries
    /// with: without one those writes would go out under the driver's own
    /// grants, which a lost claim does not end.
    Required,
    /// Such a claim is held, with no [`Claim::token`]. Only its epoch fences
    /// it then, so every target it acts on must check that. For brokers
    /// without a lease key, as in development.
    Optional,
}

/// A claim this owner holds.
#[derive(Clone, Debug)]
pub struct Claim {
    pub key: String,
    /// The fencing token: above every earlier claim's on this key.
    pub epoch: u64,
    /// The lease's version, which the next renewal is conditional on.
    pub version: u64,
    /// The newest lease token the brokers minted for the claim, if any. It
    /// grants what the owner's lease templates name for this key, until the
    /// lease it was minted with would lapse. [`Claimer::hold`] keeps it fresh:
    /// clone it before, and give it to the Felix client that writes under the
    /// claim.
    pub token: Option<Arc<Minted>>,
    /// When the last write that applied was sent.
    pub renewed: Instant,
    /// When the first renewal since then whose outcome is unknown was sent. If
    /// one of them turns out to have landed, the claim counts as renewed from
    /// here, since it may have been the earliest.
    unconfirmed: Option<Instant>,
}

/// The newest lease token of a claim, shared by its holder and its renewals.
pub struct Minted(Mutex<LeaseToken>);

impl Minted {
    fn new(token: LeaseToken) -> Arc<Minted> {
        Arc::new(Minted(Mutex::new(token)))
    }

    fn set(&self, token: LeaseToken) {
        *self.0.lock().unwrap_or_else(|e| e.into_inner()) = token;
    }

    /// The token as last minted.
    pub fn latest(&self) -> LeaseToken {
        self.0.lock().unwrap_or_else(|e| e.into_inner()).clone()
    }
}

impl TokenProvider for Minted {
    fn token(&self) -> TokenFuture<'_> {
        let token = self.latest().token;
        Box::pin(async move { Ok(token) })
    }
}

/// Without the token, which must not reach a log.
impl std::fmt::Debug for Minted {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Minted")
            .field("expires_at", &self.latest().expires_at)
            .finish_non_exhaustive()
    }
}

/// Where a held claim stands.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum State {
    /// Renewed in time.
    Held,
    /// No renewal has landed for two thirds of a TTL: another holder cannot
    /// have the claim yet, but may from a whole TTL on. It lasts until a
    /// renewal lands or is refused, however long Felix is unreachable.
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
        match held {
            Ok(Some(claim)) if claim.token.is_none() && self.tokens == Tokens::Required => {
                let _ = self.release(claim).await;
                anyhow::bail!(
                    "the brokers minted no lease token for {key} in {}: they need a lease key, and \
                     this driver a lease template naming that cache",
                    self.leases
                )
            }
            Ok(Some(claim)) => Ok(Some(claim)),
            lost => {
                let _ = self.store.delete_if(&self.leases, key, claimed).await;
                lost
            }
        }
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
        anyhow::ensure!(
            last < u64::MAX,
            "the epochs of {key} in {} are used up",
            self.epochs
        );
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
                token: token.map(Minted::new),
                renewed: sent,
                unconfirmed: None,
            }),
            _ => None,
        })
    }

    /// Raises `key`'s counter to `floor`, the highest epoch a target says it
    /// has seen for the resource, so the next claim takes one above it.
    /// For when the epochs cache was lost and a target refuses every new
    /// claim. A target refuses a holder that was replaced in the same way, so
    /// [`renew`](Self::renew) first and raise only if the claim is still held.
    /// Only moves the counter forward, conditionally, and refuses a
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
        // A lease template expands the key into a stream name or a cache key,
        // so it may hold nothing that means more than itself there.
        anyhow::ensure!(
            key.bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.')),
            "claim key {key:?} holds something other than letters, digits, '-', '_' and '.'"
        );
        Ok(())
    }

    /// Renews `claim` at the version it holds. `false` when the renewal was
    /// refused: the claim is lost.
    pub async fn renew(&self, claim: &mut Claim) -> Result<bool> {
        let sent = Instant::now();
        let earlier_unknown = claim.unconfirmed.is_some();
        let first_unknown = *claim.unconfirmed.get_or_insert(sent);
        let ours = Lease::held(&self.owner, claim.epoch);
        let put = self
            .store
            .put_if_lease(
                &self.leases,
                &claim.key,
                Bytes::from(ours.encode()),
                Some(self.timing.ttl_millis()),
                CacheCondition::Version(claim.version),
            )
            .await;
        let error = match put {
            Ok((
                CacheConditionResult {
                    applied: true,
                    version: Some(version),
                },
                token,
            )) => {
                // The last token works until it expires, so a renewal without
                // a fresh one is not a lost claim. The next asks again.
                match (&claim.token, token) {
                    (Some(minted), Some(token)) => minted.set(token),
                    (None, Some(token)) => claim.token = Some(Minted::new(token)),
                    (_, None) => {}
                }
                claim.version = version;
                claim.renewed = sent;
                claim.unconfirmed = None;
                return Ok(true);
            }
            // Refused, and no earlier renewal can be what moved the version.
            Ok(_) if !earlier_unknown => return Ok(false),
            Ok(_) => None,
            Err(error) => Some(error),
        };
        // A renewal whose answer was lost may have been applied. Only this
        // claim writes its own epoch, so finding it at a newer version means
        // one landed.
        match self.store.get(&self.leases, &claim.key).await? {
            Some(found) if found.version == claim.version => match error {
                Some(error) => Err(error),
                None => Ok(false),
            },
            Some(found) if Lease::decode(&found.value).as_ref() == Ok(&ours) => {
                claim.version = found.version;
                claim.renewed = first_unknown;
                claim.unconfirmed = None;
                Ok(true)
            }
            _ => Ok(false),
        }
    }

    /// Gives `claim` up, so another owner may claim the key at once. A claim
    /// already lost is left alone.
    ///
    /// A renewal whose answer was lost, or that was under way when the holder
    /// stopped, may have moved the version past the one `claim` knows. When
    /// the lease read back is still this claim's own, it is deleted at the
    /// version found, rather than left for the next owner to wait out.
    pub async fn release(&self, claim: Claim) -> Result<()> {
        let ours = Lease::held(&self.owner, claim.epoch);
        let mut version = claim.version;
        for _ in 0..RELEASE_TRIES {
            let deleted = self
                .store
                .delete_if(&self.leases, &claim.key, version)
                .await?;
            if deleted.applied {
                return Ok(());
            }
            match self.store.get(&self.leases, &claim.key).await? {
                Some(found) if Lease::decode(&found.value).as_ref() == Ok(&ours) => {
                    version = found.version;
                }
                // Gone, or another owner's: nothing of this claim's is left.
                _ => return Ok(()),
            }
        }
        Ok(())
    }

    /// Renews `claim` until it is lost or `stop` is set or dropped, telling
    /// `state` where it stands, and returns the claim as last renewed with its
    /// final state, so the caller can [`release`](Self::release) a claim still
    /// held.
    pub async fn hold(
        &self,
        mut claim: Claim,
        state: &watch::Sender<State>,
        stop: &mut watch::Receiver<bool>,
    ) -> (Claim, State) {
        let mut next = claim.renewed + self.timing.renew_after();
        loop {
            tokio::select! {
                () = tokio::time::sleep_until(next) => {}
                _ = stop.wait_for(|stop| *stop) => return (claim, state.borrow().clone()),
            }
            match self.try_renew(&mut claim, state, stop).await {
                None => return (claim, state.borrow().clone()),
                Some(Ok(true)) => {
                    state.send_replace(State::Held);
                    next = claim.renewed + self.timing.renew_after();
                }
                Some(Ok(false)) => {
                    state.send_replace(State::Lost);
                    return (claim, State::Lost);
                }
                Some(Err(error)) => {
                    tracing::debug!(key = %claim.key, error = %format!("{error:#}"), "renewing the claim failed, retrying");
                    let now = Instant::now();
                    let doubt_at = claim.renewed + self.timing.stop_after();
                    next = now + RETRY_RENEWAL;
                    if doubt_at > now {
                        next = next.min(doubt_at);
                    }
                }
            }
        }
    }

    /// One renewal, telling `state` the moment the claim is in doubt, whether
    /// or not the renewal has been answered. One not answered for a TTL counts
    /// as failed. `None` when `stop` was set first.
    async fn try_renew(
        &self,
        claim: &mut Claim,
        state: &watch::Sender<State>,
        stop: &mut watch::Receiver<bool>,
    ) -> Option<Result<bool>> {
        let doubt_at = claim.renewed + self.timing.stop_after();
        let key = claim.key.clone();
        let renewing = tokio::time::timeout(self.timing.ttl, self.renew(claim));
        tokio::pin!(renewing);
        let mut doubted = false;
        loop {
            tokio::select! {
                // First, or a renewal that fails at once would never let it
                // be seen.
                biased;
                () = tokio::time::sleep_until(doubt_at), if !doubted => {
                    doubted = true;
                    let doubt = state.send_if_modified(|current| {
                        let held = *current == State::Held;
                        if held {
                            *current = State::InDoubt;
                        }
                        held
                    });
                    if doubt {
                        tracing::warn!(%key, "renewals are not landing; the claim is in doubt");
                    }
                }
                renewed = &mut renewing => {
                    return Some(renewed.unwrap_or_else(|_| {
                        Err(anyhow::anyhow!("no answer to the renewal in time"))
                    }));
                }
                _ = stop.wait_for(|stop| *stop) => return None,
            }
        }
    }
}

/// A held claim with a token, for other modules' tests.
#[cfg(test)]
pub(crate) fn held_for_tests(key: &str, epoch: u64, token: bool) -> Claim {
    Claim::for_tests(key, epoch, token)
}

#[cfg(any(test, feature = "test-util"))]
impl Claim {
    /// A claim on `key` at `epoch`, as if just claimed, for a plugin's tests
    /// of [`crate::actions::ActionLog`], [`crate::observed::Reporter`] and
    /// [`crate::reconcile::Resource`] without a broker. With `token`, it
    /// carries a lease token that no broker minted, which Felix refuses.
    /// Only with the `test-util` feature, which no release build turns on.
    pub fn for_tests(key: &str, epoch: u64, token: bool) -> Claim {
        Claim {
            key: key.to_owned(),
            epoch,
            version: 1,
            token: token.then(|| {
                Minted::new(LeaseToken {
                    token: "test".to_owned(),
                    expires_at: u64::MAX,
                })
            }),
            renewed: Instant::now(),
            unconfirmed: None,
        }
    }
}

#[cfg(test)]
mod tests;
