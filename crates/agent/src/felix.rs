//! The Felix calls felixd makes, on one client.

use std::future::Future;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use anyhow::{Context, Result, bail};
use bytes::Bytes;
use felix_client::{
    AckMode, BrokerError, CacheCondition, CacheConditionResult, Client, ClientConfig,
    ConditionalTrim, ConditionalWrite, CursorErrorReason, ErrorCode, ReconnectPolicy, RetryClass,
    StartPosition, StreamRecord, SubscribeCursorError, TokenProvider, VersionedValue,
};

use felixd_core::names;

use crate::lease::{Leased, Minted};

use crate::settings::Settings;

mod gaps;
mod limit;

use gaps::Gaps;
pub use limit::TooLarge;
use limit::Wire;

/// Reads of a stream page by page stay this small so one reply stays small.
const PAGE_RECORDS: u32 = 256;

/// How long a stream or cache the control plane just created may take to be
/// served by the broker.
const READY_WITHIN: Duration = Duration::from_secs(20);

/// How long a write whose answer was lost, or that a broker asked to have
/// sent again, is read back and sent again, as when a shard's leader moves.
pub(crate) const RESEND_WITHIN: Duration = READY_WITHIN;

/// The pause before such a write is read back and sent again.
pub(crate) const RESEND_PAUSE: Duration = Duration::from_millis(200);

/// How long a node writes leases without asking for lease tokens after the
/// brokers would not mint one, before it asks again. A broker given the lease
/// key, or a role given the templates by `felixd init`, is then picked up
/// without a restart.
const LEASE_TOKENS_ASKED_AGAIN_AFTER: Duration = Duration::from_secs(600);

/// A connection to Felix, scoped to one tenant and namespace, and that
/// namespace's system namespace for system streams. All streams here have a
/// single shard.
#[derive(Clone)]
pub struct Felix {
    client: Arc<Client>,
    tenant: String,
    namespace: String,
    /// The largest frame the client reads, which is what Felix's brokers
    /// accept by default. A value that would not fit is refused before it is
    /// sent; see [`limit`].
    frame_bytes: usize,
    /// Whether lease writes ask for lease tokens, shared by every clone.
    lease_tokens: Arc<LeaseTokens>,
    /// Set on the handle a holder writes with ([`Felix::holding`]).
    holder: Option<Holder>,
    /// The empty stretches reads have met, shared by every clone.
    gaps: Arc<Gaps>,
}

/// A holder's own identity: the client that authenticates with its lease
/// token, and the streams it is for.
#[derive(Clone)]
struct Holder {
    /// The held workload's streams ([`names::held_streams`]), in the workload
    /// namespace.
    streams: [String; 7],
    /// The newest token the holder's renewals were given.
    tokens: Arc<Minted>,
    /// The client its writes go through, and when the token it opened its
    /// streams with expires.
    client: Arc<tokio::sync::Mutex<(Arc<Client>, u64)>>,
}

/// How long before the token a holder's client opened its streams with
/// expires that the client is replaced by one opened with the newest token.
/// The Felix client moves a stream to a newer token itself, but only when a
/// request comes and at most every five seconds, and a write forwarded with
/// an expired token is refused; a stream left idle ends two seconds after
/// its token expires. Opening a client with the newest token before each
/// write that needs it covers both.
const REOPEN_WITHIN_SECS: u64 = 6;

/// When the brokers last would not mint a lease token, if they would not.
#[derive(Default)]
struct LeaseTokens {
    /// Milliseconds since `since` from which lease writes ask for tokens
    /// again. At or before now: they ask.
    off_until_ms: AtomicU64,
    since: std::sync::OnceLock<Instant>,
}

impl LeaseTokens {
    fn now_ms(&self) -> u64 {
        let since = *self.since.get_or_init(Instant::now);
        u64::try_from(since.elapsed().as_millis())
            .unwrap_or(u64::MAX)
            .max(1)
    }

    fn asked(&self) -> bool {
        self.off_until_ms.load(Ordering::Relaxed) <= self.now_ms()
    }

    /// Stops asking for a while. `true` the first time in a row, so the
    /// reason is logged once rather than on every claim.
    fn turn_off(&self) -> bool {
        let now = self.now_ms();
        let until = now.saturating_add(
            u64::try_from(LEASE_TOKENS_ASKED_AGAIN_AFTER.as_millis()).unwrap_or(u64::MAX),
        );
        self.off_until_ms.swap(until, Ordering::Relaxed) <= now
    }
}

pub use felix_client::{ClusterSubscription as Subscription, Event};

/// What [`Felix::cache_lookup`] found.
#[derive(Debug, PartialEq, Eq)]
pub enum Lookup {
    /// The broker does not know the cache, right now.
    NoCache,
    /// The value under the key, if any.
    Value(Option<Bytes>),
}

impl Felix {
    /// The namespace this handle's workload streams are in.
    pub fn namespace(&self) -> &str {
        &self.namespace
    }

    pub async fn connect(settings: &Settings) -> Result<Felix> {
        names::validate_namespace(&settings.namespace)?;
        let quinn = crate::tls::broker_quic_config(
            settings.ca_file.as_deref(),
            settings.client_cert.as_ref(),
        )?;
        let config = ClientConfig {
            auth_tenant_id: Some(settings.tenant.clone()),
            // The provider is asked on every stream open, so a rotated token
            // file is used by the next stream and by every reconnect.
            token_provider: Some(Arc::new(settings.token.clone())),
            // Time-based snapshot points come from input append times.
            timestamps: true,
            // A step is given its record's publisher. Reads return it once the
            // broker has stored one; the flag also asks for it on live events,
            // so a live step and a replay see the same value.
            publishers: true,
            // A step on an external stream is given its record's key (such as
            // an MQTT topic) from RecordHeaders on both live events and reads,
            // so a live step and a replay see the same key.
            record_headers: true,
            ..ClientConfig::optimized_defaults(quinn)
        };
        let frame_bytes = config.max_frame_bytes;
        let client = Client::connect_seeds(
            &settings.brokers,
            &settings.server_name,
            config,
            ReconnectPolicy::default(),
        )
        .await
        .context("connect to Felix")?;
        Ok(Felix {
            client: Arc::new(client),
            tenant: settings.tenant.clone(),
            namespace: settings.namespace.clone(),
            frame_bytes,
            lease_tokens: Arc::default(),
            gaps: Arc::default(),
            holder: None,
        })
    }

    /// The same connection, for namespace `namespace` and its system
    /// namespace: where one admission decides for several (0036), its
    /// decisions are read, and the specs it accepts written, in another
    /// namespace than the node's. Its token's rights decide what it may do
    /// there.
    pub fn beside(&self, namespace: &str) -> Result<Felix> {
        names::validate_namespace(namespace)?;
        Ok(Felix {
            namespace: namespace.to_owned(),
            holder: None,
            ..self.clone()
        })
    }

    /// The handle `workload`'s holder writes with: publishes to the
    /// workload's own streams authenticate with the lease token `tokens`
    /// gives, and everything else goes on as on this handle. Opens a stream
    /// with the token before returning, so a token the brokers refuse fails
    /// here.
    pub(crate) async fn holding(&self, workload: &str, tokens: Arc<Minted>) -> Result<Felix> {
        let expires_at = tokens.expires_at();
        let client = self.identity(&tokens).await?;
        Ok(Felix {
            holder: Some(Holder {
                streams: names::held_streams(workload),
                tokens,
                client: Arc::new(tokio::sync::Mutex::new((client, expires_at))),
            }),
            ..self.clone()
        })
    }

    /// A client acting as the lease token's identity over this handle's
    /// connections. It opens its streams before returning.
    async fn identity(&self, tokens: &Arc<Minted>) -> Result<Arc<Client>> {
        let provider: Arc<dyn TokenProvider> = tokens.clone();
        let client = self
            .client
            .with_identity(self.tenant.clone(), provider)
            .await
            .context("open streams with the lease token")?;
        Ok(Arc::new(client))
    }

    /// The client that publishes to `stream` in `namespace`: the holder's own
    /// for its workload's streams, else the node's. The holder's is first
    /// opened again with the newest token when the one it holds is within
    /// [`REOPEN_WITHIN_SECS`] of expiring; if that fails, the old one is
    /// used and the write's own error says why.
    async fn publisher(&self, namespace: &str, stream: &str) -> Arc<Client> {
        let Some(holder) = &self.holder else {
            return self.client.clone();
        };
        if namespace != self.namespace || !holder.streams.iter().any(|s| s == stream) {
            return self.client.clone();
        }
        let mut current = holder.client.lock().await;
        let newest = holder.tokens.expires_at();
        if reopen(current.1, newest, unix_secs()) {
            match self.identity(&holder.tokens).await {
                Ok(client) => *current = (client, newest),
                Err(error) => {
                    tracing::warn!(stream, error = %format!("{error:#}"), "could not open streams with the newest lease token; writing with the previous one");
                }
            }
        }
        current.0.clone()
    }

    /// Fails with [`TooLarge`] if `payloads` would not fit in one request.
    fn fits(
        &self,
        wire: Wire,
        namespace: &str,
        target: &str,
        key: &str,
        payloads: impl IntoIterator<Item = usize>,
        what: impl FnOnce() -> String,
    ) -> Result<()> {
        let names = self.tenant.len() + namespace.len() + target.len() + key.len();
        limit::check(self.frame_bytes, wire, names, payloads, what)?;
        Ok(())
    }

    fn cache_value_fits(&self, cache: &str, key: &str, value: &Bytes) -> Result<()> {
        self.fits(
            Wire::Json,
            &self.namespace,
            cache,
            key,
            [value.len()],
            || format!("the value for key `{key}` in cache `{cache}`"),
        )
    }

    pub async fn cache_get(&self, cache: &str, key: &str) -> Result<Option<Bytes>> {
        until_ready(|| {
            self.client
                .cache_get(&self.tenant, &self.namespace, cache, key)
        })
        .await
    }

    pub async fn cache_put(&self, cache: &str, key: &str, value: Bytes) -> Result<()> {
        self.cache_value_fits(cache, key, &value)?;
        until(resendable, || {
            self.client.cache_put(
                &self.tenant,
                &self.namespace,
                cache,
                key,
                value.clone(),
                None,
            )
        })
        .await
    }

    /// Stores `value` under `key` until `ttl_ms` passes without another put.
    pub async fn cache_put_ttl(
        &self,
        cache: &str,
        key: &str,
        value: Bytes,
        ttl_ms: u64,
    ) -> Result<()> {
        self.cache_value_fits(cache, key, &value)?;
        until(resendable, || {
            self.client.cache_put(
                &self.tenant,
                &self.namespace,
                cache,
                key,
                value.clone(),
                Some(ttl_ms),
            )
        })
        .await
    }

    pub async fn cache_delete(&self, cache: &str, key: &str) -> Result<()> {
        until(resendable, || {
            self.client
                .cache_delete(&self.tenant, &self.namespace, cache, key)
        })
        .await?;
        Ok(())
    }

    /// The value under `key` and its version.
    pub async fn cache_get_versioned(
        &self,
        cache: &str,
        key: &str,
    ) -> Result<Option<VersionedValue>> {
        until_ready(|| {
            self.client
                .cache_get_versioned(&self.tenant, &self.namespace, cache, key)
        })
        .await
    }

    /// Stores `value` only if the key's entry meets `condition`. An expired
    /// entry counts as absent.
    ///
    /// Not retried: a resend of a put that was applied would be refused by
    /// its own version and look like someone else's write.
    pub async fn cache_put_if(
        &self,
        cache: &str,
        key: &str,
        value: Bytes,
        ttl_ms: Option<u64>,
        condition: CacheCondition,
    ) -> Result<CacheConditionResult> {
        self.cache_value_fits(cache, key, &value)?;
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

    /// [`Self::cache_put_if`], asking for a lease token if the write applies
    /// ([`Leased`]). Not retried either.
    ///
    /// When the brokers do not mint lease tokens (no lease key), or refuse
    /// this node one (its role holds no lease template, as before
    /// `felixd init` granted them), nothing was written: the put is sent
    /// again without asking, and puts stop asking for a while
    /// ([`LEASE_TOKENS_ASKED_AGAIN_AFTER`]). The node's own token still lets
    /// it write every workload stream, so it carries on as before.
    pub(crate) async fn cache_put_if_lease(
        &self,
        cache: &str,
        key: &str,
        value: Bytes,
        ttl_ms: Option<u64>,
        condition: CacheCondition,
    ) -> Result<Leased> {
        if self.lease_tokens.asked() {
            self.cache_value_fits(cache, key, &value)?;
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
                Ok(write) => {
                    return Ok(Leased {
                        result: write.result,
                        token: write.token,
                        refused: write.token_refused,
                    });
                }
                Err(error) if mints_none(&error) => {
                    if self.lease_tokens.turn_off() {
                        tracing::info!(error = %format!("{error:#}"), "the brokers mint no lease tokens; holders write with the node's own token");
                    }
                }
                Err(error) if mint_refused(&error) => {
                    if self.lease_tokens.turn_off() {
                        tracing::warn!(error = %format!("{error:#}"), "the brokers refused this node a lease token; holders write with the node's own token. `felixd init` grants the lease templates");
                    }
                }
                Err(error) => return Err(error),
            }
        }
        let result = self
            .cache_put_if(cache, key, value, ttl_ms, condition)
            .await?;
        Ok(Leased::plain(result))
    }

    /// Removes `key` only if its version is `version`. Not retried, like
    /// [`Self::cache_put_if`].
    pub async fn cache_delete_if(
        &self,
        cache: &str,
        key: &str,
        version: u64,
    ) -> Result<CacheConditionResult> {
        self.client
            .cache_delete_if(&self.tenant, &self.namespace, cache, key, version)
            .await
    }

    /// The namespace `stream` lives in: system streams are apart from the
    /// workload streams ([`names::namespace_of`]).
    fn namespace_of(&self, stream: &str) -> String {
        names::namespace_of(&self.namespace, stream)
    }

    /// Publishes one record and waits until it is acknowledged.
    ///
    /// Sized as a raw binary frame. A broker without binary acks takes JSON,
    /// which is a third larger, so there the broker's refusal can still come.
    pub async fn publish(&self, stream: &str, payload: Vec<u8>) -> Result<()> {
        let namespace = self.namespace_of(stream);
        self.fits(
            Wire::Binary,
            &namespace,
            stream,
            "",
            [payload.len()],
            || format!("the record for stream `{stream}`"),
        )?;
        let client = self.publisher(&namespace, stream).await;
        until_ready(|| {
            client.publish(
                &self.tenant,
                &namespace,
                stream,
                payload.clone(),
                AckMode::PerMessage,
            )
        })
        .await?;
        Ok(())
    }

    /// Appends `payloads` only if the stream's next offset is `expected`.
    pub async fn publish_if(
        &self,
        stream: &str,
        payloads: Vec<Vec<u8>>,
        expected: u64,
    ) -> Result<ConditionalWrite> {
        let namespace = self.namespace_of(stream);
        self.fits(
            Wire::Json,
            &namespace,
            stream,
            "",
            payloads.iter().map(Vec::len),
            || match payloads.len() {
                1 => format!("the record for stream `{stream}`"),
                n => format!("a batch of {n} records for stream `{stream}`"),
            },
        )?;
        self.publisher(&namespace, stream)
            .await
            .publish_if(&self.tenant, &namespace, stream, None, payloads, expected)
            .await
    }

    /// As [`Self::publish_if`], waiting out a stream the brokers do not serve
    /// yet. A writer that asked the tail with a read ([`Self::tail`]) can
    /// find the shard still opening for writes, as on a stream the control
    /// plane has just created: the read is answered and the write refused
    /// with "still opening the shard". That refusal, like "not found", says
    /// nothing was written, so sending the same write again is safe.
    pub async fn publish_if_ready(
        &self,
        stream: &str,
        payloads: Vec<Vec<u8>>,
        expected: u64,
    ) -> Result<ConditionalWrite> {
        until_ready(|| self.publish_if(stream, payloads.clone(), expected)).await
    }

    /// Hides the records of `stream` below `before`, if its next offset is
    /// exactly `expected`. The trim is a record of its own at `expected`.
    ///
    /// Not retried: a refused tail is an answer, and a trim that timed out
    /// may have landed.
    pub async fn trim_before(
        &self,
        stream: &str,
        before: u64,
        expected: u64,
    ) -> Result<ConditionalTrim> {
        self.client
            .trim_before(
                &self.tenant,
                &self.namespace_of(stream),
                stream,
                0,
                before,
                expected,
                None,
            )
            .await
    }

    /// The stream's next offset, asked with a read past the end, which the
    /// read grant allows and which writes nothing.
    ///
    /// A principal that may publish to the stream but not read it, as a
    /// submitter on `sys.intake`, is refused the read; for it this asks
    /// instead for a conditional write at an offset no stream reaches, and
    /// the refusal carries the tail. A Felix before 0.8.0-preview.4 stores a
    /// refused conditional write on a Raft shard as a blank, so there that
    /// probe takes an offset and refuses the owner's next append once.
    pub async fn tail(&self, stream: &str) -> Result<u64> {
        let tail = match self.read_tail(stream).await {
            Err(error) if forbidden(&error) => self.probe_tail(stream).await,
            tail => tail,
        }?;
        self.gaps.seen_tail(stream, tail);
        Ok(tail)
    }

    /// The stream's next offset from a refused conditional write. See
    /// [`Self::tail`].
    async fn probe_tail(&self, stream: &str) -> Result<u64> {
        let probe = self
            .publish_if_ready(stream, vec![vec![0]], u64::MAX)
            .await?;
        match probe {
            ConditionalWrite::Refused { tail } => Ok(tail),
            ConditionalWrite::Written { offset } => {
                bail!("probe write to {stream} landed at offset {offset}")
            }
        }
    }

    /// The oldest offset a read of `stream` may start at: past any head Felix
    /// has trimmed, else 0. A stream that starts past 0 without a trim, as on
    /// Felix 0.8, reads from 0 as before.
    pub async fn oldest_held(&self, stream: &str) -> Result<u64> {
        let tail = self.read_tail(stream).await?;
        if tail == 0 {
            return Ok(0);
        }
        match self.read_page(stream, 0, tail).await {
            Ok(_) => Ok(0),
            Err(error) => match Trimmed::of(&error) {
                Some(trimmed) => Ok(trimmed.oldest),
                None => Err(error),
            },
        }
    }

    /// The stream's next offset, asked with a read so that the read grant is
    /// enough. A read past the end is refused with the leading broker's log
    /// tail, which counts every committed record, so it is never below what
    /// a reader has already been given.
    pub async fn read_tail(&self, stream: &str) -> Result<u64> {
        let namespace = self.namespace_of(stream);
        self.read_tail_while(not_ready, &namespace, stream).await
    }

    /// As [`Self::read_tail`], `None` for a stream the broker does not know.
    /// That is not waited out: a caller asking this expects the stream may
    /// never exist.
    pub(crate) async fn read_tail_if_exists(&self, stream: &str) -> Result<Option<u64>> {
        let namespace = self.namespace_of(stream);
        self.tail_in(&namespace, stream).await
    }

    /// The next offset of a stream that may never have been made, such as the
    /// archive of a workload that keeps none: `None` when no broker serves
    /// it. A lone broker answers that it knows no such stream, and one of a
    /// cluster that its shard has no owner, which it also answers for a
    /// stream between owners, so `None` can mean either. Nothing is waited
    /// out here beyond the client's own tries.
    pub(crate) async fn tail_if_served(&self, stream: &str) -> Result<Option<u64>> {
        let namespace = self.namespace_of(stream);
        match self.read_tail_while(|_| false, &namespace, stream).await {
            Ok(tail) => Ok(Some(tail)),
            Err(error) if not_ready(&error) => Ok(None),
            Err(error) => Err(error),
        }
    }

    async fn tail_in(&self, namespace: &str, stream: &str) -> Result<Option<u64>> {
        match self.read_tail_while(unavailable, namespace, stream).await {
            Ok(tail) => Ok(Some(tail)),
            Err(error) if not_found(&error) => Ok(None),
            Err(error) => Err(error),
        }
    }

    async fn read_tail_while(
        &self,
        retry: fn(&anyhow::Error) -> bool,
        namespace: &str,
        stream: &str,
    ) -> Result<u64> {
        let read = until(retry, || {
            self.client
                .read(&self.tenant, namespace, stream, 0, u64::MAX, None, 1)
        })
        .await;
        match read {
            Err(error) => match error.downcast_ref::<SubscribeCursorError>() {
                Some(refused) if matches!(refused.reason, CursorErrorReason::InFuture) => {
                    Ok(refused.available)
                }
                _ => Err(error),
            },
            Ok(page) => bail!(
                "reading {stream} past its end answered with a page to {}",
                page.next_offset
            ),
        }
    }

    /// The records at offsets `from..end`, in order. Offsets that hold no
    /// event, such as a new leader's first record, are absent.
    pub async fn read_range(&self, stream: &str, from: u64, end: u64) -> Result<Vec<StreamRecord>> {
        let mut records = Vec::new();
        let mut next = from;
        while next < end {
            let (page, after) = self.read_page(stream, next, end).await?;
            records.extend(page);
            next = after;
        }
        Ok(records)
    }

    /// One page of the records at offsets `from..end`, and the offset the
    /// next page starts at, which is past `from`. `from` must be below `end`.
    pub async fn read_page(
        &self,
        stream: &str,
        from: u64,
        end: u64,
    ) -> Result<(Vec<StreamRecord>, u64)> {
        advancing(stream, from, || self.read_one_page(stream, from, end)).await
    }

    async fn read_one_page(
        &self,
        stream: &str,
        from: u64,
        end: u64,
    ) -> Result<(Vec<StreamRecord>, u64)> {
        if let Some(oldest) = crate::faults::trimmed_below(stream, from) {
            return Err(Trimmed {
                stream: stream.to_owned(),
                requested: from,
                oldest,
            }
            .into());
        }
        let page = self
            .client
            .read(
                &self.tenant,
                &self.namespace_of(stream),
                stream,
                0,
                from,
                Some(end),
                PAGE_RECORDS,
            )
            .await
            .map_err(|error| trimmed_from(error, stream))?;
        Ok((page.records, page.next_offset))
    }

    /// The records at `from..end` for a reader walking back from a tail.
    /// When Felix has trimmed below `end`, it reads from the oldest offset
    /// still held instead, and says the walk ends there, so a reader that
    /// only needs records above a trim point never asks for one below it.
    pub(crate) async fn read_back(
        &self,
        stream: &str,
        from: u64,
        end: u64,
    ) -> Result<(Vec<StreamRecord>, bool)> {
        // What is left once the empty stretch below `end` is crossed.
        let known = self.gaps.below(stream, end);
        if from > 0 && known <= from {
            return Ok((Vec::new(), false));
        }
        let end = known;
        if end == 0 {
            return Ok((Vec::new(), true));
        }
        let (records, ended) =
            read_held(from, end, |from| self.read_range(stream, from, end)).await?;
        if records.is_empty() && !ended {
            let start =
                felixd_core::gaps::after_last(from, |at| self.first_held(stream, at, from)).await?;
            self.gaps.note(stream, start, end);
        }
        Ok((records, ended))
    }

    /// The offset of the first record at `from..end` that Felix still holds.
    async fn first_held(&self, stream: &str, from: u64, end: u64) -> Result<Option<u64>> {
        let mut next = from;
        while next < end {
            match self.read_page(stream, next, end).await {
                Ok((page, after)) => match page.first() {
                    Some(first) => return Ok(Some(first.offset)),
                    None => next = after,
                },
                Err(error) => match Trimmed::of(&error).map(|t| t.oldest) {
                    Some(oldest) if oldest > next => next = oldest,
                    _ => return Err(error),
                },
            }
        }
        Ok(None)
    }

    /// The last record of the stream, given its `tail`.
    pub async fn last_record(&self, stream: &str, tail: u64) -> Result<Option<StreamRecord>> {
        let mut end = tail;
        loop {
            let from = end.saturating_sub(16);
            let (mut records, ended) = self.read_back(stream, from, end).await?;
            if let Some(last) = records.pop() {
                return Ok(Some(last));
            }
            if ended {
                return Ok(None);
            }
            end = self.gaps.below(stream, from);
        }
    }

    /// The first offset appended at or after `at_micros` (microseconds since
    /// the Unix epoch), by the clock of the broker that led the shard. `None`
    /// when no record is that recent.
    pub async fn offset_for_time(&self, stream: &str, at_micros: u64) -> Result<Option<u64>> {
        let namespace = self.namespace_of(stream);
        until_ready(|| {
            self.client
                .offset_for_time(&self.tenant, &namespace, stream, 0, at_micros)
        })
        .await
    }

    /// Subscribes to the stream starting at input offset `from`.
    pub async fn subscribe_from(&self, stream: &str, from: u64) -> Result<Subscription> {
        if let Some(oldest) = crate::faults::trimmed_below(stream, from) {
            return Err(Trimmed {
                stream: stream.to_owned(),
                requested: from,
                oldest,
            }
            .into());
        }
        self.client
            .subscribe_from(
                &self.tenant,
                &self.namespace_of(stream),
                stream,
                Some(StartPosition::Offset(from)),
            )
            .await
            .map_err(|error| trimmed_from(error, stream))
    }

    /// Whether the broker serving `watch` answers a read of `cache` within
    /// `within`. A watch whose broker died can wait forever without ending,
    /// so the agent asks now and then.
    pub async fn watch_answers(
        &self,
        watch: &felix_client::ClusterCacheWatch,
        cache: &str,
        within: Duration,
    ) -> bool {
        let read = watch
            .client()
            .cache_get(&self.tenant, &self.namespace, cache, "felixd-probe");
        matches!(tokio::time::timeout(within, read).await, Ok(Ok(_)))
    }

    /// Watches every key of `cache`, delivering the current entries first.
    pub async fn watch_retained(&self, cache: &str) -> Result<felix_client::ClusterCacheWatch> {
        self.client
            .watch_cache_retained(
                &self.tenant,
                &self.namespace,
                cache,
                felix_client::CacheWatchFilter::Prefix(String::new()),
            )
            .await
    }

    /// The value under `key`, telling a cache the broker does not know
    /// apart from a missing key, and without [`Felix::cache_get`]'s wait for
    /// a cache that is not served yet. A broker that is restarting or has
    /// not loaded the cache answers the same way as for one never created,
    /// so [`Lookup::NoCache`] is not proof that the cache does not exist.
    pub async fn cache_lookup(&self, cache: &str, key: &str) -> Result<Lookup> {
        match self
            .client
            .cache_get(&self.tenant, &self.namespace, cache, key)
            .await
        {
            Ok(value) => Ok(Lookup::Value(value)),
            Err(error) if not_found(&error) => Ok(Lookup::NoCache),
            Err(error) => Err(error),
        }
    }

    /// Every live entry of `cache`, sorted by key, or none when the cache
    /// does not exist.
    ///
    /// A broker still opening the cache's shard, as after its leader moved,
    /// refuses the watch for now; that is waited out like a write's.
    pub async fn entries(&self, cache: &str) -> Result<Vec<(String, Bytes)>> {
        self.retained(cache, |key, value| (key, value), |entry| &entry.0)
            .await
    }

    /// Every live key of `cache`, sorted, or none when the cache does not
    /// exist. Felix lists keys only with their values, so all of them are
    /// sent, but each value is dropped as it arrives: for a cache too large
    /// to hold, such as `chunks`.
    pub async fn keys(&self, cache: &str) -> Result<Vec<String>> {
        self.retained(cache, |key, _| key, |key| key).await
    }

    /// `keep` of every live entry of `cache`, sorted by `key`.
    async fn retained<T>(
        &self,
        cache: &str,
        keep: impl Fn(String, Bytes) -> T,
        key: impl Fn(&T) -> &String,
    ) -> Result<Vec<T>> {
        let watch = until(unavailable, || self.watch_retained(cache)).await;
        let mut watch = match watch {
            Ok(watch) => watch,
            Err(error) if not_found(&error) => return Ok(Vec::new()),
            Err(error) => return Err(error),
        };
        let count = watch
            .retained_count()
            .with_context(|| format!("the {cache} watch did not say how many entries it holds"))?;
        let mut entries = Vec::new();
        while (entries.len() as u64) < count {
            match watch.recv().await {
                Some(felix_client::CacheWatchItem::Change(change)) => {
                    if let Some(value) = change.value {
                        entries.push(keep(change.key, value));
                    }
                }
                _ => bail!("the {cache} watch ended early"),
            }
        }
        entries.sort_by(|a, b| key(a).cmp(key(b)));
        Ok(entries)
    }
}

/// How many times a read walking back follows a trim that moves while it reads.
const TRIM_ROUNDS: usize = 4;

/// Reads `from..end` with `read`, which fails with [`Trimmed`] below what
/// Felix holds. Then it reads again from the oldest offset held, and says the
/// walk ends there. A trim that lands between the two reads moves that offset
/// up, so it follows it a few rounds before giving up.
async fn read_held<T, F, Fut>(from: u64, end: u64, mut read: F) -> Result<(Vec<T>, bool)>
where
    F: FnMut(u64) -> Fut,
    Fut: Future<Output = Result<Vec<T>>>,
{
    let mut start = from;
    for _ in 0..TRIM_ROUNDS {
        match read(start).await {
            Ok(records) => return Ok((records, start == 0 || start > from)),
            Err(error) => match Trimmed::of(&error).map(|t| t.oldest) {
                Some(oldest) if oldest >= end => return Ok((Vec::new(), true)),
                Some(oldest) if oldest > start => start = oldest,
                _ => return Err(error),
            },
        }
    }
    read(start).await.map(|records| (records, true))
}

/// Calls `page` until it gets past `from`. A page stops short at what the
/// broker has committed, which can lag the tail a caller was given, for
/// example just after a leader change. Returning that short page as the whole
/// range would make the records past it look absent.
async fn advancing<T, F, Fut>(stream: &str, from: u64, mut page: F) -> Result<(Vec<T>, u64)>
where
    F: FnMut() -> Fut,
    Fut: Future<Output = Result<(Vec<T>, u64)>>,
{
    let deadline = tokio::time::Instant::now() + READY_WITHIN;
    loop {
        let (records, after) = page().await?;
        if after > from {
            return Ok((records, after));
        }
        if tokio::time::Instant::now() >= deadline {
            bail!("reading {stream} made no progress past offset {from}");
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// Retries `call` while the broker says it does not serve the stream or cache
/// yet, which is how a resource the control plane has just created looks for a
/// moment.
async fn until_ready<T, F, Fut>(call: F) -> Result<T>
where
    F: FnMut() -> Fut,
    Fut: Future<Output = Result<T>>,
{
    until(not_ready, call).await
}

/// As [`until_ready`], retrying only the errors `retry` picks.
async fn until<T, F, Fut>(retry: fn(&anyhow::Error) -> bool, mut call: F) -> Result<T>
where
    F: FnMut() -> Fut,
    Fut: Future<Output = Result<T>>,
{
    let deadline = Instant::now() + READY_WITHIN;
    loop {
        match call().await {
            Err(error) if Instant::now() < deadline && retry(&error) => {
                tokio::time::sleep(RESEND_PAUSE).await;
            }
            result => return result,
        }
    }
}

pub(crate) fn not_found(error: &anyhow::Error) -> bool {
    error
        .downcast_ref::<BrokerError>()
        .is_some_and(|broker| broker.code == ErrorCode::NotFound)
}

fn unavailable(error: &anyhow::Error) -> bool {
    error
        .downcast_ref::<BrokerError>()
        .is_some_and(|broker| broker.code == ErrorCode::ShardUnavailable)
}

/// Whether a holder's client, whose streams were opened with a token that
/// expires at `held` (seconds since the Unix epoch), is opened again with
/// the newest token, which expires at `newest`, at `now`.
fn reopen(held: u64, newest: u64, now: u64) -> bool {
    newest > held && held <= now + REOPEN_WITHIN_SECS
}

fn unix_secs() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_secs())
}

/// The broker refused the request for want of a grant.
pub(crate) fn forbidden(error: &anyhow::Error) -> bool {
    error
        .chain()
        .filter_map(|e| e.downcast_ref::<BrokerError>())
        .any(|broker| broker.code == ErrorCode::Forbidden)
}

/// The brokers mint no lease tokens: they have no lease key, or predate them.
/// Nothing was sent, or the broker refused the request as malformed.
fn mints_none(error: &anyhow::Error) -> bool {
    format!("{error:#}").contains("does not mint lease tokens")
}

/// The broker refused the mint, which writes nothing: most often a caller
/// whose role holds no lease template naming the cache.
fn mint_refused(error: &anyhow::Error) -> bool {
    forbidden(error)
}

/// Whether a write that sets a key outright, or deletes it, may be sent
/// again: the broker was not ready, says the write was not applied (or went
/// to a broker that no longer leads the shard), or says it may have been,
/// as when leadership moved before a quorum held it. Sending the same value
/// again leaves the key as one write would, so even an unknown outcome is
/// safe to resend. A conditional write is not: its resend would be refused
/// by the version it wrote.
pub(crate) fn resendable(error: &anyhow::Error) -> bool {
    not_ready(error)
        || error.downcast_ref::<BrokerError>().is_some_and(|broker| {
            matches!(
                broker.retry,
                RetryClass::Retry
                    | RetryClass::RetryAfter
                    | RetryClass::Redirect
                    | RetryClass::OutcomeUnknown
            )
        })
}

fn not_ready(error: &anyhow::Error) -> bool {
    error.downcast_ref::<BrokerError>().is_some_and(|broker| {
        matches!(
            broker.code,
            ErrorCode::NotFound | ErrorCode::ShardUnavailable
        )
    })
}

#[cfg(test)]
mod tests;

/// A read or subscription asked for records Felix no longer holds: retention
/// or a trim passed them.
#[derive(Debug)]
pub struct Trimmed {
    pub stream: String,
    pub requested: u64,
    pub oldest: u64,
}

impl std::fmt::Display for Trimmed {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "{} no longer holds offset {}: history before {} is trimmed",
            self.stream, self.requested, self.oldest
        )
    }
}

impl std::error::Error for Trimmed {}

impl Trimmed {
    /// The trim `error` reports, if it is one.
    pub fn of(error: &anyhow::Error) -> Option<&Trimmed> {
        error.downcast_ref::<Trimmed>()
    }

    /// `error`, for a command that reads `stream` from an offset Felix has
    /// trimmed past, said so the operator can act on it. Any other error is
    /// returned as it came.
    pub(crate) fn explained(error: anyhow::Error, command: &str) -> anyhow::Error {
        match Trimmed::of(&error) {
            Some(t) => anyhow::anyhow!(
                "{command} needs {} from offset {}, but Felix holds it only from offset {}: \
                 the history before was trimmed{}",
                t.stream,
                t.requested,
                t.oldest,
                if command == "felixd check" {
                    "; `felixd check --from-snapshot` starts after a snapshot instead"
                } else {
                    ""
                }
            ),
            None => error,
        }
    }
}

/// `error` as [`Trimmed`] when Felix said the offset is too old.
fn trimmed_from(error: anyhow::Error, stream: &str) -> anyhow::Error {
    match error.downcast_ref::<SubscribeCursorError>() {
        Some(refused) if matches!(refused.reason, CursorErrorReason::TooOld) => Trimmed {
            stream: stream.to_owned(),
            requested: refused.requested,
            oldest: refused.available,
        }
        .into(),
        _ => error,
    }
}
