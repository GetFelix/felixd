//! Observed state: what a driver finds on its host, for the controllers.
//!
//! A driver writes two things for each resource it holds:
//!
//! - its entry in the `observed` cache, under the resource's key: the
//!   status the plugin defines, the desired version it last acted on (like
//!   Kubernetes' `observedGeneration`), the claim's epoch and the host. No
//!   host clock goes in it; when something was seen is the log's order.
//! - an event on `obs.<plugin>` ([`events`]), the plugin's one stream for
//!   every host, for each change, keyed by the resource, so a controller that
//!   needs a replayable view folds the stream instead of reading the cache.
//!   A controller is a workload whose inputs are fixed once it has output, so
//!   it has the stream as an input from the start, and machines that join
//!   later write to it too.
//!
//! The entry is written through a client that presents the resource claim's
//! lease token ([`Felix::under`]), whose template names `observed/<key>`, so
//! only the resource's holder writes it. The event goes out with the driver's
//! own client, so the broker records the host's driver principal as its
//! publisher, and a controller drops an event whose publisher is not the
//! driver principal of the host the event names: a machine can say what it
//! likes of itself and nothing of another. A [`Reporter`]
//! never moves an entry back: it refuses a desired version below the one
//! the entry already names ([`Behind`]), and an entry a later claim wrote
//! ([`Superseded`]). It writes the entry only while it is still at the version
//! it read: a lease token works until it expires, so a driver that was slow
//! could otherwise write over the next holder's entry.
//!
//! An event goes out before its entry, so one may repeat, and one from a
//! driver that has just lost the resource names an entry that was never
//! written. Two hosts' events have no order between them either. So a
//! controller that folds events keeps, per resource, the one with the highest
//! epoch, and the latest of those.

use std::future::Future;
use std::sync::Arc;

use anyhow::{Context, Result, bail};
use bytes::Bytes;
use felix_client::{AckMode, CacheCondition, Client};
use serde::{Deserialize, Serialize};

use crate::claim::Claim;

/// The format of every entry and event this build writes and reads.
pub const FORMAT: u32 = 1;

/// The event stream of `plugin`'s drivers, on every host.
pub fn events(plugin: &str) -> String {
    felixd_core::grants::driver_events(plugin)
}

/// One resource's observed entry.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Observed {
    /// What the plugin says of the resource, in its own shape.
    pub status: serde_json::Value,
    /// The desired entry's version the driver last acted on.
    pub acted_on: u64,
    /// The epoch of the claim the driver held when it wrote this.
    pub epoch: u64,
    /// The host the resource is on.
    pub host: String,
}

/// An event on a host's stream: a resource's entry as written.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Event {
    pub resource: String,
    pub observed: Observed,
}

#[derive(Serialize, Deserialize)]
struct Envelope<T> {
    format: u32,
    value: T,
}

impl Observed {
    pub fn encode(&self) -> Vec<u8> {
        encode(self)
    }

    pub fn decode(bytes: &[u8]) -> Result<Observed> {
        decode(bytes)
    }
}

impl Event {
    pub fn encode(&self) -> Vec<u8> {
        encode(self)
    }

    pub fn decode(bytes: &[u8]) -> Result<Event> {
        decode(bytes)
    }
}

fn encode<T: Serialize>(value: &T) -> Vec<u8> {
    serde_json::to_vec(&Envelope {
        format: FORMAT,
        value,
    })
    .expect("an observed record serializes")
}

fn decode<T: for<'de> Deserialize<'de>>(bytes: &[u8]) -> Result<T> {
    #[derive(Deserialize)]
    struct Format {
        format: u32,
    }
    let Format { format } = serde_json::from_slice(bytes).context("an observed record")?;
    if format != FORMAT {
        bail!("observed record format {format}, this build reads {FORMAT}");
    }
    let envelope: Envelope<T> = serde_json::from_slice(bytes).context("an observed record")?;
    Ok(envelope.value)
}

/// One resource's entry in the `observed` cache.
pub trait Entry: Send + Sync {
    /// The resource's key.
    fn key(&self) -> &str;
    /// The entry and its version.
    fn get(&self) -> impl Future<Output = Result<Option<(Vec<u8>, u64)>>> + Send;
    /// Writes the entry if it is still at version `read`, or still absent
    /// with `None`. False, with nothing written, if it is not.
    fn put_if(
        &self,
        value: Vec<u8>,
        read: Option<u64>,
    ) -> impl Future<Output = Result<bool>> + Send;
}

/// A host's event stream.
pub trait Events: Send + Sync {
    /// Appends `payload` under the resource's key, and returns its offset.
    fn publish(&self, resource: &str, payload: Vec<u8>)
    -> impl Future<Output = Result<u64>> + Send;
}

/// The entry already names a later desired version than the one reported:
/// the report would move it back.
#[derive(Debug, PartialEq, Eq)]
pub struct Behind {
    pub resource: String,
    pub floor: u64,
}

impl std::fmt::Display for Behind {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "{} was observed at desired version {}, past the one reported",
            self.resource, self.floor
        )
    }
}

impl std::error::Error for Behind {}

/// A later claim on the resource wrote its entry: this driver lost it.
#[derive(Debug, PartialEq, Eq)]
pub struct Superseded {
    pub resource: String,
    pub epoch: u64,
}

impl std::fmt::Display for Superseded {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "{} was written under epoch {}, a later claim",
            self.resource, self.epoch
        )
    }
}

impl std::error::Error for Superseded {}

/// Writes the observed entries and events of one host's driver.
pub struct Reporter<V> {
    pub host: String,
    pub events: V,
}

impl<V: Events> Reporter<V> {
    /// The desired version `entry` was last acted on, 0 with none: the
    /// driver never acts on a desired entry below it, so a cache that is
    /// behind cannot move it back.
    pub async fn floor(entry: &impl Entry) -> Result<u64> {
        Ok(current(entry).await?.map_or(0, |(o, _)| o.acted_on))
    }

    /// Writes what the driver found of `resource`, which it holds under
    /// `claim`, having acted on desired version `acted_on`: its event, then
    /// its entry.
    /// An entry already past `acted_on`, or written by a later claim, is
    /// left as it is. An entry unchanged is not written again. One that
    /// changed since it was read is an error: report again.
    pub async fn report(
        &self,
        entry: &impl Entry,
        claim: &Claim,
        acted_on: u64,
        status: serde_json::Value,
    ) -> Result<Observed> {
        anyhow::ensure!(
            claim.key == entry.key(),
            "claim {} reports on {}",
            claim.key,
            entry.key()
        );
        let observed = Observed {
            status,
            acted_on,
            epoch: claim.epoch,
            host: self.host.clone(),
        };
        let read = match current(entry).await? {
            Some((now, version)) => {
                may_replace(&now, &observed, &claim.key)?;
                if now == observed {
                    return Ok(observed);
                }
                Some(version)
            }
            None => None,
        };
        // The event goes first. A driver lost between the two leaves an
        // event whose entry is not written yet; its next report of the same
        // state finds the entry different and writes both, so the event is
        // repeated, never missing. A folding controller takes a repeat of the
        // same entry as no change.
        let event = Event {
            resource: claim.key.clone(),
            observed: observed.clone(),
        };
        self.events.publish(&claim.key, event.encode()).await?;
        if !entry.put_if(observed.encode(), read).await? {
            if let Some((now, _)) = current(entry).await? {
                may_replace(&now, &observed, &claim.key)?;
            }
            bail!("{} changed while it was reported", claim.key);
        }
        Ok(observed)
    }
}

/// Whether `new` may take the place of `now`: not over a later claim's entry,
/// nor back to an older desired version.
fn may_replace(now: &Observed, new: &Observed, resource: &str) -> Result<()> {
    if now.epoch > new.epoch {
        return Err(Superseded {
            resource: resource.to_owned(),
            epoch: now.epoch,
        }
        .into());
    }
    if now.acted_on > new.acted_on {
        return Err(Behind {
            resource: resource.to_owned(),
            floor: now.acted_on,
        }
        .into());
    }
    Ok(())
}

/// `entry` as it stands, and its version.
async fn current(entry: &impl Entry) -> Result<Option<(Observed, u64)>> {
    entry
        .get()
        .await?
        .map(|(bytes, version)| Observed::decode(&bytes).map(|o| (o, version)))
        .transpose()
        .with_context(|| format!("reading {}'s observed entry", entry.key()))
}

/// A resource's entry in the `observed` cache on Felix. It reads with the
/// driver's own client, which holds read on the cache, and writes with one
/// that presents the resource claim's lease token.
#[derive(Clone)]
pub struct Felix {
    reader: Arc<Client>,
    writer: Arc<Client>,
    tenant: String,
    namespace: String,
    key: String,
}

impl Felix {
    /// The entry of `resource`, which must carry a lease token.
    pub async fn under(
        client: &Arc<Client>,
        tenant: &str,
        namespace: &str,
        resource: &Claim,
    ) -> Result<Felix> {
        let writer = under(client, tenant, &resource.key, resource).await?;
        Ok(Felix {
            reader: client.clone(),
            writer,
            tenant: tenant.to_owned(),
            namespace: namespace.to_owned(),
            key: resource.key.clone(),
        })
    }
}

impl Entry for Felix {
    fn key(&self) -> &str {
        &self.key
    }

    async fn get(&self) -> Result<Option<(Vec<u8>, u64)>> {
        Ok(self
            .reader
            .cache_get_versioned(&self.tenant, &self.namespace, crate::OBSERVED, &self.key)
            .await?
            .map(|v| (v.value.to_vec(), v.version)))
    }

    async fn put_if(&self, value: Vec<u8>, read: Option<u64>) -> Result<bool> {
        let written = self
            .writer
            .cache_put_if(
                &self.tenant,
                &self.namespace,
                crate::OBSERVED,
                &self.key,
                Bytes::from(value),
                None,
                read.map_or(CacheCondition::Absent, CacheCondition::Version),
            )
            .await?;
        Ok(written.applied)
    }
}

/// A plugin's event stream on Felix, written by a host's driver with its own
/// client.
#[derive(Clone)]
pub struct FelixEvents {
    client: Arc<Client>,
    tenant: String,
    namespace: String,
    stream: String,
}

impl FelixEvents {
    /// The event stream of the plugin of host claim `host`, `<host>.<plugin>`.
    /// The claim says which plugin; events are published with `client`, whose
    /// principal is the one a controller checks.
    pub fn of(
        client: &Arc<Client>,
        tenant: &str,
        namespace: &str,
        host: &Claim,
    ) -> Result<FelixEvents> {
        let Some((_, plugin)) = host.key.rsplit_once('.') else {
            bail!("host claim {} is not <host>.<plugin>", host.key);
        };
        Ok(FelixEvents {
            client: client.clone(),
            tenant: tenant.to_owned(),
            namespace: namespace.to_owned(),
            stream: events(plugin),
        })
    }
}

impl Events for FelixEvents {
    async fn publish(&self, resource: &str, payload: Vec<u8>) -> Result<u64> {
        self.client
            .publish_keyed(
                &self.tenant,
                &self.namespace,
                &self.stream,
                payload,
                Bytes::from(resource.to_owned()),
                AckMode::PerMessage,
            )
            .await?
            .with_context(|| format!("{} gave no offset", self.stream))
    }
}

async fn under(client: &Client, tenant: &str, key: &str, claim: &Claim) -> Result<Arc<Client>> {
    let Some(token) = &claim.token else {
        bail!("claim {key} has no lease token; claim with Tokens::Required");
    };
    Ok(Arc::new(
        client
            .with_identity(tenant, token.clone())
            .await
            .with_context(|| format!("write with {key}'s lease token"))?,
    ))
}

#[cfg(test)]
mod tests;
