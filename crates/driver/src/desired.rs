//! Desired state: what the controllers want of each resource a driver
//! holds, read from the `desired` cache under the resource's key.
//!
//! A driver follows each resource's entry with a cache watch, and acts on
//! each version once. A change the watch delivers live has its version as
//! its offset. A value it delivers from what the cache holds, when it
//! opens or after it fell behind, may not: compaction copies a value to a
//! later offset and keeps its version. So a [`Tracker`] reads such a key
//! again for its version, or one entry would look like two and be acted on
//! twice. It also reads the key whenever the watch opens again, and every
//! [`REREAD`], so a delete made while the watch was behind or its connection
//! was lost, which the cache no longer holds, is still seen.
//!
//! A tracker starts from the observed entry's floor
//! ([`crate::observed::Reporter::floor`]): a driver never acts below it, so a
//! cache that is behind cannot move a resource back.

use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result, bail};
use felix_client::{CacheWatchFilter, CacheWatchItem, Client, ClusterCacheWatch};

/// How often a [`Watch`] with nothing to deliver reads its key again. A watch
/// that lost its connection opens again on its own, without saying so, and
/// what was compacted away meanwhile is only seen by reading.
pub const REREAD: Duration = Duration::from_secs(60);

/// How long after a read found no entry a [`Watch`] reads again before it
/// hands out the delete.
pub const CONFIRM: Duration = Duration::from_secs(5);

/// What the controllers want of a resource, as the driver should act on it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Desired {
    /// The entry at `version`.
    Set { version: u64, value: Vec<u8> },
    /// The entry is gone: the controllers want the resource removed. A read
    /// from a cache that is behind can say so of an entry that is there, so
    /// a [`Watch`] that read it hands it out only after a second read,
    /// [`CONFIRM`] later, still finds nothing. That narrows the window and
    /// does not close it (docs/driver-workloads.md, "When the cache is
    /// behind").
    Deleted,
}

/// What a watch delivered for the key.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Change {
    /// A change delivered live: its offset is its version. `None` is a
    /// delete.
    Live { offset: u64, value: Option<Vec<u8>> },
    /// A value delivered from what the cache holds, or after the watch opened
    /// again, whose offset may not be its version: read the key again.
    Held,
}

/// Reads a desired entry with its version.
pub trait Source: Send + Sync {
    fn get(&self, key: &str) -> impl Future<Output = Result<Option<(u64, Vec<u8>)>>> + Send;
}

/// One resource's desired entry as the driver has acted on it so far.
#[derive(Clone, Debug)]
pub struct Tracker {
    key: String,
    /// The newest version handed out, or the offset of a later delete.
    last: u64,
    given: Given,
}

/// What a tracker last handed out.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Given {
    /// Nothing yet, of a resource that may be on the host.
    Nothing,
    Set,
    /// A delete, or there was never an entry.
    Gone,
}

impl Tracker {
    /// A tracker of `key`, a resource the driver has never acted on: there
    /// being no entry is not news.
    pub fn new(key: &str) -> Tracker {
        Tracker {
            key: key.to_owned(),
            last: 0,
            given: Given::Gone,
        }
    }

    /// A tracker of `key`, a resource last acted on at version `floor`, the
    /// observed entry's, by this driver or an earlier one. Nothing below it is
    /// handed out. The entry at `floor` itself is, once, since a driver that
    /// has just started or taken the resource over has yet to see it. So is
    /// there being no entry.
    pub fn from(key: &str, floor: u64) -> Tracker {
        Tracker {
            key: key.to_owned(),
            last: floor,
            given: Given::Nothing,
        }
    }

    pub fn key(&self) -> &str {
        &self.key
    }

    /// The newest version handed out, or the offset of a later delete. The
    /// floor before anything was.
    pub fn last(&self) -> u64 {
        self.last
    }

    /// What `change` asks of the driver, if anything new.
    pub async fn on(&mut self, source: &impl Source, change: Change) -> Result<Option<Desired>> {
        match change {
            Change::Live {
                offset,
                value: Some(value),
            } if offset > self.last => Ok(Some(self.set(offset, value))),
            Change::Live {
                offset,
                value: None,
            } if offset > self.last => {
                self.last = offset;
                Ok(self.delete())
            }
            // Older than what was read when the watch opened. A delete too:
            // the entry has been set again since.
            Change::Live { .. } => Ok(None),
            Change::Held => self.resync(source).await,
        }
    }

    /// Reads the key and hands out what changed since: on opening a watch,
    /// and for a value delivered from what the cache holds.
    pub async fn resync(&mut self, source: &impl Source) -> Result<Option<Desired>> {
        let found = source
            .get(&self.key)
            .await
            .with_context(|| format!("reading desired entry {}", self.key))?;
        Ok(match found {
            // The version last handed out is news again if nothing was handed
            // out yet, or if an earlier read said it was gone and was wrong.
            Some((version, value))
                if version > self.last || (version == self.last && self.given != Given::Set) =>
            {
                Some(self.set(version, value))
            }
            Some(_) => None,
            None => self.delete(),
        })
    }

    fn set(&mut self, version: u64, value: Vec<u8>) -> Desired {
        self.last = version;
        self.given = Given::Set;
        Desired::Set { version, value }
    }

    fn delete(&mut self) -> Option<Desired> {
        let news = self.given != Given::Gone;
        self.given = Given::Gone;
        news.then_some(Desired::Deleted)
    }
}

/// The `desired` cache on Felix, read with the driver's own client.
#[derive(Clone)]
pub struct Felix {
    pub client: Arc<Client>,
    pub tenant: String,
    pub namespace: String,
}

impl Source for Felix {
    async fn get(&self, key: &str) -> Result<Option<(u64, Vec<u8>)>> {
        Ok(self
            .client
            .cache_get_versioned(&self.tenant, &self.namespace, crate::DESIRED, key)
            .await?
            .map(|found| (found.version, found.value.to_vec())))
    }
}

/// A resource's desired entry followed with a cache watch.
pub struct Watch {
    source: Felix,
    tracker: Tracker,
    /// `None` once it ended, until it is opened again.
    watch: Option<ClusterCacheWatch>,
    /// How often `watch` had opened again after losing its connection.
    reconnects: u64,
    /// The key is to be read before anything else. Cleared only once it was,
    /// so a read that fails, or a [`Watch::next`] that is dropped, leaves it
    /// to the next one.
    reread: bool,
    /// A read found the entry gone: to be read again before it is handed out.
    confirm: bool,
}

impl Watch {
    /// Follows `tracker`'s key from what the cache holds now.
    pub async fn open(source: Felix, tracker: Tracker) -> Result<Watch> {
        let watch = retained(&source, tracker.key()).await?;
        Ok(Watch {
            source,
            tracker,
            watch: Some(watch),
            reconnects: 0,
            reread: true,
            confirm: false,
        })
    }

    pub fn tracker(&self) -> &Tracker {
        &self.tracker
    }

    /// Waits for the next thing the driver should act on. After an error, call
    /// it again: it carries on from what it last handed out.
    pub async fn next(&mut self) -> Result<Desired> {
        loop {
            if self.watch.is_none() {
                self.watch = Some(retained(&self.source, self.tracker.key()).await?);
                self.reconnects = 0;
                self.reread = true;
            }
            let Some(watch) = self.watch.as_mut() else {
                continue;
            };
            if self.confirm {
                tokio::time::sleep(CONFIRM).await;
                let found = self.tracker.resync(&self.source).await?;
                self.confirm = false;
                self.reread = false;
                return Ok(found.unwrap_or(Desired::Deleted));
            }
            if self.reread {
                let found = self.tracker.resync(&self.source).await?;
                self.reread = false;
                match found {
                    Some(Desired::Deleted) => {
                        self.confirm = true;
                        continue;
                    }
                    Some(desired) => return Ok(desired),
                    None => {}
                }
            }
            let held = watch.in_state_phase();
            let Ok(item) = tokio::time::timeout(REREAD, watch.recv()).await else {
                self.reread = true;
                continue;
            };
            let Some(item) = item else {
                let why = watch.error().map(|e| format!(": {e:#}"));
                self.watch = None;
                bail!(
                    "the watch on {} ended{}",
                    self.tracker.key(),
                    why.unwrap_or_default()
                );
            };
            let reopened = watch.reconnects() != self.reconnects;
            self.reconnects = watch.reconnects();
            match item {
                CacheWatchItem::Change(change) if change.key != self.tracker.key() => {
                    self.reread |= reopened;
                }
                CacheWatchItem::Change(_) if held || reopened => self.reread = true,
                CacheWatchItem::Change(change) => {
                    let change = Change::Live {
                        offset: change.offset,
                        value: change.value.map(|v| v.to_vec()),
                    };
                    if let Some(desired) = self.tracker.on(&self.source, change).await? {
                        return Ok(desired);
                    }
                }
                // Behind or moved: open again from what the cache holds, and
                // read the key, which also sees a delete made meanwhile.
                CacheWatchItem::Lagged { .. } | CacheWatchItem::ShardMoved(_) => {
                    self.watch = None;
                }
            }
        }
    }
}

async fn retained(source: &Felix, key: &str) -> Result<ClusterCacheWatch> {
    source
        .client
        .watch_cache_retained(
            &source.tenant,
            &source.namespace,
            crate::DESIRED,
            CacheWatchFilter::Key(key.to_owned()),
        )
        .await
        .with_context(|| format!("watching desired entry {key}"))
}

#[cfg(test)]
mod tests;
