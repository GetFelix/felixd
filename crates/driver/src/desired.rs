//! Desired state: what the controllers want of each resource a driver
//! holds, read from the `desired` cache under the resource's key.
//!
//! A driver follows each resource's entry with a cache watch, and acts on
//! each version once. A change the watch delivers live has its version as
//! its offset. A value it delivers from what the cache holds, when it
//! opens or after it fell behind, may not: compaction copies a value to a
//! later offset and keeps its version. So a [`Tracker`] reads such a key
//! again for its version, or one entry would look like two and be acted on
//! twice. It also reads the key whenever the watch opens again, so a delete
//! made while the watch was behind, which the cache no longer holds, is
//! still seen.
//!
//! The version the tracker gives is the one to compare with the observed
//! entry's floor ([`crate::observed::Reporter::floor`]): a driver never
//! acts below it, so a cache that is behind cannot move a resource back.

use std::future::Future;
use std::sync::Arc;

use anyhow::{Context, Result, bail};
use felix_client::{CacheWatchFilter, CacheWatchItem, Client, ClusterCacheWatch};

/// What the controllers want of a resource, as the driver should act on it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Desired {
    /// The entry at `version`.
    Set { version: u64, value: Vec<u8> },
    /// The entry is gone: the controllers want the resource removed.
    Deleted,
}

/// What a watch delivered for the key.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Change {
    /// A change delivered live: its offset is its version. `None` is a
    /// delete.
    Live { offset: u64, value: Option<Vec<u8>> },
    /// A value delivered from what the cache holds, whose offset may not be
    /// its version: read the key again.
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
    /// The newest version handed out.
    last: u64,
    /// Whether the entry was there as last handed out.
    present: bool,
}

impl Tracker {
    /// A tracker of `key` that has handed out nothing.
    pub fn new(key: &str) -> Tracker {
        Tracker {
            key: key.to_owned(),
            last: 0,
            present: false,
        }
    }

    /// A tracker of `key` that has acted on version `floor`, such as the
    /// observed entry's: nothing at or below it is handed out again.
    pub fn from(key: &str, floor: u64) -> Tracker {
        Tracker {
            key: key.to_owned(),
            last: floor,
            present: floor > 0,
        }
    }

    pub fn key(&self) -> &str {
        &self.key
    }

    /// The newest version handed out.
    pub fn last(&self) -> u64 {
        self.last
    }

    /// What `change` asks of the driver, if anything new.
    pub async fn on(&mut self, source: &impl Source, change: Change) -> Result<Option<Desired>> {
        match change {
            Change::Live {
                offset,
                value: Some(value),
            } => Ok(self.set(offset, value)),
            Change::Live { value: None, .. } => Ok(self.delete()),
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
            Some((version, value)) => self.set(version, value),
            None => self.delete(),
        })
    }

    fn set(&mut self, version: u64, value: Vec<u8>) -> Option<Desired> {
        if version <= self.last {
            return None;
        }
        self.last = version;
        self.present = true;
        Some(Desired::Set { version, value })
    }

    fn delete(&mut self) -> Option<Desired> {
        if !self.present {
            return None;
        }
        self.present = false;
        Some(Desired::Deleted)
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
    watch: ClusterCacheWatch,
    /// Set when the watch opened, until the key is read again.
    opened: bool,
}

impl Watch {
    /// Follows `tracker`'s key from what the cache holds now.
    pub async fn open(source: Felix, tracker: Tracker) -> Result<Watch> {
        let watch = retained(&source, tracker.key()).await?;
        Ok(Watch {
            source,
            tracker,
            watch,
            opened: true,
        })
    }

    pub fn tracker(&self) -> &Tracker {
        &self.tracker
    }

    /// Waits for the next thing the driver should act on.
    pub async fn next(&mut self) -> Result<Desired> {
        loop {
            if self.opened {
                self.opened = false;
                if let Some(desired) = self.tracker.resync(&self.source).await? {
                    return Ok(desired);
                }
            }
            let held = self.watch.in_state_phase();
            let Some(item) = self.watch.recv().await else {
                match self.watch.error() {
                    Some(error) => bail!("watching {}: {error:#}", self.tracker.key()),
                    None => bail!("the watch on {} ended", self.tracker.key()),
                }
            };
            let change = match item {
                CacheWatchItem::Change(change) if change.key == self.tracker.key() => {
                    if held {
                        Change::Held
                    } else {
                        Change::Live {
                            offset: change.offset,
                            value: change.value.map(|v| v.to_vec()),
                        }
                    }
                }
                CacheWatchItem::Change(_) => continue,
                // Behind or moved: open again from what the cache holds, and
                // read the key, which also sees a delete made meanwhile.
                CacheWatchItem::Lagged { .. } | CacheWatchItem::ShardMoved(_) => {
                    self.watch = retained(&self.source, self.tracker.key()).await?;
                    self.opened = true;
                    continue;
                }
            };
            if let Some(desired) = self.tracker.on(&self.source, change).await? {
                return Ok(desired);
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
