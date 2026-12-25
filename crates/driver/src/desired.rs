//! Desired state: what the controllers want of each resource a driver
//! holds, read from one of two places ([`Place`]):
//!
//! - **A controller's view.** The controller is a workload whose spec has a
//!   `view`: its holder folds the controller's outputs of that name into cache
//!   `views`, latest per key ([`felixd_core::views`]). The version is the
//!   output's offset on the controller's stream, which a recreated cache does
//!   not start again, and a deleted key is an entry that says so. No entry is
//!   not a delete: the view is behind, was recreated, or the controller has
//!   said nothing of the key yet, and the driver waits.
//! - **The `desired` cache**, written by a controller that is not a workload,
//!   under the resource's key: its version is the cache's, and no entry
//!   means the controllers want the resource removed.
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
use felixd_core::{output, views};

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

/// What a read of the key found.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Found {
    /// The entry at `version`.
    Set { version: u64, value: Vec<u8> },
    /// No entry in cache `desired`: the controllers want the resource
    /// removed, unless the cache is behind ([`CONFIRM`]).
    Absent,
    /// A view's entry for a deleted key, written by the output at `version`.
    Deleted { version: u64 },
    /// A view with no entry for the key: nothing to act on yet.
    NotYet,
}

/// Where a driver reads what the controllers want.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Place {
    /// Cache `desired`, under the resource's key.
    Cache,
    /// Workload `controller`'s view of its outputs named `view`, in cache
    /// `views`, under the resource's key.
    View { controller: String, view: String },
}

impl Place {
    /// The cache read and watched.
    pub fn cache(&self) -> &'static str {
        match self {
            Place::Cache => crate::DESIRED,
            Place::View { .. } => felixd_core::names::VIEWS,
        }
    }

    /// The cache key of resource `key`'s entry.
    pub fn key(&self, key: &str) -> String {
        match self {
            Place::Cache => key.to_owned(),
            Place::View { controller, view } => views::entry_key(controller, view, key),
        }
    }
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
    fn get(&self, key: &str) -> impl Future<Output = Result<Found>> + Send;

    /// Whether the controller's own record still says `found` of `key`, read
    /// just before a step that can't be undone. Every node of the namespace
    /// can write cache `views`, and only the controller's holder its output
    /// stream, so a view's entry is checked against the output it names. A
    /// source with no such record has nothing to check against.
    fn vouch(&self, key: &str, found: &Found) -> impl Future<Output = Result<bool>> + Send {
        let _ = (key, found);
        async { Ok(true) }
    }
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
        Ok(self.found(found))
    }

    /// What a read that found `found` hands out.
    fn found(&mut self, found: Found) -> Option<Desired> {
        match found {
            // The version last handed out is news again if nothing was handed
            // out yet, or if an earlier read said it was gone and was wrong.
            Found::Set { version, value }
                if version > self.last || (version == self.last && self.given != Given::Set) =>
            {
                Some(self.set(version, value))
            }
            Found::Set { .. } | Found::NotYet => None,
            Found::Absent => self.delete(),
            // A delete older than what was handed out: the key was set again
            // since, by an output this read is behind.
            Found::Deleted { version } if version < self.last => None,
            Found::Deleted { version } => {
                self.last = version;
                self.delete()
            }
        }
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

/// Desired state on Felix, read with the driver's own client: cache
/// `desired`, or a controller's view, as `place` says.
#[derive(Clone)]
pub struct Felix {
    pub client: Arc<Client>,
    pub tenant: String,
    pub namespace: String,
    pub place: Place,
}

impl Felix {
    /// What a watch on the place delivered live as a change of `key` at
    /// cache offset `offset`. A view's entry carries its own version; one
    /// that does not decode, or names a payload kept on the stream, is read
    /// again.
    fn change(&self, offset: u64, value: Option<Vec<u8>>) -> Change {
        match &self.place {
            Place::Cache => Change::Live { offset, value },
            Place::View { .. } => match value.as_deref().map(views::Entry::decode) {
                Some(Ok(views::Entry {
                    at,
                    value: views::Value::Payload(payload),
                })) => Change::Live {
                    offset: at,
                    value: Some(payload),
                },
                Some(Ok(views::Entry {
                    at,
                    value: views::Value::Deleted,
                })) => Change::Live {
                    offset: at,
                    value: None,
                },
                // Too large for the cache, not an entry this build reads, or
                // the cache dropped the key: a read says which.
                _ => Change::Held,
            },
        }
    }

    /// The payload of `controller`'s output named `view` under `key` at
    /// offset `at` of its output stream: `None` if the record there is not
    /// one. An error if the stream no longer holds it.
    async fn output(
        &self,
        controller: &str,
        view: &str,
        key: &str,
        at: u64,
    ) -> Result<Option<Vec<u8>>> {
        let stream = felixd_core::names::output_stream(controller);
        let page = self
            .client
            .read(
                &self.tenant,
                &self.namespace,
                &stream,
                0,
                at,
                Some(at + 1),
                1,
            )
            .await
            .with_context(|| format!("reading {stream} at {at}"))?;
        let Some(record) = page.records.into_iter().find(|r| r.offset == at) else {
            bail!("{stream} no longer holds the output at {at} that {key}'s entry names");
        };
        Ok(output::decode(&record.payload)
            .ok()
            .and_then(|r| r.output())
            .filter(|(_, out)| out.name == view && out.key == Some(key.as_bytes()))
            .map(|(_, out)| out.payload.to_vec()))
    }
}

impl Source for Felix {
    async fn get(&self, key: &str) -> Result<Found> {
        let found = self
            .client
            .cache_get_versioned(
                &self.tenant,
                &self.namespace,
                self.place.cache(),
                &self.place.key(key),
            )
            .await?;
        let Place::View { controller, view } = &self.place else {
            return Ok(found.map_or(Found::Absent, |found| Found::Set {
                version: found.version,
                value: found.value.to_vec(),
            }));
        };
        let Some(found) = found else {
            return Ok(Found::NotYet);
        };
        let entry = views::Entry::decode(&found.value)
            .map_err(|e| anyhow::anyhow!("{key}'s entry in {controller}'s view: {e}"))?;
        Ok(match entry.value {
            views::Value::Payload(value) => Found::Set {
                version: entry.at,
                value,
            },
            views::Value::Deleted => Found::Deleted { version: entry.at },
            views::Value::Elsewhere => match self.output(controller, view, key, entry.at).await? {
                Some(value) => Found::Set {
                    version: entry.at,
                    value,
                },
                None => bail!(
                    "{key}'s entry in {controller}'s view names offset {}, which holds no such output",
                    entry.at
                ),
            },
        })
    }

    async fn vouch(&self, key: &str, found: &Found) -> Result<bool> {
        let Place::View { controller, view } = &self.place else {
            return Ok(true);
        };
        let (at, wanted): (u64, &[u8]) = match found {
            Found::Set { version, value } => (*version, value),
            Found::Deleted { version } => (*version, &[]),
            Found::Absent | Found::NotYet => return Ok(false),
        };
        Ok(self.output(controller, view, key, at).await?.as_deref() == Some(wanted))
    }
}

/// A resource's desired entry followed with a cache watch.
pub struct Watch {
    source: Felix,
    tracker: Tracker,
    /// The cache key watched: the tracker's key where the place puts it.
    watched: String,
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
            watched: source.place.key(tracker.key()),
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
                let found = read(&self.source, self.tracker.key()).await?;
                // Only an entry missing from cache `desired` is read again
                // first: a view's delete is an entry that says so.
                let absent = found == Found::Absent;
                let found = self.tracker.found(found);
                self.reread = false;
                match found {
                    Some(Desired::Deleted) if absent => {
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
                CacheWatchItem::Change(change) if change.key != self.watched => {
                    self.reread |= reopened;
                }
                CacheWatchItem::Change(_) if held || reopened => self.reread = true,
                CacheWatchItem::Change(change) => {
                    let change = self
                        .source
                        .change(change.offset, change.value.map(|v| v.to_vec()));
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

async fn read(source: &Felix, key: &str) -> Result<Found> {
    source
        .get(key)
        .await
        .with_context(|| format!("reading desired entry {key}"))
}

async fn retained(source: &Felix, key: &str) -> Result<ClusterCacheWatch> {
    source
        .client
        .watch_cache_retained(
            &source.tenant,
            &source.namespace,
            source.place.cache(),
            CacheWatchFilter::Key(source.place.key(key)),
        )
        .await
        .with_context(|| format!("watching desired entry {key}"))
}

#[cfg(test)]
mod tests;
