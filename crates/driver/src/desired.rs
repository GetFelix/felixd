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
    /// The entry is gone: the controllers want the resource removed.
    /// `version` is the delete's, where it is known: the output that deleted
    /// a view's key, or a live delete in cache `desired`. A read of cache
    /// `desired` that finds no entry knows none, and from a cache that is
    /// behind it can say so of an entry that is there, so a [`Watch`] that
    /// read it hands it out only after a second read, [`CONFIRM`] later,
    /// still finds nothing. That narrows the window and does not close it
    /// (docs/driver-workloads.md, "When the cache is behind").
    Deleted { version: Option<u64> },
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
                Ok(self.delete(Some(offset)))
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
            Found::Absent => self.delete(None),
            // A delete older than what was handed out: the key was set again
            // since, by an output this read is behind.
            Found::Deleted { version } if version < self.last => None,
            Found::Deleted { version } => {
                self.last = version;
                self.delete(Some(version))
            }
        }
    }

    fn set(&mut self, version: u64, value: Vec<u8>) -> Desired {
        self.last = version;
        self.given = Given::Set;
        Desired::Set { version, value }
    }

    fn delete(&mut self, version: Option<u64>) -> Option<Desired> {
        let news = self.given != Given::Gone;
        self.given = Given::Gone;
        news.then_some(Desired::Deleted { version })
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
    /// What a watch on the place delivered live as a change at cache offset
    /// `offset`. A view's entry is read again whatever it says, since only
    /// the output it names counts ([`Felix::get`]).
    fn change(&self, offset: u64, value: Option<Vec<u8>>) -> Change {
        match &self.place {
            Place::Cache => Change::Live { offset, value },
            Place::View { .. } => Change::Held,
        }
    }

    /// What `controller`'s output stream holds at offset `at`, for its
    /// output named `view` under `key`.
    async fn output(&self, controller: &str, view: &str, key: &str, at: u64) -> Result<Output> {
        let stream = felixd_core::names::output_stream(controller);
        let page = match self
            .client
            .read(
                &self.tenant,
                &self.namespace,
                &stream,
                0,
                at,
                at.checked_add(1),
                1,
            )
            .await
        {
            Ok(page) => page,
            // An offset past the tail, as a forged entry can name.
            Err(error)
                if error
                    .downcast_ref::<felix_client::SubscribeCursorError>()
                    .is_some() =>
            {
                return Ok(Output::Gone);
            }
            Err(error) => return Err(error).with_context(|| format!("reading {stream} at {at}")),
        };
        let Some(record) = page.records.into_iter().find(|r| r.offset == at) else {
            return Ok(Output::Gone);
        };
        Ok(output::decode(&record.payload)
            .ok()
            .and_then(|r| r.output())
            .filter(|(_, out)| out.name == view && out.key == Some(key.as_bytes()))
            .map_or(Output::Other, |(_, out)| {
                Output::Found(out.payload.to_vec())
            }))
    }
}

impl Source for Felix {
    /// In a view, the entry says only where to look: any node of the
    /// namespace can write cache `views`, and only the controller's holder
    /// its output stream. So the entry's `at` is read on the stream, and what
    /// is found there is the answer. An entry whose offset holds no output of
    /// the controller's for the key, or one the stream no longer has, is
    /// [`Found::NotYet`], and the driver waits: a forged entry, or one that
    /// names a record trimmed away, is never acted on.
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
        let Ok(entry) = views::Entry::decode(&found.value) else {
            tracing::warn!(resource = %key, %controller, "an entry in the controller's view does not decode; waiting");
            return Ok(Found::NotYet);
        };
        let at = entry.at;
        let output = match self.output(controller, view, key, at).await? {
            Output::Found(payload) => payload,
            Output::Other | Output::Gone => {
                tracing::warn!(resource = %key, %controller, at, "the controller's view names a record that is not its output for this resource; waiting");
                return Ok(Found::NotYet);
            }
        };
        let agrees = match &entry.value {
            views::Value::Payload(payload) => *payload == output,
            views::Value::Deleted => output.is_empty(),
            views::Value::Elsewhere => !output.is_empty(),
        };
        if !agrees {
            tracing::warn!(resource = %key, %controller, at, "an entry in the controller's view is not what its output says; waiting");
            return Ok(Found::NotYet);
        }
        Ok(if output.is_empty() {
            Found::Deleted { version: at }
        } else {
            Found::Set {
                version: at,
                value: output,
            }
        })
    }
}

/// What a controller's output stream holds at an offset.
enum Output {
    /// The controller's output for the key, with this payload.
    Found(Vec<u8>),
    /// A record that is not that output.
    Other,
    /// No record: trimmed, or never written.
    Gone,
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
                return Ok(found.unwrap_or(Desired::Deleted { version: None }));
            }
            if self.reread {
                let found = read(&self.source, self.tracker.key()).await?;
                // Only an entry missing from cache `desired` is read again
                // first: a view's delete is an entry that says so.
                let absent = found == Found::Absent;
                let found = self.tracker.found(found);
                self.reread = false;
                match found {
                    Some(Desired::Deleted { .. }) if absent => {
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
