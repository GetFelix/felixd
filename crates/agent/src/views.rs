//! Folds a held workload's outputs into its view ([`felixd_core::views`]):
//! beside the work, for as long as the node holds the workload.

use std::time::Duration;

use anyhow::Result;
use bytes::Bytes;
use felix_client::CacheCondition;
use felixd_core::names;
use felixd_core::views::{self, Cursor, Entry, Folded, Value};

use crate::felix::{Felix, TooLarge};

/// How often a view that is caught up looks for new outputs.
const POLL: Duration = Duration::from_millis(200);
/// How long a fold that failed waits before it tries again.
const ERROR_WAIT: Duration = Duration::from_secs(5);
/// The most output records one pass reads, so memory stays bounded however
/// far behind the view is.
const PAGE: u64 = 256;

/// Folds workload `id`'s outputs named `view`, on stream `output`, into
/// cache `views`, until dropped. A failure is logged once until a pass
/// succeeds again, and retried.
pub(crate) async fn fold(felix: Felix, id: String, view: String, output: String) {
    let mut store = Live {
        felix: &felix,
        output: &output,
    };
    let mut said = false;
    loop {
        let wait = match pass(&mut store, &id, &view).await {
            Ok(true) => {
                said = false;
                POLL
            }
            Ok(false) => continue,
            Err(error) => {
                if !said {
                    tracing::warn!(workload = %id, error = %format!("{error:#}"), "could not fold outputs into the view; it is behind until this passes");
                    said = true;
                }
                ERROR_WAIT
            }
        };
        tokio::time::sleep(wait).await;
    }
}

/// Folds up to [`PAGE`] outputs past the view's cursor and moves the cursor
/// past them. `true` once the view has every output the stream holds.
async fn pass(store: &mut impl Store, id: &str, view: &str) -> Result<bool> {
    let cursor_key = views::cursor_key(id);
    let (cursor, version) = match store.get(&cursor_key).await? {
        // A cursor this build cannot read is folded again from the start,
        // which changes no entry.
        Some((bytes, version)) => (Cursor::decode(&bytes).unwrap_or_default(), Some(version)),
        None => (Cursor::default(), None),
    };
    let tail = store.tail().await?;
    if cursor.next >= tail {
        return Ok(true);
    }
    let end = tail.min(cursor.next.saturating_add(PAGE));
    for (offset, record) in store.read(cursor.next, end).await? {
        match views::fold(view, offset, &record) {
            Folded::Nothing => {}
            Folded::NotText => {
                tracing::warn!(workload = %id, offset, "an output's key is not UTF-8, so the view leaves it out");
            }
            Folded::Entry { key, entry } => put(store, &views::entry_key(id, &key), entry).await?,
        }
    }
    // Every output before `end` is in. Another holder that moved the
    // cursor first moved it as far or further: the next pass reads it.
    let moved = store
        .put_if(&cursor_key, Cursor { next: end }.encode(), version)
        .await?;
    Ok(moved && end >= tail)
}

/// Writes `entry` under `key` unless the cache holds one from a later
/// output, reading again when another holder's write gets there first.
async fn put(store: &mut impl Store, key: &str, entry: Entry) -> Result<()> {
    loop {
        let current = store.get(key).await?;
        if !views::replaces(
            current.as_ref().map(|(bytes, _)| bytes.as_slice()),
            entry.at,
        ) {
            return Ok(());
        }
        let version = current.map(|(_, version)| version);
        match store.put_if(key, entry.encode(), version).await {
            Ok(true) => return Ok(()),
            Ok(false) => {}
            // A payload too large for a cache value stays on the stream.
            Err(error) if error.is::<TooLarge>() && matches!(entry.value, Value::Payload(_)) => {
                let elsewhere = Entry {
                    at: entry.at,
                    value: Value::Elsewhere,
                };
                if store.put_if(key, elsewhere.encode(), version).await? {
                    return Ok(());
                }
            }
            Err(error) => return Err(error),
        }
    }
}

/// The cache and the output stream a fold reads and writes.
trait Store {
    /// The value under `key` in cache `views`, and its version.
    async fn get(&mut self, key: &str) -> Result<Option<(Vec<u8>, u64)>>;
    /// Writes `value` under `key` if its version is still `version`, or it
    /// has none for `None`. `false` when another write got there first.
    async fn put_if(&mut self, key: &str, value: Vec<u8>, version: Option<u64>) -> Result<bool>;
    /// The output stream's tail.
    async fn tail(&mut self) -> Result<u64>;
    /// The output records in `[from, end)`, with their offsets.
    async fn read(&mut self, from: u64, end: u64) -> Result<Vec<(u64, Vec<u8>)>>;
}

struct Live<'a> {
    felix: &'a Felix,
    output: &'a str,
}

impl Store for Live<'_> {
    async fn get(&mut self, key: &str) -> Result<Option<(Vec<u8>, u64)>> {
        Ok(self
            .felix
            .cache_get_versioned(names::VIEWS, key)
            .await?
            .map(|found| (found.value.to_vec(), found.version)))
    }

    async fn put_if(&mut self, key: &str, value: Vec<u8>, version: Option<u64>) -> Result<bool> {
        let condition = version.map_or(CacheCondition::Absent, CacheCondition::Version);
        Ok(self
            .felix
            .cache_put_if(names::VIEWS, key, Bytes::from(value), None, condition)
            .await?
            .applied)
    }

    async fn tail(&mut self) -> Result<u64> {
        self.felix.tail(self.output).await
    }

    async fn read(&mut self, from: u64, end: u64) -> Result<Vec<(u64, Vec<u8>)>> {
        Ok(self
            .felix
            .read_range(self.output, from, end)
            .await?
            .into_iter()
            .map(|record| (record.offset, record.payload.to_vec()))
            .collect())
    }
}

#[cfg(test)]
mod tests;
