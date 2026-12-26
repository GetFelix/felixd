//! Folds a held workload's outputs into its view ([`felixd_core::views`]):
//! beside the work, for as long as the node holds the workload.

use std::time::Duration;

use anyhow::Result;
use bytes::Bytes;
use felix_client::CacheCondition;
use felixd_core::names;
use felixd_core::views::{self, Cursor, Entry, Folded, Value};

use crate::felix::{Felix, Lookup, TooLarge, Trimmed};

/// How often a view that is caught up looks for new outputs.
const POLL: Duration = Duration::from_millis(200);
/// How long a fold that failed waits before it tries again.
const ERROR_WAIT: Duration = Duration::from_secs(5);
/// The most output records one pass reads. It takes one page of Felix's, which
/// is bounded in bytes too, so memory stays bounded however far behind the view
/// is and however large its outputs are.
const PAGE_RECORDS: u64 = 256;

/// Folds workload `id`'s outputs named `view`, on stream `output`, into
/// cache `views`, until dropped. Each entry is kept `ttl_ms` past its write
/// when that is set, as answers are (#457); the cursor is kept for good. A
/// failure is logged once until a pass succeeds again, and retried.
pub(crate) async fn fold(
    felix: Felix,
    id: String,
    view: String,
    output: String,
    ttl_ms: Option<u64>,
) {
    let mut store = Live {
        felix: &felix,
        output: &output,
        cursor: views::cursor_key(&id, &view),
        ttl_ms,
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

/// Folds up to [`PAGE_RECORDS`] outputs past the view's cursor and moves the cursor
/// past them. `true` once the view has every output the stream holds.
async fn pass(store: &mut impl Store, id: &str, view: &str) -> Result<bool> {
    let cursor_key = views::cursor_key(id, view);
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
    let end = tail.min(cursor.next.saturating_add(PAGE_RECORDS));
    let (records, next) = store.read(cursor.next, end).await?;
    for (offset, record) in records {
        match views::fold(view, offset, &record) {
            Folded::Nothing => {}
            Folded::NotText => {
                tracing::warn!(workload = %id, offset, "an output's key is not UTF-8, so the view leaves it out");
            }
            Folded::KeyTooLong => {
                tracing::warn!(workload = %id, offset, most = views::MAX_KEY_BYTES, "an output's key is too long for the view, which leaves it out");
            }
            Folded::Entry { key, entry } => {
                put(store, &views::entry_key(id, view, &key), entry).await?;
            }
        }
    }
    // Every output before `next` is in. Another holder that moved the
    // cursor first moved it as far or further: the next pass reads it.
    let moved = store
        .put_if(&cursor_key, Cursor { next }.encode(), version)
        .await?;
    Ok(moved && next >= tail)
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

/// Output records with their offsets, and the offset to read on from.
type Page = (Vec<(u64, Vec<u8>)>, u64);

/// The cache and the output stream a fold reads and writes.
trait Store {
    /// The value under `key` in cache `views`, and its version.
    async fn get(&mut self, key: &str) -> Result<Option<(Vec<u8>, u64)>>;
    /// Writes `value` under `key` if its version is still `version`, or it
    /// has none for `None`. `false` when another write got there first.
    async fn put_if(&mut self, key: &str, value: Vec<u8>, version: Option<u64>) -> Result<bool>;
    /// The output stream's tail.
    async fn tail(&mut self) -> Result<u64>;
    /// The first of the output records in `[from, end)`, with their offsets,
    /// and the offset to read on from, past `from`.
    async fn read(&mut self, from: u64, end: u64) -> Result<Page>;
}

/// Where workload `id`'s view named `view` has got to: the holder keeps its
/// `.out` from there, so a view that is behind loses no output to a trim.
/// Zero for a view that has folded nothing.
pub(crate) async fn folded_to(felix: &Felix, id: &str, view: &str) -> Result<u64> {
    let cursor = match felix
        .cache_lookup(names::VIEWS, &views::cursor_key(id, view))
        .await?
    {
        Lookup::Value(found) => found,
        Lookup::NoCache => None,
    };
    Ok(cursor
        .and_then(|bytes| Cursor::decode(&bytes).ok())
        .unwrap_or_default()
        .next)
}

/// What a read from `from` gives when the stream's head was trimmed past it:
/// nothing, and the oldest offset still held to read on from. That happens
/// only to a view asked for after the trim, or one whose cursor was removed,
/// since a trim waits for the view's cursor. Any other error stays one.
fn past_the_trim(error: anyhow::Error, from: u64) -> Result<Page> {
    match Trimmed::of(&error).map(|trimmed| trimmed.oldest) {
        Some(oldest) if oldest > from => {
            tracing::warn!(error = %format!("{error:#}"), oldest, "the view starts at the oldest output still held; a key whose last output is older is not in it");
            Ok((Vec::new(), oldest))
        }
        _ => Err(error),
    }
}

struct Live<'a> {
    felix: &'a Felix,
    output: &'a str,
    /// The cursor's key, which never expires.
    cursor: String,
    /// How long an entry is kept, if not for good.
    ttl_ms: Option<u64>,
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
        let ttl_ms = self.ttl_ms.filter(|_| key != self.cursor);
        Ok(self
            .felix
            .cache_put_if(names::VIEWS, key, Bytes::from(value), ttl_ms, condition)
            .await?
            .applied)
    }

    async fn tail(&mut self) -> Result<u64> {
        self.felix.tail(self.output).await
    }

    async fn read(&mut self, from: u64, end: u64) -> Result<Page> {
        let (records, next) = match self.felix.read_page(self.output, from, end).await {
            Ok(page) => page,
            Err(error) => return past_the_trim(error, from),
        };
        let records = records
            .into_iter()
            .map(|record| (record.offset, record.payload.to_vec()))
            .collect();
        Ok((records, next))
    }
}

#[cfg(test)]
mod tests;
