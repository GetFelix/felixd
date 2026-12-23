//! Views: the latest of a workload's keyed outputs of one name, by key, in
//! cache [`crate::names::VIEWS`], so a client reads one key instead of the
//! stream.
//!
//! A spec's [`view`](crate::spec::WorkloadSpec::view) names the outputs to
//! fold. Its holder reads them from the output stream after they land and
//! writes each as an [`Entry`] under [`entry_key`], keeping the stream offset
//! it came from, and the next offset to read under [`cursor_key`]. An entry
//! replaces another only from a later offset ([`replaces`]), and the cursor
//! only moves forward, so a new holder that folds again from an older cursor,
//! or two holders at once, end with the same cache. An output with an empty
//! payload deletes its key: its entry stays, with no payload, so an older
//! output folded late cannot bring the key back.
//!
//! The cache is a view of the log, not a record. Each entry names the output
//! record it came from, so a reader can check it against the stream, which
//! only the workload's holder writes, for as long as the stream keeps the
//! record.

use crate::codec::DecodeError;
use crate::output;

/// The version byte of an [`Entry`] and a [`Cursor`].
pub const VERSION: u8 = 1;

/// The longest output key a view takes, in bytes. A key is in every request
/// for its entry, so one near the size of a request could not be read back.
pub const MAX_KEY_BYTES: usize = 4096;

/// The key of the entry for output key `key` in workload `id`'s view of the
/// outputs named `view`. The name is in it, so a spec that comes to name other
/// outputs starts a view of its own and mixes none into the one before.
pub fn entry_key(id: &str, view: &str, key: &str) -> String {
    format!("{id}/{view}/{key}")
}

/// The key under which that view keeps its [`Cursor`]. Neither a workload id
/// nor an output name holds a `/`, so no entry key is a cursor key.
pub fn cursor_key(id: &str, view: &str) -> String {
    format!("{id}/{view}")
}

/// The prefix of every entry key of that view.
pub fn prefix(id: &str, view: &str) -> String {
    format!("{id}/{view}/")
}

/// One key's latest output.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Entry {
    /// The offset of the output record on the workload's output stream.
    pub at: u64,
    pub value: Value,
}

/// What an [`Entry`] holds of its output.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Value {
    /// The output's payload.
    Payload(Vec<u8>),
    /// An output with an empty payload deleted the key.
    Deleted,
    /// The payload is too large for a cache value: read the output record
    /// at the entry's offset.
    Elsewhere,
}

const ENTRY_HEADER: usize = 1 + 8 + 1;

impl Entry {
    /// Version (1), the offset (8), a flag (1): 1 with a payload, which is
    /// the rest, 0 for a deleted key and 2 for a payload kept only on the
    /// stream, both of which end there.
    pub fn encode(&self) -> Vec<u8> {
        let payload = match &self.value {
            Value::Payload(payload) => payload.as_slice(),
            Value::Deleted | Value::Elsewhere => &[],
        };
        let mut out = Vec::with_capacity(ENTRY_HEADER + payload.len());
        out.push(VERSION);
        out.extend_from_slice(&self.at.to_be_bytes());
        out.push(match self.value {
            Value::Payload(_) => 1,
            Value::Deleted => 0,
            Value::Elsewhere => 2,
        });
        out.extend_from_slice(payload);
        out
    }

    pub fn decode(bytes: &[u8]) -> Result<Entry, DecodeError> {
        if bytes.len() < ENTRY_HEADER {
            return Err(DecodeError::Truncated {
                need: ENTRY_HEADER,
                got: bytes.len(),
            });
        }
        if bytes[0] != VERSION {
            return Err(DecodeError::UnknownVersion(bytes[0]));
        }
        let at = u64::from_be_bytes(bytes[1..9].try_into().expect("eight bytes"));
        let value = match bytes[9] {
            1 => Value::Payload(bytes[ENTRY_HEADER..].to_vec()),
            0 | 2 if bytes.len() > ENTRY_HEADER => {
                return Err(DecodeError::TrailingBytes(bytes.len() - ENTRY_HEADER));
            }
            0 => Value::Deleted,
            2 => Value::Elsewhere,
            flag => return Err(DecodeError::InvalidKeyFlag(flag)),
        };
        Ok(Entry { at, value })
    }
}

/// How far a view is folded: every output before `next` is in the cache.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Cursor {
    pub next: u64,
}

impl Cursor {
    /// Version (1), then the offset (8).
    pub fn encode(&self) -> Vec<u8> {
        let mut out = Vec::with_capacity(9);
        out.push(VERSION);
        out.extend_from_slice(&self.next.to_be_bytes());
        out
    }

    pub fn decode(bytes: &[u8]) -> Result<Cursor, DecodeError> {
        if bytes.len() < 9 {
            return Err(DecodeError::Truncated {
                need: 9,
                got: bytes.len(),
            });
        }
        if bytes[0] != VERSION {
            return Err(DecodeError::UnknownVersion(bytes[0]));
        }
        if bytes.len() > 9 {
            return Err(DecodeError::TrailingBytes(bytes.len() - 9));
        }
        Ok(Cursor {
            next: u64::from_be_bytes(bytes[1..9].try_into().expect("eight bytes")),
        })
    }
}

/// What folding one output stream record gives.
#[derive(Debug, PartialEq, Eq)]
pub enum Folded {
    /// Not an output under the view's name, or one with no key: nothing.
    Nothing,
    /// An output under the view's name whose key is not UTF-8, which a cache
    /// key must be. Passed over.
    NotText,
    /// An output under the view's name whose key is longer than
    /// [`MAX_KEY_BYTES`]. Passed over.
    KeyTooLong,
    /// The entry for `key`.
    Entry { key: String, entry: Entry },
}

/// What output stream record `record`, at `offset`, gives a view of the
/// outputs named `view`. A record that does not decode gives nothing: the
/// workload's own reads fail on it first.
pub fn fold(view: &str, offset: u64, record: &[u8]) -> Folded {
    let Some((_, addressed)) = output::decode(record).ok().and_then(|r| r.output()) else {
        return Folded::Nothing;
    };
    if addressed.name != view {
        return Folded::Nothing;
    }
    let Some(key) = addressed.key else {
        return Folded::Nothing;
    };
    let Ok(key) = std::str::from_utf8(key) else {
        return Folded::NotText;
    };
    if key.len() > MAX_KEY_BYTES {
        return Folded::KeyTooLong;
    }
    Folded::Entry {
        key: key.to_owned(),
        entry: Entry {
            at: offset,
            value: if addressed.payload.is_empty() {
                Value::Deleted
            } else {
                Value::Payload(addressed.payload.to_vec())
            },
        },
    }
}

/// Whether an entry from offset `at` replaces `current`, the entry the cache
/// holds now, if any. Only a later output does, so folding again changes
/// nothing.
pub fn replaces(current: Option<&[u8]>, at: u64) -> bool {
    match current.map(Entry::decode) {
        None => true,
        Some(Ok(current)) => current.at < at,
        // Not an entry this build wrote: the fold owns the key.
        Some(Err(_)) => true,
    }
}

#[cfg(test)]
mod tests;
