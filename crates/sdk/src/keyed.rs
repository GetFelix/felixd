//! Things kept by key, in [`GROUPS`] groups by the key's SHA-256, each held
//! as the bytes it is stored as (#458).
//!
//! A snapshot is a chunk for each group that holds something, or several
//! for a group larger than one chunk, in group order. A group that has not
//! changed since the last snapshot gives the same bytes again, which felixd
//! writes once, so a snapshot costs what changed. Each chunk is `version (1)
//! | group (2) | part (2) | parts (2) | bytes`, integers big endian, and a
//! group's bytes, its parts joined, are the postcard encoding of its things
//! by key, in key order.

use std::collections::BTreeMap;

use sha2::{Digest, Sha256};

/// How many groups the things are kept in.
pub const GROUPS: u16 = 1024;

/// The most bytes of a group one chunk holds, under the 4 MiB felixd allows
/// a chunk, with room for its head.
pub const PART_BYTES: usize = (4 << 20) - 64;

const VERSION: u8 = 1;
const HEAD: usize = 7;

/// The group a key's thing is kept in.
pub fn group_of(key: &str) -> u16 {
    let hash = Sha256::digest(key.as_bytes());
    u16::from_be_bytes([hash[0], hash[1]]) % GROUPS
}

/// Why a snapshot does not restore.
#[derive(Debug, PartialEq, Eq, thiserror::Error)]
pub enum RestoreError {
    #[error("chunk {0} is too short or of a version this SDK does not read")]
    Head(usize),
    #[error("chunk {0} is out of order: groups come in order, and a group's parts in turn")]
    Order(usize),
    #[error("group {0} does not decode")]
    Group(u16),
    #[error("group {group} holds the key {key:?}, which belongs to another group")]
    Misplaced { group: u16, key: String },
    #[error("group {0} ends before its last part")]
    Short(u16),
    #[error("the thing {0:?} does not read as this service's state")]
    Thing(String),
    #[error("the call in progress for {key:?} does not match this service: {reason}")]
    InFlight { key: String, reason: String },
}

#[derive(Default)]
struct Group {
    things: BTreeMap<String, Vec<u8>>,
    /// The group's bytes as the last snapshot wrote them, until it changes.
    encoded: Option<Vec<u8>>,
}

impl Group {
    fn encoded(&mut self) -> &[u8] {
        let things = &self.things;
        self.encoded.get_or_insert_with(|| {
            postcard::to_stdvec(things).expect("a map of strings to bytes encodes")
        })
    }
}

/// The things, each as its bytes.
pub struct Keyed {
    groups: Vec<Group>,
}

impl Default for Keyed {
    fn default() -> Keyed {
        Keyed {
            groups: (0..GROUPS).map(|_| Group::default()).collect(),
        }
    }
}

impl Keyed {
    /// The bytes of the thing with `key`, if there is one.
    pub fn get(&self, key: &str) -> Option<&[u8]> {
        self.groups[usize::from(group_of(key))]
            .things
            .get(key)
            .map(Vec::as_slice)
    }

    /// Keeps `bytes` as the thing with `key`.
    pub fn put(&mut self, key: &str, bytes: Vec<u8>) {
        let group = &mut self.groups[usize::from(group_of(key))];
        if group.things.get(key) != Some(&bytes) {
            group.things.insert(key.to_owned(), bytes);
            group.encoded = None;
        }
    }

    /// Forgets the thing with `key`.
    pub fn remove(&mut self, key: &str) {
        let group = &mut self.groups[usize::from(group_of(key))];
        if group.things.remove(key).is_some() {
            group.encoded = None;
        }
    }

    /// How many things there are.
    pub fn len(&self) -> usize {
        self.groups.iter().map(|g| g.things.len()).sum()
    }

    pub fn is_empty(&self) -> bool {
        self.groups.iter().all(|g| g.things.is_empty())
    }

    /// The keys of group `group`, in order.
    pub fn keys_in(&self, group: u16) -> Vec<String> {
        self.groups
            .get(usize::from(group))
            .map(|g| g.things.keys().cloned().collect())
            .unwrap_or_default()
    }

    /// Every thing, by group and then by key.
    pub fn iter(&self) -> impl Iterator<Item = (&str, &[u8])> {
        self.groups.iter().flat_map(|g| {
            g.things
                .iter()
                .map(|(key, bytes)| (key.as_str(), bytes.as_slice()))
        })
    }

    /// The snapshot's chunks. Only the groups that changed since the last
    /// one are encoded again.
    pub fn snapshot(&mut self) -> Vec<Vec<u8>> {
        let mut chunks = Vec::new();
        for (number, group) in self.groups.iter_mut().enumerate() {
            if group.things.is_empty() {
                continue;
            }
            let number = number as u16;
            let bytes = group.encoded();
            let parts: Vec<&[u8]> = bytes.chunks(PART_BYTES).collect();
            let count = u16::try_from(parts.len()).expect("a group is under 256 GiB");
            for (part, slice) in parts.into_iter().enumerate() {
                let mut chunk = Vec::with_capacity(HEAD + slice.len());
                chunk.push(VERSION);
                chunk.extend(number.to_be_bytes());
                chunk.extend((part as u16).to_be_bytes());
                chunk.extend(count.to_be_bytes());
                chunk.extend(slice);
                chunks.push(chunk);
            }
        }
        chunks
    }

    /// The things a snapshot's chunks hold.
    pub fn restore<'a>(chunks: impl IntoIterator<Item = &'a [u8]>) -> Result<Keyed, RestoreError> {
        let mut keyed = Keyed::default();
        // The group being read, its parts so far and how many it has.
        let mut open: Option<(u16, Vec<u8>, u16)> = None;
        let mut last: Option<u16> = None;
        for (index, chunk) in chunks.into_iter().enumerate() {
            if chunk.len() < HEAD || chunk[0] != VERSION {
                return Err(RestoreError::Head(index));
            }
            let number = u16::from_be_bytes([chunk[1], chunk[2]]);
            let part = u16::from_be_bytes([chunk[3], chunk[4]]);
            let parts = u16::from_be_bytes([chunk[5], chunk[6]]);
            let body = &chunk[HEAD..];
            if number >= GROUPS || parts == 0 || part >= parts {
                return Err(RestoreError::Head(index));
            }
            match &mut open {
                Some((group, bytes, count)) if *group == number => {
                    if part as usize != bytes_parts(bytes.len()) || parts != *count {
                        return Err(RestoreError::Order(index));
                    }
                    bytes.extend(body);
                }
                Some((group, ..)) => return Err(RestoreError::Short(*group)),
                None => {
                    if part != 0 || last.is_some_and(|last| number <= last) {
                        return Err(RestoreError::Order(index));
                    }
                    open = Some((number, body.to_vec(), parts));
                }
            }
            if let Some((group, bytes, count)) = &open
                && part + 1 == *count
            {
                let (group, bytes) = (*group, bytes.clone());
                keyed.fill(group, &bytes)?;
                last = Some(group);
                open = None;
            }
        }
        if let Some((group, ..)) = open {
            return Err(RestoreError::Short(group));
        }
        Ok(keyed)
    }

    fn fill(&mut self, number: u16, bytes: &[u8]) -> Result<(), RestoreError> {
        let things: BTreeMap<String, Vec<u8>> =
            postcard::from_bytes(bytes).map_err(|_| RestoreError::Group(number))?;
        if things.is_empty() {
            return Err(RestoreError::Group(number));
        }
        if let Some(key) = things.keys().find(|key| group_of(key) != number) {
            return Err(RestoreError::Misplaced {
                group: number,
                key: key.clone(),
            });
        }
        let group = &mut self.groups[usize::from(number)];
        group.things = things;
        // The bytes it was restored from are the ones it encodes to.
        group.encoded = Some(bytes.to_vec());
        Ok(())
    }
}

/// How many whole parts `len` bytes of a group are.
fn bytes_parts(len: usize) -> usize {
    len / PART_BYTES
}

#[cfg(test)]
mod tests;
