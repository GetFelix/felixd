//! The records on a workload's snapshot stream.
//!
//! A version 3 snapshot is chunk records followed by one manifest record.
//! Each is `version (1) | kind (1) | epoch (8) | body`, integers big endian,
//! where `epoch` is the writer's lease epoch. A chunk's body is `sha256 (32) |
//! bytes`. A manifest's is `input_offset (8) | output_tail (8) | count (4)`,
//! then for each chunk its `sha256 (32) | offset (8)`, the offset on the
//! snapshot stream of a chunk record holding it. Only a manifest is a
//! snapshot, and it may name chunks written for an earlier one. A manifest
//! taken while the workload had effect requests outstanding ends with
//! `outstanding (8)`, their count (#71); one without it has none, so a
//! manifest with none outstanding reads the same in a build from before it.
//! A pinned workload's manifest also names the determinism ABI it ran under
//! (#62): `outstanding (8) | abi_len (1) | abi`, the count written even when
//! it is 0. An unpinned workload's manifest has no ABI and reads the same in
//! a build from before it.
//!
//! A manifest taken while the workload had an alarm (#456) is kind 6, or 7
//! for one whose chunks are in the `chunks` cache, and always ends with
//! `outstanding (8) | abi_len (1) | abi | request input offset (8) | request
//! index (4) | due (8)`, where `abi_len` is 0 for an unpinned workload. A
//! build below [`crate::alarm::READS`] does not read it.
//!
//! An upgrade record, kind 2 with epoch 0, has the body `at (8) | specs_from
//! (8)`: `felixd run --upgrade-at` writes it before the spec that names the
//! upgrade, see [`Pending`].
//!
//! A rendering, kind 3, has the body `input_offset (8) | text`: what the
//! workload's `inspect` returned for the state of the manifest just before
//! it, as UTF-8, so the state can be read without the module (#76). Only a
//! spec with `render` has them, and it needs record level 3.
//!
//! A version 2 record is a whole snapshot, `version | input_offset (8) |
//! output_tail (8) | epoch (8) | state`, and reads as one chunk. Version 1
//! has no epoch and reads as epoch 0.

use std::collections::BTreeMap;

use sha2::{Digest, Sha256};

use crate::alarm::Alarm;
use crate::codec::{DecodeError, Reader};
use crate::output::OutputHeader;
use crate::spec::validate_abi;

const VERSION: u8 = 3;
const WHOLE: u8 = 2;
const UNSTAMPED: u8 = 1;
const CHUNK: u8 = 0;
const MANIFEST: u8 = 1;
const UPGRADE: u8 = 2;
const RENDERING: u8 = 3;
const STAMP: u8 = 4;
const KEYED_MANIFEST: u8 = 5;
const ALARM_MANIFEST: u8 = 6;
const ALARM_KEYED_MANIFEST: u8 = 7;

/// The record level that reads a manifest whose chunks are in the `chunks`
/// cache (kind 5, #77), written only on the archive.
pub const KEYED_MANIFEST_READS: u32 = 15;

/// The most chunks a snapshot may have.
pub const MAX_CHUNKS: u32 = 65_536;
/// The largest chunk a snapshot may have.
pub const MAX_CHUNK_BYTES: usize = 4 << 20;
/// The longest rendering written beside a snapshot. A longer one is left
/// out, so a snapshot never waits on a write larger than a chunk.
pub const MAX_RENDERING_BYTES: usize = 4 << 20;

/// A chunk's sha256.
pub type Hash = [u8; 32];

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct SnapshotHeader {
    /// Offset of the last input the state includes.
    pub input_offset: u64,
    /// The output stream's next offset when the snapshot was taken: every
    /// output of inputs up to `input_offset` lies below it.
    pub output_tail: u64,
    /// The effect requests outstanding when the snapshot was taken: asked
    /// for, not held, and not yet answered by a response the workload has
    /// stepped (#71). A restore carries it on, so the bound on outstanding
    /// requests holds the same requests on every replay. 0 in a whole
    /// snapshot and in a manifest that does not end with it.
    pub outstanding: u64,
    /// The workload's alarm in force when the snapshot was taken (#456). A
    /// restore carries it on, so the next holder knows it without the old
    /// output. `None` in a manifest that names none.
    pub alarm: Option<Alarm>,
}

/// A decoded snapshot header and the epoch of the owner that wrote it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Taken {
    pub header: SnapshotHeader,
    pub epoch: u64,
}

/// Where a manifest finds one of its chunks.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ChunkRef {
    pub sha256: Hash,
    /// The offset on the snapshot stream of a chunk record holding it.
    pub offset: u64,
}

/// A snapshot made of chunks, in order.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Manifest {
    pub taken: Taken,
    pub chunks: Vec<ChunkRef>,
    /// The determinism ABI the workload ran under, for a workload pinned to
    /// one (#62). `None` for an unpinned workload and for a manifest from a
    /// build before it, which restores as before.
    pub abi: Option<String>,
    /// For a manifest whose chunks are in the `chunks` cache (#77), each
    /// chunk's keyed address there, in order; the offsets in `chunks` are
    /// then 0. Empty for a manifest whose chunks are on its stream.
    pub addresses: Vec<Hash>,
}

impl Manifest {
    /// Whether its chunks are in the `chunks` cache, not on its stream.
    pub fn keyed(&self) -> bool {
        !self.addresses.is_empty()
    }
}

/// A decoded record of a snapshot stream.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Record<'a> {
    /// A version 1 or 2 snapshot, its state in one piece.
    Whole(Taken, &'a [u8]),
    /// One chunk of a snapshot. Not a snapshot by itself.
    Chunk {
        epoch: u64,
        sha256: Hash,
        bytes: &'a [u8],
    },
    /// A snapshot.
    Manifest(Manifest),
    /// An upgrade about to be recorded. Not a snapshot.
    Upgrade(Pending),
    /// The state of the manifest just before it, as the workload's `inspect`
    /// renders it (#76). Not a snapshot.
    Rendering {
        epoch: u64,
        input_offset: u64,
        text: &'a str,
    },
    /// When the input the manifest before it covers was appended, in
    /// microseconds since the Unix epoch. Written only on the archive (#76),
    /// so a time can be read from it after the inputs are deleted. Not a
    /// snapshot.
    Stamp {
        epoch: u64,
        input_offset: u64,
        micros: u64,
    },
}

/// An upgrade at input `at` that `felixd run` checked against the snapshot
/// stream and is about to record in a spec. It is appended with `publish_if`
/// at the tail the check read, so no snapshot landed in between, and an owner
/// whose spec predates it writes no snapshot once it has seen it: that owner
/// may be running the old module past `at`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Pending {
    /// The first input the new module runs.
    pub at: u64,
    /// The `sys.specs` tail when it was written. The spec naming the upgrade,
    /// and every spec that knows of it, has its record at or after this.
    pub specs_from: u64,
}

impl Pending {
    /// Whether it binds an owner running spec record `record`, which it does
    /// unless that spec was written after it.
    pub fn binds(&self, record: Option<u64>) -> bool {
        record.is_none_or(|r| r < self.specs_from)
    }
}

impl Record<'_> {
    /// The epoch of the owner that wrote the record.
    pub fn epoch(&self) -> u64 {
        match self {
            Record::Whole(taken, _) => taken.epoch,
            Record::Chunk { epoch, .. }
            | Record::Rendering { epoch, .. }
            | Record::Stamp { epoch, .. } => *epoch,
            Record::Manifest(manifest) => manifest.taken.epoch,
            Record::Upgrade(_) => 0,
        }
    }

    /// The snapshot's header, unless this is a chunk.
    pub fn taken(&self) -> Option<Taken> {
        match self {
            Record::Whole(taken, _) => Some(*taken),
            Record::Chunk { .. }
            | Record::Upgrade(_)
            | Record::Rendering { .. }
            | Record::Stamp { .. } => None,
            Record::Manifest(manifest) => Some(manifest.taken),
        }
    }
}

/// The sha256 of a chunk.
pub fn sha256(bytes: &[u8]) -> Hash {
    Sha256::digest(bytes).into()
}

/// Builds a version 2 snapshot record from its header, the writer's epoch and
/// the workload's whole state.
pub fn encode(header: SnapshotHeader, epoch: u64, state: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(25 + state.len());
    out.push(WHOLE);
    out.extend(header.input_offset.to_be_bytes());
    out.extend(header.output_tail.to_be_bytes());
    out.extend(epoch.to_be_bytes());
    out.extend(state);
    out
}

/// Builds a chunk record. `sha256` is the chunk's hash, from [`sha256`] or a
/// [`Plan`].
pub fn encode_chunk(epoch: u64, sha256: &Hash, bytes: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(42 + bytes.len());
    out.extend([VERSION, CHUNK]);
    out.extend(epoch.to_be_bytes());
    out.extend(sha256);
    out.extend(bytes);
    out
}

/// Builds a manifest record.
pub fn encode_manifest(manifest: &Manifest) -> Vec<u8> {
    let keyed = manifest.keyed();
    let mut out = Vec::with_capacity(30 + 72 * manifest.chunks.len());
    let alarm = manifest.taken.header.alarm;
    out.extend([
        VERSION,
        match (keyed, alarm.is_some()) {
            (false, false) => MANIFEST,
            (true, false) => KEYED_MANIFEST,
            (false, true) => ALARM_MANIFEST,
            (true, true) => ALARM_KEYED_MANIFEST,
        },
    ]);
    out.extend(manifest.taken.epoch.to_be_bytes());
    out.extend(manifest.taken.header.input_offset.to_be_bytes());
    out.extend(manifest.taken.header.output_tail.to_be_bytes());
    out.extend((manifest.chunks.len() as u32).to_be_bytes());
    for (n, chunk) in manifest.chunks.iter().enumerate() {
        out.extend(chunk.sha256);
        match manifest.addresses.get(n) {
            Some(address) if keyed => out.extend(address),
            _ => out.extend(chunk.offset.to_be_bytes()),
        }
    }
    if manifest.taken.header.outstanding > 0 || manifest.abi.is_some() || alarm.is_some() {
        out.extend(manifest.taken.header.outstanding.to_be_bytes());
    }
    if let Some(abi) = &manifest.abi {
        out.push(u8::try_from(abi.len()).expect("a pinned ABI is at most 64 bytes"));
        out.extend(abi.as_bytes());
    } else if alarm.is_some() {
        out.push(0);
    }
    if let Some(alarm) = alarm {
        out.extend(alarm.request.input_offset.to_be_bytes());
        out.extend(alarm.request.index.to_be_bytes());
        out.extend(alarm.due.to_be_bytes());
    }
    out
}

/// Builds an upgrade record.
pub fn encode_upgrade(pending: &Pending) -> Vec<u8> {
    let mut out = Vec::with_capacity(26);
    out.extend([VERSION, UPGRADE]);
    out.extend(0u64.to_be_bytes());
    out.extend(pending.at.to_be_bytes());
    out.extend(pending.specs_from.to_be_bytes());
    out
}

/// Builds a rendering record: `text`, what `inspect` returned for the state
/// at `input_offset`, written by the owner at `epoch` right after the
/// manifest of that state.
pub fn encode_rendering(epoch: u64, input_offset: u64, text: &str) -> Vec<u8> {
    let mut out = Vec::with_capacity(18 + text.len());
    out.extend([VERSION, RENDERING]);
    out.extend(epoch.to_be_bytes());
    out.extend(input_offset.to_be_bytes());
    out.extend(text.as_bytes());
    out
}

/// The record of when the input at `input_offset` was appended, written
/// after an archived snapshot of it (#76).
pub fn encode_stamp(epoch: u64, input_offset: u64, micros: u64) -> Vec<u8> {
    let mut out = Vec::with_capacity(26);
    out.extend([VERSION, STAMP]);
    out.extend(epoch.to_be_bytes());
    out.extend(input_offset.to_be_bytes());
    out.extend(micros.to_be_bytes());
    out
}

/// Reads a snapshot stream record.
pub fn decode(record: &[u8]) -> Result<Record<'_>, DecodeError> {
    let mut r = Reader::new(record);
    match r.u8()? {
        UNSTAMPED => {
            let header = read_header(&mut r)?;
            Ok(Record::Whole(Taken { header, epoch: 0 }, r.rest()))
        }
        WHOLE => {
            let header = read_header(&mut r)?;
            let epoch = r.u64()?;
            Ok(Record::Whole(Taken { header, epoch }, r.rest()))
        }
        VERSION => {
            let kind = r.u8()?;
            if ![
                CHUNK,
                MANIFEST,
                UPGRADE,
                RENDERING,
                STAMP,
                KEYED_MANIFEST,
                ALARM_MANIFEST,
                ALARM_KEYED_MANIFEST,
            ]
            .contains(&kind)
            {
                return Err(DecodeError::UnknownKind(kind));
            }
            let epoch = r.u64()?;
            if kind == RENDERING {
                let input_offset = r.u64()?;
                let text = std::str::from_utf8(r.rest()).map_err(|_| DecodeError::BadText)?;
                return Ok(Record::Rendering {
                    epoch,
                    input_offset,
                    text,
                });
            }
            if kind == STAMP {
                let input_offset = r.u64()?;
                let micros = r.u64()?;
                if r.remaining() > 0 {
                    return Err(DecodeError::TrailingBytes(r.remaining()));
                }
                return Ok(Record::Stamp {
                    epoch,
                    input_offset,
                    micros,
                });
            }
            if kind == UPGRADE {
                let pending = Pending {
                    at: r.u64()?,
                    specs_from: r.u64()?,
                };
                if r.remaining() > 0 {
                    return Err(DecodeError::TrailingBytes(r.remaining()));
                }
                return Ok(Record::Upgrade(pending));
            }
            if kind == CHUNK {
                return Ok(Record::Chunk {
                    epoch,
                    sha256: r.array()?,
                    bytes: r.rest(),
                });
            }
            let mut header = read_header(&mut r)?;
            let count = r.u32()?;
            if count > MAX_CHUNKS {
                return Err(DecodeError::TooManyChunks(count));
            }
            let keyed = kind == KEYED_MANIFEST || kind == ALARM_KEYED_MANIFEST;
            let alarmed = kind == ALARM_MANIFEST || kind == ALARM_KEYED_MANIFEST;
            let mut chunks = Vec::with_capacity((count as usize).min(r.remaining() / 40));
            let mut addresses = Vec::new();
            for _ in 0..count {
                let sha256 = r.array()?;
                let offset = if keyed {
                    addresses.push(r.array()?);
                    0
                } else {
                    r.u64()?
                };
                chunks.push(ChunkRef { sha256, offset });
            }
            let mut abi = None;
            if alarmed {
                header.outstanding = r.u64()?;
                let len = r.u8()?;
                if len > 0 {
                    let bytes = r.bytes(usize::from(len))?;
                    let named = std::str::from_utf8(bytes)
                        .ok()
                        .filter(|a| validate_abi(a).is_ok())
                        .ok_or(DecodeError::BadAbi)?;
                    abi = Some(named.to_owned());
                }
                header.alarm = Some(Alarm {
                    request: OutputHeader {
                        input_offset: r.u64()?,
                        index: r.u32()?,
                    },
                    due: r.u64()?,
                });
            }
            let trailer = if alarmed { 0 } else { r.remaining() };
            if trailer == 8 || trailer > 9 {
                header.outstanding = r.u64()?;
            }
            if trailer > 9 {
                let len = r.u8()?;
                let bytes = r.bytes(usize::from(len))?;
                let named = std::str::from_utf8(bytes)
                    .ok()
                    .filter(|a| validate_abi(a).is_ok())
                    .ok_or(DecodeError::BadAbi)?;
                abi = Some(named.to_owned());
            }
            if r.remaining() > 0 {
                return Err(DecodeError::TrailingBytes(r.remaining()));
            }
            Ok(Record::Manifest(Manifest {
                taken: Taken { header, epoch },
                chunks,
                abi,
                addresses,
            }))
        }
        other => Err(DecodeError::UnknownVersion(other)),
    }
}

fn read_header(r: &mut Reader<'_>) -> Result<SnapshotHeader, DecodeError> {
    Ok(SnapshotHeader {
        input_offset: r.u64()?,
        output_tail: r.u64()?,
        outstanding: 0,
        alarm: None,
    })
}

/// Why a chunk record does not hold the chunk a manifest names.
#[derive(Debug, PartialEq, Eq, thiserror::Error)]
pub enum ChunkError {
    #[error("record at offset {offset} does not decode: {error}")]
    Undecodable { offset: u64, error: DecodeError },
    #[error("record at offset {0} is not a chunk")]
    NotAChunk(u64),
    #[error("chunk at offset {0} does not have the hash its manifest names")]
    HashMismatch(u64),
}

/// The bytes of the chunk `chunk` names, from `record`, the record at its
/// offset. The hash is checked against the bytes, not only the record's
/// stored hash.
pub fn read_chunk<'a>(chunk: &ChunkRef, record: &'a [u8]) -> Result<&'a [u8], ChunkError> {
    let offset = chunk.offset;
    match decode(record) {
        Ok(Record::Chunk {
            sha256: stored,
            bytes,
            ..
        }) => {
            if stored == chunk.sha256 && sha256(bytes) == chunk.sha256 {
                Ok(bytes)
            } else {
                Err(ChunkError::HashMismatch(offset))
            }
        }
        Ok(_) => Err(ChunkError::NotAChunk(offset)),
        Err(error) => Err(ChunkError::Undecodable { offset, error }),
    }
}

/// What to write for a new snapshot, given the previous manifest.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Plan {
    /// Each chunk's hash, in order.
    pub hashes: Vec<Hash>,
    /// The indexes of the chunks to write as chunk records, in order. A chunk
    /// the previous manifest holds, or an earlier chunk of this snapshot
    /// already holds, is not written again.
    pub write: Vec<usize>,
    sources: Vec<Source>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Source {
    /// A chunk record already on the stream.
    At(u64),
    /// The `n`th record of [`Plan::write`].
    Written(usize),
}

/// Plans a snapshot of `chunks`. A chunk whose hash `previous` names is
/// referenced at the offset `previous` gives it.
pub fn plan(previous: Option<&Manifest>, chunks: &[&[u8]]) -> Plan {
    let mut planner = Planner::new(previous);
    let write = chunks
        .iter()
        .enumerate()
        .filter_map(|(i, chunk)| planner.add(chunk).map(|_| i))
        .collect();
    Plan {
        hashes: planner.hashes,
        write,
        sources: planner.sources,
    }
}

/// Plans a snapshot a chunk at a time, as the chunks arrive, so a writer
/// holds only the chunks it has yet to write and never the whole snapshot.
/// It decides as [`plan`] does.
#[derive(Clone, Debug)]
pub struct Planner {
    /// The offset of the first chunk of each hash the previous manifest
    /// names.
    previous: BTreeMap<Hash, u64>,
    /// Which chunk record of this snapshot holds each hash written so far.
    written: BTreeMap<Hash, usize>,
    hashes: Vec<Hash>,
    sources: Vec<Source>,
}

impl Planner {
    pub fn new(previous: Option<&Manifest>) -> Planner {
        let mut held = BTreeMap::new();
        for chunk in previous.map_or(&[][..], |m| &m.chunks[..]) {
            held.entry(chunk.sha256).or_insert(chunk.offset);
        }
        Planner {
            previous: held,
            written: BTreeMap::new(),
            hashes: Vec::new(),
            sources: Vec::new(),
        }
    }

    /// Takes the next chunk. Returns its hash if it is to be written as the
    /// next chunk record, and `None` if a record already holds it.
    pub fn add(&mut self, chunk: &[u8]) -> Option<Hash> {
        let hash = sha256(chunk);
        self.hashes.push(hash);
        let (source, write) = if let Some(&offset) = self.previous.get(&hash) {
            (Source::At(offset), false)
        } else if let Some(&n) = self.written.get(&hash) {
            (Source::Written(n), false)
        } else {
            let n = self.written.len();
            self.written.insert(hash, n);
            (Source::Written(n), true)
        };
        self.sources.push(source);
        write.then_some(hash)
    }

    /// The chunks taken so far.
    pub fn chunks(&self) -> usize {
        self.hashes.len()
    }

    /// The chunk records to write so far.
    pub fn writes(&self) -> usize {
        self.written.len()
    }

    /// The manifest of the chunks taken so far, once the records
    /// [`Planner::add`] asked for are on the stream at `written_at`, in the
    /// same order. `None` if `written_at` does not have one offset per
    /// record.
    pub fn manifest(
        &self,
        taken: Taken,
        abi: Option<&str>,
        written_at: &[u64],
    ) -> Option<Manifest> {
        manifest(
            &self.hashes,
            &self.sources,
            self.writes(),
            taken,
            abi,
            written_at,
        )
    }
}

fn manifest(
    hashes: &[Hash],
    sources: &[Source],
    writes: usize,
    taken: Taken,
    abi: Option<&str>,
    written_at: &[u64],
) -> Option<Manifest> {
    if written_at.len() != writes {
        return None;
    }
    let chunks = hashes
        .iter()
        .zip(sources)
        .map(|(&sha256, source)| ChunkRef {
            sha256,
            offset: match *source {
                Source::At(offset) => offset,
                Source::Written(n) => written_at[n],
            },
        })
        .collect();
    Some(Manifest {
        taken,
        chunks,
        abi: abi.map(str::to_owned),
        addresses: Vec::new(),
    })
}

impl Plan {
    /// The manifest, once the chunk records in [`Plan::write`] are on the
    /// stream at `written_at`, in the same order. `None` if `written_at` does
    /// not have one offset per record written.
    pub fn manifest(
        &self,
        taken: Taken,
        abi: Option<&str>,
        written_at: &[u64],
    ) -> Option<Manifest> {
        manifest(
            &self.hashes,
            &self.sources,
            self.write.len(),
            taken,
            abi,
            written_at,
        )
    }
}

/// Whether the input appended at `micros` starts a new interval of
/// `interval_ms`, counted from the Unix epoch, after the input before it,
/// appended at `previous`. Both times are the broker's append stamps on the
/// input stream, never a node's clock, so every node snapshots at the same
/// inputs. The first input has no previous one and starts nothing.
pub fn starts_interval(interval_ms: u64, previous: Option<u64>, micros: u64) -> bool {
    let Some(previous) = previous else {
        return false;
    };
    let width = interval_ms.saturating_mul(1000).max(1);
    micros / width > previous / width
}

#[cfg(test)]
mod tests;
