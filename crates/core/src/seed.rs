//! A workload that starts from another workload's state (#480).
//!
//! A copy starts from a seed: the source's state after its step `at`, taken
//! once and kept as chunks in cache `chunks` under the namespace's keyed
//! addresses (#77), as an archived snapshot's are. The copy's spec names the
//! seed ([`crate::spec::WorkloadSpec::start_from`]), so every start from the
//! initial state (a holder, `check`, `replay`) restores the seed instead,
//! and none of them needs the source again.

use serde::{Deserialize, Serialize};

use crate::alarm::Alarm;
use crate::output::{EffectId, OutputHeader};
use crate::snapshot::{ChunkRef, Hash, Manifest, SnapshotHeader, Taken};

/// The record level a spec that starts from a seed needs: a build below it
/// would start the copy from an empty state.
pub const READS: u32 = 18;

/// The most chunks a seed names: a state of up to 1 GiB at
/// [`crate::snapshot::MAX_CHUNK_BYTES`] a chunk, in a spec record of about
/// 40 KB, which every node, admission and the scheduler read whole.
pub const MAX_CHUNKS: usize = 256;

/// The index the seed's alarm goes by in the copy. A step's outputs are at
/// most one write, of which no record takes less than 20 bytes, so no step
/// has this many.
pub const ALARM_INDEX: u32 = u32::MAX;
const _: () = assert!(crate::MAX_WRITE_BYTES / 20 < ALARM_INDEX as usize);

/// The most requests a seed carries as outstanding.
pub const MAX_OUTSTANDING: usize = 1024;

/// What a spec says of the state its workload starts from.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Seed {
    /// The workload whose state it is, for a person to see where a copy came
    /// from. Not a grant: the seed is what is restored.
    pub workload: String,
    /// The source's step after which the state is taken, on its step log.
    pub at: u64,
    /// The sha256 of the module that ran the source at `at`, which the copy
    /// has to run.
    pub module: String,
    /// The state's chunks, in order.
    pub chunks: Vec<SeedChunk>,
    /// The requests the source had outstanding at `at`, which the copy is
    /// answered `unknown`.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub outstanding: Vec<SeedRequest>,
    /// The alarm in force at `at`, kept if the copy binds the alarm's kind.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub alarm: Option<SeedAlarm>,
}

/// A chunk of a seed: its sha256 and its keyed address in `chunks`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SeedChunk {
    pub sha256: String,
    pub address: String,
}

/// A request of the source's, by the step that asked it and its place.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SeedRequest {
    pub input_offset: u64,
    pub index: u32,
    pub epoch: u64,
}

/// The alarm in force at `at`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SeedAlarm {
    pub input_offset: u64,
    pub index: u32,
    pub due: u64,
}

/// Why a seed can't be used.
#[derive(Debug, thiserror::Error, PartialEq, Eq)]
pub enum InvalidSeed {
    #[error("the seed's source is not a workload id: {0}")]
    Source(String),
    #[error("the seed's module is not a sha256 in hex: {0}")]
    Module(String),
    #[error("the seed names {0} chunks, and at most {MAX_CHUNKS} may be named")]
    Chunks(usize),
    #[error("a seed chunk's {0} is not a sha256 in hex: {1}")]
    Chunk(&'static str, String),
    #[error("the seed carries {0} outstanding requests, and at most {MAX_OUTSTANDING} may be")]
    Outstanding(usize),
    #[error("the seed's outstanding requests are not in order, or one is twice")]
    Order,
    #[error("the copy starts from the state of module {seed}, and its spec runs module {spec}")]
    OtherModule { seed: String, spec: String },
}

impl Seed {
    /// Whether the seed is well formed, for a spec whose module is `module`.
    pub fn validate(&self, module: &str) -> Result<(), InvalidSeed> {
        crate::names::validate_id(&self.workload)
            .map_err(|_| InvalidSeed::Source(self.workload.clone()))?;
        if parse_hash(&self.module).is_none() {
            return Err(InvalidSeed::Module(self.module.clone()));
        }
        if self.module != module {
            return Err(InvalidSeed::OtherModule {
                seed: self.module.clone(),
                spec: module.to_owned(),
            });
        }
        if self.chunks.len() > MAX_CHUNKS {
            return Err(InvalidSeed::Chunks(self.chunks.len()));
        }
        for chunk in &self.chunks {
            if parse_hash(&chunk.sha256).is_none() {
                return Err(InvalidSeed::Chunk("sha256", chunk.sha256.clone()));
            }
            if parse_hash(&chunk.address).is_none() {
                return Err(InvalidSeed::Chunk("address", chunk.address.clone()));
            }
        }
        if self.outstanding.len() > MAX_OUTSTANDING {
            return Err(InvalidSeed::Outstanding(self.outstanding.len()));
        }
        let ids: Vec<(u64, u32)> = self
            .outstanding
            .iter()
            .map(|r| (r.input_offset, r.index))
            .collect();
        if ids.windows(2).any(|pair| pair[0] >= pair[1]) {
            return Err(InvalidSeed::Order);
        }
        Ok(())
    }

    /// The seed as a manifest whose chunks are in `chunks`, for the code that
    /// restores keyed snapshots: a state that has stepped no input of the
    /// copy's, with the source's outstanding count and alarm.
    ///
    /// # Panics
    ///
    /// On a seed that [`Seed::validate`] refuses.
    pub fn manifest(&self) -> Manifest {
        let header = SnapshotHeader {
            input_offset: 0,
            output_tail: 0,
            outstanding: self.outstanding.len() as u64,
            alarm: self.alarm(),
        };
        Manifest {
            taken: Taken { header, epoch: 0 },
            chunks: self
                .chunks
                .iter()
                .map(|c| ChunkRef {
                    sha256: parse_hash(&c.sha256).expect("a validated seed"),
                    offset: 0,
                })
                .collect(),
            abi: None,
            addresses: self
                .chunks
                .iter()
                .map(|c| parse_hash(&c.address).expect("a validated seed"))
                .collect(),
        }
    }

    /// The alarm in force at `at`, as the copy's instance holds one. It goes
    /// by the source's step with [`ALARM_INDEX`], an id no step of the copy's
    /// can give a request, so a firing of it is never taken for one of an
    /// alarm the copy sets, nor the other way round. `index` in the seed is
    /// the source's, for people.
    pub fn alarm(&self) -> Option<Alarm> {
        self.alarm.map(|a| Alarm {
            request: OutputHeader {
                input_offset: a.input_offset,
                index: ALARM_INDEX,
            },
            due: a.due,
        })
    }

    /// The greatest epoch the seed's requests name. A copy's holders take
    /// epochs above it, so no request the copy asks has the id of one the
    /// seed carries.
    pub fn epoch_floor(&self) -> u64 {
        self.outstanding.iter().map(|r| r.epoch).max().unwrap_or(0)
    }

    /// The requests the copy is answered `unknown`, in order.
    pub fn requests(&self) -> impl Iterator<Item = EffectId> + '_ {
        self.outstanding.iter().map(|r| EffectId {
            header: OutputHeader {
                input_offset: r.input_offset,
                index: r.index,
            },
            epoch: r.epoch,
        })
    }
}

/// `text` as a sha256, if it is 64 lowercase hex digits.
pub fn parse_hash(text: &str) -> Option<Hash> {
    if text.len() != 64 || !text.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f')) {
        return None;
    }
    let mut hash = [0; 32];
    for (i, byte) in hash.iter_mut().enumerate() {
        *byte = u8::from_str_radix(&text[2 * i..2 * i + 2], 16).ok()?;
    }
    Some(hash)
}

/// `hash` as 64 lowercase hex digits.
pub fn hex(hash: &Hash) -> String {
    hash.iter().map(|b| format!("{b:02x}")).collect()
}

#[cfg(test)]
mod tests;
