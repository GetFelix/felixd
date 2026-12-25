//! The calls stream (#457): `wl.<id>.calls`, where a workload's holder copies
//! the calls other workloads ask of it, and which it merges into its input.
//!
//! A workload asks another with an effect of kind [`KIND`], under a name bound
//! to the other's id ([`callee`]). The request is a record on the asker's own
//! output stream, as every request is. The callee's holder follows the output
//! stream of every workload whose spec binds it, and copies each such request
//! here as a [`Copy`]: the asker's id, the request's place on the asker's
//! output, and the call. Only the asker's holder can have written a record on
//! its output, so the copy says who asked without the call saying so.
//!
//! The stream is fenced as the response stream is: a holder appends a
//! [`Claim`] before it copies anything, with how far it has copied from each
//! asker, and every later append is conditional on the tail it expects. So a
//! new holder copies each call once, from where the last claim and the copies
//! after it reached.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

use crate::DecodeError;
use crate::names::validate_id;
use crate::output::{EffectId, OutputHeader};

/// The effect kind of a call to another workload. Its target is the callee's
/// id, or a prefix such as `orders/` with the request's path a number, for
/// the workload `orders-<number>`. Its body is a call, a head and a body
/// ([`super::Call`]), and its `ok` result is the answer, a head and a body
/// ([`super::Answer`]).
pub const KIND: &str = "felixd:workload/call@0.1.0";

/// The `error` codes of a call to another workload, after the web calls'
/// (#455).
pub mod error {
    /// The request's target names no workload ([`super::callee`]).
    pub const NO_CALLEE: u32 = 32;
    /// The request's body is not a call, a head and a body.
    pub const NOT_A_CALL: u32 = 33;
    /// A call takes no credential.
    pub const CREDENTIAL: u32 = 34;
    /// The callee answered, and the answer can't be read: its entry doesn't
    /// decode, or it was too large for the cache and its record is gone or
    /// the asker can't read the callee's output.
    pub const UNREADABLE_ANSWER: u32 = 35;
}

const VERSION: u8 = 1;
const CLAIM: u8 = 1;
const COPY: u8 = 2;

/// The workload a request of [`KIND`] calls, from its target: the target
/// itself, or `<prefix>-<n>` for a target `<prefix>/<n>` with `n` decimal
/// digits. `None` when that is no workload id.
pub fn callee(target: &str) -> Option<String> {
    let id = match target.split_once('/') {
        None => target.to_owned(),
        Some((prefix, n)) if !n.is_empty() && n.bytes().all(|b| b.is_ascii_digit()) => {
            format!("{prefix}-{n}")
        }
        Some(_) => return None,
    };
    validate_id(&id).is_ok().then_some(id)
}

/// Whether a binding's target can reach `callee`: the same id, or a prefix
/// `p/` that [`callee`] turns into it.
pub fn binds(target: &str, callee: &str) -> bool {
    match target.strip_suffix('/') {
        Some(prefix) => callee
            .strip_prefix(prefix)
            .and_then(|rest| rest.strip_prefix('-'))
            .is_some_and(|n| !n.is_empty() && n.bytes().all(|b| b.is_ascii_digit())),
        None => target == callee,
    }
}

/// A holder's claim on the calls stream, before it copies anything.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Claim {
    /// The holder's epoch.
    pub epoch: u64,
    /// For each asker, the offset on its output stream from which nothing is
    /// copied yet. A copy after the claim moves its asker's on.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub reached: BTreeMap<String, u64>,
}

/// A call another workload asked, copied from its output stream.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Copy {
    /// The holder's epoch that copied it.
    pub epoch: u64,
    /// The workload that asked.
    pub asker: String,
    /// The request's offset on the asker's output stream.
    pub offset: u64,
    /// The input of the asker whose step asked, and its place among that
    /// step's outputs.
    pub input_offset: u64,
    pub index: u32,
    /// The epoch of the asker's holder that wrote the request.
    pub asker_epoch: u64,
    /// The call: a head and a body, as the request's body was. Written after
    /// the rest, not in its JSON.
    #[serde(skip)]
    pub call: Vec<u8>,
}

impl Copy {
    /// The request it copies, as the asker's executor knows it.
    pub fn request(&self) -> EffectId {
        EffectId {
            header: OutputHeader {
                input_offset: self.input_offset,
                index: self.index,
            },
            epoch: self.asker_epoch,
        }
    }
}

/// A record of the calls stream.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Record {
    Claim(Claim),
    Copy(Copy),
}

impl Record {
    /// The epoch of the holder that wrote it.
    pub fn epoch(&self) -> u64 {
        match self {
            Record::Claim(claim) => claim.epoch,
            Record::Copy(copy) => copy.epoch,
        }
    }
}

pub fn encode(record: &Record) -> Vec<u8> {
    let (kind, json) = match record {
        Record::Claim(claim) => (
            CLAIM,
            serde_json::to_vec(claim).expect("a claim is always valid JSON"),
        ),
        Record::Copy(copy) => (COPY, crate::web::encode(copy, &copy.call)),
    };
    let mut out = vec![VERSION, kind];
    out.extend(json);
    out
}

pub fn decode(record: &[u8]) -> Result<Record, DecodeError> {
    let [version, kind, json @ ..] = record else {
        return Err(DecodeError::Truncated {
            need: 2,
            got: record.len(),
        });
    };
    if *version != VERSION {
        return Err(DecodeError::UnknownVersion(*version));
    }
    let json_error = |e: serde_json::Error| DecodeError::Json(e.to_string());
    let record = match *kind {
        CLAIM => Record::Claim(serde_json::from_slice(json).map_err(json_error)?),
        COPY => {
            let (mut copy, call): (Copy, &[u8]) =
                crate::web::decode(json).map_err(DecodeError::Json)?;
            copy.call = call.to_vec();
            if validate_id(&copy.asker).is_err() {
                return Err(DecodeError::Json(format!(
                    "{:?} is not a workload id",
                    copy.asker
                )));
            }
            Record::Copy(copy)
        }
        other => return Err(DecodeError::UnknownKind(other)),
    };
    Ok(record)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_target_names_its_callee() {
        assert_eq!(callee("receipts-desk").as_deref(), Some("receipts-desk"));
        assert_eq!(callee("orders/7").as_deref(), Some("orders-7"));
        assert_eq!(callee("orders/x"), None);
        assert_eq!(callee("orders/"), None);
        assert_eq!(callee("Orders"), None);
        assert!(binds("orders/", "orders-7"));
        assert!(!binds("orders/", "orders-x"));
        assert!(!binds("orders/", "orders"));
        assert!(binds("desk", "desk"));
        assert!(!binds("desk", "desk-1"));
    }

    #[test]
    fn records_read_back_and_a_newer_one_is_known_as_newer() {
        let claim = Record::Claim(Claim {
            epoch: 3,
            reached: [("a".to_owned(), 9)].into(),
        });
        let copy = Record::Copy(Copy {
            epoch: 3,
            asker: "a".into(),
            offset: 9,
            input_offset: 4,
            index: 1,
            asker_epoch: 2,
            call: b"\x00\x00\x00\x02{}body".to_vec(),
        });
        for record in [claim, copy] {
            assert_eq!(decode(&encode(&record)).unwrap(), record);
        }
        assert_eq!(decode(&[2, 1]), Err(DecodeError::UnknownVersion(2)));
        assert_eq!(decode(&[1, 9]), Err(DecodeError::UnknownKind(9)));
        let mut bad = Copy {
            epoch: 1,
            asker: "A B".into(),
            offset: 0,
            input_offset: 0,
            index: 0,
            asker_epoch: 0,
            call: Vec::new(),
        };
        assert!(decode(&encode(&Record::Copy(bad.clone()))).is_err());
        bad.asker = "a".into();
        assert!(decode(&encode(&Record::Copy(bad))).is_ok());
    }
}
