//! The values in the `nodes` cache, a live agent, and the `drains` cache, a
//! node an operator is draining.

use std::collections::BTreeSet;

use serde::{Deserialize, Serialize};

use crate::DecodeError;

/// The `nodes` value format this build writes and reads.
const FORMAT: u32 = 1;
/// The `drains` value format.
const DRAIN_FORMAT: u32 = 1;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct NodeInfo {
    /// The felixd build the node runs.
    pub version: String,
    /// The most workloads it will hold.
    pub max_workloads: usize,
    /// How many it holds now.
    pub held: usize,
    /// The nonce of the drain mark it has read, once it also has no claim
    /// under way, so it will claim nothing until that mark is gone. Left
    /// out when there is none, so an entry that is not draining reads the
    /// same as before the field.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub draining: Option<u64>,
    /// It cannot claim now: it cannot read its drain mark. Left out when
    /// false.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub blocked: bool,
    /// The next `wl.scheduler.out` offset the node has not read, as in its
    /// facts ([`crate::schedule::NodeFact::assignments`]). Left out until it
    /// has read the scheduler's output once.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub assignments: Option<u64>,
    /// The determinism ABI its build implements (#62). Left out by a build
    /// before it, which waits on no workload pinned to an ABI.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub abi: Option<String>,
    /// The effect kinds its executor performs (#71). Left out by a build
    /// before it, and when there are none; such a node is waited on for no
    /// workload that binds an effect kind.
    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    pub serves: BTreeSet<String>,
}

impl NodeInfo {
    /// Whether the node would claim one more workload now: it has room, is
    /// not draining and can claim. Another node waits for an assignee only
    /// while this holds.
    pub fn takes_work(&self) -> bool {
        self.held < self.max_workloads && self.draining.is_none() && !self.blocked
    }

    /// Whether the node would claim one more workload now that is pinned to
    /// `abi`, or to none, and binds the effect kinds `bound`: it takes work,
    /// its build implements that ABI and its executor performs every kind.
    pub fn takes(&self, abi: Option<&str>, bound: &BTreeSet<String>) -> bool {
        self.takes_work()
            && abi.is_none_or(|abi| self.abi.as_deref() == Some(abi))
            && bound.is_subset(&self.serves)
    }

    pub fn encode(&self) -> Vec<u8> {
        crate::codec::encode_json(FORMAT, self)
    }

    pub fn decode(bytes: &[u8]) -> Result<NodeInfo, DecodeError> {
        crate::codec::decode_json(FORMAT, bytes)
    }
}

/// The value in `drains` under a node's id: an operator wants the node to
/// give up its leases and claim nothing until the mark is deleted.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Drain {
    /// Picked by whoever writes the mark, never 0. A node echoes it in
    /// [`NodeInfo::draining`], so an acknowledgement of an earlier mark is
    /// not taken for this one.
    #[serde(default)]
    pub nonce: u64,
    /// The operator means the node to come back, as for an upgrade: once
    /// it takes work again, the scheduler sends back the workloads it held
    /// when it drained (#82). Left out when false, so a plain mark reads the
    /// same as before the field, and a build from before it drains all the
    /// same and sends nothing back.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub returning: bool,
}

/// Whether `info` acknowledges `mark`: the node has read that very mark and
/// has no claim under way. A mark this build cannot read is never
/// acknowledged.
pub fn acknowledges(info: Option<&NodeInfo>, mark: Option<&Drain>) -> bool {
    match (info.and_then(|i| i.draining), mark) {
        (Some(acked), Some(mark)) => mark.nonce != 0 && acked == mark.nonce,
        _ => false,
    }
}

impl Drain {
    pub fn encode(&self) -> Vec<u8> {
        crate::codec::encode_json(DRAIN_FORMAT, self)
    }

    pub fn decode(bytes: &[u8]) -> Result<Drain, DecodeError> {
        crate::codec::decode_json(DRAIN_FORMAT, bytes)
    }
}

#[cfg(test)]
mod tests;
