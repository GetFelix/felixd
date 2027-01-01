//! The values in the `nodes` cache, a live agent, and the `drains` cache, a
//! node an operator is draining.

use std::collections::{BTreeMap, BTreeSet};

use serde::{Deserialize, Serialize};

use crate::DecodeError;
use crate::guest_names::GuestNames;
use crate::labels::Labels;
use crate::names;
use crate::spec::{Upgrade, WorkloadSpec};

/// The `nodes` value format this build writes and reads.
const FORMAT: u32 = 1;
/// The `drains` value format.
const DRAIN_FORMAT: u32 = 1;

/// The record level this build reads (#65): raised by hand in any change
/// that writes a record, a record kind, a spec field or a stream an earlier
/// build would misread, refuse or ignore. A build reads everything a build
/// at its level or below writes. Level 0 is every build from before levels;
/// level 1 adds host trap records, held requests, groups, ABI pins, effect
/// bindings and skipped inputs, the head trim of `.resp` and the `serves`
/// fact; level 2 adds node labels and a spec's `on`; level 3 adds a spec's
/// `render` and rendering records on snapshot streams; level 4 adds an
/// upgrade's `abi`, an ABI switch; level 5 adds an upgrade's `provisional`;
/// level 6 adds an upgrade's `from_start`; level 7 adds a spec's `owner`;
/// level 8 adds a spec's `view`; level 9 adds a start on `.resp` that names
/// its service (kind 3); level 10 adds requests on `.out` with a target or a
/// key (kinds 13 and 14); level 11 adds a spec's `archive_every` and
/// `keep_archive`, and the archive stream with its stamp records; level 12
/// adds a spec's `settings` and an upgrade's, and modules on workload contract
/// 0.5, which take them; level 13 adds module manifests of format 2, whose
/// chunks are in the `chunks` cache under keyed addresses; level 14 adds a
/// spec's `names` and an upgrade's, and modules on workload contract 0.6;
/// level 15 adds archive manifests whose chunks are in the `chunks` cache
/// (kind 5); level 16 adds a workload's alarm, its firing on `.resp` and
/// manifests that name it (kinds 6 and 7); level 17 adds a spec's
/// `answers` and modules on workload contract 0.7; level 18 adds a spec's
/// `start_from`, a seed of another workload's state; level 19 adds a spec's
/// `change` and change facts on `sys.facts`; level 20 adds an admission
/// decision's `namespace`; level 21 adds a spec's `reads_output`; level 22
/// adds `WorkloadState::Removed`, a tombstone spec record whose entry is
/// deleted from `workloads`; level 23 adds modules on workload contract 0.8,
/// which take each step's output offset (records.md, Record levels).
pub const READS: u32 = 23;

/// Which workloads a node claims (#395): every one it has room for; only
/// the system workloads, [`names::SYSTEM`], as on a machine that runs the
/// control plane and no user workloads; or only the workloads placed on its
/// labels (ninelives#348), as on a worker kept for one tenant. The node applies it
/// itself, before it claims, whatever an assignment says, and says it in
/// its `nodes` entry and its facts, so the scheduler gives it no other
/// workload and does not count its room for them. It needs no record level:
/// no spec asks for it, and the node's own refusal holds whoever reads it.
/// A build that ignores it only waits for such a node as for any assignee,
/// for up to `--assignment-bound-ms`, and so does a scheduler module from
/// before it, which still assigns other workloads there.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Claims {
    #[default]
    All,
    System,
    /// Only a workload whose spec lists every label the operator gave the
    /// node, each with the node's value ([`crate::labels::ARCH`] aside, which
    /// the node sets itself). With the label `trust=tenant-a`, the node runs
    /// a workload placed on `trust=tenant-a` and nothing else: no workload
    /// that lists no labels, and no system workload.
    Labelled,
}

impl Claims {
    /// Whether a node that claims these, with labels `own`, may claim
    /// workload `id` whose spec lists the labels `on`. `None` is a spec the
    /// caller does not have the labels of, which only a node that claims
    /// all or system takes.
    pub fn takes(self, id: &str, on: Option<&Labels>, own: &Labels) -> bool {
        match self {
            Claims::All => true,
            Claims::System => names::is_system(id),
            Claims::Labelled => on.is_some_and(|on| {
                own.iter()
                    .filter(|(key, _)| key.as_str() != crate::labels::ARCH)
                    .all(|(key, value)| on.get(key) == Some(value))
            }),
        }
    }

    pub fn is_all(&self) -> bool {
        *self == Claims::All
    }

    /// The word `felixd agent --claims` takes and `felixd ps` shows.
    pub fn name(self) -> &'static str {
        match self {
            Claims::All => "all",
            Claims::System => "system",
            Claims::Labelled => "labelled",
        }
    }
}

impl std::str::FromStr for Claims {
    type Err = String;

    fn from_str(word: &str) -> Result<Self, String> {
        match word {
            "all" => Ok(Claims::All),
            "system" => Ok(Claims::System),
            "labelled" => Ok(Claims::Labelled),
            other => Err(format!("{other:?} is not all, system or labelled")),
        }
    }
}

/// What a workload needs of the node that runs it: the determinism ABI it
/// is pinned to, if any (#62), the effect kinds it binds (#71), the
/// labels its spec lists (#100), and, by its id, a node that claims it at
/// all (#395).
#[derive(Clone, Copy, Debug)]
pub struct Needs<'a> {
    pub id: &'a str,
    pub abi: Option<&'a str>,
    /// Its upgrades, whose ABIs it is pinned to after each switch.
    pub upgrades: &'a [Upgrade],
    pub bound: &'a BTreeSet<String>,
    /// Its names, which bind effect kinds too (#454), as its upgrades' do.
    pub names: &'a GuestNames,
    pub on: &'a Labels,
}

impl<'a> Needs<'a> {
    pub fn of(id: &'a str, spec: &'a WorkloadSpec) -> Self {
        Needs {
            id,
            abi: spec.abi.as_deref(),
            upgrades: &spec.upgrades,
            bound: &spec.effects.kinds,
            names: &spec.names,
            on: &spec.on,
        }
    }
}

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
    /// Its labels, its instruction set among them (#100). Left out by a
    /// build before them; such a node is waited on for no workload whose
    /// spec lists labels.
    #[serde(default, skip_serializing_if = "Labels::is_empty")]
    pub labels: Labels,
    /// The record level its build reads ([`READS`]). Left out by a build
    /// from before levels, which reads level 0.
    #[serde(default, skip_serializing_if = "is_zero")]
    pub reads: u32,
    /// The cores and memory it found it has. Left out by a build before
    /// them, and where it found neither.
    #[serde(default, skip_serializing_if = "Resources::is_empty")]
    pub resources: Resources,
    /// The machine it runs on (#82): [`machine_id`] of the running kernel's
    /// boot id, the same for every agent on one machine, containers on it
    /// included, and new after a reboot. Left out by a build before it and
    /// where the kernel says none. Only `felixd ps` reads it, so it needs no
    /// record level.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub machine: Option<String>,
    /// Which workloads it claims (#395). Left out when all, and by a build
    /// before it, which claims all.
    #[serde(default, skip_serializing_if = "Claims::is_all")]
    pub claims: Claims,
    /// Pending alarm deadlines of workloads this node holds, in microseconds
    /// since the Unix epoch (#456). Left out when none are set, and by a
    /// build before it. Only `felixd ps` reads it, so it needs no record
    /// level.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub alarms: BTreeMap<String, u64>,
}

/// The id a node says for the machine it runs on, from the kernel's boot
/// id: a hash of it, so the entry names the machine without publishing the
/// boot id itself.
pub fn machine_id(boot_id: &str) -> String {
    use sha2::{Digest, Sha256};
    let digest = Sha256::new()
        .chain_update(b"felixd machine\0")
        .chain_update(boot_id.trim().as_bytes())
        .finalize();
    digest[..16].iter().map(|b| format!("{b:02x}")).collect()
}

/// The nodes among `nodes` that say one machine, each set in id order, the
/// sets in order of their first id. A node that says no machine is in none.
pub fn sharing_a_machine<'a>(
    nodes: impl IntoIterator<Item = (&'a str, &'a NodeInfo)>,
) -> Vec<Vec<String>> {
    let mut by_machine: BTreeMap<&str, Vec<String>> = Default::default();
    for (id, info) in nodes {
        if let Some(machine) = &info.machine {
            by_machine.entry(machine).or_default().push(id.to_owned());
        }
    }
    let mut shared: Vec<Vec<String>> = by_machine
        .into_values()
        .filter(|ids| ids.len() > 1)
        .map(|mut ids| {
            ids.sort();
            ids
        })
        .collect();
    shared.sort();
    shared
}

/// Maximum distinct accelerator models reported in [`Resources::accelerators`],
/// keeping node facts bounded within [`crate::MAX_WRITE_BYTES`].
pub const MAX_ACCELERATORS: usize = 16;

/// An accelerator detected on a node's host machine (#82), such as a GPU,
/// processing accelerator (TPU/NPU/DPU), or co-processor, aggregated by
/// `(kind, vendor, device)` so node facts stay compact and deterministic.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct Accelerator {
    /// Accelerator class: `"gpu"`, `"accelerator"`, or `"coprocessor"`.
    pub kind: String,
    /// PCI vendor id in lowercase 4-hex form (for example `"10de"`), if known.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub vendor: Option<String>,
    /// PCI device id in lowercase 4-hex form (for example `"2330"`), if known.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub device: Option<String>,
    /// Number of matching devices on this machine.
    pub count: u32,
}

/// The cores, memory, NUMA topology, and accelerators a node found it may use:
/// discovered facts, read once when it starts, limited by its cgroup where it
/// runs in one (#82). Nothing acts on NUMA nodes or accelerators yet, so a
/// build that ignores them misreads nothing and they need no record level;
/// they say what a node has, for `felixd ps` and later for the scheduler.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Resources {
    /// The threads it may run at once.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cores: Option<u32>,
    /// The memory it may use, in bytes.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub memory_bytes: Option<u64>,
    /// Number of online NUMA nodes reported by the host kernel (#82).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub numa_nodes: Option<u32>,
    /// Detected host accelerators (GPUs, processing accelerators, DPUs/co-processors),
    /// aggregated by `(kind, vendor, device)` in deterministic sorted order (#82).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub accelerators: Vec<Accelerator>,
}

impl Resources {
    pub fn is_empty(&self) -> bool {
        self.cores.is_none()
            && self.memory_bytes.is_none()
            && self.numa_nodes.is_none()
            && self.accelerators.is_empty()
    }
}

fn is_zero(level: &u32) -> bool {
    *level == 0
}

/// The nodes among `entries`, a `nodes` cache read as id and value, whose
/// build reads below `level`, in id order with what each runs. An entry
/// this build cannot decode is from a newer build when its format is
/// unknown, so it is not behind; one that does not decode at all is.
pub fn behind<'a>(
    entries: impl IntoIterator<Item = (&'a str, &'a [u8])>,
    level: u32,
) -> Vec<(String, String)> {
    let mut behind: Vec<(String, String)> = entries
        .into_iter()
        .filter_map(|(id, value)| match NodeInfo::decode(value) {
            Ok(info) if info.reads < level => Some((id.to_owned(), info.version)),
            Ok(_) | Err(DecodeError::UnknownVersion(_)) => None,
            Err(_) => Some((id.to_owned(), "an unreadable entry".to_owned())),
        })
        .collect();
    behind.sort();
    behind
}

/// The nodes among `entries`, a `nodes` cache read as id and value, whose
/// build reads above `level`, in id order with what each runs. An entry
/// whose format this build does not know is from a newer build, so it is
/// ahead, named as such; one that does not decode at all is not.
pub fn ahead<'a>(
    entries: impl IntoIterator<Item = (&'a str, &'a [u8])>,
    level: u32,
) -> Vec<(String, String)> {
    let mut ahead: Vec<(String, String)> = entries
        .into_iter()
        .filter_map(|(id, value)| match NodeInfo::decode(value) {
            Ok(info) if info.reads > level => Some((id.to_owned(), info.version)),
            Err(DecodeError::UnknownVersion(_)) => {
                Some((id.to_owned(), "a newer entry format".to_owned()))
            }
            Ok(_) | Err(_) => None,
        })
        .collect();
    ahead.sort();
    ahead
}

impl NodeInfo {
    /// Whether the node would claim one more workload now: it has room, is
    /// not draining and can claim. Another node waits for an assignee only
    /// while this holds.
    pub fn takes_work(&self) -> bool {
        self.held < self.max_workloads && self.draining.is_none() && !self.blocked
    }

    /// Whether the node would claim one more workload now that needs
    /// `needs`: it takes work, its build implements the ABI the workload is
    /// pinned to, its executor performs every kind it binds, it has every
    /// label its spec lists, and it claims the workload at all.
    pub fn takes(&self, needs: Needs<'_>) -> bool {
        self.takes_work()
            && needs.abi.is_none_or(|first| {
                let own = self.abi.as_deref();
                own == Some(first)
                    || needs
                        .upgrades
                        .iter()
                        .any(|u| u.abi.as_deref() == own && own.is_some())
            })
            && needs.bound.is_subset(&self.serves)
            && std::iter::once(needs.names)
                .chain(needs.upgrades.iter().filter_map(|u| u.names.as_ref()))
                .flat_map(GuestNames::asks)
                .all(|ask| self.serves.contains(&ask.kind))
            && crate::labels::matches(&self.labels, needs.on)
            && self.claims.takes(needs.id, Some(needs.on), &self.labels)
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
