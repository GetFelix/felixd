//! Specs: what should run. Each spec is a record on `sys.specs`, and the
//! `workloads` cache holds the latest one per workload with the offset of
//! the record it came from, plus the state an owner writes.

use std::collections::{BTreeMap, BTreeSet};
use std::ops::Range;

use serde::{Deserialize, Serialize};

use crate::class::{ErrorClass, Failure};
use crate::guest_names::{Ask, Given, GuestNames};
use crate::guest_settings::GuestSettings;
use crate::labels::Labels;
use crate::merge::MAX_INPUTS;
use crate::{DecodeError, codec, names, output};

/// How often a workload is snapshotted unless its spec says otherwise.
pub const DEFAULT_SNAPSHOT_EVERY: u64 = 1000;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkloadSpec {
    /// Hex sha256 of the module, the key in the `modules` cache.
    pub module: String,
    /// The streams whose records the workload is fed: one, or several merged
    /// in the order the merge log records ([`crate::merge`]). One is written
    /// as `input` and several as `inputs`, so a one-input spec reads as it
    /// always has and a build that knows only `input` refuses several.
    #[serde(flatten, with = "inputs_field")]
    pub inputs: Vec<String>,
    /// The stream its outputs are appended to.
    pub output: String,
    /// A snapshot is written after every this many inputs.
    #[serde(default = "default_snapshot_every")]
    pub snapshot_every: u64,
    /// A snapshot is also written at the first input of each interval this
    /// many milliseconds long, by the input's append time, so a slow input
    /// still gets snapshots. Either trigger restarts the count.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub snapshot_every_ms: Option<u64>,
    /// A snapshot is also written after the input at which the fuel spent
    /// stepping since the last snapshot reaches this much, so a resume
    /// replays at most about this much computation: the workload's recovery
    /// budget (#63). Fuel is metered per Wasm instruction, so every node
    /// takes the same snapshots. Any trigger restarts every count.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub snapshot_every_fuel: Option<u64>,
    /// How many snapshots to keep. With it set, history before the oldest of
    /// the last this many is recorded as trimmable ([`crate::trim`]). Unset
    /// keeps everything.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub keep_snapshots: Option<u32>,
    /// Copy every this many snapshots whole to the archive stream (#76),
    /// where they outlive `keep_snapshots` for reading past states. Unset
    /// archives nothing.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub archive_every: Option<u32>,
    /// How many archived snapshots to keep. Unset keeps every one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub keep_archive: Option<u32>,
    /// How many takeovers in a row without progress a spec record allows
    /// before it is left to an operator ([`crate::intensity`]). Unset allows
    /// any number.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub restart_intensity: Option<RestartIntensity>,
    /// Modules that replace `module` at an input offset, ascending, the last of
    /// several at one input counting. Input
    /// `at` and every later one run the module of the last upgrade with
    /// `at` at or below it. `module` stays the one the workload began with,
    /// so the lineage rules that compare it still hold.
    #[serde(
        default,
        skip_serializing_if = "Vec::is_empty",
        deserialize_with = "ascending_upgrades"
    )]
    pub upgrades: Vec<Upgrade>,
    /// What should take over at the next input, wherever that is. The holder
    /// steps none past the ones already on its output, tries it, and says
    /// where it can start or why it cannot ([`ChangeFact`]). A later spec then
    /// has it as an upgrade at that input, or not at all.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub change: Option<NextChange>,
    /// The settings the module is given from the first input on, until an
    /// upgrade names others ([`Upgrade::settings`]). Fixed like the module:
    /// inputs already run were run under them. Empty, as every spec was
    /// before the field, gives it none.
    #[serde(default, skip_serializing_if = "GuestSettings::is_empty")]
    pub settings: GuestSettings,
    /// All the workload may touch, by the names its module uses (#454), from
    /// the first input on, until an upgrade names others
    /// ([`Upgrade::names`]). With any, `effects` lists no kind and no
    /// credential, since the names do, and each input is read under exactly
    /// one of them. Empty for a module below workload contract 0.6.
    #[serde(default, skip_serializing_if = "GuestNames::is_empty")]
    pub names: GuestNames,
    /// Which named output of another workload an input is read for, by the
    /// input's stream. An input that isn't here is read for
    /// [`crate::output::DEFAULT_NAME`]. Fixed like `inputs`: a step's place
    /// says nothing of the outputs passed over before it.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub reads_output: BTreeMap<String, String>,
    pub state: WorkloadState,
    /// The group this workload starts with: no member is claimed until the
    /// scheduler places the whole group, or the group bound passes
    /// ([`crate::placement`]). Every member's spec lists the same group.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub group: Option<Group>,
    /// What the workload may use. It is in the spec, not node configuration,
    /// so every node runs the workload under the same limits and fails it at
    /// the same step.
    #[serde(default)]
    pub limits: Limits,
    /// The effect kinds a step may ask for and the credentials it may name
    /// (#97). In the spec, like the limits, so every node and every replay
    /// fails the same request the same way.
    #[serde(default, skip_serializing_if = "Effects::is_empty")]
    pub effects: Effects,
    /// Steps passed over, by offset: the input's for a workload with one
    /// input and the merge log's for one with several (#98). An operator
    /// skips a poison input this way, so the workload runs on past it, and
    /// every node, `check` and `replay` pass over the same steps. A skip is
    /// history: once recorded it is never dropped.
    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    pub skips: BTreeSet<u64>,
    /// The record level a node needs to run the workload as this spec says
    /// (#65): [`WorkloadSpec::reads_needed`] when it was submitted, 0 for
    /// none. A node whose build reads a lower one leaves the workload, and
    /// the scheduler gives it only to nodes that read it, so a field this
    /// build does not know is never ignored. A build before the field
    /// ignores it, as it ignores the fields that need the level.
    #[serde(default, skip_serializing_if = "is_zero")]
    pub reads: u32,
    /// The determinism ABI the workload is pinned to (#62), as a build names
    /// its own: only a node whose build implements it claims the workload,
    /// and the scheduler assigns it only to such a node. Unset runs on any
    /// node, as every spec did before the field. A new spec record may
    /// change it, which is how a workload moves to a build with another ABI.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub abi: Option<String>,
    /// The node labels the workload runs under (#100): only a node with
    /// every one, each with the same value, claims it, and the scheduler
    /// assigns it only to such a node ([`crate::labels`]). Empty runs on any
    /// node, as every spec did before the field. A new spec record may
    /// change it, which moves the workload.
    #[serde(default, skip_serializing_if = "Labels::is_empty")]
    pub on: Labels,
    /// The operator's own labels for the workload (#101), such as its team
    /// or what it serves, for `felixd ps --label` to select by. Nothing
    /// places, runs or passes them to the workload: the guest never sees
    /// them. Changing them is a new spec record like any other, which
    /// restarts the workload from its last snapshot. Empty, as every spec
    /// was before the field; an older node reads past them.
    #[serde(default, skip_serializing_if = "Labels::is_empty")]
    pub labels: Labels,
    /// Whether each snapshot carries its state as the workload's `inspect`
    /// renders it, so a past state reads without the module (#76). Off, as
    /// every spec was before the field.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub render: bool,
    /// The name of the outputs whose latest per key the workload's holder
    /// keeps in cache `views`, so a client reads a key instead of the stream
    /// ([`crate::views`]). Unset keeps none, as every spec before the field.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub view: Option<String>,
    /// That the workload takes calls (#457), and how long its holder keeps
    /// each answer in cache `views` ([`crate::calls`]). Unset keeps none, as
    /// every spec before the field.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub answers: Option<crate::calls::Answers>,
    /// The state the workload starts from instead of its module's initial
    /// one: another workload's, taken once (#480, [`crate::seed`]). Unset
    /// starts from the initial state, as every spec before the field.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub start_from: Option<crate::seed::Seed>,
    /// Who owns the workload: the requester of the first request admission
    /// accepted for it, which only that principal or an operator may change
    /// (#380). Admission sets it in the spec it accepts; a request may not.
    /// `None` for a workload admission did not create, or created before it
    /// recorded owners.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub owner: Option<String>,
    /// Why the workload failed. Set with [`WorkloadState::Failed`], which
    /// only builds before #238 write: a failure now stays on the output
    /// stream.
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "failure_or_text"
    )]
    pub failure: Option<Failure>,
    /// The `sys.specs` offset of the spec record this cache value comes from.
    /// Only the cache value has it. An agent runs a spec only with its record.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub record: Option<u64>,
}

/// A module that takes over at an input offset: for a workload with several
/// inputs, the merge log's offset.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Upgrade {
    /// The first input the module runs.
    pub at: u64,
    /// Hex sha256 of the module.
    pub module: String,
    /// The determinism ABI the workload is pinned to from `at` on, if the
    /// upgrade moves it to another (#62). Inputs before `at` keep the pin
    /// in force before, so nothing is replayed under an ABI that did not
    /// first run it. The module may be the one already running.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub abi: Option<String>,
    /// Written first and confirmed or withdrawn later (#102): no holder steps
    /// input `at` under either module while it is set. Only the last upgrade
    /// may be provisional.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub provisional: bool,
    /// The module builds its state from the initial state, by running every
    /// step before `at` with its outputs dropped, instead of restoring the
    /// state the module before it had (#380). For a module that cannot read
    /// its predecessor's snapshots, over an input history that is all there.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub from_start: bool,
    /// The settings in force from `at` on, all of them, when the upgrade
    /// changes them. `None` keeps the ones in force before. The module may be
    /// the one already running.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub settings: Option<GuestSettings>,
    /// The names in force from `at` on, all of them, when the upgrade changes
    /// what they are bound to (#454). `None` keeps the ones before.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub names: Option<GuestNames>,
}

/// The restart intensity limit: more than `max_takeovers` takeovers within
/// `window_ms`, with no progress between them, and the workload needs an
/// operator.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RestartIntensity {
    pub max_takeovers: u32,
    /// By the append times of the claim records, so every node measures the
    /// same window. At least 1.
    pub window_ms: u64,
}

/// The effect kinds and credential names a workload's spec binds (#97). A
/// step that asks for another kind, or names another credential, breaks the
/// contract and fails the workload. Sets, so a spec has one form whatever
/// order they were named in.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Effects {
    /// Versioned interfaces, such as `felixd:http/fetch@0.1.0`
    /// ([`crate::output::validate_effect_kind`]).
    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    pub kinds: BTreeSet<String>,
    /// Names an executor resolves, never secrets: 1 to 64 characters of
    /// `a-z`, `0-9` and `-`.
    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    pub credentials: BTreeSet<String>,
    /// The most requests the workload may have outstanding: asked for and
    /// not yet answered by a response it has stepped (#71). A request asked
    /// for at the bound is held: written, never performed, and answered
    /// `held`, which the workload reads as `backpressure`. A determinism
    /// input, since it decides which requests are held. None for no bound.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_outstanding: Option<u32>,
}

impl Effects {
    /// Binds nothing.
    pub fn is_empty(&self) -> bool {
        self.kinds.is_empty() && self.credentials.is_empty()
    }

    /// Checks every kind and credential name, and the bound.
    pub fn validate(&self) -> Result<(), crate::output::InvalidRequest> {
        if self.max_outstanding == Some(0) {
            return Err(crate::output::InvalidRequest::Bound);
        }
        for kind in &self.kinds {
            crate::output::validate_effect_kind(kind)?;
        }
        for credential in &self.credentials {
            crate::names::validate_id(credential)
                .map_err(|_| crate::output::InvalidRequest::Credential)?;
        }
        Ok(())
    }
}

/// What a spec sets that a step runs under, which a check or replay applies
/// from the input each spec took over at.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct RunsUnder {
    pub limits: Limits,
    pub effects: Effects,
}

/// A module, settings, names or several of them that should take over at the
/// next input a workload steps ([`WorkloadSpec::change`]).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct NextChange {
    /// Hex sha256 of the module. It may be the one already running.
    pub module: String,
    /// All the settings from then on. `None` keeps the ones in force.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub settings: Option<GuestSettings>,
    /// All the names from then on. `None` keeps the ones in force.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub names: Option<GuestNames>,
}

/// The [`names::FACTS`] record format of a [`ChangeFact`], beside a node's own
/// facts.
const CHANGE_FACT_FORMAT: u32 = 2;

/// The longest reason a [`ChangeFact`] gives, in bytes. A module's own words
/// are cut there.
pub const MAX_CHANGE_WHY: usize = 4 << 10;

/// What a workload's holder says about the [`WorkloadSpec::change`] it waits
/// on, as a record on [`names::FACTS`]. It says it again while it waits.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ChangeFact {
    pub workload: String,
    /// The `sys.specs` offset of the spec record with the change.
    pub record: u64,
    /// The holder's epoch.
    pub epoch: u64,
    #[serde(flatten)]
    pub found: ChangeFound,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ChangeFound {
    /// It can take over at this input, which nothing has stepped and nothing
    /// will before a later spec.
    Ready(u64),
    /// It cannot take over, and why.
    Refused(String),
}

impl ChangeFact {
    pub fn encode(&self) -> Vec<u8> {
        let mut fact = self.clone();
        if let ChangeFound::Refused(why) = &mut fact.found
            && why.len() > MAX_CHANGE_WHY
        {
            why.truncate(why.floor_char_boundary(MAX_CHANGE_WHY));
        }
        codec::encode_json(CHANGE_FACT_FORMAT, &fact)
    }

    pub fn decode(bytes: &[u8]) -> Result<ChangeFact, DecodeError> {
        codec::decode_json(CHANGE_FACT_FORMAT, bytes)
    }
}

/// What a workload may use.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Limits {
    /// Fuel given to each call into the workload. Running out of it fails the
    /// workload.
    pub fuel_per_call: u64,
    /// The most linear memory the workload may grow to, in bytes.
    pub max_memory_bytes: u64,
    /// Fuel for a whole snapshot, `snapshot` and every `snapshot-chunk`
    /// call, and for a whole restore. A snapshot that runs out is skipped; a
    /// restore that runs out leaves the workload to an operator.
    #[serde(default = "default_snapshot_fuel")]
    pub snapshot_fuel: u64,
}

/// The default fuel for one call into a workload.
pub const DEFAULT_FUEL_PER_CALL: u64 = 50_000_000;

/// The default cap on a workload's linear memory, in bytes.
pub const DEFAULT_MAX_MEMORY_BYTES: u64 = 64 << 20;

impl Default for Limits {
    fn default() -> Self {
        Limits {
            fuel_per_call: DEFAULT_FUEL_PER_CALL,
            max_memory_bytes: DEFAULT_MAX_MEMORY_BYTES,
            snapshot_fuel: default_snapshot_fuel(),
        }
    }
}

fn default_snapshot_fuel() -> u64 {
    10 * DEFAULT_FUEL_PER_CALL
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum WorkloadState {
    Running,
    Stopped,
    /// Written by nodes of builds before #238, which marked a failed
    /// workload here. Still read so a cluster mid-upgrade agrees; no build
    /// since writes it, and a failure is now read from the output stream.
    Failed,
    /// The workload was removed after being stopped. Its tombstone stays on
    /// `sys.specs` and in admission's state so its id and output lineage
    /// cannot be hijacked, while the projector deletes its entry from the
    /// `workloads` cache.
    Removed,
}

fn default_snapshot_every() -> u64 {
    DEFAULT_SNAPSHOT_EVERY
}

/// The record level a spec with settings needs, and so does one whose module
/// is on workload contract 0.5, which takes them: a build below it knows
/// neither.
pub const SETTINGS_READS: u32 = 12;

/// The record level a spec with names needs, and so does one whose module is
/// on workload contract 0.6, which takes them (#454).
pub const NAMES_READS: u32 = 14;

/// The record level of a spec whose workload takes calls (#457), and of
/// answers folded with a time to live.
pub const ANSWERS_READS: u32 = 17;

/// The record level a spec with a change at the next input needs
/// ([`WorkloadSpec::change`]).
pub const CHANGE_READS: u32 = 19;

/// The record level a spec that reads another output than `out` of a workload
/// needs ([`WorkloadSpec::reads_output`]): a build below it would step the
/// ones named `out`.
pub const OUTPUT_READS: u32 = 21;

/// The record level a spec with state [`WorkloadState::Removed`] needs:
/// a build below it cannot decode `"removed"` or delete its `workloads`
/// entry.
pub const REMOVED_READS: u32 = 22;

/// The record level a spec whose module is on workload contract 0.8 needs,
/// which takes each step's output offset (#458).
pub const CONTRACT_08_READS: u32 = 23;

/// The spec fields a node reads only from a record level on, the newest
/// level first (#65): a build below it ignores or refuses the field.
pub const LEVELLED: [(u32, &str); 20] = [
    (REMOVED_READS, "a removed workload"),
    (OUTPUT_READS, "a named output of another workload"),
    (CHANGE_READS, "a change at the next input"),
    (crate::seed::READS, "a start from another workload's state"),
    (ANSWERS_READS, "answers"),
    (crate::alarm::READS, "an alarm"),
    (NAMES_READS, "names"),
    (SETTINGS_READS, "settings"),
    (11, "an archive tier"),
    (8, "a view"),
    (7, "an owner"),
    (6, "an upgrade from the start"),
    (5, "a provisional upgrade"),
    (4, "an ABI switch"),
    (3, "rendered snapshots"),
    (2, "node labels"),
    (1, "a group"),
    (1, "an ABI pin"),
    (1, "effect bindings"),
    (1, "skipped inputs"),
];

impl WorkloadSpec {
    /// The limits and effects a step of this spec runs under.
    pub fn runs_under(&self) -> RunsUnder {
        RunsUnder {
            limits: self.limits,
            effects: self.effects.clone(),
        }
    }

    /// Whether a build that implements the determinism ABI `abi` may run
    /// some of the workload: it is pinned to none, or to that one before or
    /// after an ABI switch (#62). Which inputs it may run is
    /// [`WorkloadSpec::runs_at`].
    pub fn runs_on(&self, abi: &str) -> bool {
        self.pins().is_none_or(|pins| pins.contains(abi))
    }

    /// Every determinism ABI the workload is pinned to, before and after
    /// each switch, or `None` when it starts unpinned and so runs anywhere
    /// until its first switch (#62).
    pub fn pins(&self) -> Option<BTreeSet<&str>> {
        let first = self.abi.as_deref()?;
        Some(
            std::iter::once(first)
                .chain(self.upgrades.iter().filter_map(|u| u.abi.as_deref()))
                .collect(),
        )
    }

    /// The determinism ABI input `offset` runs under: that of the last
    /// upgrade at or below it that names one, else the spec's pin (#62).
    pub fn abi_at(&self, offset: u64) -> Option<&str> {
        self.upgrades
            .iter()
            .rev()
            .filter(|u| u.at <= offset)
            .find_map(|u| u.abi.as_deref())
            .or(self.abi.as_deref())
    }

    /// The ranges of the inputs in `from..end` that run under a determinism
    /// ABI other than `own`, each with that ABI, in order (#62). A build
    /// that replays them runs them under its own, so a replay of these
    /// ranges is not the exact one their owners ran.
    pub fn other_abis(&self, from: u64, end: u64, own: &str) -> Vec<(Range<u64>, String)> {
        let mut bounds: Vec<u64> = self
            .upgrades
            .iter()
            .filter(|u| u.abi.is_some() && u.at > from && u.at < end)
            .map(|u| u.at)
            .collect();
        bounds.sort_unstable();
        bounds.dedup();
        let mut ranges: Vec<(Range<u64>, String)> = Vec::new();
        let mut start = from;
        for stop in bounds.into_iter().chain([end]) {
            if start >= stop {
                continue;
            }
            if let Some(abi) = self.abi_at(start).filter(|abi| *abi != own) {
                match ranges.last_mut() {
                    Some((range, last)) if range.end == start && last == abi => range.end = stop,
                    _ => ranges.push((start..stop, abi.to_owned())),
                }
            }
            start = stop;
        }
        ranges
    }

    /// Whether a build that implements `abi` may run input `offset`: it
    /// runs under no pin, or under that one.
    pub fn runs_at(&self, offset: u64, abi: &str) -> bool {
        self.abi_at(offset).is_none_or(|pinned| pinned == abi)
    }

    /// Whether a node whose executor performs the effect kinds `serves`
    /// may run the workload: it performs every kind the spec binds (#71).
    /// Run elsewhere, a request of a missing kind would be answered that no
    /// executor performs it, and the workload's history keeps that answer.
    pub fn served_by(&self, serves: &BTreeSet<String>) -> bool {
        self.bound_kinds().is_subset(serves)
    }

    /// Whether a node labelled `labels` may run the workload: it has every
    /// label the spec's `on` lists (#100).
    pub fn placed_on(&self, labels: &Labels) -> bool {
        crate::labels::matches(labels, &self.on)
    }

    /// The record level a node needs to run the workload as its spec says
    /// (#65), with the first field that needs it: a build below it would
    /// ignore or refuse that field ([`crate::node::READS`]). `None` when a
    /// build from before levels runs it as well.
    pub fn reads_needed(&self) -> Option<(u32, &'static str)> {
        let present = [
            self.state == WorkloadState::Removed,
            !self.reads_output.is_empty(),
            self.change.is_some() || self.changed_twice(),
            self.start_from.is_some(),
            self.answers.is_some(),
            self.bound_kinds().contains(crate::alarm::KIND),
            !self.names.is_empty() || self.upgrades.iter().any(|u| u.names.is_some()),
            !self.settings.is_empty() || self.upgrades.iter().any(|u| u.settings.is_some()),
            self.archive_every.is_some() || self.keep_archive.is_some(),
            self.view.is_some(),
            self.owner.is_some(),
            self.upgrades.iter().any(|u| u.from_start),
            self.upgrades.iter().any(|u| u.provisional),
            self.upgrades.iter().any(|u| u.abi.is_some()),
            self.render,
            !self.on.is_empty(),
            self.group.is_some(),
            self.abi.is_some(),
            !self.effects.is_empty(),
            !self.skips.is_empty(),
        ];
        LEVELLED
            .into_iter()
            .zip(present)
            .find_map(|((level, field), present)| present.then_some((level, field)))
    }

    /// Whether an upgrade takes over at an input another one has, or at the
    /// first, which only a change at the next input asks for and a build below
    /// [`CHANGE_READS`] refuses.
    fn changed_twice(&self) -> bool {
        let mut before = 0;
        self.upgrades
            .iter()
            .any(|u| std::mem::replace(&mut before, u.at) == u.at)
    }

    /// Sets [`WorkloadSpec::reads`] to the level this spec needs, so a
    /// node that reads a lower one leaves it.
    pub fn say_reads(&mut self) {
        self.reads = self.reads_needed().map_or(0, |(level, _)| level);
    }

    /// Whether a node whose build reads record level `reads` may run the
    /// workload: the spec needs no higher one (#65).
    pub fn read_by(&self, reads: u32) -> bool {
        self.reads <= reads
    }

    /// Whether the workload steps more than one stream, and so has a merge
    /// log: several inputs, or effects whose responses it reads.
    pub fn merged(&self) -> bool {
        self.sources().len() > 1
    }

    /// Whether the workload may ask for effects, whose answers are merged
    /// into its input. The same for every input ([`WorkloadSpec::bindings_problem`]).
    pub fn asks(&self) -> bool {
        !self.effects.is_empty() || self.names.asks().next().is_some()
    }

    /// Every set of names the workload runs under, the first one first.
    fn all_names(&self) -> impl Iterator<Item = &GuestNames> {
        std::iter::once(&self.names)
            .chain(self.upgrades.iter().filter_map(|u| u.names.as_ref()))
            .chain(self.change.iter().filter_map(|c| c.names.as_ref()))
    }

    /// Every effect kind some input may ask for, by the spec's list or its
    /// names: what a node must serve to run the workload whole (#71).
    pub fn bound_kinds(&self) -> BTreeSet<String> {
        let mut kinds = self.effects.kinds.clone();
        kinds.extend(self.all_names().flat_map(GuestNames::kinds));
        kinds
    }

    /// Every effect some input may ask for by a name.
    pub fn bound_asks(&self) -> BTreeSet<Ask> {
        self.all_names()
            .flat_map(GuestNames::asks)
            .cloned()
            .collect()
    }

    /// Why what the spec says the workload may touch does not hold together, if
    /// it does not: a bound on requests nothing asks for, names beside a list
    /// of effects, names that do not read each input once, or an upgrade
    /// whose names add the first effect or drop the last, which changes what
    /// numbers the workload's steps.
    pub fn bindings_problem(&self) -> Option<String> {
        for (input, name) in &self.reads_output {
            if !self.inputs.contains(input) {
                return Some(format!(
                    "it reads the output {name:?} of {input}, which is not an input"
                ));
            }
            if !names::is_output_stream(input) {
                return Some(format!(
                    "it reads the output {name:?} of {input}, which is not a workload's output"
                ));
            }
            if let Err(why) = output::validate_name(name) {
                return Some(format!("it reads the output {name:?} of {input}: {why}"));
            }
            // One spec, one way to write it: a spec is compared with the one
            // before it field by field.
            if name == output::DEFAULT_NAME {
                return Some(format!(
                    "it names the output {name:?} of {input}, which is read when none is named"
                ));
            }
        }
        if !self.names.is_empty() && !self.effects.is_empty() {
            return Some(
                "it lists effects beside its names, which say what it may ask for".to_owned(),
            );
        }
        if self.effects.max_outstanding.is_some() && !self.asks() {
            return Some(crate::output::InvalidRequest::Bound.to_string());
        }
        if self
            .start_from
            .as_ref()
            .is_some_and(|seed| !seed.outstanding.is_empty())
            && !self.asks()
        {
            return Some(
                "it starts from a state with requests outstanding, whose answers only a \
                 workload that asks for effects is given"
                    .to_owned(),
            );
        }
        let read: BTreeSet<&str> = self.inputs.iter().map(String::as_str).collect();
        for names in self.all_names().filter(|names| !names.is_empty()) {
            // No stream is read under two names, so equal sets pair them.
            let named: BTreeSet<&str> = names.reads().collect();
            if let Some(input) = read.difference(&named).next() {
                return Some(format!("no name reads its input {input}"));
            }
            if let Some(stream) = named.difference(&read).next() {
                return Some(format!("a name reads {stream}, which is not an input"));
            }
        }
        let upgrades = self
            .upgrades
            .iter()
            .map(|u| (format!("input {}", u.at), &u.names));
        let change = self
            .change
            .iter()
            .map(|c| ("the next input".to_owned(), &c.names));
        for (at, names) in upgrades.chain(change) {
            let Some(names) = names else {
                continue;
            };
            // Without names, a module asks what `effects` lists.
            let asks = if names.is_empty() {
                !self.effects.is_empty()
            } else {
                names.asks().next().is_some()
            };
            if asks != self.asks() {
                return Some(format!(
                    "the names from {at} on {}, and an answer is merged into the input",
                    if asks {
                        "ask for effects where the ones before asked for none"
                    } else {
                        "ask for no effect where the ones before did"
                    }
                ));
            }
        }
        None
    }

    /// The streams the workload steps, in the order merge entries number
    /// them: its inputs, then its response stream when it binds effects
    /// (#71), whose records are the answers to its requests, then its calls
    /// stream when it takes calls (#457), whose records are the calls other
    /// workloads asked of it.
    pub fn sources(&self) -> Vec<String> {
        let mut sources = self.inputs.clone();
        if let Some(id) = names::output_of(&self.output) {
            if self.asks() {
                sources.push(names::response_stream(id));
            }
            if self.answers.is_some() {
                sources.push(names::calls_stream(id));
            }
        }
        sources
    }

    /// The name an output on `input`, another workload's output stream, has to
    /// be addressed to for the workload to step it.
    pub fn output_read(&self, input: &str) -> &str {
        self.reads_output
            .get(input)
            .map_or(output::DEFAULT_NAME, String::as_str)
    }

    /// Why `next` cannot replace this spec on streams that already hold its
    /// output or snapshots, if it cannot. Another module or inputs would not
    /// reproduce what is written, and the next owner would find the stream
    /// diverged, and so would dropping an upgrade. The other fields may change: a running workload restarts
    /// under the new spec.
    pub fn conflicts_with_history(&self, next: &WorkloadSpec) -> Option<String> {
        if self.module != next.module {
            Some(format!("it runs module {}", self.module))
        } else if self.inputs != next.inputs {
            Some(format!("it reads {}", self.inputs.join(", ")))
        } else if let Some(input) = self
            .inputs
            .iter()
            .find(|input| self.output_read(input) != next.output_read(input))
        {
            Some(format!(
                "it reads the output {} of {input}",
                self.output_read(input)
            ))
        } else if self.settings != next.settings {
            Some(
                "it began with other settings, which change at an input as a module does"
                    .to_owned(),
            )
        } else if self.names != next.names {
            Some("it began with other names, which change at an input as a module does".to_owned())
        } else if self.asks() != next.asks() {
            // Responses are merged in, so binding the first effect or
            // dropping the last changes what numbers its steps.
            Some(if !self.asks() {
                "it binds no effects, and binding some merges its responses into the input"
                    .to_owned()
            } else {
                "it binds effects, whose responses are merged into the input".to_owned()
            })
        } else if self.start_from != next.start_from {
            // Every step from the first ran from that state.
            Some("it started from another state".to_owned())
        } else if self.answers.is_some() != next.answers.is_some() {
            // Calls from other workloads are merged in, so taking calls or
            // no longer taking them changes what numbers its steps.
            Some(if self.answers.is_none() {
                "it takes no calls, and taking them merges the calls stream into the input"
                    .to_owned()
            } else {
                "it takes calls, which are merged into the input".to_owned()
            })
        } else if !self.skips.is_subset(&next.skips) {
            // The workload ran on past a skipped step without it.
            Some("it drops a skipped input".to_owned())
        } else if kept_upgrades(&self.upgrades, &next.upgrades).is_none() {
            // Inputs from an upgrade on ran its module, and a snapshot past
            // it holds that module's state.
            Some("it drops or changes an upgrade already recorded".to_owned())
        } else {
            None
        }
    }

    /// Whether the step at `offset` is passed over (#98).
    pub fn skips(&self, offset: u64) -> bool {
        self.skips.contains(&offset)
    }

    /// The module that runs input `offset`.
    pub fn module_at(&self, offset: u64) -> &str {
        self.upgrades
            .iter()
            .rev()
            .find(|u| u.at <= offset)
            .map_or(&self.module, |u| &u.module)
    }

    /// The settings input `offset` runs under: those of the last upgrade at
    /// or below it that names any, else the spec's own.
    pub fn settings_at(&self, offset: u64) -> &GuestSettings {
        self.upgrades
            .iter()
            .rev()
            .filter(|u| u.at <= offset)
            .find_map(|u| u.settings.as_ref())
            .unwrap_or(&self.settings)
    }

    /// The names input `offset` runs under, as [`WorkloadSpec::settings_at`].
    pub fn names_at(&self, offset: u64) -> &GuestNames {
        self.upgrades
            .iter()
            .rev()
            .filter(|u| u.at <= offset)
            .find_map(|u| u.names.as_ref())
            .unwrap_or(&self.names)
    }

    /// What an instance that runs input `offset` is given.
    pub fn given_at(&self, offset: u64) -> Given {
        Given {
            settings: self.settings_at(offset).clone(),
            names: self.names_at(offset).clone(),
        }
    }

    /// Whether an upgrade at input `at` names settings, and whether one names
    /// names. Of several at one input, the last need not repeat what the ones
    /// before it changed, and [`WorkloadSpec::given_at`] has it all.
    pub fn gives_at(&self, at: u64) -> (bool, bool) {
        let here = || self.upgrades.iter().filter(|u| u.at == at);
        (
            here().any(|u| u.settings.is_some()),
            here().any(|u| u.names.is_some()),
        )
    }

    /// What a rollback of the latest upgrade returns to (#102): the module,
    /// and what it was given, of the last stretch of inputs that ran under
    /// others than the spec ends on. An upgrade that only moves the ABI
    /// keeps them, so it is passed over. `None` when the spec has had one
    /// module, given one thing, only.
    pub fn rolled_back(&self) -> Option<(&str, Given)> {
        let starts = std::iter::once(0).chain(self.upgrades.iter().map(|u| u.at));
        let mut ran: Vec<(&str, Given)> = starts
            .map(|at| (self.module_at(at), self.given_at(at)))
            .collect();
        let last = ran.pop()?;
        ran.into_iter().rev().find(|pair| *pair != last)
    }

    /// The upgrades still ahead of a workload whose state is after input
    /// `taken`, or its initial state for `None`, which is the one of whatever
    /// runs the first input. Of several at one input the last counts, and takes
    /// over from what ran the input before.
    pub fn upgrades_after(&self, taken: Option<u64>) -> Vec<&Upgrade> {
        let taken = taken.unwrap_or(0);
        let mut ahead: Vec<&Upgrade> = Vec::new();
        for upgrade in self.upgrades.iter().filter(|u| u.at > taken) {
            if ahead.last().is_some_and(|last| last.at == upgrade.at) {
                ahead.pop();
            }
            ahead.push(upgrade);
        }
        ahead
    }

    /// Every module the spec names, the first one first: the ones the workload
    /// runs, and the one it should change to.
    pub fn modules(&self) -> impl Iterator<Item = &str> {
        self.modules_run()
            .chain(self.change.iter().map(|c| c.module.as_str()))
    }

    /// Every module the workload runs, the first one first.
    pub fn modules_run(&self) -> impl Iterator<Item = &str> {
        std::iter::once(self.module.as_str()).chain(self.upgrades.iter().map(|u| u.module.as_str()))
    }

    /// What an instance of [`WorkloadSpec::change`]'s module is given.
    pub fn given_next(&self, change: &NextChange) -> Given {
        let now = self.given_at(u64::MAX);
        Given {
            settings: change.settings.clone().unwrap_or(now.settings),
            names: change.names.clone().unwrap_or(now.names),
        }
    }

    /// Why `self` cannot follow `previous`, the spec it replaces, if it
    /// cannot. Upgrades already recorded are history. A new one must start
    /// after `stepped`, the highest input with an output or a snapshot:
    /// those inputs ran under the old module.
    pub fn upgrade_conflict(
        &self,
        previous: &WorkloadSpec,
        stepped: Option<u64>,
    ) -> Option<String> {
        let Some(kept) = kept_upgrades(&previous.upgrades, &self.upgrades) else {
            return Some("it drops or changes an upgrade already recorded".to_owned());
        };
        let first = self.upgrades.get(kept)?;
        stepped
            .filter(|&stepped| first.at <= stepped)
            .map(|stepped| {
                format!(
                    "input {stepped} has already run, so a module cannot take over at {}",
                    first.at
                )
            })
    }

    /// Whether the cache value `self` says what `record` does. The state may
    /// have moved on to `failed`, which only the cache holds, where a build
    /// before #238 wrote it.
    pub fn matches_record(&self, record: &WorkloadSpec) -> bool {
        let mut cached = self.clone();
        if cached.state == WorkloadState::Failed {
            cached.state = WorkloadState::Running;
        }
        cached.failure = None;
        cached.record = None;
        cached == *record
    }

    /// The `workloads` cache value.
    pub fn encode(&self) -> Vec<u8> {
        codec::encode_json(CACHE_FORMAT, self)
    }

    pub fn decode(bytes: &[u8]) -> Result<WorkloadSpec, DecodeError> {
        codec::decode_json(CACHE_FORMAT, bytes)
    }
}

/// Checks the inputs of `workload`: 1 to [`MAX_INPUTS`] streams, none twice,
/// and no system stream unless the workload is a system one. The scheduler
/// reads `sys.facts` and the holder trims it below the scheduler's floor, so
/// no other workload can read it.
pub fn validate_inputs(workload: &str, inputs: &[String]) -> Result<(), InvalidInputs> {
    validate_input_list(inputs)?;
    // Admission and the scheduler read the system streams; a system program
    // that takes requests reads only its own, `sys.<id>.in` (#465); no other
    // workload reads any.
    if let Some(input) = inputs.iter().find(|input| {
        input.starts_with(names::SYSTEM_PREFIX)
            && !names::reads_system(workload)
            && !(names::REQUESTED.contains(&workload) && **input == names::system_input(workload))
    }) {
        return Err(InvalidInputs::System(input.clone()));
    }
    Ok(())
}

/// The longest determinism ABI a spec may name.
pub const MAX_ABI_LEN: usize = 64;

/// Checks a determinism ABI a spec pins: 1 to [`MAX_ABI_LEN`] bytes of
/// printable ASCII with no spaces, which every name a build gives its own
/// ABI is.
pub fn validate_abi(abi: &str) -> Result<(), InvalidAbi> {
    if abi.is_empty() || abi.len() > MAX_ABI_LEN {
        return Err(InvalidAbi::Length(abi.len()));
    }
    if !abi.bytes().all(|b| b.is_ascii_graphic()) {
        return Err(InvalidAbi::Characters(abi.to_owned()));
    }
    Ok(())
}

#[derive(Debug, PartialEq, Eq, thiserror::Error)]
pub enum InvalidAbi {
    #[error("a determinism ABI is 1 to {MAX_ABI_LEN} bytes, not {0}")]
    Length(usize),
    #[error("a determinism ABI is printable ASCII with no spaces, not {0:?}")]
    Characters(String),
}

/// The part of [`validate_inputs`] that needs no workload id, which a spec
/// already written is held to when it is read.
fn validate_input_list(inputs: &[String]) -> Result<(), InvalidInputs> {
    if inputs.is_empty() || inputs.len() > MAX_INPUTS {
        return Err(InvalidInputs::Count(inputs.len()));
    }
    for (at, input) in inputs.iter().enumerate() {
        if inputs[..at].contains(input) {
            return Err(InvalidInputs::Twice(input.clone()));
        }
    }
    Ok(())
}

#[derive(Debug, PartialEq, Eq, thiserror::Error)]
pub enum InvalidInputs {
    #[error("a workload reads 1 to {MAX_INPUTS} inputs, not {0}")]
    Count(usize),
    #[error("input {0} is listed twice")]
    Twice(String),
    #[error("input {0} is a system stream, which only a system workload reads")]
    System(String),
}

/// Workloads placed together or not at all: `members` lists every member's
/// id, sorted, and each member's spec carries the same group.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct Group {
    pub name: String,
    pub members: Vec<String>,
    /// A node label whose values are failure domains, such as `zone`: the
    /// scheduler places members on nodes with values no other member's node
    /// has, where room allows, before it spreads them over machines (#82).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub spread: Option<String>,
}

/// The most members a group may list. A `group` record names every member
/// and its node, so this keeps one well inside a record.
pub const MAX_GROUP_MEMBERS: usize = 256;

impl Group {
    /// A group of `members` in any order, sorted and without duplicates.
    pub fn new(name: impl Into<String>, members: impl IntoIterator<Item = String>) -> Group {
        let mut members: Vec<String> = members.into_iter().collect();
        members.sort();
        members.dedup();
        Group {
            name: name.into(),
            members,
            spread: None,
        }
    }

    /// The same group, spread over the values of the node label `key`.
    pub fn spread_by(mut self, key: impl Into<String>) -> Group {
        self.spread = Some(key.into());
        self
    }
}

/// Checks the group of `workload`: a valid name, 2 to
/// [`MAX_GROUP_MEMBERS`] valid member ids, sorted and none twice, and
/// `workload` among them. No system workload is in a group, since each is
/// placed by first claim or by the scheduler on its own.
pub fn validate_group(workload: &str, group: &Group) -> Result<(), InvalidGroup> {
    names::validate_id(&group.name).map_err(|e| InvalidGroup::Name(e.to_string()))?;
    let count = group.members.len();
    if !(2..=MAX_GROUP_MEMBERS).contains(&count) {
        return Err(InvalidGroup::Count(count));
    }
    if group.members.windows(2).any(|w| w[0] >= w[1]) {
        return Err(InvalidGroup::Unsorted);
    }
    for member in &group.members {
        names::validate_id(member).map_err(|e| InvalidGroup::Member(e.to_string()))?;
        if names::is_system(member) {
            return Err(InvalidGroup::System(member.clone()));
        }
    }
    if let Some(key) = &group.spread {
        // Any value will do: only the key is checked here.
        crate::labels::validate(key, "x").map_err(|_| InvalidGroup::Spread(key.clone()))?;
    }
    if !group.members.iter().any(|m| m == workload) {
        return Err(InvalidGroup::NotAMember(workload.to_owned()));
    }
    Ok(())
}

#[derive(Debug, PartialEq, Eq, thiserror::Error)]
pub enum InvalidGroup {
    #[error("not a valid group name: {0}")]
    Name(String),
    #[error("a group has 2 to {MAX_GROUP_MEMBERS} members, not {0}")]
    Count(usize),
    #[error("a group's members are listed sorted, each once")]
    Unsorted,
    #[error("not a valid member id: {0}")]
    Member(String),
    #[error("{0} is a system workload, which is never in a group")]
    System(String),
    #[error("{0} is not among its group's members")]
    NotAMember(String),
    #[error("not a valid label key to spread a group by: {0}")]
    Spread(String),
}

/// `inputs` in JSON: `"input": "a"` for one, `"inputs": ["a", "b"]` for
/// several.
mod inputs_field {
    use serde::de::Error as _;
    use serde::ser::SerializeMap;
    use serde::{Deserialize, Deserializer, Serializer};

    pub(super) fn serialize<S: Serializer>(inputs: &[String], s: S) -> Result<S::Ok, S::Error> {
        let mut map = s.serialize_map(Some(1))?;
        match inputs {
            [one] => map.serialize_entry("input", one)?,
            several => map.serialize_entry("inputs", several)?,
        }
        map.end()
    }

    pub(super) fn deserialize<'de, D: Deserializer<'de>>(d: D) -> Result<Vec<String>, D::Error> {
        #[derive(Deserialize)]
        struct Found {
            input: Option<String>,
            inputs: Option<Vec<String>>,
        }
        let inputs = match Found::deserialize(d)? {
            Found {
                input: Some(one),
                inputs: None,
            } => vec![one],
            Found {
                input: None,
                inputs: Some(several),
            } if several.len() > 1 => several,
            _ => {
                return Err(D::Error::custom(
                    "a spec names one `input` or several `inputs`",
                ));
            }
        };
        super::validate_input_list(&inputs).map_err(D::Error::custom)?;
        Ok(inputs)
    }
}

/// Upgrades in ascending order, after input 0: an upgrade at 0 would be the
/// module the workload begins with.
fn ascending_upgrades<'de, D: serde::Deserializer<'de>>(d: D) -> Result<Vec<Upgrade>, D::Error> {
    use serde::de::Error as _;
    let upgrades = Vec::<Upgrade>::deserialize(d)?;
    if !upgrades.is_sorted_by_key(|u| u.at) {
        return Err(D::Error::custom("upgrades must ascend"));
    }
    if upgrades.iter().rev().skip(1).any(|u| u.provisional) {
        return Err(D::Error::custom("only the last upgrade may be provisional"));
    }
    Ok(upgrades)
}

/// How many of `previous`'s upgrades `next` keeps as history, or `None` if
/// it drops or changes one (#64). The last one may be confirmed, dropped or
/// replaced while it is provisional (#102): no input at or past it has run.
fn kept_upgrades(previous: &[Upgrade], next: &[Upgrade]) -> Option<usize> {
    if next.starts_with(previous) {
        return Some(previous.len());
    }
    let (last, settled) = previous.split_last()?;
    if !last.provisional || !next.starts_with(settled) {
        return None;
    }
    // Confirmed or dropped, it is checked again as a new upgrade would be,
    // so one whose input has run is refused either way.
    Some(settled.len())
}

/// The `workloads` value format this build writes and reads.
const CACHE_FORMAT: u32 = 1;

/// A failure as it is, or as text from a build before error classes, which
/// failed a workload only for poison or a lease epoch gone backwards.
fn failure_or_text<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<Failure>, D::Error> {
    #[derive(Deserialize)]
    #[serde(untagged)]
    enum Found {
        Typed(Failure),
        Text(String),
    }
    Ok(
        Option::<Found>::deserialize(deserializer)?.map(|found| match found {
            Found::Typed(failure) => failure,
            Found::Text(detail) => Failure {
                class: ErrorClass::Poison,
                detail,
            },
        }),
    )
}

/// Whether a `workloads` value naming spec record `ours` may replace one
/// naming `current`. The cache only moves forward, so a submitter that loses
/// a race, or one whose `sys.specs` was recreated and restarted its offsets,
/// changes nothing. A value naming no record predates spec records.
pub fn moves_forward(current: Option<u64>, ours: u64) -> bool {
    current.is_none_or(|current| current < ours)
}

/// The spec record format this build writes and reads.
const RECORD_FORMAT: u32 = 1;

/// A record on `sys.specs`: one version of one workload's spec. Its offset on
/// the stream is its version, so later records supersede earlier ones and the
/// stream is the spec history. Its state is `running` or `stopped`; `failed`
/// is an observation and stays in the cache.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SpecRecord {
    pub format: u32,
    pub id: String,
    pub spec: WorkloadSpec,
    /// The `wl.admission.out` offset of the decision that accepted this spec,
    /// for a record admission's projector wrote ([`crate::admission`]).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub admitted: Option<u64>,
    /// The namespace whose admission decided `admitted`, where it isn't this
    /// record's own: one admission for several namespaces (NineLives'
    /// decision 0036). For people and tools; a node reads decisions where
    /// it is set to ([`crate::admission::admits_in`]).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub admitted_in: Option<String>,
    /// Set on a record saying admission's projector passed over the
    /// accepted decision `admitted`, whose module did not match, for good.
    /// It is not a version of the spec: nothing runs it, and readers of the
    /// spec history pass over it.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub skipped: bool,
}

impl SpecRecord {
    pub fn new(id: &str, spec: WorkloadSpec) -> SpecRecord {
        SpecRecord {
            format: RECORD_FORMAT,
            id: id.to_owned(),
            spec,
            admitted: None,
            admitted_in: None,
            skipped: false,
        }
    }

    pub fn encode(&self) -> Vec<u8> {
        serde_json::to_vec(self).expect("a spec record is always valid JSON")
    }

    /// Reads a spec record. One of a format this build does not know is
    /// refused rather than misread.
    pub fn decode(bytes: &[u8]) -> Result<SpecRecord, DecodeError> {
        let record: SpecRecord =
            serde_json::from_slice(bytes).map_err(|e| DecodeError::Json(e.to_string()))?;
        if record.format != RECORD_FORMAT {
            return Err(DecodeError::UnknownVersion(
                u8::try_from(record.format).unwrap_or(u8::MAX),
            ));
        }
        Ok(record)
    }
}

/// One workload's spec records in stream order, as `(offset, spec)`.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct History(Vec<(u64, WorkloadSpec)>);

impl History {
    /// Folds the records of `sys.specs`, `(offset, bytes)` in stream order,
    /// into workload `id`'s history. Records of other workloads are passed
    /// over; a record that does not decode is an error, since it may be one
    /// of `id`'s.
    pub fn read<'a>(
        id: &str,
        records: impl IntoIterator<Item = (u64, &'a [u8])>,
    ) -> Result<History, DecodeError> {
        let mut history = Vec::new();
        for (offset, bytes) in records {
            let record = SpecRecord::decode(bytes)?;
            if record.id == id && !record.skipped {
                history.push((offset, record.spec));
            }
        }
        Ok(History(history))
    }

    pub fn latest(&self) -> Option<&(u64, WorkloadSpec)> {
        self.0.last()
    }

    /// The spec recorded at `offset`.
    pub fn at(&self, offset: u64) -> Option<&WorkloadSpec> {
        self.0
            .iter()
            .find(|(at, _)| *at == offset)
            .map(|(_, spec)| spec)
    }
}

#[cfg(test)]
mod tests;

fn is_zero(level: &u32) -> bool {
    *level == 0
}
