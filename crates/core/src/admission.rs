//! Admission: requests on `sys.intake` and the decisions the admission
//! workload outputs for them (#114).
//!
//! Admission is an ordinary felixd workload reading [`names::INTAKE`]. For
//! each request it outputs a [`Decision`], keyed by the workload id, and one
//! more for each item the request was accepted with ([`Item`]), on
//! `wl.admission.out`, so its decisions are written once, fail over and
//! replay like any output. [`decide`] is the whole policy and reads nothing
//! but the request, who published it and [`Owners`], admission's state of
//! who owns each workload it created, so a replay of the same module over
//! the same requests decides the same way, and a replay of another module shows which past
//! requests a policy change would decide differently.
//!
//! Beside workload requests, admission decides typed requests
//! ([`TypedRequest`]), such as a VM to create, by a rule per type that the
//! admission module is built with ([`TypeRule`]), and against the grants in
//! the latest copy of the tenant's Felix rules that one of its copiers put on
//! `sys.intake` (docs/proposals/typed-requests.md).
//!
//! The node holding admission's lease then projects each accepted decision
//! to `sys.specs` as a spec record naming the decision. Once admission's own
//! record is there, agents run a spec record of any other workload only if
//! the decision it names accepted exactly that spec ([`admits`]).

use std::cell::OnceCell;
use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

use crate::guest_names::{Ask, Bound, within};
use crate::revocations::{ALL, Revocation};
use crate::rules::{Assembler, Index, Pattern, Rules};
use crate::spec::{WorkloadSpec, WorkloadState, validate_abi, validate_group, validate_inputs};
use crate::{DecodeError, module, names, node};

mod typed;

pub use typed::{
    Allowed, Ask as ItemAsk, Asked, Change, Held, Item, MAX_ITEM_INPUTS, MAX_ITEMS, Refusal,
    Resources, TypeRule, TypedRequest, grant_object, overlapping_grants,
};
use typed::{Grants, Intake};

/// The request format this build writes and reads.
const REQUEST_FORMAT: u32 = 1;
/// The format of a typed request.
pub const TYPED_FORMAT: u32 = 2;
/// The decision format this build writes and reads.
const DECISION_FORMAT: u32 = 1;

/// A request on `sys.intake`: run, change or stop workload `id`. A stop is
/// the spec with state `stopped`. The requester is not in the payload, which
/// any publisher can fill with anything: it is the principal the broker
/// authenticated the write from, which the workload contract hands to a step
/// as the record's publisher.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Request {
    pub format: u32,
    pub id: String,
    /// What the workload should run. Its `output` must be the workload's
    /// output stream, and `record` and `failure` must be unset.
    pub spec: WorkloadSpec,
    /// The module's length in bytes, which the projector checks against the
    /// `modules` cache before the spec is recorded.
    pub module_bytes: u64,
    /// Replicas of the workload's output and snapshot streams.
    pub replication_factor: u32,
    /// The namespace the workload runs in, where admission decides for more
    /// than its own ([`Policy::namespaces`], NineLives' decision 0036).
    /// Absent is [`Policy::unnamed`], else admission's own.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub namespace: Option<String>,
}

impl Request {
    pub fn new(id: &str, spec: WorkloadSpec, module_bytes: u64, replication_factor: u32) -> Self {
        Request {
            format: REQUEST_FORMAT,
            id: id.to_owned(),
            spec,
            module_bytes,
            replication_factor,
            namespace: None,
        }
    }

    /// The same request, for a workload in `namespace`.
    pub fn in_namespace(mut self, namespace: &str) -> Self {
        self.namespace = Some(namespace.to_owned());
        self
    }

    pub fn encode(&self) -> Vec<u8> {
        serde_json::to_vec(self).expect("a request is always valid JSON")
    }

    pub fn decode(bytes: &[u8]) -> Result<Request, DecodeError> {
        Request::known(serde_json::from_slice(bytes))
    }

    /// The request in `value`, as an item of another has it.
    fn from_value(value: &serde_json::Value) -> Result<Request, DecodeError> {
        Request::known(Request::deserialize(value))
    }

    fn known(read: Result<Request, serde_json::Error>) -> Result<Request, DecodeError> {
        let request = read.map_err(|e| DecodeError::Json(e.to_string()))?;
        if request.format != REQUEST_FORMAT {
            return Err(unknown(request.format));
        }
        Ok(request)
    }
}

/// Admission's answer to one request, an output on `wl.admission.out`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Decision {
    pub format: u32,
    /// The `sys.intake` offset of the request it answers.
    pub request: u64,
    /// The workload the request names, or empty for one that did not decode.
    pub id: String,
    /// Who published the request, as the broker recorded it: the principal
    /// its token named. Absent when the broker recorded none, which is
    /// rejected as [`Reason::NoRequester`], and in decisions written before
    /// requesters were recorded.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub requester: Option<String>,
    /// The record level the module that decided reads ([`node::READS`] of
    /// its build, #65). Absent in decisions of a module from before it,
    /// which reads [`READS_UNSAID`] at most.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reads: Option<u32>,
    /// The inputs of an accepted spec that it may read only because their
    /// workload has the spec's owner, not because the policy shares them.
    /// Admission learns of workloads only from requests, so the projector
    /// checks each against the workload's recorded owner before it records
    /// the spec. Absent when there are none, and in decisions from before.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub owned_inputs: Vec<String>,
    /// The namespace the workload it accepts or stops runs in, when it isn't
    /// admission's own: its spec is recorded there, and only that
    /// namespace's nodes run it. Absent in decisions about admission's own
    /// namespace, and in every decision from before ([`NAMESPACE_READS`]).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub namespace: Option<String>,
    #[serde(flatten)]
    pub outcome: Outcome,
}

/// The record level from which a decision may name another namespace, and a
/// spec record may name a decision in another namespace's admission (0036).
pub const NAMESPACE_READS: u32 = 20;

/// The record level taken for a decision that says none: the level of every
/// build from when levels came in until decisions said theirs. A module
/// older still decodes a request without what it does not know and accepts
/// it, which `felixd run` finds when the accepted spec differs from its own.
pub const READS_UNSAID: u32 = 1;

// Decisions are decoded and handled one at a time, so the spec is not worth
// a box.
#[allow(clippy::large_enum_variant)]
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "outcome", rename_all = "lowercase")]
pub enum Outcome {
    Accepted {
        spec: WorkloadSpec,
        module_bytes: u64,
        replication_factor: u32,
    },
    Rejected {
        reason: Reason,
        /// For people. Programs compare `reason`, and `word` where the
        /// reason is [`Reason::Refused`].
        detail: String,
        /// What the type's rule calls it, such as `exists`: the part of a
        /// refusal that a program compares, since felixd's reasons know
        /// nothing of the type.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        word: Option<String>,
    },
    /// A running workload stopped because a revocation took away a grant
    /// its owner needs to read one of its inputs (#394). The projector
    /// records the workload's spec with state `stopped`.
    Stopped {
        /// The principal revoked, or `*` for every principal.
        principal: String,
        /// The revocation's position in Felix's feed.
        seq: u64,
        /// For people: the input it may no longer read.
        detail: String,
    },
    /// A typed request accepted, with what it asked.
    Granted {
        #[serde(rename = "type")]
        kind: String,
        key: String,
        body: serde_json::Value,
    },
}

/// Why a request was rejected.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Reason {
    /// The request does not decode, or is of a format this build does not
    /// know.
    Unreadable,
    /// The id is not usable in a stream name.
    InvalidId,
    /// The id is one only the operator may write, such as admission's own.
    Reserved,
    /// The inputs are not 1 to the most a workload reads, all different and
    /// allowed for this workload.
    InvalidInputs,
    /// The spec is not one a submitter may write, such as a `failed` state or
    /// an output stream not derived from the id.
    InvalidSpec,
    /// A limit is over what the policy allows.
    OverLimit,
    /// The module is larger than the policy allows.
    ModuleTooLarge,
    /// The broker recorded no publisher for the request, so nobody can be
    /// held to the policy. Fails closed.
    NoRequester,
    /// The policy lists who may ask, and the requester is not on it.
    NotPermitted,
    /// The spec binds an effect kind or a credential the policy does not
    /// allow (#97).
    EffectNotAllowed,
    /// The workload exists and is owned by another principal, and the
    /// requester is not an operator the policy names (#380).
    NotOwner,
    /// The spec reads a stream the requester may not have it read: another
    /// principal's workload stream, or a stream the policy does not list as
    /// shared.
    NotReader,
    /// A name of the spec is bound to an effect the policy does not allow as
    /// a whole: its kind on that target with that credential (#454).
    NameNotAllowed,
    /// A typed request of a type the admission module has no rule for, or of
    /// a type not of the shape `publisher:resource/action@major`.
    UnknownType,
    /// The requester does not hold the type's grant on the request's object
    /// in admission's copy of the tenant's rules, or admission has no copy.
    NoGrant,
    /// The type's rule refused the request.
    Refused,
    /// A reason a newer build wrote. Readers of an older build see the
    /// rejection and not an error.
    #[serde(other)]
    Unknown,
}

impl Reason {
    /// The rejection's code, stable across builds.
    pub fn code(self) -> u32 {
        match self {
            Reason::Unreadable => 1,
            Reason::InvalidId => 2,
            Reason::Reserved => 3,
            Reason::InvalidInputs => 4,
            Reason::InvalidSpec => 5,
            Reason::OverLimit => 6,
            Reason::ModuleTooLarge => 7,
            Reason::NoRequester => 8,
            Reason::NotPermitted => 9,
            Reason::EffectNotAllowed => 10,
            Reason::NotOwner => 11,
            Reason::NotReader => 12,
            Reason::NameNotAllowed => 13,
            Reason::UnknownType => 14,
            Reason::NoGrant => 15,
            Reason::Refused => 16,
            Reason::Unknown => 0,
        }
    }
}

impl std::fmt::Display for Reason {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Reason::Unreadable => "unreadable",
            Reason::InvalidId => "invalid_id",
            Reason::Reserved => "reserved",
            Reason::InvalidInputs => "invalid_inputs",
            Reason::InvalidSpec => "invalid_spec",
            Reason::OverLimit => "over_limit",
            Reason::ModuleTooLarge => "module_too_large",
            Reason::NoRequester => "no_requester",
            Reason::NotPermitted => "not_permitted",
            Reason::EffectNotAllowed => "effect_not_allowed",
            Reason::NotOwner => "not_owner",
            Reason::NotReader => "not_reader",
            Reason::NameNotAllowed => "name_not_allowed",
            Reason::UnknownType => "unknown_type",
            Reason::NoGrant => "no_grant",
            Reason::Refused => "refused",
            Reason::Unknown => "unknown",
        })
    }
}

impl Decision {
    pub fn encode(&self) -> Vec<u8> {
        serde_json::to_vec(self).expect("a decision is always valid JSON")
    }

    pub fn decode(bytes: &[u8]) -> Result<Decision, DecodeError> {
        let decision: Decision =
            serde_json::from_slice(bytes).map_err(|e| DecodeError::Json(e.to_string()))?;
        if decision.format != DECISION_FORMAT {
            return Err(unknown(decision.format));
        }
        Ok(decision)
    }

    /// The record level of the module that made this decision, if it is
    /// admission's module in force: `admission` is admission's own spec. A
    /// decision on a request before the latest upgrade's input was made by a
    /// module that may no longer run, so it says nothing of the one that
    /// will decide next.
    pub fn module_reads(&self, admission: &WorkloadSpec) -> Option<u32> {
        let current_from = admission.upgrades.iter().map(|u| u.at).max().unwrap_or(0);
        (self.request >= current_from).then(|| self.reads.unwrap_or(READS_UNSAID))
    }

    pub fn accepted(&self) -> Option<&WorkloadSpec> {
        match &self.outcome {
            Outcome::Accepted { spec, .. } => Some(spec),
            Outcome::Rejected { .. } | Outcome::Granted { .. } | Outcome::Stopped { .. } => None,
        }
    }

    /// Whether this decision answers the request at `sys.intake` offset
    /// `request`, of the kind a workload request gets.
    pub fn answers(&self, request: u64) -> bool {
        self.request == request
    }
}

fn unknown(format: u32) -> DecodeError {
    DecodeError::UnknownVersion(u8::try_from(format).unwrap_or(u8::MAX))
}

/// An effect a [`Policy`] lets a name be bound to.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct AllowedAsk {
    /// The kind. One that ends in `*` allows a family of kinds by its prefix,
    /// as [`Policy::effect_kinds`] does (#382).
    pub kind: &'static str,
    /// The target. One that ends in `/` allows every binding to something
    /// below it. `None` allows only a binding without one.
    pub target: Option<&'static str>,
    /// The credential the binding has. `None` allows only a binding without
    /// one.
    pub credential: Option<&'static str>,
}

impl AllowedAsk {
    fn allows_kind(&self, kind: &str) -> bool {
        allows_kind(&[self.kind], kind)
    }

    fn covers(&self, ask: &Ask) -> bool {
        self.allows_kind(&ask.kind)
            && self.credential == ask.credential.as_deref()
            && match (self.target, ask.target.as_deref()) {
                (Some(allowed), Some(target)) => within(allowed, target),
                (allowed, target) => allowed == target,
            }
    }
}

/// What admission allows. It is compiled into the admission module, so a
/// policy change is a module change, and `felixd replay --diff --module`
/// shows which recorded requests it would decide differently.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Policy {
    pub max_fuel_per_call: u64,
    pub max_memory_bytes: u64,
    pub max_snapshot_fuel: u64,
    pub max_module_bytes: u64,
    pub max_replication_factor: u32,
    /// The principals allowed to ask, exactly as the broker names them. Empty
    /// means any requester the broker recorded; the intake stream's publish
    /// grant already limits who can publish at all.
    pub requesters: &'static [&'static str],
    /// The effect kinds a spec may bind. Empty allows none, so an admission
    /// built before effects existed, and one that names none, admit no
    /// workload that asks for effects. One that ends in `*` allows every
    /// kind it is a prefix of, a family's (#382).
    pub effect_kinds: &'static [&'static str],
    /// The credential names a spec may bind. Empty allows none.
    pub credentials: &'static [&'static str],
    /// The effects a spec's names may be bound to (#454), each a kind, its
    /// target and its credential together, so a credential is used only where
    /// it is listed. For a spec with names this is read in place of
    /// `effect_kinds` and `credentials`. Empty allows none.
    pub asks: &'static [AllowedAsk],
    /// The principals that may change or stop any workload, whoever owns
    /// it, exactly as the broker names them (#380). Empty means only each
    /// workload's owner may.
    pub operators: &'static [&'static str],
    /// The grant that makes whoever holds it on a workload one of its
    /// operators: it may change or stop that workload, whoever owns it, as
    /// one of [`Policy::operators`] may. It is held as a typed request's grant
    /// is, on `<namespace>_<id>` ([`grant_object`]: `stream.publish` on
    /// `ask.<grant>=<namespace>_<id>` in admission's system namespace), in
    /// admission's copy of the tenant's rules, by the principal or a role it
    /// is assigned, not through an IdP group. So operators can come and go
    /// without a new module, and one may hold it on some workloads only
    /// (`ask.workload.operate=default_web-.*`, the rule's object being Felix's
    /// `keyMatch2` pattern). Unlike a listed operator, its holder's own
    /// workloads read nothing more, and a revocation re-checks them as
    /// anybody's. `None`: the list alone.
    pub operator_grant: Option<&'static str>,
    /// Streams any requester's workload may read, exactly as named in a
    /// spec. A workload stream (`wl.<id>.*`) is read only by workloads of
    /// the same owner unless it is listed here. Admission's decisions,
    /// `wl.admission.out`, are read only where they are listed here, by an
    /// operator's workload too, and say everything anybody asked for.
    pub shared_inputs: &'static [&'static str],
    /// Whether a stream that is no workload's (not `wl.<id>.*`) must be in
    /// [`Policy::shared_inputs`] to be read. Off by default, so a workload
    /// may read any such stream in the namespace; on where requesters must
    /// not read each other's streams, since the agent reads every input with
    /// the node's grant on the whole namespace, not the requester's.
    pub listed_inputs_only: bool,
    /// The typed requests admission decides, one rule per type. Empty, as in
    /// felixd's own admission module, rejects every typed request as
    /// [`Reason::UnknownType`].
    pub types: &'static [TypeRule],
    /// The principals that may ask for a workload that starts from another's
    /// state (#480), exactly as the broker names them. Empty, as in felixd's
    /// own admission module, allows none: every requester reads the specs, so
    /// anyone allowed could name another workload's seed and read its state
    /// through a module of their own.
    pub seeders: &'static [&'static str],
    /// The grant a requester needs on a workload's id to ask for it, as a
    /// type's grant is asked for (`ask.<grant>=<id>`), or `None`, as in
    /// felixd's own admission, where the policy's other checks decide. A
    /// workload an item of a typed request asks for needs it too, so no
    /// type's rule hands a workload past it. For a namespace where only some
    /// may run code, such as one whose nodes are a cluster's core machines.
    pub workload_grant: Option<&'static str>,
    /// The namespaces, beside its own, whose workloads this admission decides
    /// (NineLives' decision 0036): one admission for a cluster, whose
    /// projector records each accepted spec in its namespace. Empty, as in
    /// felixd's own module, decides for its own namespace alone, and refuses
    /// a request that names another.
    pub namespaces: &'static [&'static str],
    /// The namespace a workload request that names none runs in: `None` is
    /// admission's own. It must be one of [`Policy::namespaces`].
    pub unnamed: Option<&'static str>,
}

impl Default for Policy {
    fn default() -> Self {
        let limits = crate::spec::Limits::default();
        Policy {
            max_fuel_per_call: 10 * limits.fuel_per_call,
            max_memory_bytes: 1 << 30,
            max_snapshot_fuel: 10 * limits.snapshot_fuel,
            max_module_bytes: module::MAX_MODULE_BYTES,
            max_replication_factor: 7,
            requesters: &[],
            effect_kinds: &[],
            credentials: &[],
            asks: &[],
            operators: &[],
            operator_grant: None,
            shared_inputs: &[],
            listed_inputs_only: false,
            types: &[],
            seeders: &[],
            workload_grant: None,
            namespaces: &[],
            unnamed: None,
        }
    }
}

/// Who owns each workload admission has accepted a request for: the
/// requester of the first one (#380). It is admission's whole state, so a
/// snapshot of admission is this, encoded, under [`OWNERS_LAYOUT`].
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Owners {
    /// Workload id to the principal that owns it.
    pub workloads: BTreeMap<String, String>,
    /// The latest whole copy of the tenant's Felix rules a copier put on
    /// `sys.intake`. Absent until one arrives, and in the state of an
    /// admission from before typed requests.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rules: Option<Rules>,
    /// The parts of a copy still arriving.
    #[serde(default, skip_serializing_if = "assembler_empty")]
    pub assembling: Assembler,
    /// What admission has accepted of each kind of typed resource.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub resources: Resources,
    /// The inputs of each running workload admission accepted, which a
    /// revocation re-checks (#394). Absent for a workload accepted before
    /// admission kept them, which is checked from its next request on.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub inputs: BTreeMap<String, Vec<String>>,
    /// The latest cutoff, in seconds since the epoch, of each principal a
    /// copier's revocation named, `*` among them.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub cutoffs: BTreeMap<String, i64>,
    /// The parts of a revocation still arriving.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub revoking: Option<Revocation>,
    /// The last accepted state of each workload (absent in snapshots from
    /// before `WorkloadState::Removed`, which fall back to `inputs` to tell
    /// running from stopped).
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub states: BTreeMap<String, WorkloadState>,
}

fn assembler_empty(assembler: &Assembler) -> bool {
    *assembler == Assembler::default()
}

/// The snapshot layout of [`Owners`], which a stateful admission module
/// declares in its `felixd.snapshot` section ([`module::Layouts`]).
pub const OWNERS_LAYOUT: &str = "felixd.admission.owners/1";

impl Owners {
    pub fn encode(&self) -> Vec<u8> {
        serde_json::to_vec(self).expect("owners are always valid JSON")
    }

    pub fn decode(bytes: &[u8]) -> Result<Owners, DecodeError> {
        serde_json::from_slice(bytes).map_err(|e| DecodeError::Json(e.to_string()))
    }

    /// The principal that owns workload `id`, if admission created it.
    pub fn owner(&self, id: &str) -> Option<&str> {
        self.workloads.get(id).map(String::as_str)
    }

    /// The owner of workload `id` in `namespace`, `None` being admission's
    /// own.
    pub fn owner_in(&self, namespace: Option<&str>, id: &str) -> Option<&str> {
        self.owner(&owned_key(namespace, id))
    }

    /// The last accepted state of the workload at `key`, falling back to
    /// `inputs` for snapshots written before `states` was recorded.
    pub fn state_of(&self, key: &str) -> Option<WorkloadState> {
        self.states.get(key).copied().or_else(|| {
            self.inputs
                .contains_key(key)
                .then_some(WorkloadState::Running)
        })
    }

    /// The last accepted state of workload `id` in `namespace`, `None` being
    /// admission's own.
    pub fn state_in(&self, namespace: Option<&str>, id: &str) -> Option<WorkloadState> {
        self.state_of(&owned_key(namespace, id))
    }
}

/// How admission's tables name workload `id` of `namespace`: the id alone in
/// admission's own namespace, as always, and `<namespace>.<id>` in another.
/// An id holds no dot, so the two never meet.
pub fn owned_key(namespace: Option<&str>, id: &str) -> String {
    match namespace {
        None => id.to_owned(),
        Some(namespace) => format!("{namespace}.{id}"),
    }
}

/// The namespace and the id in a key of admission's tables.
fn split_key(key: &str) -> (Option<&str>, &str) {
    match key.rsplit_once('.') {
        Some((namespace, id)) => (Some(namespace), id),
        None => (None, key),
    }
}

/// Decides the request at `sys.intake` offset `offset`, appended at
/// `timestamp_micros` and published by `publisher`. Total and pure: every
/// request is answered by the first decision, from its bytes, its publisher,
/// `policy` and `owners` alone. A typed request accepted with items has a
/// decision for each after it.
///
/// A request for a workload `owners` does not know creates it, and its
/// requester owns it from then on; one for a workload it knows is a change,
/// accepted only from the owner or an operator. The accepted spec names the
/// owner, so the spec record does too. A request for a running workload whose
/// requester's revocation came at or after it was appended, and so is decided
/// after the revocation though its token was issued before, is rejected as
/// [`Reason::NotReader`] if the requester may no longer read an input.
pub fn decide(
    policy: &Policy,
    owners: &mut Owners,
    offset: u64,
    timestamp_micros: u64,
    publisher: Option<&str>,
    payload: &[u8],
) -> Vec<Decision> {
    decide_at(
        policy,
        owners,
        offset,
        timestamp_micros,
        publisher,
        payload,
        None,
    )
}

/// As [`decide`], by an admission that knows its own namespace, `home`, from
/// its `namespace` setting: a request that names it is for admission's own
/// namespace before any copy of the tenant's rules says so.
pub fn decide_at(
    policy: &Policy,
    owners: &mut Owners,
    offset: u64,
    timestamp_micros: u64,
    publisher: Option<&str>,
    payload: &[u8],
    home: Option<&str>,
) -> Vec<Decision> {
    #[derive(Deserialize)]
    struct Format {
        format: u32,
    }
    let rules = owners.rules.take();
    let intake = Intake {
        policy,
        rules: rules.as_ref(),
        home,
        readers: OnceCell::new(),
        offset,
        timestamp_micros,
    };
    let decisions =
        if serde_json::from_slice::<Format>(payload).is_ok_and(|f| f.format == TYPED_FORMAT) {
            intake.typed(owners, publisher, payload)
        } else {
            let stamped = intake.seconds();
            vec![intake.workload(owners, publisher, Request::decode(payload), stamped)]
        };
    owners.rules = rules;
    decisions
}

impl Intake<'_> {
    /// The first of `inputs` that `owner` may not read by admission's copy of
    /// the tenant's rules: one that is no workload's stream, that the policy
    /// does not share, and on which `owner` may hold no `stream.subscribe`, a
    /// group's counted as held. A workload's stream is ruled by its owner, as
    /// when the spec was decided. `None` without a copy, since nothing then
    /// shows a grant was taken away.
    fn unreadable_input<'i>(
        &self,
        owner: &str,
        namespace: Option<&str>,
        inputs: &'i [String],
    ) -> Option<&'i str> {
        let rules = self.rules?;
        // Once for all the items of a request: the tenant's rules are read
        // whole to build it.
        let readers: &Readers<'_> = self.readers.get_or_init(|| {
            let index = Index::for_action(&rules.grants, &rules.assignments, SUBSCRIBE);
            Readers::of(index)
        });
        let place = (
            rules.tenant.as_str(),
            namespace.unwrap_or(rules.namespace.as_str()),
        );
        readers.unreadable(self.policy, place, &readers.own(owner), inputs)
    }

    /// The namespace `request`'s workload runs in: `None` for admission's
    /// own, which a request may also name once admission knows it from its
    /// copy of the rules.
    pub(super) fn target<'r>(
        &self,
        request: &'r Request,
    ) -> Result<Option<&'r str>, (Reason, String)> {
        let Some(namespace) = request.namespace.as_deref().or(self.policy.unnamed) else {
            return Ok(None);
        };
        if self.rules.is_some_and(|rules| rules.namespace == namespace)
            || self.home == Some(namespace)
        {
            return Ok(None);
        }
        if self.policy.namespaces.contains(&namespace) {
            return Ok(Some(namespace));
        }
        if self.rules.is_none() && self.home.is_none() {
            return Err((
                Reason::NotPermitted,
                format!(
                    "workload {} names namespace {namespace}, and this admission can't yet tell \
                     whether that is its own: it has no copy of the tenant's rules and no \
                     `namespace` setting. Ask again once a copier has copied the rules, or \
                     upgrade admission with --set namespace=<its namespace>",
                    request.id
                ),
            ));
        }
        Err((
            Reason::NotPermitted,
            format!(
                "workload {} would run in {namespace}, whose workloads this admission doesn't \
                 decide",
                request.id
            ),
        ))
    }

    /// Decides a workload request that `requester` made at `stamped`, in
    /// seconds since the epoch.
    fn workload(
        &self,
        owners: &mut Owners,
        requester: Option<&str>,
        request: Result<Request, DecodeError>,
        stamped: i64,
    ) -> Decision {
        let request = match request {
            Ok(request) => request,
            Err(error) => {
                let refusal = Refusal::of(Reason::Unreadable, error.to_string());
                return self.decision(String::new(), requester, refusal.into());
            }
        };
        let id = request.id.clone();
        match self.workload_allowed(owners, requester, request, stamped) {
            Ok((accepted, owned_inputs, namespace)) => Decision {
                owned_inputs,
                namespace,
                ..self.decision(id, requester, accepted)
            },
            Err((reason, detail)) => {
                self.decision(id, requester, Refusal::of(reason, detail).into())
            }
        }
    }

    /// The accepted outcome of `request`, its [`Decision::owned_inputs`] and
    /// [`Decision::namespace`].
    #[allow(clippy::type_complexity)]
    fn workload_allowed(
        &self,
        owners: &mut Owners,
        requester: Option<&str>,
        request: Request,
        stamped: i64,
    ) -> Result<(Outcome, Vec<String>, Option<String>), (Reason, String)> {
        let policy = self.policy;
        let requester = check(policy, requester, &request)?;
        let target = self.target(&request)?.map(str::to_owned);
        let target = target.as_deref();
        if let Some(grant) = policy.workload_grant {
            Grants::of(self.rules)
                .need(
                    requester,
                    grant,
                    &grant_key(self.rules, target, &request.id),
                )
                .map_err(|refusal| (refusal.reason, refusal.detail))?;
        }
        let key = owned_key(target, &request.id);
        let removes = request.spec.state == WorkloadState::Removed;
        if removes && owners.owner_in(target, &request.id).is_none() {
            return Err((
                Reason::InvalidSpec,
                format!("workload {} does not exist", request.id),
            ));
        }
        let owner = own(policy, owners, self.rules, target, &request.id, requester)?;
        if removes {
            match owners.state_of(&key) {
                Some(WorkloadState::Running) => {
                    return Err((
                        Reason::InvalidSpec,
                        format!("stop workload {} before removing it", request.id),
                    ));
                }
                Some(WorkloadState::Removed) => {
                    return Err((
                        Reason::InvalidSpec,
                        format!("workload {} is already removed", request.id),
                    ));
                }
                Some(WorkloadState::Stopped | WorkloadState::Failed) | None => {}
            }
        }
        // Who owns a workload does not hang on what it reads: a creation
        // refused only for its inputs still makes its requester the owner.
        // Otherwise rebuilding the owners over history (`--from-start`)
        // would leave a workload an older policy let read more without one,
        // for anyone to take.
        owners
            .workloads
            .entry(key.clone())
            .or_insert_with(|| owner.clone());
        let owned_inputs = readable(policy, owners, self.rules, target, &request, requester)?;
        let mut spec = request.spec;
        let runs = spec.state == WorkloadState::Running;
        if runs && !policy.operators.contains(&requester) {
            let revoked = [requester, ALL]
                .iter()
                .filter_map(|p| owners.cutoffs.get(*p))
                .any(|cutoff| stamped <= *cutoff);
            if revoked && let Some(input) = self.unreadable_input(requester, target, &spec.inputs) {
                return Err((
                    Reason::NotReader,
                    format!("{requester} was revoked after asking, and may no longer read {input}"),
                ));
            }
        }
        if runs {
            owners.inputs.insert(key.clone(), spec.inputs.clone());
        } else {
            owners.inputs.remove(&key);
        }
        owners.states.insert(key, spec.state);
        spec.owner = Some(owner);
        // The level the request asked for stays when it is higher: it may
        // come from the module, which admission does not read, as for one on
        // contract 0.4 (#382).
        let asked = spec.reads;
        spec.say_reads();
        spec.reads = spec.reads.max(asked);
        // A node from before namespaces in decisions would take it for its
        // own namespace's; one that reads this level never runs it there.
        if target.is_some() {
            spec.reads = spec.reads.max(NAMESPACE_READS);
        }
        let accepted = Outcome::Accepted {
            spec,
            module_bytes: request.module_bytes,
            replication_factor: request.replication_factor,
        };
        Ok((accepted, owned_inputs, target.map(str::to_owned)))
    }
}

/// Whether `publisher` is one of `copiers`: listed by name, or holding a
/// role listed as `role:<name>` by admission's latest copy of the rules,
/// assigned by name, not through a group, whose members admission can't
/// see. A role outlives a machine: one that joins again under a new
/// principal and is given the role copies as soon as a copy that says so is
/// in, which a copier admission already takes has to bring. The first copy
/// always comes from a principal listed by name.
pub fn is_copier(copiers: &[String], rules: Option<&Rules>, publisher: &str) -> bool {
    copiers.iter().any(|copier| {
        copier == publisher
            || (copier.starts_with("role:")
                && rules.is_some_and(|rules| {
                    rules
                        .assignments
                        .iter()
                        .any(|a| a.user == publisher && a.role == *copier)
                }))
    })
}

/// Takes the record at `sys.intake` offset `offset`, appended at
/// `timestamp_micros` and published by `publisher`, and returns the
/// decisions it causes.
///
/// From one of `copiers`, a part of a copy of the tenant's rules is kept,
/// and the whole copy, once every part is in, replaces the one before. A
/// revocation, once whole, stops each running workload of the principal
/// revoked (every owner for `*`) whose owner may no longer read one of its
/// inputs by that copy ([`Outcome::Stopped`], #394). Neither is a request.
/// From anyone else they are requests that do not decode, and are rejected.
///
/// Anything else is a request, which [`decide`] answers.
pub fn step(
    policy: &Policy,
    owners: &mut Owners,
    offset: u64,
    timestamp_micros: u64,
    publisher: Option<&str>,
    payload: &[u8],
    copiers: &[String],
) -> Vec<Decision> {
    step_at(
        policy,
        owners,
        offset,
        timestamp_micros,
        (publisher, payload),
        copiers,
        None,
    )
}

/// As [`step`], by an admission that knows its own namespace ([`decide_at`]).
pub fn step_at(
    policy: &Policy,
    owners: &mut Owners,
    offset: u64,
    timestamp_micros: u64,
    (publisher, payload): (Option<&str>, &[u8]),
    copiers: &[String],
    home: Option<&str>,
) -> Vec<Decision> {
    if let Some(publisher) = publisher
        && is_copier(copiers, owners.rules.as_ref(), publisher)
    {
        // Read as what it says it is, so a large record is read once.
        let revocation_first = payload.starts_with(br#"{"format":1,"value":{"seq":"#);
        let rules = if revocation_first {
            None
        } else {
            Rules::decode(payload).ok()
        };
        if let Some(part) = rules {
            if let Some(whole) = owners.assembling.push(part)
                && newer(&whole, owners.rules.as_ref())
            {
                owners.rules = Some(whole);
            }
            return Vec::new();
        }
        if let Ok(part) = Revocation::decode(payload) {
            let Some(revocation) = assemble_revocation(owners, part) else {
                return Vec::new();
            };
            let cutoff = owners
                .cutoffs
                .entry(revocation.principal.clone())
                .or_insert(i64::MIN);
            *cutoff = (*cutoff).max(revocation.revoked_at);
            return recheck(policy, owners, offset, publisher, &revocation);
        }
    }
    decide_at(
        policy,
        owners,
        offset,
        timestamp_micros,
        publisher,
        payload,
        home,
    )
}

/// The fuel `felixd init` gives admission a step: four times a workload's
/// default. Admission's steps grow with the tenant, not with one request: a
/// revocation of everybody re-checks every running workload against every
/// rule that reaches its owner. At 1,000 workloads and 5,000 rules that takes
/// under a quarter of this (`tests/admission_fuel.rs`), and a step that ran
/// out would stop admission for everybody at that input.
pub const FUEL_PER_CALL: u64 = 4 * crate::spec::DEFAULT_FUEL_PER_CALL;

/// The Felix action that lets a principal read a stream.
const SUBSCRIBE: &str = "stream.subscribe";

/// Whether `copy` may take the place of `had`: it is from later in the
/// copier's ledger. A copy that names no place is one from before copies did,
/// and is taken only over none or another such.
fn newer(copy: &Rules, had: Option<&Rules>) -> bool {
    match (copy.at, had.and_then(|had| had.at)) {
        (_, None) => copy.at.is_some() || had.is_none_or(|had| had.at.is_none()),
        (Some(at), Some(had)) => at > had,
        (None, Some(_)) => false,
    }
}

/// Takes the next part of a revocation: the whole revocation when it is the
/// last. A part out of order, or of another row, starts over, as a copier
/// that stopped part way writes the row again whole.
fn assemble_revocation(owners: &mut Owners, part: Revocation) -> Option<Revocation> {
    let follows = owners
        .revoking
        .as_ref()
        .is_some_and(|had| had.seq == part.seq && had.part + 1 == part.part);
    let mut whole = if part.part == 1 {
        part
    } else if follows {
        let mut had = owners.revoking.take()?;
        had.grants.extend(part.grants);
        had.assignments.extend(part.assignments);
        (had.part, had.parts) = (part.part, part.parts);
        had
    } else {
        owners.revoking = None;
        return None;
    };
    if !whole.is_last() {
        owners.revoking = Some(whole);
        return None;
    }
    owners.revoking = None;
    (whole.part, whole.parts) = (1, 1);
    Some(whole)
}

/// The stop decisions revocation `revocation`, whole at `sys.intake` offset
/// `offset`, causes. Each is checked against the grants the revocation
/// carries, which the copier read after the feed row: admission's copy of
/// the tenant's rules can be older than the revocation, and a grant taken
/// away between the two would otherwise be read as still held.
fn recheck(
    policy: &Policy,
    owners: &mut Owners,
    offset: u64,
    publisher: &str,
    revocation: &Revocation,
) -> Vec<Decision> {
    let Some(rules) = &owners.rules else {
        return Vec::new();
    };
    // A revocation of one principal carries what reaches it by name and by
    // role. What reaches anyone through a group may still reach it, so the
    // copy's group rules count too; one of everybody carries them all.
    let owners_of: Vec<&str> = owners
        .inputs
        .keys()
        .filter_map(|id| owners.workloads.get(id))
        .filter(|owner| revocation.principal == ALL || **owner == revocation.principal)
        .map(String::as_str)
        .collect();
    let mut index = Index::for_principals(
        &revocation.grants,
        &revocation.assignments,
        SUBSCRIBE,
        owners_of.iter().copied(),
    );
    if revocation.principal != ALL {
        index = index.with_groups(&rules.grants);
    }
    let readers = Readers::of(index);
    let place = (rules.tenant.as_str(), rules.namespace.as_str());
    let mut readable: BTreeMap<&str, Vec<Pattern>> = BTreeMap::new();
    let mut stopped = Vec::new();
    for (id, inputs) in &owners.inputs {
        let Some(owner) = owners.workloads.get(id) else {
            continue;
        };
        if revocation.principal != ALL && *owner != revocation.principal {
            continue;
        }
        if policy.operators.contains(&owner.as_str()) {
            continue;
        }
        let patterns = readable
            .entry(owner.as_str())
            .or_insert_with(|| readers.own(owner));
        let (namespace, _) = split_key(id);
        let place = (place.0, namespace.unwrap_or(place.1));
        if let Some(input) = readers.unreadable(policy, place, patterns, inputs) {
            stopped.push((id.clone(), format!("{owner} may no longer read {input}")));
        }
    }
    stopped
        .into_iter()
        .map(|(key, detail)| {
            owners.inputs.remove(&key);
            owners.states.insert(key.clone(), WorkloadState::Stopped);
            let (namespace, id) = split_key(&key);
            Decision {
                format: DECISION_FORMAT,
                request: offset,
                id: id.to_owned(),
                requester: Some(publisher.to_owned()),
                reads: Some(node::READS),
                owned_inputs: Vec::new(),
                namespace: namespace.map(str::to_owned),
                outcome: Outcome::Stopped {
                    principal: revocation.principal.clone(),
                    seq: revocation.seq,
                    detail,
                },
            }
        })
        .collect()
}

/// Who may read which streams by the tenant's rules, for many questions in one
/// step. What a group may read counts as anyone's, since who is in it can't
/// be told from here, and is read once.
struct Readers<'a> {
    index: Index<'a>,
    groups: Vec<Pattern<'a>>,
}

impl<'a> Readers<'a> {
    fn of(index: Index<'a>) -> Readers<'a> {
        let groups = index.group_objects(SUBSCRIBE).map(Pattern::of).collect();
        Readers { index, groups }
    }

    /// The `stream.subscribe` rules that reach `owner` by name or role.
    fn own(&self, owner: &'a str) -> Vec<Pattern<'a>> {
        let objects = self.index.objects(owner, SUBSCRIBE, false);
        objects.into_iter().map(Pattern::of).collect()
    }

    /// The first of `inputs` that neither `own`, their owner's rules
    /// ([`Self::own`]), nor a group's reaches, in `place`'s tenant and
    /// namespace.
    fn unreadable<'i>(
        &self,
        policy: &Policy,
        (tenant, namespace): (&str, &str),
        own: &[Pattern],
        inputs: &'i [String],
    ) -> Option<&'i str> {
        inputs
            .iter()
            .filter(|input| workload_of_stream(input).is_none())
            .filter(|input| !policy.shared_inputs.contains(&input.as_str()))
            .find(|input| {
                let namespace = names::namespace_of(namespace, input);
                let object = format!("stream:{tenant}/{namespace}/{input}");
                !own.iter().chain(&self.groups).any(|p| p.matches(&object))
            })
            .map(String::as_str)
    }
}

/// The owner workload `id` has once `requester`'s request for it is
/// accepted: `requester` for a workload admission has not created, else its
/// owner, if `requester` is it or an operator.
fn own(
    policy: &Policy,
    owners: &Owners,
    rules: Option<&Rules>,
    namespace: Option<&str>,
    id: &str,
    requester: &str,
) -> Result<String, (Reason, String)> {
    match owners.owner_in(namespace, id) {
        None => Ok(requester.to_owned()),
        Some(owner)
            if owner == requester
                || policy.operators.contains(&requester)
                || operates(policy, rules, requester, namespace, id) =>
        {
            Ok(owner.to_owned())
        }
        Some(owner) => Err((
            Reason::NotOwner,
            format!(
                "workload {id} is owned by {owner}; only it or an operator may change or stop it"
            ),
        )),
    }
}

/// The key a grant on workload `id` names: the workload's namespace and id,
/// `<namespace>_<id>`, so a grant says where it reaches (0036). No id holds a
/// `_`. A dot between them would be any character in a grant's pattern
/// ([`crate::rules::object_matches`]), so `default.web-.*` would reach every
/// workload of a namespace `default-web-x`. Without a copy of the rules there
/// is no grant and no name of admission's own.
fn grant_key(rules: Option<&Rules>, namespace: Option<&str>, id: &str) -> String {
    let namespace = namespace.or(rules.map(|rules| rules.namespace.as_str()));
    format!("{}_{id}", namespace.unwrap_or_default())
}

/// Whether `requester` holds the policy's operator grant on workload `id` of
/// `namespace` in admission's copy of the tenant's rules
/// ([`Policy::operator_grant`]).
fn operates(
    policy: &Policy,
    rules: Option<&Rules>,
    requester: &str,
    namespace: Option<&str>,
    id: &str,
) -> bool {
    policy.operator_grant.is_some_and(|grant| {
        Grants::of(rules)
            .need(requester, grant, &grant_key(rules, namespace, id))
            .is_ok()
    })
}

/// Checks that `requester` may have workload `request.id` read each of its
/// inputs. The agent reads inputs with the node's grant on the whole
/// namespace, so this is the only place a requester's own reach is checked:
///
/// - an operator's workload may read anything [`check`] allows;
/// - a workload stream, `wl.<id>.<kind>`, only if `id` is the workload
///   itself or one `owners` gives to the same principal as this request,
///   or the policy lists the stream as shared;
/// - any other stream, unless the policy reads only listed streams.
///
/// A workload it calls (#457) is checked as its calls stream would be read:
/// the workload itself is refused, one of the same owner's is allowed, and
/// another's only when the policy lists its calls stream,
/// `wl.<id>.calls`, as shared. A call to every workload under a prefix is
/// refused but for an operator, since a workload another principal adds
/// there later would be called too.
///
/// A stop reads nothing, so it is never refused here: an owner can always
/// stop a workload that an older policy let read more.
///
/// Returns the inputs allowed only because their workload has the same
/// owner, which the projector checks against the recorded owners
/// ([`Decision::owned_inputs`]).
fn readable(
    policy: &Policy,
    owners: &Owners,
    rules: Option<&Rules>,
    namespace: Option<&str>,
    request: &Request,
    requester: &str,
) -> Result<Vec<String>, (Reason, String)> {
    let mut owned = Vec::new();
    if matches!(
        request.spec.state,
        WorkloadState::Stopped | WorkloadState::Removed
    ) || policy.operators.contains(&requester)
    {
        return Ok(owned);
    }
    // The owner this request leaves the workload with: the existing one for a
    // change (`own` has already checked the requester may make it), else the
    // requester.
    let owner = owners.owner_in(namespace, &request.id).unwrap_or(requester);
    for input in &request.spec.inputs {
        if policy.shared_inputs.contains(&input.as_str()) {
            continue;
        }
        let refused = match workload_of_stream(input) {
            Some(id) if id == request.id => false,
            Some(id) if owners.owner_in(namespace, id) == Some(owner) => {
                owned.push(input.clone());
                false
            }
            Some(_) => true,
            // In a namespace this admission decides for another (0036), a
            // stream someone made there is read by whoever holds the right
            // to read it there, as admission's copy of the rules has it: the
            // policy's list is admission's own namespace's.
            None => {
                policy.listed_inputs_only
                    && !namespace.is_some_and(|ns| subscribes(rules, owner, ns, input))
            }
        };
        if refused {
            let why = match namespace {
                Some(ns) if workload_of_stream(input).is_none() => format!(
                    "{owner} holds no stream.subscribe on it in {ns} by admission's copy of the \
                     tenant's rules"
                ),
                _ => format!("it is not {owner}'s and the policy does not list it as shared"),
            };
            return Err((
                Reason::NotReader,
                format!("workload {} may not read {input}: {why}", request.id),
            ));
        }
    }
    for target in called(&request.spec) {
        let refused = |why: String| {
            Err((
                Reason::NotReader,
                format!("workload {} may not call {target}: {why}", request.id),
            ))
        };
        if let Some(prefix) = target.strip_suffix('/') {
            let shared_prefix = format!("wl.{prefix}-*.calls");
            if policy.shared_inputs.contains(&shared_prefix.as_str()) {
                continue;
            }
            // A non-operator may bind a prefix target when it owns at least
            // one workload under that prefix in this namespace (#457). The
            // callee's holder enforces owner matching on prefix bindings, so
            // another principal's workload added under the same prefix later
            // will never copy this workload's calls.
            let matched: Vec<String> = owners
                .workloads
                .iter()
                .filter_map(|(key, o)| {
                    let (ns, id) = split_key(key);
                    (ns == namespace
                        && o == owner
                        && id != request.id
                        && crate::calls::copies::binds(target, id))
                    .then(|| crate::names::calls_stream(id))
                })
                .collect();
            if matched.is_empty() {
                return refused(format!(
                    "no workload under prefix {target} is owned by {owner} and the policy does not \
                     list {shared_prefix} as shared"
                ));
            }
            owned.extend(matched);
            continue;
        }
        let calls = crate::names::calls_stream(target);
        if policy.shared_inputs.contains(&calls.as_str()) {
            continue;
        }
        match owners.owner_in(namespace, target) {
            _ if target == request.id => {
                return refused("a workload does not call itself".to_owned());
            }
            Some(o) if o == owner => owned.push(calls),
            _ => {
                return refused(format!(
                    "it is not {owner}'s and the policy does not list {calls} as shared"
                ));
            }
        }
    }
    Ok(owned)
}

/// Whether `owner` holds `stream.subscribe` on `input` in `namespace` by
/// admission's copy of the tenant's rules, itself or through a role, not
/// through an IdP group, as for granting anything.
fn subscribes(rules: Option<&Rules>, owner: &str, namespace: &str, input: &str) -> bool {
    rules.is_some_and(|rules| {
        rules.holds(
            owner,
            SUBSCRIBE,
            &format!("stream:{}/{namespace}/{input}", rules.tenant),
        )
    })
}

/// The targets of every name, under any of the spec's names, bound to call
/// another workload (#457).
fn called(spec: &WorkloadSpec) -> impl Iterator<Item = &str> {
    std::iter::once(&spec.names)
        .chain(spec.upgrades.iter().filter_map(|u| u.names.as_ref()))
        .flat_map(|names| names.asks())
        .filter(|ask| ask.kind == crate::calls::copies::KIND)
        .filter_map(|ask| ask.target.as_deref())
}

/// The workload whose stream `stream` is taken to be, by its name: `id` in
/// `wl.<id>.<kind>`. Ids have no dots, so the first one ends it. Any name
/// under `wl.` counts, even one no workload writes, so a stream named like a
/// workload's is never read as anyone's.
pub fn workload_of_stream(stream: &str) -> Option<&str> {
    let rest = stream.strip_prefix("wl.")?;
    Some(rest.split_once('.').map_or(rest, |(id, _kind)| id))
}

/// Checks the request against `policy`, and returns who asked.
fn check<'a>(
    policy: &Policy,
    publisher: Option<&'a str>,
    request: &Request,
) -> Result<&'a str, (Reason, String)> {
    let spec = &request.spec;
    // An empty name is no one: treat it as unrecorded.
    let Some(requester) = publisher.filter(|p| !p.is_empty()) else {
        return Err((
            Reason::NoRequester,
            "the broker recorded no publisher for the request".to_owned(),
        ));
    };
    if !policy.requesters.is_empty() && !policy.requesters.contains(&requester) {
        return Err((
            Reason::NotPermitted,
            format!("{requester} may not ask for workloads"),
        ));
    }
    names::validate_id(&request.id).map_err(|e| (Reason::InvalidId, e.to_string()))?;
    if names::is_system(&request.id) {
        return Err((
            Reason::Reserved,
            format!(
                "{} is a system workload, whose spec only an operator writes",
                request.id
            ),
        ));
    }
    validate_inputs(&request.id, &spec.inputs)
        .map_err(|e| (Reason::InvalidInputs, e.to_string()))?;
    for input in &spec.inputs {
        if !input_allowed(policy, input) {
            return Err((
                Reason::InvalidInputs,
                format!("workload {} may not read {input}", request.id),
            ));
        }
    }
    let invalid = |detail: &str| Err((Reason::InvalidSpec, detail.to_owned()));
    if spec.output != names::output_stream(&request.id) {
        return invalid("the output stream is wl.<id>.out");
    }
    if let Some(group) = &spec.group {
        validate_group(&request.id, group).map_err(|e| (Reason::InvalidSpec, e.to_string()))?;
    }
    // A pin only narrows where the workload runs, so any well-formed one is
    // allowed. One that no node implements leaves the workload unclaimed.
    if let Some(abi) = &spec.abi {
        validate_abi(abi).map_err(|e| (Reason::InvalidSpec, e.to_string()))?;
    }
    // Labels too only narrow where the workload runs (#100).
    crate::labels::validate_all(&spec.on).map_err(|e| (Reason::InvalidSpec, e.to_string()))?;
    // The operator's own labels decide nothing, but stay as well formed as
    // a node's (#101).
    crate::labels::validate_all(&spec.labels).map_err(|e| (Reason::InvalidSpec, e.to_string()))?;
    // A stop or removal may carry the upgrades and skips an operator gave the
    // workload, since its spec must keep what its history ran under (#483).
    // The projector records it only if they are the workload's own
    // ([`stop_keeps_history`]): admission doesn't read `workloads`.
    let stops = matches!(spec.state, WorkloadState::Stopped | WorkloadState::Removed);
    if !spec.upgrades.is_empty() && !stops {
        return invalid("a request names no module upgrades; an operator upgrades a module");
    }
    if spec.change.is_some() && !stops {
        return invalid("a request names no change; an operator changes what a workload runs");
    }
    if !spec.skips.is_empty() && !stops {
        return invalid("a request names no skipped inputs; an operator skips an input");
    }
    if spec.record.is_some() || spec.failure.is_some() {
        return invalid("a request names no spec record and no failure");
    }
    if spec.owner.is_some() {
        return invalid("a request names no owner; admission records who asked first");
    }
    if spec.state == WorkloadState::Failed {
        return invalid("a request asks for running, stopped or removed");
    }
    if spec.snapshot_every == 0
        || spec.snapshot_every_ms == Some(0)
        || spec.snapshot_every_fuel == Some(0)
        || spec.keep_snapshots == Some(0)
        || spec.archive_every == Some(0)
        || spec.keep_archive == Some(0)
    {
        return invalid("snapshot intervals and counts are at least 1");
    }
    if spec.restart_intensity.is_some_and(|r| r.window_ms == 0) {
        return invalid("the restart intensity window is at least 1 ms");
    }
    if !is_module_hash(&spec.module) {
        return invalid("the module is the hex sha256 of its bytes");
    }
    if request.replication_factor == 0 || request.replication_factor > policy.max_replication_factor
    {
        return Err((
            Reason::OverLimit,
            format!(
                "replication factor {} is not 1 to {}",
                request.replication_factor, policy.max_replication_factor
            ),
        ));
    }
    let over = |what: &str, asked: u64, most: u64| {
        Err((Reason::OverLimit, format!("{what} {asked} is over {most}")))
    };
    let limits = spec.limits;
    if limits.fuel_per_call > policy.max_fuel_per_call {
        return over(
            "fuel per call",
            limits.fuel_per_call,
            policy.max_fuel_per_call,
        );
    }
    if limits.max_memory_bytes > policy.max_memory_bytes {
        return over("memory", limits.max_memory_bytes, policy.max_memory_bytes);
    }
    if limits.snapshot_fuel > policy.max_snapshot_fuel {
        return over(
            "snapshot fuel",
            limits.snapshot_fuel,
            policy.max_snapshot_fuel,
        );
    }
    if let Some(why) = module::size_problem(request.module_bytes, policy.max_module_bytes) {
        return Err((Reason::ModuleTooLarge, why));
    }
    spec.effects
        .validate()
        .map_err(|e| (Reason::InvalidSpec, e.to_string()))?;
    if let Some(answers) = &spec.answers {
        answers
            .validate()
            .map_err(|e| (Reason::InvalidSpec, e.to_string()))?;
    }
    if let Some(seed) = &spec.start_from {
        if !stops && !policy.seeders.contains(&requester) {
            return Err((
                Reason::NotPermitted,
                format!("{requester} may not start a workload from another's state"),
            ));
        }
        seed.validate(&spec.module)
            .map_err(|e| (Reason::InvalidSpec, e.to_string()))?;
        if spec.upgrades.iter().any(|u| u.from_start) {
            return Err((
                Reason::InvalidSpec,
                "a workload that starts from another's state can't be upgraded from the start"
                    .to_owned(),
            ));
        }
    }
    if spec.view.as_deref() == Some(crate::calls::ANSWER) {
        return Err((
            Reason::InvalidSpec,
            "a view can't name answers, which `answers` keeps".to_owned(),
        ));
    }
    if let Some(view) = &spec.view
        && crate::output::validate_name(view).is_err()
    {
        return Err((
            Reason::InvalidSpec,
            "a view names outputs: 1 to 64 bytes of a-z, 0-9 and '-'".to_owned(),
        ));
    }
    for kind in &spec.effects.kinds {
        if !allows_kind(policy.effect_kinds, kind) {
            return Err((
                Reason::EffectNotAllowed,
                format!("the policy does not allow {kind} effects"),
            ));
        }
    }
    for credential in &spec.effects.credentials {
        if !policy.credentials.contains(&credential.as_str()) {
            return Err((
                Reason::EffectNotAllowed,
                format!("the policy does not allow the credential {credential}"),
            ));
        }
    }
    if let Some(why) = spec.bindings_problem() {
        return Err((Reason::InvalidSpec, why));
    }
    for (name, binding) in spec.names.iter() {
        let Bound::Ask(ask) = &binding.to else {
            // What a name reads is an input, checked above and by its owner.
            continue;
        };
        if ask.kind == crate::calls::copies::KIND {
            // A call to another workload is checked by its owner, as a read
            // of that workload's calls stream would be ([`readable`]).
            continue;
        }
        if !policy
            .asks
            .iter()
            .any(|allowed| allowed.allows_kind(&ask.kind))
        {
            return Err((
                Reason::EffectNotAllowed,
                format!("the policy does not allow {} effects", ask.kind),
            ));
        }
        if !policy.asks.iter().any(|allowed| allowed.covers(ask)) {
            return Err((
                Reason::NameNotAllowed,
                format!(
                    "the policy does not allow name {name} to be bound to {} on {} with {}",
                    ask.kind,
                    ask.target.as_deref().unwrap_or("no target"),
                    match &ask.credential {
                        Some(credential) => format!("credential {credential}"),
                        None => "no credential".to_owned(),
                    }
                ),
            ));
        }
    }
    Ok(requester)
}

/// Whether `allowed`, a policy's effect kinds, allows `kind`: one of them is
/// it, or one ending in `*` is a prefix of it.
fn allows_kind(allowed: &[&str], kind: &str) -> bool {
    allowed.iter().any(|entry| match entry.strip_suffix('*') {
        Some(prefix) => kind.starts_with(prefix),
        None => *entry == kind,
    })
}

/// Whether an admitted workload may name `input` at all, whoever asks. No
/// system stream, and of admission's own streams only its decisions, where
/// the policy lists them as shared: a controller acts on accepted typed
/// requests, which it reads there. A reader never gets a decision deleted,
/// however far it has read ([`crate::readers::deletable_input`],
/// [`names::keeps_output`]).
fn input_allowed(policy: &Policy, input: &str) -> bool {
    if input == names::output_stream(names::ADMISSION) {
        return policy.shared_inputs.contains(&input);
    }
    !input.starts_with(names::SYSTEM_PREFIX) && workload_of_stream(input) != Some(names::ADMISSION)
}

fn is_module_hash(module: &str) -> bool {
    module.len() == 64
        && module
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

/// Whether the decision recorded on `wl.admission.out` as `output` admits a
/// spec record of workload `id` saying `spec`: it is an accepted decision for
/// that workload and exactly that spec. Anything else, including a record
/// that does not decode, does not. The workload is in admission's own
/// namespace: a decision for another namespace's doesn't admit it.
pub fn admits(output: &[u8], id: &str, spec: &WorkloadSpec) -> Result<(), String> {
    admits_in(output, None, id, spec)
}

/// As [`admits`], for a workload in `namespace`, `None` being admission's
/// own: the decision must name exactly that namespace (0036).
pub fn admits_in(
    output: &[u8],
    namespace: Option<&str>,
    id: &str,
    spec: &WorkloadSpec,
) -> Result<(), String> {
    let Ok(crate::output::Record::Output(_, addressed)) = crate::output::decode(output) else {
        return Err("it is not an output of admission".to_owned());
    };
    let decision = Decision::decode(addressed.payload).map_err(|e| e.to_string())?;
    if decision.namespace.as_deref() != namespace {
        return Err(match &decision.namespace {
            Some(theirs) => format!("it decided for a workload in {theirs}"),
            None => "it decided for a workload in admission's own namespace".to_owned(),
        });
    }
    if decision.id != id {
        return Err(format!(
            "it answers a request for workload {:?}",
            decision.id
        ));
    }
    match &decision.outcome {
        Outcome::Accepted { spec: accepted, .. } if accepted == spec => Ok(()),
        Outcome::Accepted { .. } => Err("it accepted another spec".to_owned()),
        Outcome::Rejected { reason, .. } => Err(format!("it rejected the request: {reason}")),
        Outcome::Granted { .. } => Err("it decided a typed request".to_owned()),
        // A stop decision names the workload, not a spec: the projector
        // records the spec it found with state `stopped`.
        Outcome::Stopped { .. } if spec.state == WorkloadState::Stopped => Ok(()),
        Outcome::Stopped { .. } => Err("it stopped the workload".to_owned()),
    }
}

/// Why a stop accepted with the upgrades, skips, start or change in `stop`
/// may not be recorded over `current`, the spec in force, if it may not
/// (#483). A request can't give a workload any of them, but for a start by a
/// seeder, so a stop that carries one must carry exactly the workload's own:
/// it stops the workload, and changes nothing its history ran under.
pub fn stop_keeps_history(
    current: Option<&WorkloadSpec>,
    stop: &WorkloadSpec,
) -> Result<(), String> {
    if stop.upgrades.is_empty()
        && stop.skips.is_empty()
        && stop.start_from.is_none()
        && stop.change.is_none()
    {
        return Ok(());
    }
    let Some(current) = current else {
        return Err(
            "a stop names upgrades, skips, a start or a change, and the workload has no spec"
                .to_owned(),
        );
    };
    if current.upgrades != stop.upgrades {
        return Err("a stop names other module upgrades than the workload's own".to_owned());
    }
    if current.skips != stop.skips {
        return Err("a stop names other skipped inputs than the workload's own".to_owned());
    }
    if current.start_from != stop.start_from {
        return Err("a stop names another start than the workload's own".to_owned());
    }
    if current.change != stop.change {
        return Err("a stop names another change than the one the workload waits on".to_owned());
    }
    Ok(())
}

/// Whether a spec record of workload `id` must name an accepting decision,
/// given whether admission's own record, `felixd init`'s marker, is anywhere
/// on `sys.specs` (`admission_runs`). System workloads' records are written by
/// an operator and need none. Every other record does once the marker is
/// there, including one written before it: otherwise pointing `workloads`
/// back at such a record would undo any later change or stop.
pub fn needs_decision(id: &str, admission_runs: bool) -> bool {
    admission_runs && !names::is_system(id)
}

/// The end of a one-record read of decision `decision` on
/// `wl.admission.out`, whose tail is `tail`. `None` for a decision at or past
/// the tail, or at `u64::MAX`, which no read reaches: such a decision is not
/// on the stream, and is never read or trusted.
pub fn decision_end(decision: u64, tail: u64) -> Option<u64> {
    decision.checked_add(1).filter(|_| decision < tail)
}

#[cfg(test)]
mod tests;
