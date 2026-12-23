//! Admission: requests on `sys.intake` and the decisions the admission
//! workload outputs for them (#114).
//!
//! Admission is an ordinary felixd workload reading [`names::INTAKE`]. For
//! each request it outputs exactly one [`Decision`], keyed by the workload id,
//! on `wl.admission.out`, so its decisions are written once, fail over and
//! replay like any output. [`decide`] is the whole policy and reads nothing
//! but the request and who published it, so a replay of the same module over
//! the same requests decides the same way, and a replay of another module shows which past
//! requests a policy change would decide differently.
//!
//! The node holding admission's lease then projects each accepted decision
//! to `sys.specs` as a spec record naming the decision. Once admission's own
//! record is there, agents run a spec record of any other workload only if
//! the decision it names accepted exactly that spec ([`admits`]).

use serde::{Deserialize, Serialize};

use crate::spec::{WorkloadSpec, WorkloadState, validate_inputs};
use crate::{DecodeError, module, names};

/// The request format this build writes and reads.
const REQUEST_FORMAT: u32 = 1;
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
}

impl Request {
    pub fn new(id: &str, spec: WorkloadSpec, module_bytes: u64, replication_factor: u32) -> Self {
        Request {
            format: REQUEST_FORMAT,
            id: id.to_owned(),
            spec,
            module_bytes,
            replication_factor,
        }
    }

    pub fn encode(&self) -> Vec<u8> {
        serde_json::to_vec(self).expect("a request is always valid JSON")
    }

    pub fn decode(bytes: &[u8]) -> Result<Request, DecodeError> {
        let request: Request =
            serde_json::from_slice(bytes).map_err(|e| DecodeError::Json(e.to_string()))?;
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
    #[serde(flatten)]
    pub outcome: Outcome,
}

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
        /// For people. Programs compare `reason`.
        detail: String,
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
    /// The spec reads a workload stream, or with
    /// [`Policy::listed_inputs_only`] any stream, the policy does not list
    /// as shared. Code 12, as in later builds, whose codes 10 and 11 this
    /// build does not have.
    NotReader,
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
            Reason::NotReader => 12,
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
            Reason::NotReader => "not_reader",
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

    pub fn accepted(&self) -> Option<&WorkloadSpec> {
        match &self.outcome {
            Outcome::Accepted { spec, .. } => Some(spec),
            Outcome::Rejected { .. } => None,
        }
    }
}

fn unknown(format: u32) -> DecodeError {
    DecodeError::UnknownVersion(u8::try_from(format).unwrap_or(u8::MAX))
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
    /// Streams a workload may read although they are another workload's
    /// (`wl.<id>.*`), exactly as named in a spec. This build records no
    /// owners, so it cannot tell whose a workload is: every workload stream
    /// but the workload's own must be listed here to be read, a pipeline of
    /// one requester's workloads included.
    pub shared_inputs: &'static [&'static str],
    /// Whether a stream that is no workload's must be in
    /// [`Policy::shared_inputs`] too. Off by default, so a workload may read
    /// any such stream in the namespace; on where requesters must not read
    /// each other's streams, since the agent reads every input with the
    /// node's grant on the whole namespace, not the requester's.
    pub listed_inputs_only: bool,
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
            shared_inputs: &[],
            listed_inputs_only: false,
        }
    }
}

/// Decides the request at `sys.intake` offset `offset`, published by
/// `publisher`. Total and pure: every request gets exactly one decision, from
/// its bytes, its publisher and `policy` alone.
pub fn decide(policy: &Policy, offset: u64, publisher: Option<&str>, payload: &[u8]) -> Decision {
    let (id, outcome) = match Request::decode(payload) {
        Ok(request) => {
            let outcome = match check(policy, publisher, &request) {
                Ok(()) => Outcome::Accepted {
                    spec: request.spec,
                    module_bytes: request.module_bytes,
                    replication_factor: request.replication_factor,
                },
                Err((reason, detail)) => Outcome::Rejected { reason, detail },
            };
            (request.id, outcome)
        }
        Err(error) => (
            String::new(),
            Outcome::Rejected {
                reason: Reason::Unreadable,
                detail: error.to_string(),
            },
        ),
    };
    Decision {
        format: DECISION_FORMAT,
        request: offset,
        id,
        requester: publisher.map(str::to_owned),
        outcome,
    }
}

fn check(
    policy: &Policy,
    publisher: Option<&str>,
    request: &Request,
) -> Result<(), (Reason, String)> {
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
        if !input_allowed(input) {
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
    if !spec.upgrades.is_empty() {
        return invalid("a request names no module upgrades; an operator upgrades a module");
    }
    if spec.record.is_some() || spec.failure.is_some() {
        return invalid("a request names no spec record and no failure");
    }
    if spec.state == WorkloadState::Failed {
        return invalid("a request asks for running or stopped");
    }
    if spec.snapshot_every == 0
        || spec.snapshot_every_ms == Some(0)
        || spec.keep_snapshots == Some(0)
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
    readable(policy, request)
}

/// Checks that workload `request.id` may read each of its inputs. The agent
/// reads inputs with the node's grant on the whole namespace, and this build
/// records no owners, so a workload stream (`wl.<id>.<kind>`) is readable
/// only by the workload itself or when the policy lists it as shared, and
/// any other stream unless the policy reads only listed streams. A stop
/// reads nothing, so it is never refused here.
fn readable(policy: &Policy, request: &Request) -> Result<(), (Reason, String)> {
    if request.spec.state == WorkloadState::Stopped {
        return Ok(());
    }
    for input in &request.spec.inputs {
        if policy.shared_inputs.contains(&input.as_str()) {
            continue;
        }
        let refused = match workload_of_stream(input) {
            Some(id) => id != request.id,
            None => policy.listed_inputs_only,
        };
        if refused {
            return Err((
                Reason::NotReader,
                format!(
                    "workload {} may not read {input}: the policy does not list it as shared",
                    request.id
                ),
            ));
        }
    }
    Ok(())
}

/// The workload whose stream `stream` is taken to be, by its name: `id` in
/// `wl.<id>.<kind>`. Ids have no dots, so the first one ends it. Any name
/// under `wl.` counts, even one no workload writes.
fn workload_of_stream(stream: &str) -> Option<&str> {
    let rest = stream.strip_prefix("wl.")?;
    Some(rest.split_once('.').map_or(rest, |(id, _kind)| id))
}

/// No admitted workload reads a system stream or one of admission's own.
/// Reading admission's streams would let its trim records mark decisions
/// trimmable, and a node needs every decision a live spec names.
fn input_allowed(input: &str) -> bool {
    let admissions = format!("wl.{}.", names::ADMISSION);
    !input.starts_with("sys.") && !input.starts_with(&admissions)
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
/// that does not decode, does not.
pub fn admits(output: &[u8], id: &str, spec: &WorkloadSpec) -> Result<(), String> {
    let Ok(crate::output::Record::Output(_, addressed)) = crate::output::decode(output) else {
        return Err("it is not an output of admission".to_owned());
    };
    let decision = Decision::decode(addressed.payload).map_err(|e| e.to_string())?;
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
    }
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
