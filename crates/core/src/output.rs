//! The records on a workload's output stream, and how an owner reconciles its
//! outputs with records it finds already written.
//!
//! Every record is `version (1) | kind (1) | epoch (8) | body`, integers big
//! endian, where `epoch` is the lease epoch of the owner that wrote it; see
//! [`crate::lease`]. The kinds:
//!
//! - An output: `input_offset (8) | index (4) | name length (1) | name |
//!   key flag (1) | [key length (4) | key] | payload`. Which input produced
//!   it and which of that step's outputs it is, so a new owner can tell what
//!   its predecessor already wrote.
//! - A claim: the owner's node id, which older claims leave out. A new owner
//!   appends one before it runs anything, so a stale owner's next conditional
//!   append is refused even if the new owner never writes an output.
//! - A claim under a spec: `spec (8) | floor (8) | node id`, a claim that
//!   also names the `sys.specs` offset of the spec record the owner runs, so
//!   the records after it are known to come from that spec, and the highest
//!   spec record claimed on the stream so far, its own included, so the last
//!   claim alone says whether a spec is older than one that ran.
//! - A failure: `spec_version (8) | class (1) | reason`. The workload
//!   failed under that version of its spec. It is the last record of that
//!   run, and the only place a failure is kept: no node writes `failed` into
//!   the spec (#238). Kind 2 failures have no class and read as poison.
//! - Needs operator: `spec (8) | reason code (2) | detail`. No node can run
//!   the spec record at `spec` until an operator acts. It is the last record
//!   of that run, and an owner of that spec record that finds it stops.
//! - Degraded: `spec (8) | class (1) | node length (1) | node | detail`. The
//!   holder on `node` released the workload after it stayed stuck on an
//!   error of that class while running the spec record at `spec`. It is an
//!   observation: nothing stops, and any node may claim after it.
//! - Host trap: `spec (8) | step (8) | node length (1) | node | detail`.
//!   The holder on `node` trapped at step `step` of the spec record at
//!   `spec` in a way that can depend on the host, such as a stack overflow,
//!   and released the workload so another node tries the step once more
//!   (#98). It is an observation like a degraded record: any node may claim
//!   after it, and the next holder that traps at the same step fails the
//!   workload as poison.
//! - Divergence: `spec (8) | input_offset (8) | index (4) | snapshot flag (1)
//!   | snapshot input offset (8) | expected length (1) | expected | actual
//!   length (1) | actual | node, contract, wasmtime and felixd version, each
//!   as `length (1) | text` | detail`. The owner's replay of the spec record at
//!   `spec` produced an output that differs from what the stream holds at
//!   that input and index. A digest is 32 bytes or absent. It is an
//!   observation: the failure record that follows ends the run.
//! - A rejection: `input_offset (8) | index (4, always 0) | code (4) |
//!   detail`. It is that input's only output, and is matched, skipped and
//!   compared like one.
//! - An effect request: `input_offset (8) | index (4) | kind length (1) |
//!   kind | credential length (1, 0 for none) | credential | body`. One of
//!   a step's outputs, matched, skipped and compared like one. Its header
//!   and epoch are the effect's id ([`EffectId`]). A workload reading this
//!   stream as its input passes over it.
//!
//! Version 3 outputs have no name or key and read as name `out`. Version 2
//! records are outputs without a kind byte, with the epoch after the index.

use crate::class::{ErrorClass, OperatorReason};
use crate::codec::{DecodeError, Reader};
use crate::names::validate_id;
use crate::trim::Trim;

const VERSION: u8 = 4;
const UNNAMED: u8 = 3;
const OUTPUTS_ONLY: u8 = 2;
const OUTPUT: u8 = 0;
const CLAIM: u8 = 1;
const FAILURE: u8 = 2;
const REJECTION: u8 = 3;
const CLAIM_UNDER: u8 = 4;
const CLASSED_FAILURE: u8 = 5;
const NEEDS_OPERATOR: u8 = 6;
const TRIM: u8 = 7;
const DEGRADED: u8 = 8;
const DIVERGENCE: u8 = 9;
const REQUEST: u8 = 10;
const HOST_TRAP: u8 = 11;
const HELD_REQUEST: u8 = 12;
const ADDRESSED_REQUEST: u8 = 13;
const HELD_ADDRESSED_REQUEST: u8 = 14;

mod divergence;

pub use divergence::{Abi, Diverged, compared_digest, encode_divergence};

/// The name an output gets when the workload gives none, and the one a
/// downstream workload reads unless its spec says otherwise.
pub const DEFAULT_NAME: &str = "out";

/// Where an output record came from.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct OutputHeader {
    /// Offset of the input record whose step produced this output.
    pub input_offset: u64,
    /// Position among that step's outputs, from 0.
    pub index: u32,
}

/// An output or rejection record's header and who wrote it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Written {
    pub header: OutputHeader,
    /// The writer's lease epoch.
    pub epoch: u64,
}

/// An output's name, key and payload.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Addressed<'a> {
    /// 1 to 64 bytes of `a-z`, `0-9` and `-`.
    pub name: &'a str,
    pub key: Option<&'a [u8]>,
    pub payload: &'a [u8],
}

impl<'a> Addressed<'a> {
    /// An output under [`DEFAULT_NAME`] with no key.
    pub fn unnamed(payload: &'a [u8]) -> Self {
        Addressed {
            name: DEFAULT_NAME,
            key: None,
            payload,
        }
    }
}

/// Why a step's input was rejected. `detail` is for people.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Rejected<'a> {
    pub code: u32,
    pub detail: &'a [u8],
}

/// An effect request a step produced (#71): the versioned interface its body
/// follows, the name of the credential the executor is to use, and the body.
/// Never a secret: a credential is named, and the executor resolves it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Requested<'a> {
    /// Valid by [`validate_effect_kind`], such as `felixd:http/fetch@0.1.0`.
    pub kind: &'a str,
    /// Valid by [`validate_name`].
    pub credential: Option<&'a str>,
    pub body: &'a [u8],
    /// Held at the spec's bound on outstanding requests: the step asked for
    /// it while as many requests as the bound allows were unanswered, so no
    /// executor performs it and it is answered `held` (#71). Written as kind
    /// 12, the same fields as kind 10.
    pub held: bool,
    /// What the call acts on, such as `vm/7f3c…`: a stable id the target
    /// checks belongs to the tenant before it acts. Valid by
    /// [`validate_request_target`]. Contract 0.4.
    pub target: Option<&'a str>,
    /// What the target deduplicates on, which the workload derives from the
    /// resource and its intent, so a request it reissues after `unknown`
    /// names the same key. Without it, the effect id is the key. Valid by
    /// [`validate_request_key`]. Contract 0.4.
    pub key: Option<&'a str>,
}

/// An effect's id: the header and epoch of the request record that asked for
/// it. Unique and the same on every replay, so an executor passes it on as
/// the idempotency key, and a response names its request by it.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct EffectId {
    pub header: OutputHeader,
    /// The epoch of the owner that wrote the request.
    pub epoch: u64,
}

/// A decoded record of an output stream.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Record<'a> {
    /// One of the workload's outputs.
    Output(Written, Addressed<'a>),
    /// The workload rejected the input at `header.input_offset`. Its index
    /// is always 0.
    Rejection(Written, Rejected<'a>),
    /// One of the workload's outputs that asks for an effect.
    Request(Written, Requested<'a>),
    /// The owner at `epoch`, on node `node`, took the workload over here. It
    /// holds no output. `node` is empty in claims written before it was
    /// recorded. `spec` is the `sys.specs` offset of the spec record the
    /// owner runs, and `floor` the highest one claimed on the stream up to
    /// and including this claim. Both are absent in claims written before
    /// specs were records.
    Claim {
        epoch: u64,
        node: &'a [u8],
        spec: Option<u64>,
        floor: Option<u64>,
    },
    /// The owner at `epoch` failed the workload while it ran under spec
    /// version `spec_version`. It holds no output.
    Failure {
        epoch: u64,
        spec_version: u64,
        class: ErrorClass,
        reason: &'a [u8],
    },
    /// The owner at `epoch` found that no node can run spec record `spec`
    /// until an operator acts. It holds no output and is not a failure.
    NeedsOperator {
        epoch: u64,
        spec: u64,
        reason: OperatorReason,
        detail: &'a [u8],
    },
    /// The owner at `epoch` says history before the floors in `body` is no
    /// longer read ([`crate::trim`]). It holds no output. `body` decodes with
    /// [`Record::trim`].
    Trim { epoch: u64, body: &'a [u8] },
    /// The owner at `epoch`, on node `node`, released the workload because it
    /// stayed stuck on an error of `class` while running spec record `spec`.
    /// It holds no output, and no node is kept from claiming after it.
    Degraded {
        epoch: u64,
        spec: u64,
        class: ErrorClass,
        node: &'a [u8],
        detail: &'a [u8],
    },
    /// The owner at `epoch` replayed the inputs the stream already had
    /// outputs for and got something else. It holds no output, and the
    /// failure record that follows ends the run.
    Divergence { epoch: u64, found: Diverged<'a> },
    /// The owner at `epoch`, on node `node`, trapped at step `step` of spec
    /// record `spec` in a way that can depend on the host, and released the
    /// workload for another node to try that step once more. It holds no
    /// output, and no node is kept from claiming after it.
    HostTrap {
        epoch: u64,
        spec: u64,
        step: u64,
        node: &'a [u8],
        detail: &'a [u8],
    },
}

impl<'a> Record<'a> {
    /// The epoch of the owner that wrote the record.
    pub fn epoch(&self) -> u64 {
        match self {
            Record::Output(written, _)
            | Record::Rejection(written, _)
            | Record::Request(written, _) => written.epoch,
            Record::Claim { epoch, .. }
            | Record::Failure { epoch, .. }
            | Record::NeedsOperator { epoch, .. }
            | Record::Trim { epoch, .. }
            | Record::Degraded { epoch, .. }
            | Record::HostTrap { epoch, .. }
            | Record::Divergence { epoch, .. } => *epoch,
        }
    }

    /// The trim a trim record holds.
    pub fn trim(&self) -> Option<Trim> {
        match self {
            Record::Trim { body, .. } => crate::trim::decode_body(body).ok(),
            _ => None,
        }
    }

    /// The spec record a claim names, or a trim record carries as the
    /// stream's first claim's. Either says what module and input the stream
    /// was written under.
    pub fn names_spec(&self) -> Option<u64> {
        match self {
            Record::Claim { spec, .. } => *spec,
            Record::Trim { .. } => self.trim().and_then(|t| t.first_spec),
            _ => None,
        }
    }

    /// The header of an output, a rejection or a request, the records a
    /// step produces.
    pub fn written(&self) -> Option<Written> {
        match self {
            Record::Output(written, _)
            | Record::Rejection(written, _)
            | Record::Request(written, _) => Some(*written),
            Record::Claim { .. }
            | Record::Failure { .. }
            | Record::NeedsOperator { .. }
            | Record::Trim { .. }
            | Record::Degraded { .. }
            | Record::HostTrap { .. }
            | Record::Divergence { .. } => None,
        }
    }

    /// The reason, if this records that spec record `spec` needs an operator.
    pub fn needs_operator_under(&self, spec: u64) -> Option<OperatorReason> {
        match self {
            Record::NeedsOperator {
                spec: found,
                reason,
                ..
            } if *found == spec => Some(*reason),
            _ => None,
        }
    }

    /// The spec record a needs-operator record names. Its writer passed the
    /// refusals a claimer does, so the highest spec claimed counts it.
    pub fn needs_operator_spec(&self) -> Option<u64> {
        match self {
            Record::NeedsOperator { spec, .. } => Some(*spec),
            _ => None,
        }
    }

    /// The class, if this records that the holder let go of spec record
    /// `spec` for being stuck.
    pub fn degraded_under(&self, spec: u64) -> Option<ErrorClass> {
        match self {
            Record::Degraded {
                spec: found, class, ..
            } if *found == spec => Some(*class),
            _ => None,
        }
    }

    /// The node, if this records that a holder of spec record `spec` trapped
    /// at step `step` in a way that can depend on the host.
    pub fn host_trap_at(&self, spec: u64, step: u64) -> Option<&'a [u8]> {
        match self {
            Record::HostTrap {
                spec: found,
                step: at,
                node,
                ..
            } if *found == spec && *at == step => Some(node),
            _ => None,
        }
    }

    /// What the record says, if it is a divergence record naming spec
    /// record `spec`.
    pub fn divergence_under(&self, spec: u64) -> Option<&Diverged<'a>> {
        match self {
            Record::Divergence { found, .. } if found.spec == spec => Some(found),
            _ => None,
        }
    }

    /// Whether code that looks for the first claim passes over the record:
    /// a needs-operator record, or a degraded, host trap or divergence
    /// record, which ran nothing the claim after it did not.
    pub fn precedes_claims(&self) -> bool {
        matches!(
            self,
            Record::NeedsOperator { .. }
                | Record::Degraded { .. }
                | Record::HostTrap { .. }
                | Record::Divergence { .. }
        )
    }

    /// The effect request and its id, unless this is another kind of record.
    pub fn request(self) -> Option<(EffectId, Requested<'a>)> {
        match self {
            Record::Request(written, requested) => Some((
                EffectId {
                    header: written.header,
                    epoch: written.epoch,
                },
                requested,
            )),
            _ => None,
        }
    }

    /// The output, unless this is another kind of record.
    pub fn output(self) -> Option<(Written, Addressed<'a>)> {
        match self {
            Record::Output(written, addressed) => Some((written, addressed)),
            _ => None,
        }
    }
}

/// An output name that is not 1 to 64 bytes of `a-z`, `0-9` and `-`.
#[derive(Debug, PartialEq, Eq, thiserror::Error)]
#[error("an output name is 1 to 64 characters of a-z, 0-9 and '-'")]
pub struct InvalidName;

/// Checks an output name. Names follow the rules for workload ids.
pub fn validate_name(name: &str) -> Result<(), InvalidName> {
    validate_id(name).map_err(|_| InvalidName)
}

/// An effect request whose kind or credential does not follow the rules.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum InvalidRequest {
    #[error(
        "an effect kind is a versioned interface, `namespace:package/interface@version`, of at most 255 bytes: each name a-z, 0-9 and '-' starting with a letter, the version a-z, A-Z, 0-9, '.', '-' and '+'"
    )]
    Kind,
    #[error("a credential name is 1 to 64 characters of a-z, 0-9 and '-'")]
    Credential,
    #[error(
        "a bound on outstanding requests is at least 1, and bounds a spec that binds an effect kind"
    )]
    Bound,
    #[error("an effect request's target is 1 to 255 bytes of printable ASCII")]
    Target,
    #[error("an effect request's key is 1 to 255 bytes of printable ASCII")]
    Key,
}

/// Printable ASCII, 1 to 255 bytes: what a request's target and key are, so
/// a log or an error can show them as they are.
fn printable(value: &str) -> bool {
    (1..=u8::MAX as usize).contains(&value.len())
        && value.bytes().all(|b| (0x21..=0x7e).contains(&b))
}

/// Checks an effect request's target: 1 to 255 bytes of printable ASCII, no
/// spaces.
pub fn validate_request_target(target: &str) -> Result<(), InvalidRequest> {
    printable(target)
        .then_some(())
        .ok_or(InvalidRequest::Target)
}

/// Checks an effect request's key: 1 to 255 bytes of printable ASCII, no
/// spaces.
pub fn validate_request_key(key: &str) -> Result<(), InvalidRequest> {
    printable(key).then_some(()).ok_or(InvalidRequest::Key)
}

/// Checks an effect kind: a versioned WIT interface such as
/// `felixd:http/fetch@0.1.0`, at most 255 bytes.
pub fn validate_effect_kind(kind: &str) -> Result<(), InvalidRequest> {
    fn wit_name(name: &str) -> bool {
        name.starts_with(|c: char| c.is_ascii_lowercase())
            && name
                .bytes()
                .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
    }
    let parsed = (|| {
        let (path, version) = kind.split_once('@')?;
        let (namespace, rest) = path.split_once(':')?;
        let (package, interface) = rest.split_once('/')?;
        Some(
            kind.len() <= u8::MAX as usize
                && [namespace, package, interface].iter().all(|n| wit_name(n))
                && !version.is_empty()
                && version
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'-' | b'+')),
        )
    })();
    if parsed == Some(true) {
        Ok(())
    } else {
        Err(InvalidRequest::Kind)
    }
}

/// Checks an effect request's kind and credential name.
pub fn validate_request(requested: &Requested<'_>) -> Result<(), InvalidRequest> {
    validate_effect_kind(requested.kind)?;
    if let Some(credential) = requested.credential {
        validate_id(credential).map_err(|_| InvalidRequest::Credential)?;
    }
    if let Some(target) = requested.target {
        validate_request_target(target)?;
    }
    if let Some(key) = requested.key {
        validate_request_key(key)?;
    }
    Ok(())
}

/// Builds an output record under [`DEFAULT_NAME`] with no key.
pub fn encode(header: OutputHeader, epoch: u64, payload: &[u8]) -> Vec<u8> {
    encode_addressed(header, epoch, Addressed::unnamed(payload)).expect("the default name is valid")
}

/// Builds an output record from its header, its writer's epoch and what the
/// workload returned.
pub fn encode_addressed(
    header: OutputHeader,
    epoch: u64,
    output: Addressed<'_>,
) -> Result<Vec<u8>, InvalidName> {
    validate_name(output.name)?;
    let key_bytes = output.key.map_or(0, |k| 4 + k.len());
    let mut out = Vec::with_capacity(24 + output.name.len() + key_bytes + output.payload.len());
    out.extend([VERSION, OUTPUT]);
    out.extend(epoch.to_be_bytes());
    out.extend(header.input_offset.to_be_bytes());
    out.extend(header.index.to_be_bytes());
    out.push(output.name.len() as u8);
    out.extend(output.name.as_bytes());
    match output.key {
        None => out.push(0),
        Some(key) => {
            out.push(1);
            out.extend(key_len(key).to_be_bytes());
            out.extend(key);
        }
    }
    out.extend(output.payload);
    Ok(out)
}

fn key_len(key: &[u8]) -> u32 {
    // A key that does not fit is far past what one write to Felix holds.
    u32::try_from(key.len()).unwrap_or(u32::MAX)
}

/// Builds an effect request record from its header, its writer's epoch and
/// what the workload asked for.
pub fn encode_request(
    header: OutputHeader,
    epoch: u64,
    requested: Requested<'_>,
) -> Result<Vec<u8>, InvalidRequest> {
    validate_request(&requested)?;
    let credential = requested.credential.unwrap_or("");
    let mut out =
        Vec::with_capacity(24 + requested.kind.len() + credential.len() + requested.body.len());
    let addressed = requested.target.is_some() || requested.key.is_some();
    out.extend([
        VERSION,
        match (addressed, requested.held) {
            (false, false) => REQUEST,
            (false, true) => HELD_REQUEST,
            (true, false) => ADDRESSED_REQUEST,
            (true, true) => HELD_ADDRESSED_REQUEST,
        },
    ]);
    out.extend(epoch.to_be_bytes());
    out.extend(header.input_offset.to_be_bytes());
    out.extend(header.index.to_be_bytes());
    out.push(requested.kind.len() as u8);
    out.extend(requested.kind.as_bytes());
    out.push(credential.len() as u8);
    out.extend(credential.as_bytes());
    if addressed {
        // Kinds 13 and 14: the target and the key, each a length byte and
        // the bytes, 0 for none, before the body.
        for field in [requested.target, requested.key] {
            let field = field.unwrap_or("");
            out.push(field.len() as u8);
            out.extend(field.as_bytes());
        }
    }
    out.extend(requested.body);
    Ok(out)
}

/// Builds the record an owner at `epoch` appends when the workload rejects
/// the input at `input_offset`.
pub fn encode_rejection(input_offset: u64, epoch: u64, rejected: Rejected<'_>) -> Vec<u8> {
    let mut out = Vec::with_capacity(26 + rejected.detail.len());
    out.extend([VERSION, REJECTION]);
    out.extend(epoch.to_be_bytes());
    out.extend(input_offset.to_be_bytes());
    out.extend(0u32.to_be_bytes());
    out.extend(rejected.code.to_be_bytes());
    out.extend(rejected.detail);
    out
}

/// Builds a claim that names no spec, the form written before specs were
/// records. Kept so readers and tests can build one.
pub fn encode_claim(epoch: u64, node: &str) -> Vec<u8> {
    let mut out = Vec::with_capacity(10 + node.len());
    out.extend([VERSION, CLAIM]);
    out.extend(epoch.to_be_bytes());
    out.extend(node.as_bytes());
    out
}

/// Builds the record an owner at `epoch` appends when it takes a workload
/// over. `node` names the owner, so a reader can tell which node wrote each
/// epoch's records, and `spec` is the `sys.specs` offset of the spec record
/// it runs. `floor` is the highest spec record claimed on the stream before
/// it; the record holds the larger of the two.
pub fn encode_claim_under(epoch: u64, spec: u64, floor: u64, node: &str) -> Vec<u8> {
    let mut out = Vec::with_capacity(26 + node.len());
    out.extend([VERSION, CLAIM_UNDER]);
    out.extend(epoch.to_be_bytes());
    out.extend(spec.to_be_bytes());
    out.extend(floor.max(spec).to_be_bytes());
    out.extend(node.as_bytes());
    out
}

/// Builds the record an owner at `epoch` appends when the workload fails
/// under spec version `spec_version`.
pub fn encode_failure(epoch: u64, spec_version: u64, class: ErrorClass, reason: &str) -> Vec<u8> {
    let mut out = Vec::with_capacity(19 + reason.len());
    out.extend([VERSION, CLASSED_FAILURE]);
    out.extend(epoch.to_be_bytes());
    out.extend(spec_version.to_be_bytes());
    out.push(class.code());
    out.extend(reason.as_bytes());
    out
}

/// Builds the record an owner at `epoch` appends when spec record `spec`
/// needs an operator.
pub fn encode_needs_operator(
    epoch: u64,
    spec: u64,
    reason: OperatorReason,
    detail: &str,
) -> Vec<u8> {
    let mut out = Vec::with_capacity(20 + detail.len());
    out.extend([VERSION, NEEDS_OPERATOR]);
    out.extend(epoch.to_be_bytes());
    out.extend(spec.to_be_bytes());
    out.extend(reason.code().to_be_bytes());
    out.extend(detail.as_bytes());
    out
}

/// Builds the record a holder at `epoch` on `node` appends when it releases
/// the workload for being stuck on an error of `class` under spec record
/// `spec`. A node id past 255 bytes is cut there, at a character boundary.
pub fn encode_degraded(
    epoch: u64,
    spec: u64,
    class: ErrorClass,
    node: &str,
    detail: &str,
) -> Vec<u8> {
    let node = cut_node(node);
    let mut out = Vec::with_capacity(20 + node.len() + detail.len());
    out.extend([VERSION, DEGRADED]);
    out.extend(epoch.to_be_bytes());
    out.extend(spec.to_be_bytes());
    out.push(class.code());
    out.push(node.len() as u8);
    out.extend(node.as_bytes());
    out.extend(detail.as_bytes());
    out
}

/// The record level a node needs to read a host trap record (#65): a build
/// from before levels may be from before kind 11 and refuse it. A holder
/// writes one only while every node that is up reads at least this.
pub const HOST_TRAP_READS: u32 = 1;

/// The record level a node needs to read a request with a target or a key,
/// kinds 13 and 14. Only a workload on contract 0.4 asks for one, and a spec
/// whose module is on 0.4 is refused while a node that is up reads below
/// this.
pub const ADDRESSED_REQUEST_READS: u32 = 10;

/// Builds the record a holder at `epoch` on `node` appends when it trapped at
/// step `step` of spec record `spec` in a way that can depend on the host.
/// A node id past 255 bytes is cut there.
pub fn encode_host_trap(epoch: u64, spec: u64, step: u64, node: &str, detail: &str) -> Vec<u8> {
    let node = cut_node(node);
    let mut out = Vec::with_capacity(27 + node.len() + detail.len());
    out.extend([VERSION, HOST_TRAP]);
    out.extend(epoch.to_be_bytes());
    out.extend(spec.to_be_bytes());
    out.extend(step.to_be_bytes());
    out.push(node.len() as u8);
    out.extend(node.as_bytes());
    out.extend(detail.as_bytes());
    out
}

/// `node`, cut to 255 bytes at a character boundary.
fn cut_node(node: &str) -> &str {
    let mut end = node.len().min(usize::from(u8::MAX));
    while !node.is_char_boundary(end) {
        end -= 1;
    }
    &node[..end]
}

/// Builds the trim record an owner at `epoch` appends.
pub fn encode_trim(epoch: u64, trim: &Trim) -> Vec<u8> {
    let mut out = vec![VERSION, TRIM];
    out.extend(epoch.to_be_bytes());
    crate::trim::encode_body(trim, &mut out);
    out
}

/// Reads an output stream record.
pub fn decode(record: &[u8]) -> Result<Record<'_>, DecodeError> {
    let mut r = Reader::new(record);
    let version = r.u8()?;
    if version == OUTPUTS_ONLY {
        let input_offset = r.u64()?;
        let index = r.u32()?;
        let epoch = r.u64()?;
        let header = OutputHeader {
            input_offset,
            index,
        };
        let payload = r.rest();
        return Ok(Record::Output(
            Written { header, epoch },
            Addressed::unnamed(payload),
        ));
    }
    let kind = kind_after(version, &mut r)?;
    let epoch = r.u64()?;
    match kind {
        CLAIM => Ok(Record::Claim {
            epoch,
            node: r.rest(),
            spec: None,
            floor: None,
        }),
        CLAIM_UNDER => Ok(Record::Claim {
            epoch,
            spec: Some(r.u64()?),
            floor: Some(r.u64()?),
            node: r.rest(),
        }),
        FAILURE => Ok(Record::Failure {
            epoch,
            spec_version: r.u64()?,
            class: ErrorClass::Poison,
            reason: r.rest(),
        }),
        CLASSED_FAILURE => Ok(Record::Failure {
            epoch,
            spec_version: r.u64()?,
            class: ErrorClass::from_code(r.u8()?)?,
            reason: r.rest(),
        }),
        NEEDS_OPERATOR => Ok(Record::NeedsOperator {
            epoch,
            spec: r.u64()?,
            reason: OperatorReason::from_code(u16::from_be_bytes(r.array()?))?,
            detail: r.rest(),
        }),
        DEGRADED => {
            let spec = r.u64()?;
            let class = ErrorClass::from_code(r.u8()?)?;
            let node_len = r.u8()?;
            let node = r.bytes(node_len.into())?;
            Ok(Record::Degraded {
                epoch,
                spec,
                class,
                node,
                detail: r.rest(),
            })
        }
        DIVERGENCE => Ok(Record::Divergence {
            epoch,
            found: divergence::decode_body(&mut r)?,
        }),
        HOST_TRAP => {
            let spec = r.u64()?;
            let step = r.u64()?;
            let node_len = r.u8()?;
            let node = r.bytes(node_len.into())?;
            Ok(Record::HostTrap {
                epoch,
                spec,
                step,
                node,
                detail: r.rest(),
            })
        }
        TRIM => {
            let body = r.rest();
            crate::trim::decode_body(body)?;
            Ok(Record::Trim { epoch, body })
        }
        REQUEST | HELD_REQUEST | ADDRESSED_REQUEST | HELD_ADDRESSED_REQUEST => {
            let header = OutputHeader {
                input_offset: r.u64()?,
                index: r.u32()?,
            };
            let kind_len = r.u8()?;
            let effect = std::str::from_utf8(r.bytes(kind_len.into())?)
                .map_err(|_| DecodeError::InvalidRequest)?;
            let credential_len = r.u8()?;
            let credential = match credential_len {
                0 => None,
                len => Some(
                    std::str::from_utf8(r.bytes(len.into())?)
                        .map_err(|_| DecodeError::InvalidRequest)?,
                ),
            };
            let addressed = matches!(kind, ADDRESSED_REQUEST | HELD_ADDRESSED_REQUEST);
            let mut optional = || -> Result<Option<&str>, DecodeError> {
                if !addressed {
                    return Ok(None);
                }
                match r.u8()? {
                    0 => Ok(None),
                    len => Ok(Some(
                        std::str::from_utf8(r.bytes(len.into())?)
                            .map_err(|_| DecodeError::InvalidRequest)?,
                    )),
                }
            };
            let target = optional()?;
            let key = optional()?;
            if addressed && target.is_none() && key.is_none() {
                return Err(DecodeError::InvalidRequest);
            }
            let requested = Requested {
                kind: effect,
                credential,
                body: r.rest(),
                held: matches!(kind, HELD_REQUEST | HELD_ADDRESSED_REQUEST),
                target,
                key,
            };
            validate_request(&requested).map_err(|_| DecodeError::InvalidRequest)?;
            Ok(Record::Request(Written { header, epoch }, requested))
        }
        REJECTION => {
            let input_offset = r.u64()?;
            let index = r.u32()?;
            if index != 0 {
                return Err(DecodeError::RejectionIndex(index));
            }
            let code = r.u32()?;
            Ok(Record::Rejection(
                Written {
                    header: OutputHeader {
                        input_offset,
                        index,
                    },
                    epoch,
                },
                Rejected {
                    code,
                    detail: r.rest(),
                },
            ))
        }
        _ => {
            let header = OutputHeader {
                input_offset: r.u64()?,
                index: r.u32()?,
            };
            let written = Written { header, epoch };
            if version == UNNAMED {
                return Ok(Record::Output(written, Addressed::unnamed(r.rest())));
            }
            let name_len = r.u8()?;
            let name = std::str::from_utf8(r.bytes(name_len.into())?)
                .map_err(|_| DecodeError::InvalidName)?;
            validate_name(name).map_err(|_| DecodeError::InvalidName)?;
            let key = match r.u8()? {
                0 => None,
                1 => {
                    let len = r.u32()?;
                    Some(r.bytes(len as usize)?)
                }
                other => return Err(DecodeError::InvalidKeyFlag(other)),
            };
            Ok(Record::Output(
                written,
                Addressed {
                    name,
                    key,
                    payload: r.rest(),
                },
            ))
        }
    }
}

/// The kind byte after `version`, refusing a version or kind this build
/// does not know.
fn kind_after(version: u8, r: &mut Reader<'_>) -> Result<u8, DecodeError> {
    if version != VERSION && version != UNNAMED {
        return Err(DecodeError::UnknownVersion(version));
    }
    let kind = r.u8()?;
    if !matches!(kind, OUTPUT | CLAIM | FAILURE)
        && !(matches!(
            kind,
            REJECTION
                | CLAIM_UNDER
                | CLASSED_FAILURE
                | NEEDS_OPERATOR
                | TRIM
                | DEGRADED
                | DIVERGENCE
                | REQUEST
                | HOST_TRAP
                | HELD_REQUEST
                | ADDRESSED_REQUEST
                | HELD_ADDRESSED_REQUEST
        ) && version == VERSION)
    {
        return Err(DecodeError::UnknownKind(kind));
    }
    Ok(kind)
}

/// A record's kind from its version and kind bytes alone, so a reader can
/// tell a marker without reading a body that may hold a class or reason
/// added after this build.
fn kind_of(record: &[u8]) -> Result<u8, DecodeError> {
    let mut r = Reader::new(record);
    let version = r.u8()?;
    if version == OUTPUTS_ONLY {
        return Ok(OUTPUT);
    }
    kind_after(version, &mut r)
}

/// Whether `record` is a claim, a failure, a needs-operator, a trim, a
/// degraded, a host trap or a divergence record, which no step produced,
/// judged by its version and kind bytes only. The owner's own checks pass over them; rejections are not
/// passed over, since they stand in for an input's outputs.
pub fn is_marker(record: &[u8]) -> bool {
    matches!(
        kind_of(record),
        Ok(CLAIM
            | CLAIM_UNDER
            | FAILURE
            | CLASSED_FAILURE
            | NEEDS_OPERATOR
            | TRIM
            | DEGRADED
            | HOST_TRAP
            | DIVERGENCE)
    )
}

/// The spec record a needs-operator record names, read from its header
/// alone, so a record whose reason this build does not know still counts.
pub fn needs_operator_spec_of(record: &[u8]) -> Option<u64> {
    spec_of(record, NEEDS_OPERATOR)
}

/// The spec record a degraded record names, read from its header alone, so
/// a record whose class this build does not know still counts.
pub fn degraded_spec_of(record: &[u8]) -> Option<u64> {
    spec_of(record, DEGRADED)
}

/// The spec record a host trap record names, read from its header alone, so
/// a record whose later fields this build cannot read still counts.
pub fn host_trap_spec_of(record: &[u8]) -> Option<u64> {
    spec_of(record, HOST_TRAP)
}

/// The spec record a divergence record names, read from its header alone, so
/// a record whose later fields this build cannot read still counts.
pub fn divergence_spec_of(record: &[u8]) -> Option<u64> {
    spec_of(record, DIVERGENCE)
}

/// The epoch and the output a divergence record names, read from its header
/// alone, for a record whose later fields this build cannot read.
pub fn divergence_position_of(record: &[u8]) -> Option<(u64, OutputHeader)> {
    divergence_spec_of(record)?;
    let mut r = Reader::new(record);
    r.bytes(2).ok()?;
    let epoch = r.u64().ok()?;
    r.u64().ok()?;
    let header = OutputHeader {
        input_offset: r.u64().ok()?,
        index: r.u32().ok()?,
    };
    Some((epoch, header))
}

/// The spec record, the first field after the epoch, of a record of `kind`.
fn spec_of(record: &[u8], kind: u8) -> Option<u64> {
    if kind_of(record).ok()? != kind {
        return None;
    }
    let mut r = Reader::new(record);
    r.bytes(2).ok()?;
    r.u64().ok()?;
    r.u64().ok()
}

/// The output in `record` if it is addressed to `name`, for a workload whose
/// input is another workload's output stream. Claims, failures, rejections
/// and outputs of other names are `None`. Only an output's body is read, so
/// a marker holding a class or reason this build does not know is still
/// passed over; a version or kind it does not know is an error.
pub fn addressed_to<'a>(
    record: &'a [u8],
    name: &str,
) -> Result<Option<Addressed<'a>>, DecodeError> {
    if kind_of(record)? != OUTPUT {
        return Ok(None);
    }
    Ok(decode(record)?
        .output()
        .map(|(_, addressed)| addressed)
        .filter(|addressed| addressed.name == name))
}

/// Whether a workload reading another's output stream for outputs named
/// `name` passes over `record`. A record of an unknown version or kind, or an
/// output that does not decode, is not passed over, so the reader does not
/// silently drop records of a newer format.
pub fn passed_over(record: &[u8], name: &str) -> bool {
    matches!(addressed_to(record, name), Ok(None))
}

/// Whether two records hold the same output or the same rejection, whichever
/// owner wrote them. A record that does not decode, or that no step
/// produced, is the same as nothing.
pub fn same_output(a: &[u8], b: &[u8]) -> bool {
    match (decode(a), decode(b)) {
        (Ok(a), Ok(b)) => same_produced(&a, &b),
        _ => false,
    }
}

fn same_produced(a: &Record<'_>, b: &Record<'_>) -> bool {
    match (a, b) {
        (Record::Output(wa, a), Record::Output(wb, b)) => wa.header == wb.header && a == b,
        (Record::Rejection(wa, a), Record::Rejection(wb, b)) => wa.header == wb.header && a == b,
        (Record::Request(wa, a), Record::Request(wb, b)) => wa.header == wb.header && a == b,
        _ => false,
    }
}

/// What an owner at `epoch` does about `existing`, the records it found at the
/// tail it expected to write `batch` at.
#[derive(Debug, PartialEq, Eq)]
pub enum Reconciled {
    /// The first `n` records of the batch are already there, written by this
    /// owner (a lost answer) or an earlier one. Skip them and write the rest.
    Skip(usize),
    /// A later owner wrote there. This owner has lost the workload and must
    /// stop without writing anything more.
    Superseded { epoch: u64 },
    /// An earlier owner wrote past this batch. Resume from the streams again
    /// to skip what it wrote.
    Behind,
    /// What is there is not this workload's output. `existing[found]` is the
    /// first record that disagrees, and `batch[ours]` what this owner has
    /// for its place, if it has one: a record past the batch has none.
    Diverged { found: usize, ours: Option<usize> },
    /// A failure record is there, written under `spec_version`.
    Failed {
        spec_version: u64,
        class: ErrorClass,
        reason: String,
    },
}

/// Decides what to do about records found at the expected tail. `batch`
/// holds outputs or a rejection, which are compared alike.
///
/// A record from a later epoch, a claim included, wins over everything else.
/// Without that rule a stale owner that finds the new owner's identical
/// records would skip them and write after them, and two owners would take
/// turns on the stream. Then a failure record ends the run. Claims from
/// earlier epochs hold no output and are passed over.
pub fn reconcile(epoch: u64, batch: &[Vec<u8>], existing: &[&[u8]]) -> Reconciled {
    let mut found = Vec::with_capacity(existing.len());
    for (at, &record) in existing.iter().enumerate() {
        let Ok(decoded) = decode(record) else {
            // It sits where the next output of the batch would go.
            let before = found
                .iter()
                .filter(|(r, _): &&(Record<'_>, &[u8])| r.written().is_some())
                .count();
            return Reconciled::Diverged {
                found: at,
                ours: (before < batch.len()).then_some(before),
            };
        };
        found.push((decoded, record));
    }
    if let Some(later) = found
        .iter()
        .map(|(r, _)| r.epoch())
        .filter(|&e| e > epoch)
        .max()
    {
        return Reconciled::Superseded { epoch: later };
    }
    if let Some(failed) = found.iter().find_map(|(r, _)| match r {
        Record::Failure {
            spec_version,
            class,
            reason,
            ..
        } => Some(Reconciled::Failed {
            spec_version: *spec_version,
            class: *class,
            reason: String::from_utf8_lossy(reason).into_owned(),
        }),
        _ => None,
    }) {
        return failed;
    }
    let outputs: Vec<(usize, &[u8])> = found
        .iter()
        .enumerate()
        .filter(|(_, (r, _))| r.written().is_some())
        .map(|(at, &(_, record))| (at, record))
        .collect();
    let compared = outputs.len().min(batch.len());
    if let Some((ours, &(at, _))) = outputs[..compared]
        .iter()
        .enumerate()
        .find(|&(ours, &(_, found))| !same_output(found, &batch[ours]))
    {
        return Reconciled::Diverged {
            found: at,
            ours: Some(ours),
        };
    }
    if outputs.len() > batch.len() {
        Reconciled::Behind
    } else {
        Reconciled::Skip(outputs.len())
    }
}

#[cfg(test)]
mod tests;
