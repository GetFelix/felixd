//! Effect responses (#71): what an executor answers a workload's effect
//! request with. They go on the workload's response stream,
//! `wl.<id>.resp` ([`names::response_stream`]), which the workload's holder
//! merges into its input like another input stream, so a step sees a
//! response as an input and a replay reads the recorded one and performs
//! nothing.
//!
//! Every record is `version (1) | kind (1) | epoch (8) | body`, integers big
//! endian, where `epoch` is the lease epoch of the holder whose executor
//! wrote it. The kinds:
//!
//! - A response, kind 0: `request input offset (8) | request index (4) |
//!   request epoch (8) | outcome (1) | outcome body`. The first three are
//!   the [`EffectId`] of the request it answers. The outcomes are `ok` (0)
//!   with the result's bytes, `error` (1) with `code (4) | detail`,
//!   `timeout` (2), `unknown` (3), `backpressure` (4), `held` (5), the
//!   last four with nothing after them, and `fired` (6) with `at (8)`.
//!   `held` answers a request the step asked for at the spec's bound on
//!   outstanding requests; the workload reads it as `backpressure`. `fired`
//!   answers the request that set the workload's alarm (#456), when it came
//!   due; the workload reads it as `ok` with `at`, and a build below
//!   [`crate::alarm::READS`] does not read it.
//! - A claim, kind 1: the node id. An executor appends one before it
//!   answers anything, and every append after it is a `publish_if` at the
//!   tail, so a stale holder's executor cannot add to the stream.
//! - A start, kind 2: `request input offset (8) | request index (4) |
//!   request epoch (8)`. An executor appends one before it performs the
//!   request, so the next holder's executor answers a request started and
//!   not answered `unknown` and does not perform it again.
//!
//! A response at epoch 0, which no holder takes, answers a request a copy's
//! seed carries (#480): `felixd run --start-from` writes it before the
//! copy's spec, and `.out` never held the request.
//!
//! The holder deletes the stream's head ([`floor`]) only below records
//! about requests `.out` no longer holds, so the next executor, which reads
//! both streams from their heads, neither performs a request again nor
//! misses a start.
//!
//! [`names::response_stream`]: crate::names::response_stream

use crate::codec::{DecodeError, Reader};
use crate::output::{EffectId, OutputHeader};

const VERSION: u8 = 1;
const RESPONSE: u8 = 0;
const CLAIM: u8 = 1;
const STARTED: u8 = 2;
const STARTED_AT_SERVICE: u8 = 3;

/// The record level a build reads a start naming its kind and deadline at
/// ([`encode_started_at_service`]). A holder writes one only while every
/// node that is up reads it.
pub const STARTED_AT_SERVICE_READS: u32 = 9;

const OK: u8 = 0;
const ERROR: u8 = 1;
const TIMEOUT: u8 = 2;
const UNKNOWN: u8 = 3;
const BACKPRESSURE: u8 = 4;
const HELD: u8 = 5;
const FIRED: u8 = 6;

/// How an effect ended, as the workload contract's `outcome` names it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Outcome {
    /// Done, with the result the effect kind defines.
    Ok(Vec<u8>),
    /// Refused or failed, with a code a program compares and detail for
    /// people.
    Error { code: u32, detail: String },
    /// Not done in the time the executor allows; nothing more will happen.
    Timeout,
    /// The executor was lost after it may have acted.
    Unknown,
    /// The executor's queue was full; nothing was done.
    Backpressure,
    /// The step asked for it while as many requests as the spec's bound
    /// allows were unanswered, so nothing was done (#71). The workload reads
    /// it as `backpressure`. Unlike any other outcome, it does not count as
    /// an answer to an outstanding request, since a held one never was.
    Held,
    /// The workload's alarm came due at `at`, in microseconds since the
    /// Unix epoch, never before the time it asked for (#456). The workload
    /// reads it as `ok` with `at` as 8 bytes big endian, as `now` answers.
    /// An alarm is not an outstanding request, so this answers none, and a
    /// firing of an alarm that is no longer in force is not stepped
    /// ([`crate::alarm::passes_over`]).
    Fired { at: u64 },
}

impl Outcome {
    /// Whether this answers a request that counted as outstanding: every
    /// outcome but [`Outcome::Held`] and [`Outcome::Fired`].
    pub fn answers_outstanding(&self) -> bool {
        !matches!(self, Outcome::Held | Outcome::Fired { .. })
    }
}

/// The answer to one effect request.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Response {
    /// The request it answers.
    pub request: EffectId,
    pub outcome: Outcome,
}

/// A decoded response stream record.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Record {
    /// A response, written by the executor of the holder at `epoch`.
    Response { epoch: u64, response: Response },
    /// The executor of the holder at `epoch`, on node `node`, took the
    /// stream over here. It answers nothing.
    Claim { epoch: u64, node: String },
    /// The executor of the holder at `epoch` is about to perform `request`.
    /// It answers nothing. For a kind an executor service performs, it names
    /// the kind and the call's deadline (#382).
    Started {
        epoch: u64,
        request: EffectId,
        service: Option<ServiceStart>,
    },
}

/// What a start for a call to an executor service says of the call.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ServiceStart {
    /// The effect kind, which says which service was called.
    pub kind: String,
    /// The latest time the service may start the call, in microseconds since
    /// the Unix epoch: past it the service never starts it.
    pub deadline: u64,
    /// The key the request names (contract 0.4), which the call carries in
    /// place of the effect id. `None` when it names none.
    pub key: Option<String>,
}

impl Record {
    /// The epoch of the holder whose executor wrote the record.
    pub fn epoch(&self) -> u64 {
        match self {
            Record::Response { epoch, .. }
            | Record::Claim { epoch, .. }
            | Record::Started { epoch, .. } => *epoch,
        }
    }

    pub fn response(&self) -> Option<&Response> {
        match self {
            Record::Response { response, .. } => Some(response),
            Record::Claim { .. } | Record::Started { .. } => None,
        }
    }
}

/// Builds the response record an executor of the holder at `epoch` appends.
pub fn encode(epoch: u64, response: &Response) -> Vec<u8> {
    let mut out = Vec::with_capacity(31 + outcome_len(&response.outcome));
    out.extend([VERSION, RESPONSE]);
    out.extend(epoch.to_be_bytes());
    put_request(&mut out, &response.request);
    match &response.outcome {
        Outcome::Ok(result) => {
            out.push(OK);
            out.extend(result);
        }
        Outcome::Error { code, detail } => {
            out.push(ERROR);
            out.extend(code.to_be_bytes());
            out.extend(detail.as_bytes());
        }
        Outcome::Timeout => out.push(TIMEOUT),
        Outcome::Unknown => out.push(UNKNOWN),
        Outcome::Backpressure => out.push(BACKPRESSURE),
        Outcome::Held => out.push(HELD),
        Outcome::Fired { at } => {
            out.push(FIRED);
            out.extend(at.to_be_bytes());
        }
    }
    out
}

/// Builds the claim the executor of the holder at `epoch`, on node `node`,
/// appends before it answers anything.
pub fn encode_claim(epoch: u64, node: &str) -> Vec<u8> {
    let mut out = Vec::with_capacity(10 + node.len());
    out.extend([VERSION, CLAIM]);
    out.extend(epoch.to_be_bytes());
    out.extend(node.as_bytes());
    out
}

/// Builds the start the executor of the holder at `epoch` appends before
/// it performs `request`.
pub fn encode_started(epoch: u64, request: &EffectId) -> Vec<u8> {
    let mut out = Vec::with_capacity(30);
    out.extend([VERSION, STARTED]);
    out.extend(epoch.to_be_bytes());
    put_request(&mut out, request);
    out
}

/// Builds the start record for a call to an executor service: kind 3, the
/// request, then the deadline and the kind. Read from record level
/// [`STARTED_AT_SERVICE_READS`] on.
pub fn encode_started_at_service(
    epoch: u64,
    request: &EffectId,
    kind: &str,
    deadline: u64,
    key: Option<&str>,
) -> Vec<u8> {
    let key = key.unwrap_or("");
    let mut out = Vec::with_capacity(39 + kind.len() + key.len());
    out.extend([VERSION, STARTED_AT_SERVICE]);
    out.extend(epoch.to_be_bytes());
    put_request(&mut out, request);
    out.extend(deadline.to_be_bytes());
    out.push(kind.len() as u8);
    out.extend(kind.as_bytes());
    out.extend(key.as_bytes());
    out
}

fn put_request(out: &mut Vec<u8>, request: &EffectId) {
    out.extend(request.header.input_offset.to_be_bytes());
    out.extend(request.header.index.to_be_bytes());
    out.extend(request.epoch.to_be_bytes());
}

fn get_request(r: &mut Reader<'_>) -> Result<EffectId, DecodeError> {
    Ok(EffectId {
        header: OutputHeader {
            input_offset: r.u64()?,
            index: r.u32()?,
        },
        epoch: r.u64()?,
    })
}

fn outcome_len(outcome: &Outcome) -> usize {
    match outcome {
        Outcome::Ok(result) => result.len(),
        Outcome::Error { detail, .. } => 4 + detail.len(),
        Outcome::Timeout | Outcome::Unknown | Outcome::Backpressure | Outcome::Held => 0,
        Outcome::Fired { .. } => 8,
    }
}

/// Reads a response stream record. A version, kind or outcome this build
/// does not know is refused, and so is an error's detail that is not UTF-8.
pub fn decode(record: &[u8]) -> Result<Record, DecodeError> {
    let mut r = Reader::new(record);
    let version = r.u8()?;
    if version != VERSION {
        return Err(DecodeError::UnknownVersion(version));
    }
    let kind = r.u8()?;
    let epoch = r.u64()?;
    match kind {
        RESPONSE => {}
        CLAIM => {
            return Ok(Record::Claim {
                epoch,
                node: String::from_utf8_lossy(r.rest()).into_owned(),
            });
        }
        STARTED => {
            let request = get_request(&mut r)?;
            if r.remaining() > 0 {
                return Err(DecodeError::TrailingBytes(r.remaining()));
            }
            return Ok(Record::Started {
                epoch,
                request,
                service: None,
            });
        }
        STARTED_AT_SERVICE => {
            let request = get_request(&mut r)?;
            let deadline = r.u64()?;
            let kind_len = r.u8()?;
            let kind = std::str::from_utf8(r.bytes(kind_len.into())?)
                .map_err(|_| DecodeError::InvalidRequest)?;
            crate::output::validate_effect_kind(kind).map_err(|_| DecodeError::InvalidRequest)?;
            let key = match r.rest() {
                [] => None,
                key => {
                    let key = std::str::from_utf8(key).map_err(|_| DecodeError::InvalidRequest)?;
                    crate::output::validate_request_key(key)
                        .map_err(|_| DecodeError::InvalidRequest)?;
                    Some(key.to_owned())
                }
            };
            return Ok(Record::Started {
                epoch,
                request,
                service: Some(ServiceStart {
                    kind: kind.to_owned(),
                    deadline,
                    key,
                }),
            });
        }
        other => return Err(DecodeError::UnknownKind(other)),
    }
    let request = get_request(&mut r)?;
    let outcome = match r.u8()? {
        OK => Outcome::Ok(r.rest().to_vec()),
        ERROR => {
            let code = r.u32()?;
            let detail =
                String::from_utf8(r.rest().to_vec()).map_err(|_| DecodeError::InvalidResponse)?;
            Outcome::Error { code, detail }
        }
        TIMEOUT => Outcome::Timeout,
        UNKNOWN => Outcome::Unknown,
        BACKPRESSURE => Outcome::Backpressure,
        HELD => Outcome::Held,
        FIRED => Outcome::Fired { at: r.u64()? },
        _ => return Err(DecodeError::InvalidResponse),
    };
    if r.remaining() > 0 {
        return Err(DecodeError::TrailingBytes(r.remaining()));
    }
    Ok(Record::Response {
        epoch,
        response: Response { request, outcome },
    })
}

/// Where `wl.<id>.resp` may be trimmed to once `.out` keeps no request
/// written before `kept`, the header of the first output `.out` keeps: the
/// offset of the first of `records` (offset and record, in offset order)
/// that starts or answers a request at or after `kept`, or `end` when none
/// does. A claim answers nothing, so it goes. A record about a request
/// before `kept` goes too: that request is no longer on `.out`, so no
/// executor reads it again, and `.out` was only deleted past requests the
/// executor had answered. So does a response at epoch 0, which answers a
/// request a copy's seed carries (#480) and was never on `.out`. A record
/// this build cannot decode stays, with all after it: a newer build may
/// need it.
pub fn floor<'a>(
    records: impl IntoIterator<Item = (u64, &'a [u8])>,
    kept: OutputHeader,
    end: u64,
) -> u64 {
    records
        .into_iter()
        .find(|&(_, record)| match decode(record) {
            // At epoch 0, the answer to a request a seed carries (#480),
            // which `.out` never held.
            Ok(Record::Response { epoch: 0, .. }) => false,
            Ok(Record::Response { response, .. }) => response.request.header >= kept,
            Ok(Record::Started { request, .. }) => request.header >= kept,
            Ok(Record::Claim { .. }) => false,
            Err(_) => true,
        })
        .map_or(end, |(offset, _)| offset)
}

#[cfg(test)]
mod tests;
