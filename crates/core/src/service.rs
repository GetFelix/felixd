//! What the executor and an executor service say to each other (#382).
//!
//! An executor service performs one effect kind, or a few, on the node,
//! under its own user with only that kind's credentials. The agent's
//! executor reaches it over a Unix socket: one call per connection, a frame
//! each way. A frame is a 4-byte big-endian length and a message of that
//! many bytes, at most [`MAX_FRAME`].
//!
//! A message starts with its version, [`VERSION`], and a tag. A call is
//! either a [`Call::Fence`], which raises the service to a holder's epoch
//! for a workload before that holder performs anything, or a
//! [`Call::Perform`], which carries what NineLives decision 0013 says every
//! actuation carries: the fencing token, an idempotency key and a deadline,
//! with the tenant. The service, as a fenced target, keeps the highest
//! epoch per tenant and domain and compares and raises it in one step with
//! the action.
//!
//! Fields are big endian. A string is a 2-byte length and that many bytes of
//! UTF-8. The body of a perform, and the result of an `ok` reply, run to the
//! end of the message.

use crate::codec::{DecodeError, Reader};

/// The version of the messages this build reads and writes.
pub const VERSION: u8 = 1;

/// How long past a call's deadline the executor waits for its reply before
/// it gives up on it: a service may start a call up to its deadline, and this
/// is the time it has to finish one. A service that answers later is not
/// heard, so it ends a call it started before then.
pub const FINISH: std::time::Duration = std::time::Duration::from_secs(30);

/// The longest an operator may have the agent wait past a call's deadline
/// (`--executor-service-finish-ms`), for a service whose calls take minutes,
/// such as a model's long answer.
pub const MOST_FINISH: std::time::Duration = std::time::Duration::from_secs(600);

/// The largest message either side reads, so a broken peer cannot make the
/// other allocate without bound.
pub const MAX_FRAME: usize = 16 << 20;

/// The most kinds a service of a family says it performs (#382).
pub const MAX_KINDS: usize = 256;

/// What the executor asks of a service.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Call {
    /// Raise the service to `epoch` for `domain` of `tenant`, unless it is
    /// past it. Two tenants can have the same namespace and workload id, so
    /// what one of them runs must not fence the other's.
    Fence {
        tenant: String,
        domain: String,
        epoch: u64,
    },
    /// Perform an effect request.
    Perform(Perform),
    /// Say what came of the call with `key`, which a holder that was lost
    /// sent, or may have sent, under `domain` of `tenant`, and which could
    /// start no later than `deadline`. Sent only once the deadline has
    /// passed, so a call the service never started never will be (#382).
    Settle {
        tenant: String,
        domain: String,
        key: String,
        deadline: u64,
    },
    /// Say which kinds of its family the service performs now, and say it
    /// again each time that changes, on the same connection, until either
    /// side closes it (#382). An older service refuses it.
    Kinds,
}

/// One effect request, as the executor hands it to a service.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Perform {
    /// The effect kind, such as `ninelives:bmc/power@0.1.0`.
    pub kind: String,
    /// The credential the request names, which the service resolves itself:
    /// no secret is ever in a call.
    pub credential: Option<String>,
    /// The tenant the workload runs for. The service checks that what the
    /// body acts on belongs to it.
    pub tenant: String,
    /// The fence domain in the tenant, `namespace/workload`, and the
    /// holder's epoch in it.
    pub domain: String,
    pub epoch: u64,
    /// What the service deduplicates on, within the tenant: the same for
    /// every attempt at one request, by any holder. The key the request
    /// names (contract 0.4), or else its effect id.
    pub key: String,
    /// What the call acts on, as the request names it (contract 0.4): the
    /// service checks it belongs to the tenant before it acts.
    pub target: Option<String>,
    /// The latest time the service may start the call, in microseconds since
    /// the Unix epoch. Past it, the service does not start and answers
    /// [`Reply::NotStarted`].
    pub deadline: u64,
    /// The latest time the agent waits for the reply, when it waits longer
    /// than `deadline` and [`FINISH`], as `--executor-service-finish-ms` says.
    /// A service that finishes calls later than that answers by then. Sent
    /// as a perform of its own tag, which an older service refuses, so the
    /// agent sends it only when its operator asked for the longer wait.
    pub answer_by: Option<u64>,
    /// The request's body, the kind's typed call.
    pub body: Vec<u8>,
}

/// What a service answers.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Reply {
    /// A fence was taken: the service is at the epoch, or was already.
    Raised,
    /// Done, with the result the kind defines.
    Ok(Vec<u8>),
    /// Refused or failed, with a code the kind defines and detail for people.
    Error { code: u32, detail: String },
    /// The service has seen `at`, a later epoch for the domain: the caller is
    /// a stale holder, and nothing was done.
    Fenced { at: u64 },
    /// The deadline had passed, so the service never started the call. To a
    /// settle: the service never started it, and never will.
    NotStarted,
    /// To a settle: the service cannot tell whether it started the call.
    Unknown,
    /// To `Kinds`: the kinds the service performs now, in order, at most
    /// [`MAX_KINDS`]. The whole list each time.
    Kinds(Vec<String>),
}

const FENCE: u8 = 0;
const PERFORM: u8 = 1;
const SETTLE: u8 = 2;
const KINDS: u8 = 3;
const PERFORM_BY: u8 = 4;

const RAISED: u8 = 0;
const OK: u8 = 1;
const ERROR: u8 = 2;
const FENCED: u8 = 3;
const NOT_STARTED: u8 = 4;
const UNKNOWN: u8 = 5;
const KIND_LIST: u8 = 6;

impl Call {
    pub fn encode(&self) -> Vec<u8> {
        let mut out = vec![VERSION];
        match self {
            Call::Fence {
                tenant,
                domain,
                epoch,
            } => {
                out.push(FENCE);
                string(&mut out, tenant);
                string(&mut out, domain);
                out.extend_from_slice(&epoch.to_be_bytes());
            }
            Call::Perform(p) => {
                out.push(if p.answer_by.is_some() {
                    PERFORM_BY
                } else {
                    PERFORM
                });
                string(&mut out, &p.kind);
                match &p.credential {
                    Some(name) => {
                        out.push(1);
                        string(&mut out, name);
                    }
                    None => out.push(0),
                }
                string(&mut out, &p.tenant);
                string(&mut out, &p.domain);
                out.extend_from_slice(&p.epoch.to_be_bytes());
                string(&mut out, &p.key);
                match &p.target {
                    Some(target) => {
                        out.push(1);
                        string(&mut out, target);
                    }
                    None => out.push(0),
                }
                out.extend_from_slice(&p.deadline.to_be_bytes());
                if let Some(answer_by) = p.answer_by {
                    out.extend_from_slice(&answer_by.to_be_bytes());
                }
                out.extend_from_slice(&p.body);
            }
            Call::Settle {
                tenant,
                domain,
                key,
                deadline,
            } => {
                out.push(SETTLE);
                string(&mut out, tenant);
                string(&mut out, domain);
                string(&mut out, key);
                out.extend_from_slice(&deadline.to_be_bytes());
            }
            Call::Kinds => out.push(KINDS),
        }
        out
    }

    pub fn decode(message: &[u8]) -> Result<Call, DecodeError> {
        let mut r = Reader::new(message);
        version(&mut r)?;
        let call = match r.u8()? {
            FENCE => {
                let tenant = read_string(&mut r)?;
                let domain = read_string(&mut r)?;
                let epoch = r.u64()?;
                Call::Fence {
                    tenant,
                    domain,
                    epoch,
                }
            }
            tag @ (PERFORM | PERFORM_BY) => {
                let kind = read_string(&mut r)?;
                let credential = match r.u8()? {
                    0 => None,
                    1 => Some(read_string(&mut r)?),
                    _ => return Err(DecodeError::InvalidRequest),
                };
                let tenant = read_string(&mut r)?;
                let domain = read_string(&mut r)?;
                let epoch = r.u64()?;
                let key = read_string(&mut r)?;
                let target = match r.u8()? {
                    0 => None,
                    1 => Some(read_string(&mut r)?),
                    _ => return Err(DecodeError::InvalidRequest),
                };
                let deadline = r.u64()?;
                let answer_by = (tag == PERFORM_BY).then(|| r.u64()).transpose()?;
                let body = r.rest().to_vec();
                Call::Perform(Perform {
                    kind,
                    credential,
                    tenant,
                    domain,
                    epoch,
                    key,
                    target,
                    deadline,
                    answer_by,
                    body,
                })
            }
            SETTLE => {
                let tenant = read_string(&mut r)?;
                let domain = read_string(&mut r)?;
                let key = read_string(&mut r)?;
                let deadline = r.u64()?;
                Call::Settle {
                    tenant,
                    domain,
                    key,
                    deadline,
                }
            }
            KINDS => Call::Kinds,
            tag => return Err(DecodeError::UnknownKind(tag)),
        };
        end(&r)?;
        Ok(call)
    }
}

impl Reply {
    pub fn encode(&self) -> Vec<u8> {
        let mut out = vec![VERSION];
        match self {
            Reply::Raised => out.push(RAISED),
            Reply::Ok(result) => {
                out.push(OK);
                out.extend_from_slice(result);
            }
            Reply::Error { code, detail } => {
                out.push(ERROR);
                out.extend_from_slice(&code.to_be_bytes());
                out.extend_from_slice(detail.as_bytes());
            }
            Reply::Fenced { at } => {
                out.push(FENCED);
                out.extend_from_slice(&at.to_be_bytes());
            }
            Reply::NotStarted => out.push(NOT_STARTED),
            Reply::Unknown => out.push(UNKNOWN),
            Reply::Kinds(kinds) => {
                out.push(KIND_LIST);
                out.extend_from_slice(&(kinds.len() as u16).to_be_bytes());
                for kind in kinds {
                    string(&mut out, kind);
                }
            }
        }
        out
    }

    pub fn decode(message: &[u8]) -> Result<Reply, DecodeError> {
        let mut r = Reader::new(message);
        version(&mut r)?;
        let reply = match r.u8()? {
            RAISED => Reply::Raised,
            OK => Reply::Ok(r.rest().to_vec()),
            ERROR => {
                let code = r.u32()?;
                let detail = String::from_utf8(r.rest().to_vec())
                    .map_err(|_| DecodeError::InvalidResponse)?;
                Reply::Error { code, detail }
            }
            FENCED => Reply::Fenced { at: r.u64()? },
            NOT_STARTED => Reply::NotStarted,
            UNKNOWN => Reply::Unknown,
            KIND_LIST => {
                let count = usize::from(r.u16()?);
                if count > MAX_KINDS {
                    return Err(DecodeError::InvalidResponse);
                }
                let mut kinds = Vec::with_capacity(count);
                for _ in 0..count {
                    kinds.push(read_string(&mut r)?);
                }
                Reply::Kinds(kinds)
            }
            tag => return Err(DecodeError::UnknownKind(tag)),
        };
        end(&r)?;
        Ok(reply)
    }
}

/// `message` with its length in front, as it goes on the socket.
pub fn frame(message: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(4 + message.len());
    out.extend_from_slice(&(message.len() as u32).to_be_bytes());
    out.extend_from_slice(message);
    out
}

/// The length a frame's 4-byte prefix gives, if it is at most
/// [`MAX_FRAME`].
pub fn frame_len(prefix: [u8; 4]) -> Option<usize> {
    let len = u32::from_be_bytes(prefix) as usize;
    (len <= MAX_FRAME).then_some(len)
}

fn version(r: &mut Reader<'_>) -> Result<(), DecodeError> {
    match r.u8()? {
        VERSION => Ok(()),
        other => Err(DecodeError::UnknownVersion(other)),
    }
}

fn end(r: &Reader<'_>) -> Result<(), DecodeError> {
    match r.remaining() {
        0 => Ok(()),
        n => Err(DecodeError::TrailingBytes(n)),
    }
}

fn string(out: &mut Vec<u8>, s: &str) {
    let len = u16::try_from(s.len()).expect("a call's names are under 64 KiB");
    out.extend_from_slice(&len.to_be_bytes());
    out.extend_from_slice(s.as_bytes());
}

fn read_string(r: &mut Reader<'_>) -> Result<String, DecodeError> {
    let len = r.u16()? as usize;
    String::from_utf8(r.bytes(len)?.to_vec()).map_err(|_| DecodeError::InvalidRequest)
}

#[cfg(test)]
mod tests;
