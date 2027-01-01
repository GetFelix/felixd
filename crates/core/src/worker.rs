//! The frames between an agent and a worker process (#379). A worker runs
//! Wasm for the agent and holds nothing else: no token, no key, no handle to
//! Felix. The two talk over one Unix stream socket, and this module is the
//! encoding and the checks, with no I/O, like the record codecs.
//!
//! Every frame is `len (4) | call (8) | kind (1) | body`, integers big
//! endian. `len` counts the call, the kind and the body, so a frame is
//! `4 + len` bytes. The agent picks `call` and the worker echoes it in its
//! answer, so calls on different instances can be in flight together and be
//! answered out of order. Every call but [`Call::RestoreChunk`] gets exactly
//! one answer; a restore's chunks follow it under its call and its answer
//! comes after the last.
//!
//! The worker is untrusted from the first frame it reads, since any frame
//! may be the one that compromises it. So the agent:
//!
//! - reads the 13-byte header first and refuses a frame longer than its
//!   kind's bound ([`Kind::max_body`]) before it allocates the body, and
//!   one that answers no call in flight or cannot answer that call
//!   ([`InFlight::admit`]). The bound is the agent's own figure, never a
//!   number the worker sent;
//! - decodes the body strictly ([`decode_answer`]): a field past the end,
//!   bytes after the last field, text that is not UTF-8, a name or kind
//!   that breaks its rules, or a tag this build does not know is refused.
//!   Whatever it accepts encodes back to the same bytes;
//! - checks what the answer claims against what it knows itself
//!   ([`check_answer`], [`check_stepped`], [`check_ready`],
//!   [`SnapshotPull`]). It counts a workload's outstanding requests itself,
//!   so a worker cannot move the bound that decides which are held.
//!
//! The worker decodes the agent's frames with the same bounds
//! ([`decode_call`]). The agent is trusted, so that only turns an agent bug
//! into an error.
//!
//! A step's answer is bounded by what one write to Felix holds: each output
//! takes fewer bytes in a frame than in its record, so the outputs of any
//! step the agent can write fit in [`Kind::Stepped`]'s bound. A step whose
//! records would not fit is answered [`Answer::TooMuchOutput`], which the
//! agent fails as it fails such a step run in process.

use std::collections::{BTreeMap, BTreeSet};

use thiserror::Error;

use crate::codec::Reader;
use crate::guest_names::{Ask, Binding, Bound, Given, GuestNames, MAX_NAMES_BYTES};
use crate::guest_settings::{GuestSettings, MAX_SETTINGS, MAX_SETTINGS_BYTES};
use crate::module::{CodeError, MAX_MODULE_BYTES};
use crate::names::validate_id;
use crate::output::{Requested, validate_effect_kind, validate_name, validate_request};
use crate::response::{self, Response};
use crate::snapshot::{MAX_CHUNK_BYTES, MAX_CHUNKS};
use crate::spec::{Effects, Limits, RunsUnder};
use crate::workload::WorkloadError;
use crate::workload::{Emit, Failure, FailureKind, LoadError, Output, Request, Stepped};
use crate::{DecodeError, MAX_WRITE_BYTES};

/// The version of this encoding. `hello` and `ready` carry it, and an agent
/// refuses a worker of another.
pub const PROTOCOL: u16 = 6;

/// `len (4) | call (8) | kind (1)`.
pub const HEADER_BYTES: usize = 13;

/// The longest message, rejection detail aside, and the longest `inspect`
/// rendering: what one write to Felix holds. A rejection's detail rides in
/// its step's answer, under that bound.
pub const MAX_TEXT_BYTES: usize = MAX_WRITE_BYTES;

/// The longest input record a step is given, payload and key together:
/// Felix's default frame limit.
pub const MAX_INPUT_BYTES: usize = 16 << 20;

/// Room for a frame's fixed fields on top of the bytes a bound is about.
const SLACK: usize = 1 << 10;

/// The longest ABI string or build id in `hello` and `ready`.
const MAX_LABEL_BYTES: usize = 255;

/// The most a [`RunsUnder`] may take in a frame. A spec's effects are names
/// of at most 255 bytes, so this is thousands of them.
const MAX_RUNS_UNDER_BYTES: usize = 1 << 20;

/// What a frame is. Kinds below 128 go from the agent to a worker, the rest
/// from a worker to the agent.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
#[repr(u8)]
pub enum Kind {
    Hello = 1,
    Compile = 2,
    Instantiate = 3,
    RunUnder = 4,
    Restore = 5,
    RestoreChunk = 6,
    Step = 7,
    Snapshot = 8,
    NextChunk = 9,
    Inspect = 10,
    SetOutstanding = 11,
    Drop = 12,
    Ready = 128,
    Compiled = 129,
    Instantiated = 130,
    NotLoaded = 131,
    Stepped = 132,
    TooMuchOutput = 133,
    Failed = 134,
    Chunk = 135,
    ChunksDone = 136,
    Inspected = 137,
    Done = 138,
}

const KINDS: [Kind; 23] = [
    Kind::Hello,
    Kind::Compile,
    Kind::Instantiate,
    Kind::RunUnder,
    Kind::Restore,
    Kind::RestoreChunk,
    Kind::Step,
    Kind::Snapshot,
    Kind::NextChunk,
    Kind::Inspect,
    Kind::SetOutstanding,
    Kind::Drop,
    Kind::Ready,
    Kind::Compiled,
    Kind::Instantiated,
    Kind::NotLoaded,
    Kind::Stepped,
    Kind::TooMuchOutput,
    Kind::Failed,
    Kind::Chunk,
    Kind::ChunksDone,
    Kind::Inspected,
    Kind::Done,
];

impl Kind {
    pub fn from_u8(byte: u8) -> Option<Kind> {
        KINDS.iter().copied().find(|k| *k as u8 == byte)
    }

    /// Whether the agent sends it.
    pub fn is_call(self) -> bool {
        (self as u8) < 128
    }

    /// The longest body a frame of this kind may have. The agent refuses a
    /// longer one before it reads it.
    pub fn max_body(self) -> usize {
        match self {
            Kind::Hello | Kind::Ready | Kind::Compiled => 2 * MAX_LABEL_BYTES + 8,
            Kind::Compile => 1 + 64 + MAX_MODULE_BYTES as usize,
            Kind::Instantiate => {
                8 + 1 + 64 + MAX_RUNS_UNDER_BYTES + MAX_SETTINGS_BYTES + MAX_NAMES_BYTES + SLACK
            }
            Kind::RunUnder => 8 + MAX_RUNS_UNDER_BYTES,
            Kind::Restore | Kind::SetOutstanding => 16,
            Kind::RestoreChunk | Kind::Chunk => MAX_CHUNK_BYTES,
            Kind::Step => MAX_INPUT_BYTES + MAX_TEXT_BYTES + SLACK,
            Kind::Snapshot | Kind::NextChunk | Kind::Inspect | Kind::Drop => 8,
            Kind::TooMuchOutput => 24,
            Kind::Instantiated | Kind::ChunksDone | Kind::Done => 0,
            Kind::NotLoaded | Kind::Failed | Kind::Inspected => MAX_TEXT_BYTES + SLACK,
            Kind::Stepped => MAX_WRITE_BYTES + SLACK,
        }
    }

    /// The kinds that may answer a call of this kind. A chunk of a restore
    /// is answered by the restore's answer, after the last.
    pub fn answers(self) -> &'static [Kind] {
        match self {
            Kind::Hello => &[Kind::Ready],
            Kind::Compile => &[Kind::Compiled, Kind::NotLoaded],
            Kind::Instantiate => &[Kind::Instantiated, Kind::NotLoaded],
            Kind::RunUnder | Kind::SetOutstanding | Kind::Drop => &[Kind::Done],
            Kind::Restore | Kind::Snapshot => &[Kind::Done, Kind::Failed],
            Kind::Step => &[Kind::Stepped, Kind::TooMuchOutput, Kind::Failed],
            Kind::NextChunk => &[Kind::Chunk, Kind::ChunksDone],
            Kind::Inspect => &[Kind::Inspected, Kind::Failed],
            _ => &[],
        }
    }
}

/// Why a frame was refused. On the agent's side every one of these breaks
/// the protocol: the worker is killed and the workload whose answer it was
/// needs an operator.
#[derive(Debug, PartialEq, Eq, Error)]
pub enum FrameError {
    #[error("frame length {0} is shorter than a call and a kind")]
    Short(u32),
    #[error("unknown frame kind {0}")]
    UnknownKind(u8),
    #[error("a {kind:?} frame of {len} bytes is over its bound of {max}")]
    TooLong { kind: Kind, len: usize, max: usize },
    #[error("a {0:?} frame does not go this way")]
    WrongWay(Kind),
    #[error("a frame answers call {0}, which is not in flight")]
    NotInFlight(u64),
    #[error("a {answer:?} frame does not answer a {call:?} call")]
    WrongAnswer { call: Kind, answer: Kind },
    #[error("frame body: {0}")]
    Body(#[from] DecodeError),
    #[error("{0}")]
    Invalid(String),
}

fn invalid(message: impl Into<String>) -> FrameError {
    FrameError::Invalid(message.into())
}

/// A frame's fixed fields.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Header {
    pub call: u64,
    pub kind: Kind,
    /// The bytes after the header.
    pub body: usize,
}

impl Header {
    /// Reads a header and refuses it if its body is over its kind's bound,
    /// so the reader never allocates more than that.
    pub fn read(bytes: &[u8; HEADER_BYTES]) -> Result<Header, FrameError> {
        let len = u32::from_be_bytes(bytes[0..4].try_into().expect("four bytes"));
        if len < 9 {
            return Err(FrameError::Short(len));
        }
        let call = u64::from_be_bytes(bytes[4..12].try_into().expect("eight bytes"));
        let kind = Kind::from_u8(bytes[12]).ok_or(FrameError::UnknownKind(bytes[12]))?;
        let body = len as usize - 9;
        if body > kind.max_body() {
            return Err(FrameError::TooLong {
                kind,
                len: body,
                max: kind.max_body(),
            });
        }
        Ok(Header { call, kind, body })
    }
}

/// What the worker applied to itself before it read anything.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Sandbox {
    pub no_new_privs: bool,
    pub seccomp: bool,
    pub landlock: bool,
}

impl Sandbox {
    /// The measures not applied, by name, for a log line or a refusal.
    pub fn missing(self) -> Vec<&'static str> {
        [
            ("no_new_privs", self.no_new_privs),
            ("seccomp", self.seccomp),
            ("landlock", self.landlock),
        ]
        .into_iter()
        .filter_map(|(name, applied)| (!applied).then_some(name))
        .collect()
    }

    fn flags(self) -> u8 {
        u8::from(self.no_new_privs) | u8::from(self.seccomp) << 1 | u8::from(self.landlock) << 2
    }

    fn from_flags(flags: u8) -> Result<Sandbox, FrameError> {
        if flags & !0b111 != 0 {
            return Err(invalid(format!(
                "sandbox flags {flags:#04x} name an unknown measure"
            )));
        }
        Ok(Sandbox {
            no_new_privs: flags & 1 != 0,
            seccomp: flags & 2 != 0,
            landlock: flags & 4 != 0,
        })
    }
}

/// One input record, as [`Call::Step`] carries it: the fields of the
/// runtime's `Input`, owned.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Input {
    pub stream: String,
    pub incarnation: u64,
    pub offset: u64,
    /// The offset this step's outputs are written under (merge log offset for
    /// merged workloads, `offset` otherwise). Passed to contract 0.8 guests.
    pub step_offset: u64,
    pub timestamp_micros: u64,
    pub key: Option<Vec<u8>>,
    pub payload: Vec<u8>,
    pub publisher: Option<String>,
    pub response: Option<Response>,
    /// The workload that asked, for a call copied to the calls stream (#457).
    pub asker: Option<String>,
}

/// A frame from the agent.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Call {
    /// The first frame. The worker answers with what it is and what it
    /// applied, and refuses nothing: the agent decides.
    Hello {
        abi: String,
        build: String,
        threads: u16,
    },
    /// Compile a module the agent fetched and checked against its hash.
    Compile {
        module: String,
        bytes: Vec<u8>,
    },
    /// An instance of a compiled module, given its settings and names, in its
    /// initial state. They last as long as the instance: a change of them
    /// makes another. A binding's `from`, which is for people, is left out.
    Instantiate {
        instance: u64,
        module: String,
        under: RunsUnder,
        given: Given,
    },
    RunUnder {
        instance: u64,
        under: RunsUnder,
    },
    /// Restore `chunks` chunks into a fresh instance; they follow as
    /// [`Call::RestoreChunk`] frames under the same call.
    Restore {
        instance: u64,
        chunks: u32,
    },
    RestoreChunk(Vec<u8>),
    Step {
        instance: u64,
        input: Input,
    },
    /// Take a snapshot. Its chunks are then pulled one at a time.
    Snapshot {
        instance: u64,
    },
    NextChunk {
        instance: u64,
    },
    Inspect {
        instance: u64,
    },
    SetOutstanding {
        instance: u64,
        count: u64,
    },
    Drop {
        instance: u64,
    },
}

impl Call {
    pub fn kind(&self) -> Kind {
        match self {
            Call::Hello { .. } => Kind::Hello,
            Call::Compile { .. } => Kind::Compile,
            Call::Instantiate { .. } => Kind::Instantiate,
            Call::RunUnder { .. } => Kind::RunUnder,
            Call::Restore { .. } => Kind::Restore,
            Call::RestoreChunk(_) => Kind::RestoreChunk,
            Call::Step { .. } => Kind::Step,
            Call::Snapshot { .. } => Kind::Snapshot,
            Call::NextChunk { .. } => Kind::NextChunk,
            Call::Inspect { .. } => Kind::Inspect,
            Call::SetOutstanding { .. } => Kind::SetOutstanding,
            Call::Drop { .. } => Kind::Drop,
        }
    }

    /// The instance the call is on, if it is on one. Calls on one instance
    /// run in the order they were sent.
    pub fn instance(&self) -> Option<u64> {
        match self {
            Call::Instantiate { instance, .. }
            | Call::RunUnder { instance, .. }
            | Call::Restore { instance, .. }
            | Call::SetOutstanding { instance, .. }
            | Call::Step { instance, .. }
            | Call::Snapshot { instance }
            | Call::NextChunk { instance }
            | Call::Inspect { instance }
            | Call::Drop { instance } => Some(*instance),
            Call::Hello { .. } | Call::Compile { .. } | Call::RestoreChunk(_) => None,
        }
    }
}

/// A step's answer.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StepAnswer {
    pub stepped: Stepped,
    /// The fuel the step spent.
    pub step_fuel: u64,
    /// The workload's outstanding requests after it, as the worker counts.
    pub outstanding: u64,
}

/// A frame from a worker.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Answer {
    Ready {
        abi: String,
        build: String,
        sandbox: Sandbox,
    },
    /// The module compiled, and implements this contract version.
    Compiled {
        contract: String,
    },
    Instantiated,
    NotLoaded(LoadError),
    Stepped(StepAnswer),
    /// The step's records would take `bytes`, more than one write holds. The
    /// step ran: its fuel and the outstanding count after it come with it,
    /// for a caller that drops the outputs, as a rebuild does.
    TooMuchOutput {
        bytes: u64,
        step_fuel: u64,
        outstanding: u64,
    },
    Failed(WorkloadError),
    Chunk(Vec<u8>),
    ChunksDone,
    Inspected(String),
    Done,
}

impl Answer {
    pub fn kind(&self) -> Kind {
        match self {
            Answer::Ready { .. } => Kind::Ready,
            Answer::Compiled { .. } => Kind::Compiled,
            Answer::Instantiated => Kind::Instantiated,
            Answer::NotLoaded(_) => Kind::NotLoaded,
            Answer::Stepped(_) => Kind::Stepped,
            Answer::TooMuchOutput { .. } => Kind::TooMuchOutput,
            Answer::Failed(_) => Kind::Failed,
            Answer::Chunk(_) => Kind::Chunk,
            Answer::ChunksDone => Kind::ChunksDone,
            Answer::Inspected(_) => Kind::Inspected,
            Answer::Done => Kind::Done,
        }
    }
}

/// Builds frame `call` of `kind` from its body, refusing a body over the
/// kind's bound, which the other side would refuse.
fn frame(call: u64, kind: Kind, body: Writer) -> Result<Vec<u8>, FrameError> {
    let body = body.0;
    let len = body.len() - HEADER_BYTES;
    if len > kind.max_body() {
        return Err(FrameError::TooLong {
            kind,
            len,
            max: kind.max_body(),
        });
    }
    let mut out = body;
    let total = u32::try_from(len + 9).expect("bounds are far below 4 GiB");
    out[0..4].copy_from_slice(&total.to_be_bytes());
    out[4..12].copy_from_slice(&call.to_be_bytes());
    out[12] = kind as u8;
    Ok(out)
}

/// Encodes a frame from the agent.
pub fn encode_call(call: u64, frame_of: &Call) -> Result<Vec<u8>, FrameError> {
    let mut w = Writer::new();
    match frame_of {
        Call::Hello {
            abi,
            build,
            threads,
        } => {
            w.u16(PROTOCOL);
            w.u16(*threads);
            w.label(abi)?;
            w.label(build)?;
        }
        Call::Compile { module, bytes } => {
            w.module(module)?;
            w.raw(bytes);
        }
        Call::Instantiate {
            instance,
            module,
            under,
            given,
        } => {
            w.u64(*instance);
            w.module(module)?;
            w.runs_under(under)?;
            w.settings(&given.settings)?;
            w.guest_names(&given.names)?;
        }
        Call::RunUnder { instance, under } => {
            w.u64(*instance);
            w.runs_under(under)?;
        }
        Call::Restore { instance, chunks } => {
            w.u64(*instance);
            w.u32(*chunks);
        }
        Call::RestoreChunk(chunk) => w.raw(chunk),
        Call::Step { instance, input } => {
            w.u64(*instance);
            w.input(input)?;
        }
        Call::Snapshot { instance }
        | Call::NextChunk { instance }
        | Call::Inspect { instance }
        | Call::Drop { instance } => w.u64(*instance),
        Call::SetOutstanding { instance, count } => {
            w.u64(*instance);
            w.u64(*count);
        }
    }
    frame(call, frame_of.kind(), w)
}

/// Encodes a frame from a worker.
pub fn encode_answer(call: u64, answer: &Answer) -> Result<Vec<u8>, FrameError> {
    let mut w = Writer::new();
    match answer {
        Answer::Ready {
            abi,
            build,
            sandbox,
        } => {
            w.u16(PROTOCOL);
            w.u8(sandbox.flags());
            w.label(abi)?;
            w.label(build)?;
        }
        Answer::Compiled { contract } => w.label(contract)?,
        Answer::Instantiated | Answer::ChunksDone | Answer::Done => {}
        Answer::NotLoaded(error) => w.load_error(error),
        Answer::Stepped(step) => w.step_answer(step)?,
        Answer::TooMuchOutput {
            bytes,
            step_fuel,
            outstanding,
        } => {
            w.u64(*bytes);
            w.u64(*step_fuel);
            w.u64(*outstanding);
        }
        Answer::Failed(WorkloadError::Failed(failure)) => {
            w.u8(0);
            w.u8(failure_kind_byte(failure.kind));
            w.raw(failure.message.as_bytes());
        }
        Answer::Failed(WorkloadError::SnapshotOutOfFuel) => w.u8(1),
        Answer::Chunk(chunk) => w.raw(chunk),
        Answer::Inspected(text) => w.raw(text.as_bytes()),
    }
    frame(call, answer.kind(), w)
}

/// Decodes the body of a frame from the agent, as a worker does.
pub fn decode_call(header: &Header, body: Vec<u8>) -> Result<Call, FrameError> {
    if !header.kind.is_call() {
        return Err(FrameError::WrongWay(header.kind));
    }
    if body.len() != header.body {
        return Err(invalid("the body is not the length its header gives"));
    }
    let call = match header.kind {
        Kind::RestoreChunk => Call::RestoreChunk(body),
        Kind::Compile => {
            let mut r = Reader::new(&body);
            let module = get_module(&mut r)?;
            let at = body.len() - r.remaining();
            let mut body = body;
            let bytes = body.split_off(at);
            Call::Compile { module, bytes }
        }
        kind => {
            let mut r = Reader::new(&body);
            let call = match kind {
                Kind::Hello => {
                    protocol(&mut r)?;
                    let threads = r.u16()?;
                    Call::Hello {
                        abi: get_label(&mut r)?,
                        build: get_label(&mut r)?,
                        threads,
                    }
                }
                Kind::Instantiate => Call::Instantiate {
                    instance: r.u64()?,
                    module: get_module(&mut r)?,
                    under: get_runs_under(&mut r)?,
                    given: Given {
                        settings: get_settings(&mut r)?,
                        names: get_guest_names(&mut r)?,
                    },
                },
                Kind::RunUnder => Call::RunUnder {
                    instance: r.u64()?,
                    under: get_runs_under(&mut r)?,
                },
                Kind::Restore => {
                    let instance = r.u64()?;
                    let chunks = r.u32()?;
                    if chunks > MAX_CHUNKS {
                        return Err(DecodeError::TooManyChunks(chunks).into());
                    }
                    Call::Restore { instance, chunks }
                }
                Kind::Step => Call::Step {
                    instance: r.u64()?,
                    input: get_input(&mut r)?,
                },
                Kind::Snapshot => Call::Snapshot { instance: r.u64()? },
                Kind::NextChunk => Call::NextChunk { instance: r.u64()? },
                Kind::Inspect => Call::Inspect { instance: r.u64()? },
                Kind::Drop => Call::Drop { instance: r.u64()? },
                Kind::SetOutstanding => Call::SetOutstanding {
                    instance: r.u64()?,
                    count: r.u64()?,
                },
                _ => unreachable!("every call kind is matched"),
            };
            end(&r)?;
            call
        }
    };
    Ok(call)
}

/// Decodes the body of a frame from a worker, as the agent does after
/// [`InFlight::admit`].
pub fn decode_answer(header: &Header, body: Vec<u8>) -> Result<Answer, FrameError> {
    if header.kind.is_call() {
        return Err(FrameError::WrongWay(header.kind));
    }
    if body.len() != header.body {
        return Err(invalid("the body is not the length its header gives"));
    }
    let answer = match header.kind {
        Kind::Chunk => Answer::Chunk(body),
        Kind::Inspected => Answer::Inspected(text(body)?),
        kind => {
            let mut r = Reader::new(&body);
            let answer = match kind {
                Kind::Ready => {
                    protocol(&mut r)?;
                    let sandbox = Sandbox::from_flags(r.u8()?)?;
                    Answer::Ready {
                        abi: get_label(&mut r)?,
                        build: get_label(&mut r)?,
                        sandbox,
                    }
                }
                Kind::Compiled => Answer::Compiled {
                    contract: get_label(&mut r)?,
                },
                Kind::Instantiated => Answer::Instantiated,
                Kind::ChunksDone => Answer::ChunksDone,
                Kind::Done => Answer::Done,
                Kind::NotLoaded => Answer::NotLoaded(get_load_error(&mut r)?),
                Kind::Stepped => Answer::Stepped(get_step_answer(&mut r)?),
                Kind::TooMuchOutput => Answer::TooMuchOutput {
                    bytes: r.u64()?,
                    step_fuel: r.u64()?,
                    outstanding: r.u64()?,
                },
                Kind::Failed => Answer::Failed(match r.u8()? {
                    0 => {
                        let kind = failure_kind(r.u8()?)?;
                        let message = text(r.rest().to_vec())?;
                        WorkloadError::Failed(Failure { kind, message })
                    }
                    1 => WorkloadError::SnapshotOutOfFuel,
                    other => return Err(invalid(format!("unknown failure tag {other}"))),
                }),
                _ => unreachable!("every answer kind is matched"),
            };
            end(&r)?;
            answer
        }
    };
    Ok(answer)
}

/// Whose authority a worker runs under: a spec's owner, or, for a workload
/// with none, the workload itself. An owner and a workload id spelled alike
/// are different variants, so no choice of names makes two keys equal.
#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum Principal {
    Owner(String),
    Unowned(String),
}

/// Which workloads share a worker process: those whose keys are equal in
/// every field, compared field by field and never joined into a string. A
/// module that escapes into its worker then reaches only copies of itself:
/// the same owner, module, effect kinds, credential names and inputs, so
/// nothing admission did not grant it.
#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct Key {
    pub principal: Principal,
    /// The module's key, its sha256 in hex.
    pub module: String,
    pub kinds: BTreeSet<String>,
    pub credentials: BTreeSet<String>,
    /// What it may ask for by name (#454), each whole: a credential goes
    /// with its target.
    pub asks: BTreeSet<Ask>,
    pub inputs: Vec<String>,
}

impl Key {
    /// The key of workload `id` running `module` under `spec`.
    pub fn of(id: &str, spec: &crate::spec::WorkloadSpec, module: &str) -> Key {
        Key {
            principal: match &spec.owner {
                Some(owner) => Principal::Owner(owner.clone()),
                None => Principal::Unowned(id.to_owned()),
            },
            module: module.to_owned(),
            kinds: spec.effects.kinds.clone(),
            credentials: spec.effects.credentials.clone(),
            asks: spec.bound_asks(),
            inputs: spec.inputs.clone(),
        }
    }
}

/// The calls the agent has sent a worker and not had answered.
#[derive(Clone, Debug, Default)]
pub struct InFlight {
    calls: BTreeMap<u64, Kind>,
}

impl InFlight {
    pub fn new() -> InFlight {
        InFlight::default()
    }

    /// Records that call `call` of `kind` went out. A restore's chunks are
    /// part of the restore and are not recorded.
    pub fn sent(&mut self, call: u64, kind: Kind) {
        if kind != Kind::RestoreChunk {
            let earlier = self.calls.insert(call, kind);
            debug_assert!(earlier.is_none(), "call {call} sent twice");
        }
    }

    /// Checks the header of a worker's frame: it answers a call in flight,
    /// with a kind that may answer it. The call is answered then, so a
    /// second answer to it is refused. Returns the call's kind.
    pub fn admit(&mut self, header: &Header) -> Result<Kind, FrameError> {
        if header.kind.is_call() {
            return Err(FrameError::WrongWay(header.kind));
        }
        let call = *self
            .calls
            .get(&header.call)
            .ok_or(FrameError::NotInFlight(header.call))?;
        if !call.answers().contains(&header.kind) {
            return Err(FrameError::WrongAnswer {
                call,
                answer: header.kind,
            });
        }
        self.calls.remove(&header.call);
        Ok(call)
    }

    pub fn len(&self) -> usize {
        self.calls.len()
    }

    pub fn is_empty(&self) -> bool {
        self.calls.is_empty()
    }
}

/// Checks what an answer to a call of kind `call` claims that only the
/// call's kind settles. A step's outputs are checked by [`check_stepped`].
pub fn check_answer(call: Kind, answer: &Answer) -> Result<(), FrameError> {
    match answer {
        Answer::Failed(WorkloadError::SnapshotOutOfFuel) if call != Kind::Snapshot => Err(invalid(
            format!("a {call:?} call cannot run out of snapshot fuel"),
        )),
        Answer::TooMuchOutput { bytes, .. } if *bytes <= MAX_WRITE_BYTES as u64 => Err(invalid(
            format!("a step's {bytes} bytes of records are said not to fit in one write"),
        )),
        _ => Ok(()),
    }
}

/// Checks a worker's `ready` against the agent's own build. A worker of
/// another build or ABI could step differently, so it is refused.
pub fn check_ready(answer: &Answer, abi: &str, build: &str) -> Result<Sandbox, FrameError> {
    match answer {
        Answer::Ready {
            abi: theirs,
            build: their_build,
            sandbox,
        } if theirs == abi && their_build == build => Ok(*sandbox),
        Answer::Ready {
            abi: theirs,
            build: their_build,
            ..
        } => Err(invalid(format!(
            "the worker is build {their_build} with ABI {theirs}, not {build} with {abi}"
        ))),
        other => Err(invalid(format!("{:?} is not a ready", other.kind()))),
    }
}

/// What the agent knows of a step before it asks a worker for it.
#[derive(Clone, Copy, Debug)]
pub struct StepCheck<'a> {
    /// The limits and effects the step runs under.
    pub under: &'a RunsUnder,
    /// The names the step runs with (#454).
    pub names: &'a GuestNames,
    /// The workload's outstanding requests before the step, as the agent
    /// counts them.
    pub outstanding: u64,
    /// Whether the input is a response that answers an outstanding request.
    pub answers_outstanding: bool,
}

/// Checks a step's answer as the runtime checks a guest's: each output's
/// name, each request's kind and credential against the rules and against
/// the effects the step runs under, which requests are held, the fuel spent
/// against the call's, and the outstanding count against the agent's own.
/// Returns the outstanding count after the step.
pub fn check_stepped(answer: &StepAnswer, check: StepCheck<'_>) -> Result<u64, FrameError> {
    let limits = check.under.limits;
    if answer.step_fuel > limits.fuel_per_call {
        return Err(invalid(format!(
            "the step spent {} fuel, more than the {} a call is given",
            answer.step_fuel, limits.fuel_per_call
        )));
    }
    if record_bytes(&answer.stepped) > MAX_WRITE_BYTES as u64 {
        return Err(invalid(format!(
            "the step's records take more than the {MAX_WRITE_BYTES} bytes of one write"
        )));
    }
    let effects = &check.under.effects;
    let mut outstanding = if check.answers_outstanding {
        check.outstanding.saturating_sub(1)
    } else {
        check.outstanding
    };
    if let Stepped::Outputs(outputs) = &answer.stepped {
        for (index, output) in outputs.iter().enumerate() {
            match output {
                Emit::Record(record) => {
                    if validate_name(&record.name).is_err() {
                        return Err(invalid(format!("output {index} has an invalid name")));
                    }
                }
                Emit::Request(request) => {
                    let requested = Requested {
                        kind: &request.kind,
                        credential: request.credential.as_deref(),
                        body: &request.body,
                        held: request.held,
                        target: request.target.as_deref(),
                        key: request.key.as_deref(),
                    };
                    let named = !check.names.is_empty();
                    if validate_request(&requested).is_err()
                        || !named && !effects.kinds.contains(&request.kind)
                    {
                        return Err(invalid(format!(
                            "output {index} requests an effect kind the spec does not bind"
                        )));
                    }
                    let (target, credential) = (requested.target, requested.credential);
                    if named && !check.names.allow(&request.kind, target, credential) {
                        return Err(invalid(format!(
                            "output {index} requests an effect no name of the spec is bound to"
                        )));
                    }
                    if !named
                        && let Some(credential) = &request.credential
                        && !effects.credentials.contains(credential)
                    {
                        return Err(invalid(format!(
                            "output {index} names a credential the spec does not bind"
                        )));
                    }
                    let alarm = request.kind == crate::alarm::KIND;
                    if alarm && crate::alarm::due_of(request).is_err() {
                        return Err(invalid(format!(
                            "output {index} asks for an alarm that does not read"
                        )));
                    }
                    let held = !alarm
                        && effects
                            .max_outstanding
                            .is_some_and(|bound| outstanding >= u64::from(bound));
                    if request.held != held {
                        return Err(invalid(format!(
                            "output {index} is marked held {}, and {outstanding} outstanding against the bound makes it {held}",
                            request.held
                        )));
                    }
                    if !held && !alarm {
                        outstanding += 1;
                    }
                }
            }
        }
    }
    if answer.outstanding != outstanding {
        return Err(invalid(format!(
            "the worker counts {} requests outstanding, not {outstanding}",
            answer.outstanding
        )));
    }
    Ok(outstanding)
}

/// The most names a refused module's error carries: its imports, or its
/// exports when none is a workload's. Each name costs more decoded than in
/// a frame, so a list is bounded on its own; the runtime cuts a longer one
/// here, in process too.
pub const MAX_NAMES: usize = 1024;

/// The bytes a step's records take on the output stream: what the agent
/// compares with [`MAX_WRITE_BYTES`] before it writes them. A worker sends
/// [`Answer::TooMuchOutput`] instead of a step whose records are over it.
pub fn record_bytes(stepped: &Stepped) -> u64 {
    // The fixed fields of a rejection: version, kind, epoch, input offset,
    // index and code.
    const REJECTION: u64 = 1 + 1 + 8 + 8 + 4 + 4;
    match stepped {
        Stepped::Outputs(outputs) => outputs.iter().map(emit_bytes).sum(),
        Stepped::Rejected { detail, .. } => REJECTION + detail.len() as u64,
    }
}

/// The bytes one output or request takes as a record on the output stream.
fn emit_bytes(emit: &Emit) -> u64 {
    // The fixed fields of a record: version, kind, epoch, input offset and
    // index, and the length bytes each kind adds.
    const OUTPUT: u64 = 1 + 1 + 8 + 8 + 4 + 1 + 1;
    const REQUEST: u64 = 1 + 1 + 8 + 8 + 4 + 1 + 1;
    match emit {
        Emit::Record(o) => {
            OUTPUT
                + o.name.len() as u64
                + o.key.as_ref().map_or(0, |k| 4 + k.len() as u64)
                + o.payload.len() as u64
        }
        Emit::Request(r) => {
            REQUEST
                + r.kind.len() as u64
                + r.credential.as_ref().map_or(0, |c| c.len() as u64)
                + r.target.as_ref().map_or(0, |t| t.len() as u64)
                + r.key.as_ref().map_or(0, |k| k.len() as u64)
                + r.body.len() as u64
        }
    }
}

/// Counts the chunks of a snapshot the agent pulls from a worker, and
/// refuses one past [`MAX_CHUNKS`], so a worker cannot keep the agent
/// writing chunks for good.
#[derive(Clone, Copy, Debug, Default)]
pub struct SnapshotPull {
    chunks: u32,
}

impl SnapshotPull {
    pub fn new() -> SnapshotPull {
        SnapshotPull::default()
    }

    /// Takes the answer to a `next_chunk`. `Some` is the next chunk's
    /// index; `None` says the snapshot is whole.
    pub fn next(&mut self, answer: &Answer) -> Result<Option<u32>, FrameError> {
        match answer {
            Answer::Chunk(_) if self.chunks >= MAX_CHUNKS => {
                Err(DecodeError::TooManyChunks(self.chunks + 1).into())
            }
            Answer::Chunk(_) => {
                self.chunks += 1;
                Ok(Some(self.chunks - 1))
            }
            Answer::ChunksDone => Ok(None),
            other => Err(FrameError::WrongAnswer {
                call: Kind::NextChunk,
                answer: other.kind(),
            }),
        }
    }

    /// The chunks pulled so far.
    pub fn chunks(&self) -> u32 {
        self.chunks
    }
}

fn failure_kind_byte(kind: FailureKind) -> u8 {
    match kind {
        FailureKind::OutOfFuel => 0,
        FailureKind::Trap => 1,
        FailureKind::StackOverflow => 2,
        FailureKind::Poison => 3,
        FailureKind::Contract => 4,
        FailureKind::Host => 5,
    }
}

fn failure_kind(byte: u8) -> Result<FailureKind, FrameError> {
    Ok(match byte {
        0 => FailureKind::OutOfFuel,
        1 => FailureKind::Trap,
        2 => FailureKind::StackOverflow,
        3 => FailureKind::Poison,
        4 => FailureKind::Contract,
        5 => FailureKind::Host,
        other => return Err(invalid(format!("unknown failure kind {other}"))),
    })
}

fn protocol(r: &mut Reader<'_>) -> Result<(), FrameError> {
    match r.u16()? {
        PROTOCOL => Ok(()),
        other => Err(invalid(format!(
            "frame protocol {other}, this build speaks {PROTOCOL}"
        ))),
    }
}

fn end(r: &Reader<'_>) -> Result<(), FrameError> {
    match r.remaining() {
        0 => Ok(()),
        n => Err(DecodeError::TrailingBytes(n).into()),
    }
}

fn text(bytes: Vec<u8>) -> Result<String, FrameError> {
    String::from_utf8(bytes).map_err(|_| invalid("text is not UTF-8"))
}

fn flag(r: &mut Reader<'_>) -> Result<bool, FrameError> {
    match r.u8()? {
        0 => Ok(false),
        1 => Ok(true),
        other => Err(invalid(format!("flag {other} is not 0 or 1"))),
    }
}

fn get_text(r: &mut Reader<'_>, len: usize) -> Result<String, FrameError> {
    text(r.bytes(len)?.to_vec())
}

/// An ABI string, build id or contract version: 1 to 255 printable ASCII
/// bytes.
fn get_label(r: &mut Reader<'_>) -> Result<String, FrameError> {
    let len = r.u8()? as usize;
    let label = get_text(r, len)?;
    check_label(&label)?;
    Ok(label)
}

fn check_label(label: &str) -> Result<(), FrameError> {
    if label.is_empty()
        || label.len() > MAX_LABEL_BYTES
        || !label.bytes().all(|b| b.is_ascii_graphic())
    {
        return Err(invalid("a label is 1 to 255 printable ASCII bytes"));
    }
    Ok(())
}

/// A module's key: the sha256 of its bytes in lowercase hex.
fn get_module(r: &mut Reader<'_>) -> Result<String, FrameError> {
    let len = r.u8()? as usize;
    let module = get_text(r, len)?;
    check_module(&module)?;
    Ok(module)
}

fn check_module(module: &str) -> Result<(), FrameError> {
    if module.len() != 64
        || !module
            .bytes()
            .all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
    {
        return Err(invalid("a module key is 64 lowercase hex digits"));
    }
    Ok(())
}

fn get_names(
    r: &mut Reader<'_>,
    check: impl Fn(&str) -> bool,
    what: &str,
) -> Result<BTreeSet<String>, FrameError> {
    let count = r.u32()?;
    let mut names = BTreeSet::new();
    let mut last: Option<String> = None;
    for _ in 0..count {
        let len = r.u8()? as usize;
        let name = get_text(r, len)?;
        if !check(&name) {
            return Err(invalid(format!(
                "{what} {name:?} does not follow the rules"
            )));
        }
        if last.as_ref().is_some_and(|last| *last >= name) {
            return Err(invalid(format!("{what}s are not in ascending order")));
        }
        last = Some(name.clone());
        names.insert(name);
    }
    Ok(names)
}

fn get_runs_under(r: &mut Reader<'_>) -> Result<RunsUnder, FrameError> {
    let limits = Limits {
        fuel_per_call: r.u64()?,
        max_memory_bytes: r.u64()?,
        snapshot_fuel: r.u64()?,
    };
    let max_outstanding = if flag(r)? { Some(r.u32()?) } else { None };
    let kinds = get_names(r, |k| validate_effect_kind(k).is_ok(), "effect kind")?;
    let credentials = get_names(r, |c| validate_id(c).is_ok(), "credential")?;
    Ok(RunsUnder {
        limits,
        effects: Effects {
            kinds,
            credentials,
            max_outstanding,
        },
    })
}

fn get_settings(r: &mut Reader<'_>) -> Result<GuestSettings, FrameError> {
    let count = usize::from(r.u8()?);
    if count > MAX_SETTINGS {
        return Err(invalid(format!("{count} settings")));
    }
    let mut settings = BTreeMap::new();
    let mut last: Option<String> = None;
    for _ in 0..count {
        let len = usize::from(r.u8()?);
        let name = get_text(r, len)?;
        let len = usize::from(r.u16()?);
        let value = get_text(r, len)?;
        if last.as_ref().is_some_and(|last| *last >= name) {
            return Err(invalid("settings are not in ascending order"));
        }
        last = Some(name.clone());
        settings.insert(name, value);
    }
    settings
        .try_into()
        .map_err(|e: crate::guest_settings::InvalidSettings| invalid(e.to_string()))
}

fn get_guest_names(r: &mut Reader<'_>) -> Result<GuestNames, FrameError> {
    fn sized(r: &mut Reader<'_>) -> Result<String, FrameError> {
        let len = usize::from(r.u16()?);
        get_text(r, len)
    }
    fn maybe(r: &mut Reader<'_>) -> Result<Option<String>, FrameError> {
        Ok(if flag(r)? { Some(sized(r)?) } else { None })
    }
    let count = usize::from(r.u8()?);
    if count > crate::guest_names::MAX_NAMES {
        return Err(invalid(format!("{count} names")));
    }
    let mut names = BTreeMap::new();
    let mut last: Option<String> = None;
    for _ in 0..count {
        let len = usize::from(r.u8()?);
        let name = get_text(r, len)?;
        let to = if flag(r)? {
            Bound::Ask(Ask {
                kind: sized(r)?,
                target: maybe(r)?,
                credential: maybe(r)?,
            })
        } else {
            Bound::Read(sized(r)?)
        };
        if last.as_ref().is_some_and(|last| *last >= name) {
            return Err(invalid("names are not in ascending order"));
        }
        last = Some(name.clone());
        names.insert(name, Binding { to, from: None });
    }
    names
        .try_into()
        .map_err(|e: crate::guest_names::InvalidNames| invalid(e.to_string()))
}

fn get_input(r: &mut Reader<'_>) -> Result<Input, FrameError> {
    let len = r.u16()? as usize;
    let stream = get_text(r, len)?;
    let incarnation = r.u64()?;
    let offset = r.u64()?;
    let step_offset = r.u64()?;
    let timestamp_micros = r.u64()?;
    let key = if flag(r)? {
        let len = r.u32()? as usize;
        Some(r.bytes(len)?.to_vec())
    } else {
        None
    };
    let publisher = if flag(r)? {
        let len = r.u16()? as usize;
        Some(get_text(r, len)?)
    } else {
        None
    };
    let response = if flag(r)? {
        let len = r.u32()? as usize;
        match response::decode(r.bytes(len)?)? {
            response::Record::Response { epoch: 0, response } => Some(response),
            _ => {
                return Err(invalid(
                    "a step's response is not a response record at epoch 0",
                ));
            }
        }
    } else {
        None
    };
    let asker = if flag(r)? {
        let len = r.u16()? as usize;
        Some(get_text(r, len)?)
    } else {
        None
    };
    let len = r.u32()? as usize;
    let payload = r.bytes(len)?.to_vec();
    Ok(Input {
        stream,
        incarnation,
        offset,
        step_offset,
        timestamp_micros,
        key,
        payload,
        publisher,
        response,
        asker,
    })
}

fn get_step_answer(r: &mut Reader<'_>) -> Result<StepAnswer, FrameError> {
    let tag = r.u8()?;
    let step_fuel = r.u64()?;
    let outstanding = r.u64()?;
    let stepped = match tag {
        0 => {
            let count = r.u32()?;
            // Not allocated from the count, which the worker chose. A step
            // whose records would take more than one write is answered with
            // TooMuchOutput, so a frame that holds one is refused as soon as
            // its records pass that: an output costs more decoded than in a
            // frame, and this bounds what a frame can make the agent hold.
            let mut outputs = Vec::new();
            let mut bytes = 0u64;
            for _ in 0..count {
                let emit = get_emit(r)?;
                bytes += emit_bytes(&emit);
                if bytes > MAX_WRITE_BYTES as u64 {
                    return Err(invalid(format!(
                        "the step's records take more than the {MAX_WRITE_BYTES} bytes of one write"
                    )));
                }
                outputs.push(emit);
            }
            Stepped::Outputs(outputs)
        }
        1 => {
            let code = r.u32()?;
            let detail = text(r.rest().to_vec())?;
            Stepped::Rejected { code, detail }
        }
        other => return Err(invalid(format!("unknown step answer tag {other}"))),
    };
    Ok(StepAnswer {
        stepped,
        step_fuel,
        outstanding,
    })
}

fn get_emit(r: &mut Reader<'_>) -> Result<Emit, FrameError> {
    match r.u8()? {
        0 => {
            let len = r.u8()? as usize;
            let name = get_text(r, len)?;
            if validate_name(&name).is_err() {
                return Err(invalid(format!(
                    "output name {name:?} does not follow the rules"
                )));
            }
            let key = if flag(r)? {
                let len = r.u32()? as usize;
                Some(r.bytes(len)?.to_vec())
            } else {
                None
            };
            let len = r.u32()? as usize;
            let payload = r.bytes(len)?.to_vec();
            Ok(Emit::Record(Output { name, key, payload }))
        }
        1 => {
            let len = r.u8()? as usize;
            let kind = get_text(r, len)?;
            let len = r.u8()? as usize;
            let credential = match len {
                0 => None,
                len => Some(get_text(r, len)?),
            };
            let held = flag(r)?;
            let len = r.u8()? as usize;
            let target = match len {
                0 => None,
                len => Some(get_text(r, len)?),
            };
            let len = r.u8()? as usize;
            let key = match len {
                0 => None,
                len => Some(get_text(r, len)?),
            };
            let len = r.u32()? as usize;
            let body = r.bytes(len)?.to_vec();
            let requested = Requested {
                kind: &kind,
                credential: credential.as_deref(),
                body: &body,
                held,
                target: target.as_deref(),
                key: key.as_deref(),
            };
            if validate_request(&requested).is_err() {
                return Err(invalid(
                    "an effect request's kind or credential does not follow the rules",
                ));
            }
            Ok(Emit::Request(Request {
                kind,
                credential,
                body,
                held,
                target,
                key,
            }))
        }
        other => Err(invalid(format!("unknown output tag {other}"))),
    }
}

fn get_strings(r: &mut Reader<'_>) -> Result<Vec<String>, FrameError> {
    let count = r.u32()?;
    if count as usize > MAX_NAMES {
        return Err(invalid(format!(
            "a list of {count} names, more than {MAX_NAMES}"
        )));
    }
    let mut strings = Vec::new();
    for _ in 0..count {
        let len = r.u32()? as usize;
        strings.push(get_text(r, len)?);
    }
    Ok(strings)
}

fn get_load_error(r: &mut Reader<'_>) -> Result<LoadError, FrameError> {
    let rest = |r: &mut Reader<'_>| text(r.rest().to_vec());
    Ok(match r.u8()? {
        0 => LoadError::Invalid(rest(r)?),
        1 => LoadError::TooMuchCode(match r.u8()? {
            0 => CodeError::Module(rest(r)?),
            1 => CodeError::Bytes(r.u64()?),
            2 => CodeError::Functions(r.u64()?),
            3 => CodeError::Locals(r.u64()?),
            4 => CodeError::Nesting(r.u64()?),
            other => return Err(invalid(format!("unknown code error tag {other}"))),
        }),
        2 => LoadError::Imports(get_strings(r)?),
        3 => LoadError::Contract01,
        4 => LoadError::UnknownContract(get_strings(r)?),
        5 => LoadError::NotAWorkload(get_strings(r)?),
        6 => LoadError::Instantiate(rest(r)?),
        7 => LoadError::Settings(rest(r)?),
        8 => LoadError::TakesNoSettings(rest(r)?),
        9 => LoadError::TakesNoNames(rest(r)?),
        10 => LoadError::NeedsNames(rest(r)?),
        11 => LoadError::CompileTimeout(r.u64()?),
        other => return Err(invalid(format!("unknown load error tag {other}"))),
    })
}

/// A frame under construction, with room for its header at the front.
struct Writer(Vec<u8>);

impl Writer {
    fn new() -> Writer {
        Writer(vec![0; HEADER_BYTES])
    }

    fn u8(&mut self, v: u8) {
        self.0.push(v);
    }

    fn u16(&mut self, v: u16) {
        self.0.extend(v.to_be_bytes());
    }

    fn u32(&mut self, v: u32) {
        self.0.extend(v.to_be_bytes());
    }

    fn u64(&mut self, v: u64) {
        self.0.extend(v.to_be_bytes());
    }

    fn raw(&mut self, bytes: &[u8]) {
        self.0.extend(bytes);
    }

    fn flag(&mut self, v: bool) {
        self.u8(u8::from(v));
    }

    /// Bytes with a length of `N` bytes in front, refused if they do not fit.
    fn sized<const N: usize>(&mut self, bytes: &[u8]) -> Result<(), FrameError> {
        let len = bytes.len() as u64;
        if N < 8 && len >= 1 << (8 * N) {
            return Err(invalid(format!("{len} bytes do not fit a {N}-byte length")));
        }
        self.0.extend(&len.to_be_bytes()[8 - N..]);
        self.raw(bytes);
        Ok(())
    }

    fn label(&mut self, label: &str) -> Result<(), FrameError> {
        check_label(label)?;
        self.sized::<1>(label.as_bytes())
    }

    fn module(&mut self, module: &str) -> Result<(), FrameError> {
        check_module(module)?;
        self.sized::<1>(module.as_bytes())
    }

    fn names(
        &mut self,
        names: &BTreeSet<String>,
        check: impl Fn(&str) -> bool,
        what: &str,
    ) -> Result<(), FrameError> {
        let count = u32::try_from(names.len()).map_err(|_| invalid(format!("too many {what}s")))?;
        self.u32(count);
        for name in names {
            if !check(name) {
                return Err(invalid(format!(
                    "{what} {name:?} does not follow the rules"
                )));
            }
            self.sized::<1>(name.as_bytes())?;
        }
        Ok(())
    }

    fn runs_under(&mut self, under: &RunsUnder) -> Result<(), FrameError> {
        let start = self.0.len();
        self.u64(under.limits.fuel_per_call);
        self.u64(under.limits.max_memory_bytes);
        self.u64(under.limits.snapshot_fuel);
        let effects = &under.effects;
        self.flag(effects.max_outstanding.is_some());
        if let Some(bound) = effects.max_outstanding {
            self.u32(bound);
        }
        self.names(
            &effects.kinds,
            |k| validate_effect_kind(k).is_ok(),
            "effect kind",
        )?;
        self.names(
            &effects.credentials,
            |c| validate_id(c).is_ok(),
            "credential",
        )?;
        if self.0.len() - start > MAX_RUNS_UNDER_BYTES {
            return Err(invalid("a spec's limits and effects do not fit in a frame"));
        }
        Ok(())
    }

    fn settings(&mut self, settings: &GuestSettings) -> Result<(), FrameError> {
        self.u8(u8::try_from(settings.len()).map_err(|_| invalid("too many settings"))?);
        for (name, value) in settings.iter() {
            self.sized::<1>(name.as_bytes())?;
            self.sized::<2>(value.as_bytes())?;
        }
        Ok(())
    }

    fn guest_names(&mut self, names: &GuestNames) -> Result<(), FrameError> {
        fn maybe(w: &mut Writer, text: Option<&String>) -> Result<(), FrameError> {
            w.flag(text.is_some());
            text.map_or(Ok(()), |text| w.sized::<2>(text.as_bytes()))
        }
        self.u8(u8::try_from(names.len()).map_err(|_| invalid("too many names"))?);
        for (name, binding) in names.iter() {
            self.sized::<1>(name.as_bytes())?;
            match &binding.to {
                Bound::Read(stream) => {
                    self.flag(false);
                    self.sized::<2>(stream.as_bytes())?;
                }
                Bound::Ask(ask) => {
                    self.flag(true);
                    self.sized::<2>(ask.kind.as_bytes())?;
                    maybe(self, ask.target.as_ref())?;
                    maybe(self, ask.credential.as_ref())?;
                }
            }
        }
        Ok(())
    }

    fn input(&mut self, input: &Input) -> Result<(), FrameError> {
        self.sized::<2>(input.stream.as_bytes())?;
        self.u64(input.incarnation);
        self.u64(input.offset);
        self.u64(input.step_offset);
        self.u64(input.timestamp_micros);
        self.flag(input.key.is_some());
        if let Some(key) = &input.key {
            self.sized::<4>(key)?;
        }
        self.flag(input.publisher.is_some());
        if let Some(publisher) = &input.publisher {
            self.sized::<2>(publisher.as_bytes())?;
        }
        self.flag(input.response.is_some());
        if let Some(response) = &input.response {
            self.sized::<4>(&response::encode(0, response))?;
        }
        self.flag(input.asker.is_some());
        if let Some(asker) = &input.asker {
            self.sized::<2>(asker.as_bytes())?;
        }
        self.sized::<4>(&input.payload)
    }

    fn step_answer(&mut self, step: &StepAnswer) -> Result<(), FrameError> {
        let tag = match step.stepped {
            Stepped::Outputs(_) => 0,
            Stepped::Rejected { .. } => 1,
        };
        self.u8(tag);
        self.u64(step.step_fuel);
        self.u64(step.outstanding);
        match &step.stepped {
            Stepped::Outputs(outputs) => {
                let count =
                    u32::try_from(outputs.len()).map_err(|_| invalid("too many outputs"))?;
                self.u32(count);
                for output in outputs {
                    self.emit(output)?;
                }
            }
            Stepped::Rejected { code, detail } => {
                self.u32(*code);
                self.raw(detail.as_bytes());
            }
        }
        Ok(())
    }

    fn emit(&mut self, output: &Emit) -> Result<(), FrameError> {
        match output {
            Emit::Record(o) => {
                if validate_name(&o.name).is_err() {
                    return Err(invalid(format!(
                        "output name {:?} does not follow the rules",
                        o.name
                    )));
                }
                self.u8(0);
                self.sized::<1>(o.name.as_bytes())?;
                self.flag(o.key.is_some());
                if let Some(key) = &o.key {
                    self.sized::<4>(key)?;
                }
                self.sized::<4>(&o.payload)
            }
            Emit::Request(r) => {
                let requested = Requested {
                    kind: &r.kind,
                    credential: r.credential.as_deref(),
                    body: &r.body,
                    held: r.held,
                    target: r.target.as_deref(),
                    key: r.key.as_deref(),
                };
                if validate_request(&requested).is_err() {
                    return Err(invalid(
                        "an effect request's kind or credential does not follow the rules",
                    ));
                }
                self.u8(1);
                self.sized::<1>(r.kind.as_bytes())?;
                self.sized::<1>(r.credential.as_deref().unwrap_or("").as_bytes())?;
                self.flag(r.held);
                self.sized::<1>(r.target.as_deref().unwrap_or("").as_bytes())?;
                self.sized::<1>(r.key.as_deref().unwrap_or("").as_bytes())?;
                self.sized::<4>(&r.body)
            }
        }
    }

    fn strings(&mut self, strings: &[String]) {
        let strings = &strings[..strings.len().min(MAX_NAMES)];
        self.u32(strings.len() as u32);
        for s in strings {
            self.u32(s.len() as u32);
            self.raw(s.as_bytes());
        }
    }

    fn load_error(&mut self, error: &LoadError) {
        match error {
            LoadError::Invalid(message) => {
                self.u8(0);
                self.raw(message.as_bytes());
            }
            LoadError::TooMuchCode(code) => {
                self.u8(1);
                match code {
                    CodeError::Module(message) => {
                        self.u8(0);
                        self.raw(message.as_bytes());
                    }
                    CodeError::Bytes(n) => {
                        self.u8(1);
                        self.u64(*n);
                    }
                    CodeError::Functions(n) => {
                        self.u8(2);
                        self.u64(*n);
                    }
                    CodeError::Locals(n) => {
                        self.u8(3);
                        self.u64(*n);
                    }
                    CodeError::Nesting(n) => {
                        self.u8(4);
                        self.u64(*n);
                    }
                }
            }
            LoadError::Imports(names) => {
                self.u8(2);
                self.strings(names);
            }
            LoadError::Contract01 => self.u8(3),
            LoadError::UnknownContract(names) => {
                self.u8(4);
                self.strings(names);
            }
            LoadError::NotAWorkload(names) => {
                self.u8(5);
                self.strings(names);
            }
            LoadError::Instantiate(message) => {
                self.u8(6);
                self.raw(message.as_bytes());
            }
            LoadError::Settings(message) => {
                self.u8(7);
                self.raw(message.as_bytes());
            }
            LoadError::TakesNoSettings(contract) => {
                self.u8(8);
                self.raw(contract.as_bytes());
            }
            LoadError::TakesNoNames(contract) => {
                self.u8(9);
                self.raw(contract.as_bytes());
            }
            LoadError::NeedsNames(contract) => {
                self.u8(10);
                self.raw(contract.as_bytes());
            }
            LoadError::CompileTimeout(ms) => {
                self.u8(11);
                self.u64(*ms);
            }
        }
    }
}

#[cfg(test)]
mod tests;
