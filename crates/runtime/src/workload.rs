use felixd_core::output::{Requested, validate_name, validate_request};
use felixd_core::response::Response;
use felixd_core::snapshot::{MAX_CHUNK_BYTES, MAX_CHUNKS};
use thiserror::Error;
use wasmtime::{Store, Trap};

use crate::bindings::Guest;
use crate::limiter::{HostLimits, HostResource};
use crate::{Effects, Limits, RunsUnder};

/// A loaded workload. Calls take `&mut self`, so they never overlap.
pub struct Workload {
    store: Store<HostLimits>,
    guest: Guest,
    limits: Limits,
    effects: Effects,
    /// Effect requests asked for, not held, and not yet answered by a
    /// response this workload has stepped (#71).
    outstanding: u64,
    /// The fuel the last step that returned spent.
    step_fuel: u64,
    failure: Option<Failure>,
}

/// One input record and where it sits in the input. Every field comes from
/// the input stream and the spec, so a replay passes the same values.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Input<'a> {
    /// The input stream's name, as the spec records it.
    pub stream: &'a str,
    /// The incarnation the name resolved to. 0 until specs record it.
    pub incarnation: u64,
    pub offset: u64,
    /// The broker's append time, in microseconds since the Unix epoch.
    pub timestamp_micros: u64,
    /// The key the record was addressed with, when it is another workload's
    /// output.
    pub key: Option<&'a [u8]>,
    pub payload: &'a [u8],
    /// The principal the broker authenticated the record's publisher as, when
    /// it recorded one. Always `None` for another workload's output. Only a
    /// contract 0.3 workload sees it.
    pub publisher: Option<&'a str>,
    /// The answer to one of the workload's effect requests, read from its
    /// response stream (#71). When set, the step is given this response and
    /// not `key`, `payload` or `publisher`.
    pub response: Option<&'a Response>,
}

/// A record for a named output.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Output {
    /// Valid by [`validate_name`].
    pub name: String,
    pub key: Option<Vec<u8>>,
    pub payload: Vec<u8>,
}

impl Output {
    /// An output under the default name with no key.
    pub fn unnamed(payload: Vec<u8>) -> Output {
        Output {
            name: felixd_core::output::DEFAULT_NAME.to_owned(),
            key: None,
            payload,
        }
    }
}

/// A request for an effect (#71), of a kind and naming a credential the
/// spec binds.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Request {
    /// A versioned interface, valid by
    /// [`felixd_core::output::validate_effect_kind`].
    pub kind: String,
    pub credential: Option<String>,
    pub body: Vec<u8>,
    /// Asked for at the spec's bound on outstanding requests, so it is
    /// written held: never performed, and answered `held`.
    pub held: bool,
}

/// One of a step's outputs: a record, or a request for an effect.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Emit {
    Record(Output),
    Request(Request),
}

impl From<Output> for Emit {
    fn from(output: Output) -> Emit {
        Emit::Record(output)
    }
}

impl Emit {
    /// The record, unless this is a request.
    pub fn record(&self) -> Option<&Output> {
        match self {
            Emit::Record(output) => Some(output),
            Emit::Request(_) => None,
        }
    }
}

/// What one step produced.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Stepped {
    /// The outputs, in order.
    Outputs(Vec<Emit>),
    /// The workload rejected the input and carries on.
    Rejected { code: u32, detail: String },
}

/// Why a workload was stopped.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Failure {
    pub kind: FailureKind,
    pub message: String,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FailureKind {
    OutOfFuel,
    Trap,
    /// The guest overflowed its stack. How deep a stack goes depends on the
    /// build and the instruction set, so it is the one trap that can depend
    /// on the host (design.md, Trap classes).
    StackOverflow,
    /// The workload returned `poison`.
    Poison,
    /// The workload returned something the contract does not allow, such
    /// as an invalid output name, an effect request or a chunk too large.
    Contract,
    /// The host could not give memory the caps allowed ([`HostResource`]).
    /// It says nothing about the input: this node later, or another node,
    /// may get past the same call. The instance cannot be entered again.
    Host,
}

#[derive(Debug, Error)]
pub enum WorkloadError {
    /// This call failed the workload, or an earlier one did. The failure is
    /// deterministic, so running it again elsewhere would fail the same way,
    /// except a [`FailureKind::StackOverflow`] or [`FailureKind::Host`].
    #[error("workload failed: {}", .0.message)]
    Failed(Failure),
    /// A snapshot ran out of `limits.snapshot_fuel`. The workload has not
    /// failed and nothing was taken, but the trap leaves this instance
    /// unusable: the caller drops it and resumes from the last snapshot.
    #[error("snapshot ran out of fuel")]
    SnapshotOutOfFuel,
}

/// What a call produced, when the guest did not trap.
pub(crate) type Called<T> = Result<T, Failure>;

fn broke(message: impl Into<String>) -> Failure {
    Failure {
        kind: FailureKind::Contract,
        message: message.into(),
    }
}

impl Workload {
    pub(crate) fn new(store: Store<HostLimits>, guest: Guest, limits: Limits) -> Workload {
        Workload {
            store,
            guest,
            limits,
            effects: Effects::default(),
            outstanding: 0,
            step_fuel: 0,
            failure: None,
        }
    }

    /// Binds the effect kinds and credentials later steps may ask for, as
    /// the spec they run under records them.
    pub fn set_effects(&mut self, effects: Effects) {
        self.effects = effects;
    }

    /// Runs later calls under a spec's limits and effects, as
    /// [`Workload::set_limits`] and [`Workload::set_effects`].
    pub fn run_under(&mut self, under: &RunsUnder) {
        self.set_limits(under.limits);
        self.set_effects(under.effects.clone());
    }

    /// Runs later calls under `limits`, for a replay that crosses a spec
    /// change. Memory already grown stays; only growth past it is refused.
    pub fn set_limits(&mut self, limits: Limits) {
        *self.store.data_mut() = crate::runtime::store_limits(limits);
        self.limits = limits;
    }

    /// The limits later calls run under.
    pub fn limits(&self) -> Limits {
        self.limits
    }

    /// The effect kinds and credentials later steps may ask for.
    pub fn effects(&self) -> &Effects {
        &self.effects
    }

    /// The effect requests outstanding: asked for, not held, and not yet
    /// answered by a response this workload has stepped (#71). A snapshot
    /// records it, so a restore can carry it on.
    pub fn outstanding(&self) -> u64 {
        self.outstanding
    }

    /// Carries on the count of outstanding requests a snapshot recorded,
    /// after [`Workload::restore`], or from the instance an upgrade
    /// replaces.
    pub fn set_outstanding(&mut self, outstanding: u64) {
        self.outstanding = outstanding;
    }

    /// The reason the workload was stopped, if it was.
    pub fn failure(&self) -> Option<&Failure> {
        self.failure.as_ref()
    }

    /// The fuel the last [`Workload::step`] that returned spent, rejected or
    /// not. Fuel is counted per Wasm instruction, so the same input spends
    /// the same fuel on every node and every instruction set (#63).
    pub fn step_fuel(&self) -> u64 {
        self.step_fuel
    }

    /// Handles one input record. A rejection leaves the workload running;
    /// `poison`, a trap, running out of fuel or a result that breaks the
    /// contract fails it.
    ///
    /// A response the step is given answers an outstanding request, unless
    /// it answers a held one. Each request the step asks for is outstanding,
    /// or held when the spec's bound is reached (#71).
    pub fn step(&mut self, input: Input<'_>) -> Result<Stepped, WorkloadError> {
        let fuel = self.limits.fuel_per_call;
        // Taken for the call, which borrows the workload, and put back.
        let effects = std::mem::take(&mut self.effects);
        let result = self.attempt(fuel, |guest, store| {
            Ok(stepped_from(guest.step(store, &input)?, &effects))
        });
        let bound = effects.max_outstanding;
        self.effects = effects;
        let mut stepped = result.map_err(|failure| self.fail(failure))?;
        self.step_fuel = fuel - self.store.get_fuel().expect("fuel is enabled");
        if input
            .response
            .is_some_and(|response| response.outcome.answers_outstanding())
        {
            self.outstanding = self.outstanding.saturating_sub(1);
        }
        self.outstanding = hold(&mut stepped, self.outstanding, bound);
        Ok(stepped)
    }

    /// The state, as the chunks `snapshot` and `snapshot-chunk` return. The
    /// calls share one allowance of `limits.snapshot_fuel`. Running out of it
    /// is [`WorkloadError::SnapshotOutOfFuel`], not a failure of the workload.
    pub fn snapshot(&mut self) -> Result<Vec<Vec<u8>>, WorkloadError> {
        let fuel = self.limits.snapshot_fuel;
        let result = self.attempt(fuel, |guest, store| {
            let count = guest.snapshot(&mut *store)?;
            if count > MAX_CHUNKS {
                return Ok(Err(broke(format!(
                    "the snapshot has {count} chunks, more than the {MAX_CHUNKS} allowed"
                ))));
            }
            let mut chunks = Vec::with_capacity(count as usize);
            for index in 0..count {
                let chunk = guest.snapshot_chunk(&mut *store, index)?;
                if chunk.len() > MAX_CHUNK_BYTES {
                    return Ok(Err(broke(format!(
                        "snapshot chunk {index} is {} bytes, more than the {MAX_CHUNK_BYTES} allowed",
                        chunk.len()
                    ))));
                }
                chunks.push(chunk);
            }
            Ok(Ok(chunks))
        });
        match result {
            Err(failure) if failure.kind == FailureKind::OutOfFuel => {
                Err(WorkloadError::SnapshotOutOfFuel)
            }
            result => result.map_err(|failure| self.fail(failure)),
        }
    }

    /// Restores `chunks`, from [`Workload::snapshot`], into this instance,
    /// which must be fresh. The calls share one allowance of
    /// `limits.snapshot_fuel`.
    pub fn restore(&mut self, chunks: &[&[u8]]) -> Result<(), WorkloadError> {
        let count = match u32::try_from(chunks.len()) {
            Ok(count) if count <= MAX_CHUNKS => count,
            _ => return Err(self.fail(broke("a snapshot has too many chunks to restore"))),
        };
        let fuel = self.limits.snapshot_fuel;
        self.call(fuel, |guest, store| {
            guest.restore(&mut *store, count)?;
            for (index, chunk) in (0..count).zip(chunks) {
                guest.restore_chunk(&mut *store, index, chunk)?;
            }
            Ok(Ok(()))
        })
    }

    /// The state as JSON.
    pub fn inspect(&mut self) -> Result<String, WorkloadError> {
        let fuel = self.limits.fuel_per_call;
        self.call(fuel, |guest, store| Ok(Ok(guest.inspect(store)?)))
    }

    fn fail(&mut self, failure: Failure) -> WorkloadError {
        self.failure = Some(failure.clone());
        WorkloadError::Failed(failure)
    }

    fn call<T>(
        &mut self,
        fuel: u64,
        f: impl FnOnce(&Guest, &mut Store<HostLimits>) -> wasmtime::Result<Called<T>>,
    ) -> Result<T, WorkloadError> {
        self.attempt(fuel, f).map_err(|failure| self.fail(failure))
    }

    /// Runs one guest call and returns how it failed without recording it.
    fn attempt<T>(
        &mut self,
        fuel: u64,
        f: impl FnOnce(&Guest, &mut Store<HostLimits>) -> wasmtime::Result<Called<T>>,
    ) -> Called<T> {
        if let Some(failure) = &self.failure {
            return Err(failure.clone());
        }
        self.store.set_fuel(fuel).expect("fuel is enabled");
        match f(&self.guest, &mut self.store) {
            Ok(Ok(value)) => Ok(value),
            Ok(Err(failure)) => Err(failure),
            Err(error) => {
                let trap = error.downcast_ref::<Trap>();
                let kind = match trap {
                    Some(Trap::OutOfFuel) => FailureKind::OutOfFuel,
                    Some(Trap::StackOverflow) => FailureKind::StackOverflow,
                    _ if error.is::<HostResource>() => FailureKind::Host,
                    _ => FailureKind::Trap,
                };
                // A trap's own text is one line; the full error adds a backtrace.
                let message = match trap {
                    Some(trap) => trap.to_string(),
                    None => format!("{error:#}"),
                };
                Err(Failure { kind, message })
            }
        }
    }
}

/// Marks the requests in `stepped` asked for while `outstanding` requests
/// were outstanding and `bound` reached as held, in order, and returns how
/// many are outstanding after it.
fn hold(stepped: &mut Stepped, mut outstanding: u64, bound: Option<u32>) -> u64 {
    let Stepped::Outputs(outputs) = stepped else {
        return outstanding;
    };
    for output in outputs {
        if let Emit::Request(request) = output {
            if bound.is_some_and(|bound| outstanding >= u64::from(bound)) {
                request.held = true;
            } else {
                outstanding += 1;
            }
        }
    }
    outstanding
}

/// What a guest returned from `step`, in the host's own types so both
/// contract versions share the checks below.
pub(crate) enum Emitted {
    Record {
        name: String,
        key: Option<Vec<u8>>,
        payload: Vec<u8>,
    },
    Request {
        kind: String,
        credential: Option<String>,
        body: Vec<u8>,
    },
}

pub(crate) enum Refused {
    Reject { code: u32, detail: String },
    Poison(String),
}

pub(crate) fn stepped_from(
    stepped: Result<Vec<Emitted>, Refused>,
    effects: &Effects,
) -> Called<Stepped> {
    let outputs = match stepped {
        Ok(outputs) => outputs,
        Err(Refused::Reject { code, detail }) => return Ok(Stepped::Rejected { code, detail }),
        Err(Refused::Poison(reason)) => {
            return Err(Failure {
                kind: FailureKind::Poison,
                message: format!("poison: {reason}"),
            });
        }
    };
    let mut checked = Vec::with_capacity(outputs.len());
    for (index, output) in outputs.into_iter().enumerate() {
        match output {
            Emitted::Record { name, key, payload } => {
                if validate_name(&name).is_err() {
                    return Err(broke(format!(
                        "output {index} has the name {name:?}, which is not 1 to 64 characters of a-z, 0-9 and '-'"
                    )));
                }
                checked.push(Emit::Record(Output { name, key, payload }));
            }
            Emitted::Request {
                kind,
                credential,
                body,
            } => {
                let requested = Requested {
                    kind: &kind,
                    credential: credential.as_deref(),
                    body: &body,
                    held: false,
                };
                if let Err(invalid) = validate_request(&requested) {
                    return Err(broke(format!(
                        "output {index} is an effect request: {invalid}"
                    )));
                }
                if !effects.kinds.contains(&kind) {
                    return Err(broke(format!(
                        "output {index} requests a {kind} effect, which the spec does not bind"
                    )));
                }
                if let Some(credential) = credential.as_deref()
                    && !effects.credentials.contains(credential)
                {
                    return Err(broke(format!(
                        "output {index} names the credential {credential}, which the spec does not bind"
                    )));
                }
                checked.push(Emit::Request(Request {
                    kind,
                    credential,
                    body,
                    held: false,
                }));
            }
        }
    }
    Ok(Stepped::Outputs(checked))
}
