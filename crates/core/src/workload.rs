//! What running a workload produces: a step's outputs, why a workload or a
//! call failed, and why a module does not load. The runtime returns these,
//! and the frames a worker process answers with ([`crate::worker`]) carry
//! them, so both sides share one definition.

use thiserror::Error;

use crate::module::CodeError;

/// A record for a named output.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Output {
    /// Valid by [`crate::output::validate_name`].
    pub name: String,
    pub key: Option<Vec<u8>>,
    pub payload: Vec<u8>,
}

impl Output {
    /// An output under the default name with no key.
    pub fn unnamed(payload: Vec<u8>) -> Output {
        Output {
            name: crate::output::DEFAULT_NAME.to_owned(),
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
    /// [`crate::output::validate_effect_kind`].
    pub kind: String,
    pub credential: Option<String>,
    pub body: Vec<u8>,
    /// Asked for at the spec's bound on outstanding requests, so it is
    /// written held: never performed, and answered `held`.
    pub held: bool,
    /// What the call acts on, valid by
    /// [`crate::output::validate_request_target`]. Contract 0.4.
    pub target: Option<String>,
    /// What the target deduplicates on in place of the effect id, valid by
    /// [`crate::output::validate_request_key`]. Contract 0.4.
    pub key: Option<String>,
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
    /// The host could not give memory the caps allowed (the runtime's
    /// `HostResource`). It says nothing about the input: this node later, or
    /// another node, may get past the same call. The instance cannot be
    /// entered again.
    Host,
}

#[derive(Clone, Debug, PartialEq, Eq, Error)]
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

/// Why a component could not be loaded.
#[derive(Clone, Debug, PartialEq, Eq, Error)]
pub enum LoadError {
    #[error("the module is not a valid component: {0}")]
    Invalid(String),
    /// The module holds more code than the compiler is given, by one of the
    /// bounds in [`crate::module`]. Every node refuses it alike.
    #[error("the module is not compiled: {0}")]
    TooMuchCode(CodeError),
    /// A workload gets nothing from the host, not even a clock or randomness.
    #[error("the component imports {}, but workloads may import nothing", .0.join(", "))]
    Imports(Vec<String>),
    /// The component is a workload of the 0.1 contract, which this build
    /// does not run. It needs a rebuild, not a retry.
    #[error("the component is built against felixd:workload@0.1.0, rebuild it against 0.6")]
    Contract01,
    /// A workload of a contract version newer than this build knows. Another
    /// node may run it, so it needs a newer felixd, not a rebuild.
    #[error(
        "the component is built against a workload contract this build does not know ({}); \
         upgrade felixd, which runs 0.8, 0.7, 0.6, 0.5, 0.4, 0.3 and 0.2",
        .0.join(", ")
    )]
    UnknownContract(Vec<String>),
    #[error(
        "the component does not export the step and state interfaces of felixd:workload@0.8.0, \
         0.7.0, 0.6.0, 0.5.0, 0.4.0, 0.3.0 or 0.2.0; it exports {}",
        found(.0)
    )]
    NotAWorkload(Vec<String>),
    #[error("the component does not implement the workload world: {0}")]
    Instantiate(String),
    /// The guest refused the settings its spec gives it, for this reason.
    /// Every node gives it the same ones, so every node is refused.
    #[error("the workload does not take its settings: {0}")]
    Settings(String),
    /// The spec gives settings to a module whose contract has none, so they
    /// would be ignored.
    #[error(
        "the spec has settings, and the module is on workload contract {0}, which takes none; \
         rebuild it against 0.6"
    )]
    TakesNoSettings(String),
    /// The spec gives names to a module whose contract has none, so it would
    /// ask for effects past them (#454).
    #[error(
        "the spec has names, and the module is on workload contract {0}, which takes none; \
         rebuild it against 0.6"
    )]
    TakesNoNames(String),
    /// The module reads and asks by name, and the spec has none (#454).
    #[error(
        "the module is on workload contract {0}, which reads its streams and asks for effects by \
         name, and the spec has no names"
    )]
    NeedsNames(String),
    /// Compiling the module exceeded the runtime's wall-clock ceiling, in
    /// milliseconds (#381).
    #[error("the module took longer than {0} ms to compile")]
    CompileTimeout(u64),
}

fn found(exports: &[String]) -> String {
    if exports.is_empty() {
        "nothing".to_owned()
    } else {
        exports.join(", ")
    }
}

/// Marks the requests in `stepped` asked for while `outstanding` requests
/// were outstanding and `bound` reached as held, in order, and returns how
/// many are outstanding after it. A request for the workload's alarm is
/// never held and is not outstanding ([`crate::alarm`]).
pub fn hold(stepped: &mut Stepped, mut outstanding: u64, bound: Option<u32>) -> u64 {
    let Stepped::Outputs(outputs) = stepped else {
        return outstanding;
    };
    for output in outputs {
        if let Emit::Request(request) = output {
            if request.kind == crate::alarm::KIND {
                continue;
            }
            if bound.is_some_and(|bound| outstanding >= u64::from(bound)) {
                request.held = true;
            } else {
                outstanding += 1;
            }
        }
    }
    outstanding
}
