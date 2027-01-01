//! The wasmtime host that runs a workload component.
//!
//! A [`Runtime`] loads a component of workload contract 0.8, 0.7, 0.6, 0.5, 0.4, 0.3 or 0.2
//! (`docs/contract.md`) into a [`Workload`] with no imports, NaN
//! canonicalization, a fuel limit on every call and a memory cap. A workload
//! that traps, runs out of fuel, returns `poison` or breaks the contract is
//! marked failed and never called again.

mod bindings;
mod limiter;
mod runtime;
pub mod worker;
mod workload;

pub use felixd_core::response::{Outcome, Response};
pub use felixd_core::spec::{Effects, Limits, RunsUnder};
pub use felixd_core::workload::{
    Emit, Failure, FailureKind, LoadError, Output, Request, Stepped, WorkloadError,
};
pub use limiter::HostResource;
pub use runtime::{
    Compiled, DEFAULT_COMPILE_TIMEOUT, DETERMINISM_REVISION, Runtime, WASM_FEATURES,
    WASMTIME_VERSION, abi,
};
pub use workload::{Input, Workload};
