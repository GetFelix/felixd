//! Helpers shared by tests. Not part of the shipped binary.
//!
//! [`padded`] makes a module larger without changing what it does.
//! [`workload`] builds an example workload from `workloads/` into a component,
//! so a test runs the real thing instead of a stand-in. [`workload_with`]
//! builds it with cargo features, for a workload that has variants.
//! [`component`] wraps a core module the way both do, for the release build.
//! [`contract_01_component`] is a workload of the old contract, which the host
//! refuses, and [`newer_contract_component`] one of a version it does not know.

mod contract01;
mod workloads;

pub use contract01::{contract_01_component, newer_contract_component};
pub use workloads::{component, padded, workload, workload_with};
