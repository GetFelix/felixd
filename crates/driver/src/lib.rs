//! The pieces a driver process takes from felixd ([docs/driver-workloads.md]).
//!
//! A driver carries out on one host what the log asks for, such as running a
//! VM, and reports what it sees. It is its own process, not a Wasm workload,
//! and links this crate with a Felix client of its own.
//!
//! [docs/driver-workloads.md]: https://github.com/GetFelix/felixd/blob/main/docs/driver-workloads.md

pub mod actions;
pub mod claim;
pub mod desired;
pub mod observed;
pub mod reconcile;

/// The caches drivers use, with their meanings: [`DRIVER_LEASES`] and
/// [`DRIVER_EPOCHS`] for resource claims, [`DRIVER_HOSTS`] and
/// [`DRIVER_HOST_EPOCHS`] for host claims, and [`OBSERVED`].
pub use felixd_core::names::{
    DESIRED, DRIVER_EPOCHS, DRIVER_HOST_EPOCHS, DRIVER_HOSTS, DRIVER_LEASES, OBSERVED,
};
