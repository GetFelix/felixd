//! The pieces a driver process takes from felixd ([docs/driver-workloads.md]).
//!
//! A driver carries out on one host what the log asks for, such as running a
//! VM, and reports what it sees. It is its own process, not a Wasm workload,
//! and links this crate with a Felix client of its own.
//!
//! [docs/driver-workloads.md]: https://github.com/GetFelix/felixd/blob/main/docs/driver-workloads.md

pub mod actions;
pub mod claim;

/// The lease cache of resource claims, keyed by the resource.
pub const DRIVER_LEASES: &str = "driver-leases";
/// The last epoch handed out for each resource: a resource claim's fencing
/// token.
pub const DRIVER_EPOCHS: &str = "driver-epochs";
/// The lease cache of host claims, keyed by `<host>.<plugin>`. Its lease
/// tokens write the host's action log and events.
pub const DRIVER_HOSTS: &str = "driver-hosts";
/// The last epoch handed out for each host claim.
pub const DRIVER_HOST_EPOCHS: &str = "driver-host-epochs";
