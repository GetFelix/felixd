//! Record formats, key and stream names, lease rules and the resume fold.
//! Does no I/O.
//!
//! - [`admission`]: requests on `sys.intake` and admission's decisions.
//! - [`calls`]: calls to a workload and the answers that belong to them.
//! - [`names`]: the caches and streams felixd uses, and how a workload id maps
//!   to its streams.
//! - [`grants`]: the Felix grants each felixd role holds.
//! - [`output`] and [`snapshot`]: the records on output and snapshot streams.
//! - [`spec`], [`lease`] and [`node`]: the values in the `workloads`, `leases`,
//!   `nodes` and `drains` caches.
//! - [`class`]: error classes and what an operator has to fix.
//! - [`placement`]: which free workloads a node claims.
//! - [`guest_names`]: the names a spec gives its workload's module, and what
//!   each is bound to.
//! - [`guest_settings`]: the settings a spec gives its workload's module.
//! - [`labels`]: node labels and the labels a spec asks for.
//! - [`schedule`]: the scheduler workload's inputs, assignments and fold.
//! - [`module`]: how a module is identified and which snapshot layouts it
//!   declares.
//! - [`merge`]: the merge log of a workload with several inputs.
//! - [`intensity`]: whether a takeover is past the spec's restart intensity.
//! - [`resume`]: where a new owner picks a workload up.
//! - [`replay`]: where a replay starts and stops.
//! - [`check`]: what is wrong with an output stream, against a replay.
//! - [`status`]: what `felixd ps` says about a workload, from its records.
//! - [`trim`]: where history may be trimmed, by the last snapshots kept.
//! - [`readers`]: how far a stream several workloads read may be deleted.
//! - [`workload`]: what a step produces, and why a workload or a module
//!   fails.
//! - [`worker`]: the frames between the agent and a worker process.
//! - [`web`]: the kinds that call the web, and their requests and answers.

pub mod admission;
pub mod alarm;
pub mod calls;
pub mod check;
pub mod class;
pub mod dead;
pub mod gaps;
pub mod grants;
pub mod guest_names;
pub mod guest_settings;
pub mod intensity;
pub mod keyed;
pub mod labels;
pub mod lease;
pub mod merge;
pub mod module;
pub mod names;
pub mod node;
pub mod output;
pub mod placement;
pub mod readers;
pub mod replay;
pub mod response;
pub mod resume;
pub mod revocations;
pub mod rules;
pub mod schedule;
pub mod seed;
pub mod service;
pub mod snapshot;
pub mod spec;
pub mod status;
pub mod trim;
pub mod views;
pub mod web;
pub mod whatif;
pub mod worker;
pub mod workload;

mod codec;

pub use codec::{DecodeError, MAX_WRITE_BYTES};
