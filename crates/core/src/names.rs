//! Cache and stream names. Every name felixd uses is built here.

/// Cache of workload specs, keyed by workload id.
pub const WORKLOADS: &str = "workloads";
/// Cache of leases, keyed by workload id, with a TTL.
pub const LEASES: &str = "leases";
/// Cache of the last lease epoch handed out for each workload, keyed by
/// workload id. No TTL, so an epoch outlives the lease that used it.
pub const EPOCHS: &str = "epochs";
/// Cache of live nodes, keyed by node id, with a TTL.
pub const NODES: &str = "nodes";
/// Cache of module bytes, keyed by the module's sha256 in hex.
pub const MODULES: &str = "modules";
/// Cache of the chunks of modules stored in chunks, keyed by their keyed
/// address under the namespace's secret ([`crate::keyed`], #77).
pub const CHUNKS: &str = "chunks";
/// Cache of the namespace's secrets. Only the node and submitter roles read
/// it. Holds the chunk secret under [`CHUNK_SECRET`].
pub const SECRETS: &str = "secrets";
/// The key of the chunk secret in [`SECRETS`].
pub const CHUNK_SECRET: &str = "chunks";
/// Cache of drain marks, keyed by node id. No TTL: a mark stays until an
/// operator lifts it.
pub const DRAINS: &str = "drains";
/// Cache of views: the latest keyed output of one name of each workload
/// whose spec asks for it, keyed by `<id>/<name>/<key>`, and each
/// view's cursor under `<id>/<name>` ([`crate::views`]).
pub const VIEWS: &str = "views";

/// The lease cache of drivers' resource claims, keyed by `<plugin>.<...>`
/// (docs/driver-workloads.md, felixd-driver).
pub const DRIVER_LEASES: &str = "driver-leases";
/// The last epoch handed out for each resource claim: its fencing token.
pub const DRIVER_EPOCHS: &str = "driver-epochs";
/// The lease cache of drivers' host claims, keyed by `<host>.<plugin>`. Its
/// lease tokens write the host's action log and events.
pub const DRIVER_HOSTS: &str = "driver-hosts";
/// The last epoch handed out for each host claim.
pub const DRIVER_HOST_EPOCHS: &str = "driver-host-epochs";
/// The cache of what drivers observe, one entry per resource under its
/// claim key, written with the resource claim's lease token.
pub const OBSERVED: &str = "observed";
/// The cache of what controllers want of each resource, one entry per
/// resource under its claim key, `<plugin>.<kind>.<id>`. A plugin's drivers
/// read its own keys there.
pub const DESIRED: &str = "desired";

/// Every cache felixd uses in a workload namespace, by name.
pub const CACHES: [&str; 15] = [
    WORKLOADS,
    LEASES,
    EPOCHS,
    NODES,
    MODULES,
    CHUNKS,
    SECRETS,
    DRAINS,
    VIEWS,
    DRIVER_LEASES,
    DRIVER_EPOCHS,
    DRIVER_HOSTS,
    DRIVER_HOST_EPOCHS,
    OBSERVED,
    DESIRED,
];

/// Streams named with this prefix live in the system namespace
/// ([`system_namespace`]), apart from workload streams, so a grant on every
/// stream of the workload namespace, which every node needs, reaches none of
/// them. Felix grants a stream by name or by whole namespace only.
pub const SYSTEM_PREFIX: &str = "sys.";

/// Stream of spec records: every version of every workload's spec.
pub const SPECS: &str = "sys.specs";
/// Stream of node facts: what each node says about itself while a scheduler
/// runs ([`crate::schedule`]).
pub const FACTS: &str = "sys.facts";

/// Stream of requests to run, change or stop workloads, which admission
/// decides ([`crate::admission`]).
pub const INTAKE: &str = "sys.intake";

/// Stream of the tenant's revocations in Felix, which the node holding
/// admission's lease copies from Felix's feed and admission reads
/// ([`crate::revocations`], #394).
pub const REVOCATIONS: &str = "sys.revocations";

/// Stream of copies of the tenant's Felix rules, which the node holding
/// admission's lease writes whenever they change, for admission to decide
/// what a requester may do ([`crate::rules`]).
pub const GRANTS: &str = "sys.grants";

/// The system streams as they were named before they moved to the system
/// namespace, where `felixd init` and the agent look for leftovers.
pub const LEGACY_SYSTEM_STREAMS: [&str; 3] = [SPECS, INTAKE, FACTS];

/// The id of the admission workload, which reads [`INTAKE`]. Its spec is the
/// only one written directly, by `felixd init`.
pub const ADMISSION: &str = "admission";

/// The id of the scheduler workload, whose outputs are placement
/// assignments. It reads [`SPECS`] and [`FACTS`].
pub const SCHEDULER: &str = "scheduler";

/// The id of a NineLives namespace's name service (ninelives#11), which
/// reads requests on its own stream, [`system_input`] (`sys.names.in`), until
/// system programs have a tenant of their own (ninelives#273).
pub const NAME_SERVICE: &str = "names";

/// The system workloads. Their specs are written directly by an operator,
/// never submitted through admission, which refuses these ids, and nodes that
/// claim only system workloads claim them.
pub const SYSTEM: [&str; 3] = [ADMISSION, SCHEDULER, NAME_SERVICE];

/// The system workloads that take requests on a stream of their own in the
/// system namespace, [`system_input`], and read no other system stream (#465).
pub const REQUESTED: [&str; 1] = [NAME_SERVICE];

/// Whether `id` is a system workload's.
pub fn is_system(id: &str) -> bool {
    SYSTEM.contains(&id)
}

/// Whether system workload `id` may read every system stream: admission and
/// the scheduler, whose inputs are `sys.intake`, `sys.specs` and
/// `sys.facts`.
pub fn reads_system(id: &str) -> bool {
    id == ADMISSION || id == SCHEDULER
}

/// Whether `id`'s output stream is kept whole: admission's decisions are named
/// by spec records for good, and the scheduler's output is read from its
/// latest table on.
pub fn keeps_output(id: &str) -> bool {
    id == ADMISSION || id == SCHEDULER
}

/// The stream on which system workload `id` takes requests, `sys.<id>.in`,
/// in the system namespace. Only a workload in [`REQUESTED`] reads one.
pub fn system_input(id: &str) -> String {
    format!("{SYSTEM_PREFIX}{id}.in")
}

/// The namespace holding the system streams of workload namespace
/// `namespace`.
pub fn system_namespace(namespace: &str) -> String {
    format!("{namespace}{SYSTEM_SUFFIX}")
}

/// The suffix of a system namespace.
const SYSTEM_SUFFIX: &str = ".sys";

/// Checks that `namespace` can be a workload namespace: not empty, and not
/// ending in `.sys`. A namespace named `x.sys` is the system namespace of `x`
/// ([`system_namespace`]), so as a workload namespace it would give nodes
/// their workload-stream grant over `x`'s system streams.
pub fn validate_namespace(namespace: &str) -> Result<(), InvalidNamespace> {
    if namespace.is_empty() || namespace.ends_with(SYSTEM_SUFFIX) {
        Err(InvalidNamespace(namespace.to_owned()))
    } else {
        Ok(())
    }
}

#[derive(Debug, PartialEq, Eq, thiserror::Error)]
#[error("namespace {0:?} is empty or ends in \".sys\", which names a system namespace")]
pub struct InvalidNamespace(String);

/// The namespace `stream` lives in, for workload namespace `namespace`.
pub fn namespace_of(namespace: &str, stream: &str) -> String {
    if stream.starts_with(SYSTEM_PREFIX) {
        system_namespace(namespace)
    } else {
        namespace.to_owned()
    }
}

/// The longest workload id.
pub const MAX_ID_LEN: usize = 64;

/// Checks that `id` is usable in a stream name: 1 to 64 characters of
/// lowercase letters, digits and `-`.
pub fn validate_id(id: &str) -> Result<(), InvalidId> {
    let ok = !id.is_empty()
        && id.len() <= MAX_ID_LEN
        && id
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-');
    if ok { Ok(()) } else { Err(InvalidId) }
}

#[derive(Debug, PartialEq, Eq, thiserror::Error)]
#[error("a workload id is 1 to 64 characters of a-z, 0-9 and '-'")]
pub struct InvalidId;

/// The stream a workload writes its outputs to.
pub fn output_stream(id: &str) -> String {
    format!("wl.{id}.out")
}

/// Whether `stream` is a workload's output stream, by its name.
pub fn is_output_stream(stream: &str) -> bool {
    output_of(stream).is_some()
}

/// The id of the workload whose output stream `stream` is, by its name.
pub fn output_of(stream: &str) -> Option<&str> {
    stream
        .strip_prefix("wl.")
        .and_then(|s| s.strip_suffix(".out"))
        .filter(|id| validate_id(id).is_ok())
}

/// The input stream made with a workload that reads it: the workload's own,
/// under its id, so whoever owns the workload owns the stream, and no request
/// can name one that is another's.
pub fn input_stream(id: &str) -> String {
    format!("wl.{id}.in")
}

/// The stream a workload with several inputs records their merge order on.
pub fn merge_stream(id: &str) -> String {
    format!("wl.{id}.merge")
}

/// The stream a workload's effect responses go on ([`crate::response`]),
/// merged into its input.
pub fn response_stream(id: &str) -> String {
    format!("wl.{id}.resp")
}

/// The stream a workload's holder copies the calls other workloads ask of
/// it to ([`crate::calls::copies`], #457), merged into its input.
pub fn calls_stream(id: &str) -> String {
    format!("wl.{id}.calls")
}

/// Whether `stream` is a workload's calls stream, by its name.
pub fn is_calls_stream(stream: &str) -> bool {
    stream
        .strip_prefix("wl.")
        .and_then(|s| s.strip_suffix(".calls"))
        .is_some_and(|id| validate_id(id).is_ok())
}

/// The stream the inputs an operator skips are copied to ([`crate::dead`],
/// #98).
pub fn dead_letter_stream(id: &str) -> String {
    format!("wl.{id}.dead")
}

/// Whether `stream` is a workload's response stream, by its name.
pub fn is_response_stream(stream: &str) -> bool {
    stream
        .strip_prefix("wl.")
        .and_then(|s| s.strip_suffix(".resp"))
        .is_some_and(|id| validate_id(id).is_ok())
}

/// The stream a workload's holders record who placed each claim on
/// ([`crate::placement::PlacementRecord`]).
pub fn placed_stream(id: &str) -> String {
    format!("wl.{id}.placed")
}

/// The stream a workload writes its snapshots to.
pub fn snapshot_stream(id: &str) -> String {
    format!("wl.{id}.snap")
}

/// The archive stream of workload `id` (#76): every Nth snapshot, copied
/// whole, kept under its own retention for reading past states.
pub fn archive_stream(id: &str) -> String {
    format!("wl.{id}.arch")
}

/// What follows `wl.{id}.` in the name of each stream a workload's holder
/// writes: its outputs, merge log, placement records, snapshots, effect
/// responses and archived snapshots. A lease token grants publish on exactly
/// these (#74).
pub const HELD_STREAM_KINDS: [&str; 7] =
    ["out", "merge", "placed", "snap", "resp", "arch", "calls"];

/// The streams `id`'s holder writes ([`HELD_STREAM_KINDS`]).
pub fn held_streams(id: &str) -> [String; 7] {
    HELD_STREAM_KINDS.map(|kind| format!("wl.{id}.{kind}"))
}

#[cfg(test)]
mod tests;
