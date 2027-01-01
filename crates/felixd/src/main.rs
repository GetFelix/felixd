//! The felixd command line.

mod connection;
mod placements;
mod ps;
mod stages;
mod whatif;

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::time::Duration;

use anyhow::{Context, Result};
use clap::{Parser, Subcommand};
use connection::Connection;
use felixd_agent::admission;
use felixd_agent::agent::{AgentConfig, Workers};
use felixd_agent::check::{Origin, check};
use felixd_agent::drain;
use felixd_agent::felix::{Felix, Lookup};
use felixd_agent::replay::{
    LOWERED_WINDOW, Outcome, Target, Trial, diff, live_from, lowered, other_abi_note, replay,
    settings_after, shadow as shadow_replay, shadow_live as shadow_live_replay, skipped,
};
use felixd_agent::settings::TokenSource;
use felixd_agent::submit::{
    Named, Settle, Submission, Wanted, change_next, configured, current_record, plan,
    provisional_module, rolled_back, running_module, submit,
};
use felixd_core::grants::Extras;
use felixd_core::guest_names::GuestNames;
use felixd_core::guest_settings::{Change, GuestSettings};
use felixd_core::lease::LeaseTiming;
use felixd_core::node::Claims;
use felixd_core::placement::{self, FirstClaimWins};
use felixd_core::schedule::placements::{Scenario, SyntheticNode};
use felixd_core::spec::{
    Effects, Group, RestartIntensity, WorkloadSpec, WorkloadState, validate_group,
};
use felixd_core::{module, names};

/// Runs deterministic WebAssembly workloads on a Felix log.
#[derive(Parser)]
#[command(version)]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Run Wasm for the agent that started this process, over the socket on
    /// stdin. The agent starts it; it is not run by hand.
    #[command(hide = true)]
    Worker,
    /// Run workloads on this node: claim the lease of each one that is free
    /// and run it while the lease holds.
    Agent {
        #[command(flatten)]
        connection: Connection,
        /// This node's name in the leases it holds. Defaults to the host name
        /// and process id, so two agents on one host differ.
        #[arg(long, env = "FELIXD_NODE_ID")]
        node_id: Option<String>,
        /// How long a lease lives without renewal, in milliseconds, at least
        /// 2000. Every node in a cluster should use the same value.
        #[arg(
            long,
            default_value_t = felixd_core::lease::DEFAULT_TTL.as_millis() as u64,
            value_parser = clap::value_parser!(u64).range(felixd_core::lease::MIN_TTL.as_millis() as u64..),
        )]
        lease_ttl_ms: u64,
        /// The most workloads this node holds at once.
        #[arg(long, default_value_t = placement::DEFAULT_MAX_WORKLOADS)]
        max_workloads: usize,
        /// The longest random wait, in milliseconds, before claiming a free
        /// workload, so that the first node to see it does not take everything.
        #[arg(long, default_value_t = placement::DEFAULT_CLAIM_DELAY.as_millis() as u64)]
        claim_delay_ms: u64,
        /// While a scheduler runs, the longest, in milliseconds, a free
        /// workload is left to another node it is assigned to before this
        /// node claims it by first claim wins. Counted from when this node
        /// first saw it free. A workload assigned to a node that cannot take
        /// it, or while the scheduler's holder is not renewing, is claimed
        /// at once.
        #[arg(long, default_value_t = placement::DEFAULT_ASSIGNMENT_BOUND.as_millis() as u64)]
        assignment_bound_ms: u64,
        /// While a scheduler runs, the longest, in milliseconds, a free
        /// workload with no assignment waits for the scheduler to read its
        /// spec, counted from when this node first saw it free.
        #[arg(long, default_value_t = placement::DEFAULT_ASSIGNMENT_GRACE.as_millis() as u64)]
        assignment_grace_ms: u64,
        /// The longest, in milliseconds, a member of a group is left
        /// unclaimed for its group's placement, counted from when this node
        /// saw every member admitted. Then, and when some member is never
        /// admitted, it is claimed by first claim wins and the group may run
        /// split. Longer than a node death takes to notice, plus a placement
        /// round.
        #[arg(long, default_value_t = placement::DEFAULT_GROUP_BOUND.as_millis() as u64)]
        group_bound_ms: u64,
        /// While a scheduler runs, how often, in milliseconds, this node
        /// appends its facts to sys.facts when they have not changed. A
        /// change is appended within half a second. Three lease TTLs when
        /// left out.
        #[arg(long, value_parser = clap::value_parser!(u64).range(1..))]
        facts_every_ms: Option<u64>,
        /// How long, in milliseconds, a workload this node holds may keep
        /// failing on a transient error, with no progress in between, before
        /// the node records it as degraded and releases the lease so another
        /// node can try. At least the lease TTL. 60000, or the lease TTL if
        /// that is longer, when left out. 0 turns it off: the node retries
        /// for ever and writes no degraded record, which a rolling upgrade
        /// from a build that predates the record needs.
        #[arg(long)]
        stuck_after_ms: Option<u64>,
        /// How long, in milliseconds, this node leaves a workload alone after
        /// releasing it as degraded, so another node gets a turn.
        #[arg(long, default_value_t = felixd_agent::agent::DEFAULT_DEGRADED_BACKOFF.as_millis() as u64)]
        degraded_backoff_ms: u64,
        /// Serve Prometheus metrics at `/metrics` on this address, such as
        /// 127.0.0.1:9464. Off when left out. Plain HTTP with no
        /// authentication: it names workloads and streams, so keep it on an
        /// internal network.
        #[arg(long, env = "FELIXD_METRICS_BIND")]
        metrics_bind: Option<std::net::SocketAddr>,
        /// The most workloads that get metric series of their own. Those past
        /// it are reported together as `workload="_other"`.
        #[arg(
            long,
            default_value_t = felixd_agent::metrics::DEFAULT_MAX_WORKLOADS,
            requires = "metrics_bind"
        )]
        metrics_max_workloads: usize,
        /// File holding the broker token of admission's credential, the only
        /// one granted to write sys.specs. With the control plane token, this
        /// node may run admission. The node's own token when left out.
        #[arg(long, env = "FELIXD_ADMISSION_TOKEN_FILE")]
        admission_token_file: Option<PathBuf>,
        /// The namespace whose admission decides this node's workloads, where
        /// one admission decides for several namespaces (NineLives' decision
        /// 0036): a spec here runs only if a decision there accepted exactly
        /// it for this namespace. Its token reads that admission's decisions.
        #[arg(long, env = "FELIXD_ADMISSION_NAMESPACE")]
        admission_namespace: Option<String>,
        /// Another namespace whose specs this node writes when it holds
        /// admission, which decides for it too (0036). Repeat for each, or
        /// comma-separate them. Admission's credential writes there.
        #[arg(long, env = "FELIXD_ADMISSION_FOR", value_delimiter = ',')]
        admission_for: Vec<String>,
        /// File holding the refresh token for the node token. With it, felixd
        /// refreshes the token in `--token-file` through the control plane
        /// before it expires, and writes the new refresh token back here
        /// (each is single use). Both files must be writable by felixd.
        #[arg(long, env = "FELIXD_REFRESH_TOKEN_FILE")]
        refresh_token_file: Option<PathBuf>,
        /// Label this node `KEY=VALUE`, such as its failure domain
        /// (`zone=b`), for `felixd run --on`. Repeat it for more, up to 15.
        /// The node adds its instruction set as `arch` itself.
        #[arg(long = "label", value_name = "KEY=VALUE", value_parser = parse_label)]
        labels: Vec<(String, String)>,
        /// Which workloads this node claims: `all` it has room for;
        /// `system`, only admission and the scheduler, as on a machine kept
        /// for the control plane; or `labelled`, only workloads placed on
        /// every `--label` it has, as on a worker kept for one tenant
        /// (ninelives#348). The node applies it itself, whatever an assignment says,
        /// and the scheduler gives it no other workload. Upgrade the
        /// scheduler module along with the agents: an older one still
        /// assigns other workloads here, and they wait for
        /// `--assignment-bound-ms` before another node claims them (#395).
        #[arg(
            long,
            env = "FELIXD_CLAIMS",
            value_name = "all|system|labelled",
            default_value = "all"
        )]
        claims: Claims,

        #[command(flatten)]
        workers: WorkersArgs,
        /// An effect kind this node performs through a local executor
        /// service, as `KIND=SOCKET`: the executor forwards each request of
        /// that kind to the service listening on the Unix socket. Repeat for
        /// several. The node then says it performs the kind.
        #[arg(long = "executor-service", value_name = "KIND=SOCKET", value_parser = parse_service)]
        executor_services: Vec<(String, PathBuf)>,
        /// A family of effect kinds whose service says which it performs
        /// now, as `PREFIX=SOCKET`, such as `ninelives:app/vm-=/run/x.sock`
        /// (#382). The node performs the kinds under the prefix that the
        /// service names, which change while it runs, and lets a workload go
        /// once its kind is no longer named. Repeat for several.
        #[arg(long = "executor-services-of", value_name = "PREFIX=SOCKET", value_parser = parse_service)]
        executor_families: Vec<(String, PathBuf)>,
        /// The longest, in milliseconds, an executor service may wait before
        /// it starts a call: past it, the service does not start the call and
        /// the request is answered `timeout`.
        #[arg(
            long,
            env = "FELIXD_EXECUTOR_SERVICE_LIMIT_MS",
            default_value_t = 30_000,
            value_parser = clap::value_parser!(u64).range(1..)
        )]
        executor_service_limit_ms: u64,
        /// How long, in milliseconds, the executor waits for a service's reply
        /// past a call's start deadline: 30000 to 600000. Above 30000, for a
        /// service whose calls take minutes, each call tells the service so,
        /// and only a service built with `felixd-service` from this release on
        /// reads it.
        #[arg(
            long,
            env = "FELIXD_EXECUTOR_SERVICE_FINISH_MS",
            default_value_t = 30_000,
            value_parser = clap::value_parser!(u64).range(30_000..=600_000)
        )]
        executor_service_finish_ms: u64,
    },
    /// Check output streams: replay each workload's module over its input and
    /// report gaps, duplicates, records out of order, epoch regressions and
    /// outputs that differ. A workload that trims its history is checked from
    /// the oldest snapshot it keeps. Exits with 1 if anything is found.
    Check {
        #[command(flatten)]
        connection: Connection,
        /// The workload to check. Repeat for several; every workload when
        /// left out.
        #[arg(long = "id")]
        ids: Vec<String>,
        /// Also report outputs missing from the end of a stream, for when the
        /// workloads should have caught up with their input.
        #[arg(long)]
        complete: bool,
        /// Also check every workload whose output stream a checked one
        /// reads, up the whole pipeline. Stages are checked upstream first.
        #[arg(long)]
        upstream: bool,
        /// Replay from the first input. This is the default; it fails once
        /// Felix has deleted history the replay needs.
        #[arg(long, conflicts_with = "from_snapshot")]
        from_start: bool,
        /// Start after the oldest snapshot the last trim record keeps. The
        /// snapshot's state is taken as given, and outputs below its tail
        /// are not compared. Used by default only when Felix has deleted
        /// the head of the output stream.
        #[arg(long)]
        from_snapshot: bool,
        /// Run the modules in worker processes, as an agent does.
        #[command(flatten)]
        workers: WorkersArgs,
    },
    /// Rebuild a workload's state as of an input offset or a time and print
    /// what its `inspect` returns, or with `--diff` compare the outputs a
    /// replay produces with the recorded ones. Writes nothing.
    Replay {
        #[command(flatten)]
        connection: Connection,
        /// The workload to replay.
        #[arg(long)]
        id: String,
        /// An input offset, for the state after that input, or an RFC 3339
        /// time such as 2026-10-29T14:02:00Z, for the state after every input
        /// appended before it. For a workload with several inputs, an offset on
        /// its merge log, or a time compared with when entries were merged. A
        /// diff runs to the last input by default.
        #[arg(
            long,
            value_parser = parse_target,
            required_unless_present_any = ["diff", "skipped", "placements", "what_if"]
        )]
        to: Option<Target>,
        /// Compare each output the replay produces with the one on the output
        /// stream and report the first divergence. Exits with 1 if it finds
        /// one.
        #[arg(long, group = "compares")]
        diff: bool,
        /// For the scheduler only (`--id scheduler`): run `--module`, a
        /// candidate placement policy, over the node facts and spec records
        /// the scheduler stepped, and list each workload it would place on
        /// another node than the recorded assignments, with how many each
        /// node would hold (#103). Without `--module` it runs the
        /// scheduler's own module, which places everything as recorded.
        #[arg(long, group = "compares", conflicts_with_all = ["to", "from_start", "skipped"])]
        placements: bool,
        /// Run `--module` over the recorded inputs and list every input
        /// whose decisions (outputs, rejections, effect requests) differ from
        /// the recorded ones, decoded both ways, with a summary. Effects are
        /// record-only: the module gets a recorded response only when it
        /// asked the same request; its new requests stay unanswered, and
        /// changed decisions after the first are marked. Exits with 0
        /// whatever changed.
        #[arg(long, group = "compares", conflicts_with_all = ["from_start", "skipped"])]
        what_if: bool,
        /// With `--what-if` or `--placements`, print the report as one JSON object.
        #[arg(long, requires = "compares", conflicts_with = "diff")]
        json: bool,
        /// With `--placements`, simulate losing this node (rewrites its recorded
        /// facts to draining in memory and injects a draining fact at the end,
        /// writing nothing to Felix). Repeatable (#103).
        #[arg(long = "drop-node", value_name = "NODE", requires = "placements")]
        drop_nodes: Vec<String>,
        /// With `--placements`, inject a synthetic node into the replayed
        /// scheduler input stream: `ID` or `ID:max_workloads=N,cpu=N,mem=MiB|GiB,labels=k=v;k2=v2,abi=...`.
        /// Repeatable (#103).
        #[arg(
            long = "add-node",
            value_name = "ID[:KEY=VAL,...]",
            value_parser = SyntheticNode::parse,
            requires = "placements"
        )]
        add_nodes: Vec<SyntheticNode>,
        /// With `--placements`, append N synthetic running workloads at the end
        /// of the replay to measure capacity headroom (#103).
        #[arg(long, default_value_t = 0, value_name = "N", requires = "placements")]
        extra_workloads: usize,
        /// With `--extra-workloads`, set each synthetic workload's memory cap
        /// (`limits.max_memory_bytes`) in MiB (#103).
        #[arg(
            long,
            value_name = "MIB",
            requires = "extra_workloads",
            value_parser = clap::value_parser!(u64).range(1..)
        )]
        extra_memory_mib: Option<u64>,
        /// With `--diff`, report every divergence, not only the first. For a
        /// workload whose outputs depend on their input alone, such as
        /// admission, with `--module` this lists every recorded request a
        /// policy change decides otherwise.
        #[arg(long, requires = "diff")]
        all: bool,
        /// The first input a diff or `--what-if` compares, or `--placements`
        /// takes the module's assignments from: an input offset, or an RFC
        /// 3339 time for the first input appended at or after it. Each also
        /// begins from the nearest snapshot before it, so the default 0,
        /// which has none, replays from the initial state.
        #[arg(long, default_value = "0", value_parser = parse_target, requires = "compares")]
        from: Target,
        /// Run this module over the recorded inputs instead of the
        /// workload's own: a component file, or the sha256 of one in the
        /// `modules` cache. It starts from the workload's nearest snapshot if
        /// it declares it can read that snapshot's layout, and from the
        /// initial state if not. With `--diff` this checks an upgrade.
        #[arg(long)]
        module: Option<String>,
        /// Run the recorded inputs as if the workload had this setting, as
        /// `name=value`, from the first of them on; repeatable. The settings
        /// not named are the ones its spec ends on. With `--what-if`, this
        /// says what another limit would have done.
        #[arg(
            long = "set",
            value_name = "NAME=VALUE",
            value_parser = felixd_core::guest_settings::parse,
            conflicts_with = "placements"
        )]
        set: Vec<(String, String)>,
        /// As `--set`, without this setting. Repeatable.
        #[arg(long, value_name = "NAME", conflicts_with = "placements")]
        unset: Vec<String>,
        /// Run the recorded inputs as if the workload had the names in this
        /// JSON file, from the first of them on. With `--what-if`, this says
        /// which requests would have gone somewhere else.
        #[arg(long, value_name = "FILE", conflicts_with = "placements")]
        names: Option<PathBuf>,
        /// Start from the initial state even where a snapshot could be
        /// restored, to run the whole history.
        #[arg(long)]
        from_start: bool,
        /// Run each input the workload skipped (`felixd run --skip`) again on
        /// the state just before it and say whether it still fails. With
        /// `--module`, check that a fix runs every one. Exits with 1 if any
        /// fails.
        #[arg(long, conflicts_with_all = ["to", "diff", "from_start"])]
        skipped: bool,
        /// Run the modules in worker processes, as an agent does.
        #[command(flatten)]
        workers: WorkersArgs,
    },
    /// Print the determinism ABI this build implements, for `felixd run
    /// --abi`: what decides a workload's outputs besides its module, inputs
    /// and spec.
    Abi,
    /// Show each workload's state, holder, epoch, output stream tail and how
    /// far it is along each input, and each node: whether it is up, the
    /// leases it holds and whether it is draining. Reads the caches and
    /// streams only, so it needs read grants and writes nothing.
    Ps {
        #[command(flatten)]
        connection: Connection,
        /// The workload to show. Repeat for several; every workload when
        /// left out.
        #[arg(long = "id")]
        ids: Vec<String>,
        /// Show only workloads whose spec has the label `KEY=VALUE`, as
        /// `felixd run --label` set it. Repeat it for more: a workload needs
        /// every one (#101).
        #[arg(long = "label", value_name = "KEY=VALUE", value_parser = parse_label)]
        labels: Vec<(String, String)>,
        /// Print the report as JSON instead of tables.
        #[arg(long)]
        json: bool,
    },
    /// Mark a node as draining. It stops each workload it holds and releases
    /// the lease, so another node takes it over without waiting for the
    /// lease to expire, and claims nothing until `felixd undrain`.
    ///
    /// Given several nodes, it drains them in stages, one machine at a time
    /// (the nodes of one machine together), waiting for each stage to finish
    /// and then `--settle-secs`. It halts, exiting with 1, once a workload
    /// that was not failed, needing an operator or degraded before the drain
    /// is, and leaves the nodes of later stages alone (#101).
    Drain {
        #[command(flatten)]
        connection: Connection,
        /// The nodes, by the ids they run with (`felixd agent --node-id`).
        #[arg(required = true, value_name = "NODE")]
        nodes: Vec<String>,
        /// The node is to come back, as for an upgrade: once it is undrained
        /// and takes work, the scheduler sends back the workloads it held,
        /// and the nodes holding them let them go. Needs the `scheduler`
        /// workload; without one this is a plain drain.
        #[arg(long = "return")]
        returning: bool,
        /// Wait until no live lease names the node and it has said it will
        /// claim nothing, or it is not up.
        #[arg(long)]
        wait: bool,
        /// With `--wait`, or for each stage of several nodes, give up after
        /// this many seconds and exit with 1.
        #[arg(long, default_value_t = 300)]
        timeout_secs: u64,
        /// With several nodes, how long to wait after each stage has drained
        /// before comparing the workloads' states with those before the
        /// drain, so a workload that fails on its new holder shows.
        #[arg(long, default_value_t = 10)]
        settle_secs: u64,
        /// Replicas of the `drains` cache, if this creates it.
        #[arg(long, default_value_t = felixd_agent::submit::DEFAULT_REPLICATION_FACTOR)]
        replication_factor: u32,
    },
    /// Delete what the `modules` cache holds that no workload's spec names:
    /// the chunks of a put that failed part way, a module admission
    /// refused, a module only a deleted workload ran. A key is deleted once
    /// it has been found unnamed and unchanged for `--grace-secs`, so the
    /// first run records what it found and a later one deletes it. A module
    /// put again meanwhile is kept. A replay of a deleted workload needs its
    /// module put again.
    Gc {
        #[command(flatten)]
        connection: Connection,
        /// Collect the `modules` cache. Required: the only collection so
        /// far, named so a later one is never run by mistake.
        #[arg(long, required = true)]
        modules: bool,
        /// How long a key waits, unnamed and unchanged, before it is
        /// deleted.
        #[arg(long, default_value_t = felixd_agent::gc::DEFAULT_GRACE_SECS)]
        grace_secs: u64,
        /// Print what would be deleted, and record and delete nothing.
        #[arg(long)]
        dry_run: bool,
    },
    /// Lift a node's drain mark, so it claims work again.
    Undrain {
        #[command(flatten)]
        connection: Connection,
        /// The node, by the id it runs with.
        node: String,
    },
    /// Remove a stopped workload: record a `removed` tombstone on `sys.specs`
    /// and delete its entry from the `workloads` cache so it no longer appears
    /// in `felixd ps`. Stop the workload first; its owner and output stream
    /// history are kept so the id cannot be hijacked.
    #[command(visible_alias = "remove")]
    Rm {
        #[command(flatten)]
        connection: Connection,
        /// The workload's name.
        id: String,
        /// The namespace whose admission decides this namespace's workloads
        /// (NineLives' decision 0036): the request goes to its intake,
        /// naming this namespace.
        #[arg(long, env = "FELIXD_ADMISSION_NAMESPACE")]
        admission_namespace: Option<String>,
        /// How long to wait for admission's decision and the spec record,
        /// in seconds, where admission runs.
        #[arg(long, default_value_t = 60)]
        wait_secs: u64,
    },
    /// Take a seed of a workload (#480): its state after step STEP, rebuilt
    /// as `replay --to` rebuilds it, with its chunks put in cache `chunks`.
    /// Prints the `start_from` a copy's spec names it by, as JSON. Refused at a
    /// step after which the workload has requests outstanding.
    Seed {
        #[command(flatten)]
        connection: Connection,
        /// The workload's name.
        id: String,
        /// The step, on its input or merge log.
        #[arg(long)]
        at: u64,
    },
    /// Print a workload's state as of a snapshot, as its `inspect` returned
    /// it when the snapshot was written, for a workload run with `--render`.
    /// Reads the snapshot stream only: no module, no runtime and no replay,
    /// so it reads state from before a module upgrade or a felixd upgrade
    /// as it was then. Says which input the state is after on stderr.
    At {
        #[command(flatten)]
        connection: Connection,
        /// The workload's name.
        id: String,
        /// The state after the latest snapshot of this input or an earlier
        /// one, rather than after the latest snapshot: an input offset, or
        /// an RFC 3339 time such as 2026-10-29T14:02:00Z for the last input
        /// appended before it, as `replay --to` reads them. For a workload
        /// with several inputs, an offset on its merge log, or a time
        /// compared with when entries were merged.
        #[arg(long, value_name = "OFFSET|TIME", value_parser = parse_target)]
        to: Option<Target>,
    },
    /// Call a workload and wait for its answer (#457): publish a call to its
    /// input, read the answer its holder keeps in cache `views` under this
    /// token's principal, and send the same call again while none has come.
    /// The body goes to stdout; the outcome to stderr. Exits 0 for an
    /// answer, 2 for a refusal, 3 when the call came too late, 4 when it may
    /// or may not have happened, and 1 when nothing came back, in which case
    /// the workload may still have taken it.
    Call {
        #[command(flatten)]
        connection: Connection,
        /// The workload's name. Its spec must take calls (`--answers-keep-s`).
        workload: String,
        /// The interface and the function, such as receipts:desk/file@1.
        what: String,
        /// Which of the workload's things the call is about.
        #[arg(long)]
        key: Option<String>,
        /// The body, as text.
        #[arg(long, conflicts_with = "body_file")]
        body: Option<String>,
        /// The body, from a file.
        #[arg(long, value_name = "PATH")]
        body_file: Option<PathBuf>,
        /// The call's id: the same as an earlier call's to ask for that one
        /// again, with its --by. A new one by default. An answered call is
        /// read, not sent again.
        #[arg(long)]
        id: Option<String>,
        /// The call's by, in microseconds since the Unix epoch, as printed
        /// when it was first sent: the same id needs the same by, or a
        /// workload refuses it as another call.
        #[arg(long, requires = "id")]
        by: Option<u64>,
        /// How long the call may still be taken up.
        #[arg(long, value_name = "SECONDS", default_value_t = 30)]
        within_secs: u64,
        /// How often the same call is sent again while no answer has come.
        #[arg(long, value_name = "SECONDS", default_value_t = 5)]
        again_secs: u64,
        /// The stream to publish to: the workload's first input by default.
        #[arg(long)]
        input: Option<String>,
    },
    /// Bring admission up: create the namespace and its system namespace,
    /// write the grants of felixd's roles there (see docs/design.md,
    /// "Grants"), and write admission's spec directly, the one spec not
    /// submitted through it, with the control plane token. Once it runs,
    /// `felixd run` submits through `sys.intake` and nodes run only what
    /// admission accepted. Running it again with the same module changes
    /// nothing.
    Init {
        #[command(flatten)]
        connection: Connection,
        /// Replicas of felixd's caches and system streams. Use 1 against a
        /// single broker.
        #[arg(long, default_value_t = felixd_agent::submit::DEFAULT_REPLICATION_FACTOR)]
        replication_factor: u32,
        /// Let nodes delete history under `--keep-snapshots`: grants the node
        /// role `stream.trim` on every stream of the namespace, which can
        /// erase any of them for good, and on `sys.facts`. Nodes then delete a
        /// workload's snapshots, merge log and output, and its inputs below
        /// what every workload that reads them needs; a reader outside felixd
        /// is not known to them. Without it nodes record what could be deleted
        /// and delete nothing.
        #[arg(long)]
        grant_trim: bool,
        /// Let every node write any workload's streams with its own token:
        /// grants the node role publish on every stream of the namespace.
        /// Without it only a workload's holder writes them, with the lease
        /// token the brokers mint for its claim, which needs brokers with a
        /// lease key and nodes with `--lease-ttl-ms` of 3000 or more.
        #[arg(long)]
        grant_wide_publish: bool,
        /// Set up for the drivers of PLUGIN, such as a VM driver
        /// (docs/driver-workloads.md): create the claim caches, `observed`
        /// and the plugin's event stream `obs.PLUGIN`, and grant role
        /// `role:felixd.<namespace>.driver-PLUGIN` the plugin's keys in the
        /// resource claim caches, publish on its event stream, and the lease
        /// templates through which a claim's token writes the host's action
        /// log or the resource's observed entry. Each host's driver principal
        /// holds that role and no other, and its own host key, which whoever
        /// makes the principal grants. PLUGIN=CONTROLLER reads desired entries
        /// from workload CONTROLLER's view `desired` instead of cache
        /// `desired`, and PLUGIN=CONTROLLER/VIEW from its view VIEW: the
        /// plugin's keys there, and the controller's output stream. Repeat it
        /// for more plugins.
        #[arg(long = "grant-driver", value_name = "PLUGIN[=CONTROLLER[/VIEW]]")]
        grant_drivers: Vec<String>,
        /// A principal whose copies of the tenant's rules and revocations
        /// admission takes from `sys.intake`: the one its holder publishes
        /// with. Repeatable. `role:<name>` names every principal the latest
        /// copy of the rules assigns that role, so a machine that joins again
        /// under a new principal needs no change here; the first copy comes
        /// from a principal named directly. Without it, the principals the
        /// control plane assigns to admission's role.
        #[arg(long = "copier", value_name = "PRINCIPAL")]
        copiers: Vec<String>,
        /// Other namespaces whose workloads this admission decides, as the
        /// node's `--admission-for` names them (NineLives' decision 0036).
        /// Each gets its caches, `sys.specs` and `sys.facts` here, so that
        /// admission's projector finds them before anything ran there.
        #[arg(long, value_delimiter = ',')]
        admission_for: Vec<String>,
        /// The admission workload, a WebAssembly component.
        module: PathBuf,
    },
    /// Submit a workload. Where admission runs, this uploads the module,
    /// publishes a request on `sys.intake` and waits for admission's
    /// decision, exiting with 1 if it rejects the request. Otherwise, and for
    /// a system workload (`admission`, `scheduler`) whose spec only an
    /// operator writes, it stores the module, creates the streams and writes
    /// the spec itself with the control plane token.
    Run {
        // Boxed: `run` takes the most flags, and an unboxed connection makes
        // its variant the size of every command.
        #[command(flatten)]
        connection: Box<Connection>,
        /// The workload's name, used in its stream names.
        #[arg(long)]
        id: String,
        /// The stream the workload reads. It must be a durable stream. Repeat
        /// for several: their records are merged in the order the lease
        /// holder records on the workload's merge log. A workload with
        /// `--names` reads what they say instead.
        #[arg(long = "input", required_unless_present = "names")]
        inputs: Vec<String>,
        /// Which named output of another workload to read, such as
        /// `wl.temps.out=alert` for the outputs `temps` writes as `alert`.
        /// Without it a workload reads the ones named `out`. Repeat it for
        /// several inputs. Like the inputs it can't be changed once the
        /// workload has run. Upgrade every node and admission first.
        #[arg(long = "read-output", value_name = "STREAM=NAME")]
        read_outputs: Vec<String>,
        /// Write a snapshot after this many inputs. Default 1000. Like every
        /// setting below, an upgrade (`--upgrade-at`) keeps the spec's value
        /// unless the flag is given.
        #[arg(long)]
        snapshot_every: Option<u64>,
        /// Also write a snapshot at the first input of every interval this
        /// many milliseconds long, by the inputs' append times.
        #[arg(long, value_parser = clap::value_parser!(u64).range(1..))]
        snapshot_every_ms: Option<u64>,
        /// Also write a snapshot after the input at which the fuel spent
        /// stepping since the last snapshot reaches this much: a bound on how
        /// much computation a resume replays, for workloads whose steps vary
        /// widely in cost. `--fuel` gives one step's allowance in the same
        /// units.
        #[arg(long, value_parser = clap::value_parser!(u64).range(1..))]
        snapshot_every_fuel: Option<u64>,
        /// Keep this many snapshots and delete the history before the oldest
        /// of them: from the workload's own streams, and from streams other
        /// workloads read, as far as all of them allow. Needs `felixd init
        /// --grant-trim`. Unset keeps everything.
        #[arg(long, value_parser = clap::value_parser!(u32).range(1..))]
        keep_snapshots: Option<u32>,
        /// Copy every this many snapshots whole to the workload's archive
        /// stream, `wl.<id>.arch`, where they outlive `--keep-snapshots` for
        /// `felixd at` (#76). Best effort: a copy that fails is left out with
        /// a warning. Needs record level 11 on every node. Unset archives
        /// nothing.
        #[arg(long, value_parser = clap::value_parser!(u32).range(1..))]
        archive_every: Option<u32>,
        /// Keep this many archived snapshots and delete the archive before
        /// the oldest of them. Needs `felixd init --grant-trim`. Unset keeps
        /// every archived snapshot.
        #[arg(long, value_parser = clap::value_parser!(u32).range(1..), requires = "archive_every")]
        keep_archive: Option<u32>,
        /// Leave the workload to an operator once it has been taken over more
        /// than this many times in a row with no output in between, within
        /// `--takeover-window-ms`. Counted from the claim records, so every
        /// node agrees. Drains and lost leases count too, so a workload that
        /// rarely writes needs room for them. Upgrade every node first. Unset
        /// never stops it.
        #[arg(long, requires = "takeover_window_ms")]
        max_takeovers: Option<u32>,
        /// The window for `--max-takeovers`, in milliseconds, by the append
        /// times of the claim records.
        #[arg(long, requires = "max_takeovers", value_parser = clap::value_parser!(u64).range(1..))]
        takeover_window_ms: Option<u64>,
        /// Fuel given to each call into the workload. It is stored in the
        /// spec, so every node runs the workload under the same limit.
        /// Default 50000000.
        #[arg(long)]
        fuel: Option<u64>,
        /// The most memory the workload may use, in bytes. Stored in the spec.
        /// Default 67108864 (64 MiB).
        #[arg(long)]
        max_memory: Option<u64>,
        /// Fuel for a whole snapshot or restore, every chunk call together.
        /// Stored in the spec. Default 500000000.
        #[arg(long)]
        snapshot_fuel: Option<u64>,
        /// Place this workload together with others or not at all, as
        /// `name=a,b,c`: the group's name and every member's id, this
        /// workload among them. Submit every member with the same flag. A
        /// member waits for the group's placement for at most the agents'
        /// `--group-bound-ms`, then runs wherever it is claimed.
        #[arg(long, value_parser = parse_group)]
        group: Option<Group>,
        /// Spread the group's members over the values of this node label,
        /// such as `zone`: each member goes to a node whose value no other
        /// member's node has, where room allows, and then off the machines
        /// the others use. A node without the label shares no value. Needs
        /// `--group`, and every member submitted with the same key. A
        /// scheduler from a build before it places the group without it.
        #[arg(long, requires = "group")]
        spread_by: Option<String>,
        /// Let the workload request this kind of effect, a versioned
        /// interface such as `felixd:http/fetch@0.1.0`. Repeat it for more
        /// kinds. A step that requests a kind its spec does not bind fails
        /// the workload. Admission refuses kinds its policy does not allow.
        /// Upgrade every node and admission before binding any: an older
        /// build drops the binding (#97).
        #[arg(long = "effect", value_name = "KIND")]
        effects: Vec<String>,
        /// Let the workload's requests name this credential, which the
        /// executor resolves; never a secret itself. Repeat it for more.
        #[arg(long = "credential", value_name = "NAME")]
        credentials: Vec<String>,
        /// The most effect requests the workload may have outstanding, asked
        /// for and not yet answered. A request asked for at the bound is
        /// answered `backpressure` and never performed, the same on every
        /// replay. Needs `--effect` or `--names`. Upgrade every node before setting it:
        /// an older build drops the bound (#71).
        #[arg(long, value_name = "N")]
        max_outstanding: Option<u32>,
        /// Run the workload only on nodes whose build implements this
        /// determinism ABI, as `felixd abi` prints it there, so every step
        /// runs to the same outputs whichever node holds it. Nodes of
        /// another build, or another instruction set, leave it alone. To
        /// move it to another build, run it again with that build's ABI.
        /// With `--upgrade-at N`, inputs from N run under this ABI and every
        /// earlier one under the pin before, so a live workload moves
        /// without replaying history under another build (#62).
        /// A new workload pins to this build's determinism ABI by default
        /// (when every node that is up reads record level 1 or higher); pass
        /// `--abi any` to leave it unpinned so any node may run it.
        #[arg(long, value_name = "ABI")]
        abi: Option<String>,
        /// Run the workload only on nodes labelled `KEY=VALUE`, as
        /// `felixd agent --label` labels them, or `arch=` an instruction
        /// set. Repeat it for more: a node needs every one. Nodes of an older
        /// build have no labels and leave it alone. Upgrade every node and
        /// admission first: admission refuses it while a node cannot read it
        /// (#100).
        #[arg(long = "on", value_name = "KEY=VALUE", value_parser = parse_label)]
        on: Vec<(String, String)>,
        /// Label the workload `KEY=VALUE`, for `felixd ps --label` to pick
        /// it by. Repeat it for more. Labels place nothing and the workload
        /// never sees them. An upgrade or rollback that names none keeps the
        /// spec's; one that names any replaces them all (#101).
        #[arg(long = "label", value_name = "KEY=VALUE", value_parser = parse_label)]
        labels: Vec<(String, String)>,
        /// Write the state beside each snapshot as the workload's `inspect`
        /// returns it, for `felixd at` to read without the module. Each
        /// snapshot then also restores into a second instance on the node
        /// that holds the workload, so it takes that much longer and that
        /// much more memory while it lasts. Upgrade every node and admission
        /// first: admission refuses it while a node cannot read it (#76).
        #[arg(long)]
        render: bool,
        /// Keep the latest output named NAME of each key in cache `views`,
        /// under `<id>/<NAME>/<key>`, for clients to read by key instead of the
        /// output stream. An output with an empty payload deletes its key. An
        /// upgrade that names none keeps the spec's. Upgrade every node
        /// first: admission refuses it while a node cannot read it.
        #[arg(long, value_name = "NAME")]
        view: Option<String>,
        /// Take calls (#457): keep each answer, the outputs named `answer`,
        /// in cache `views` for SECONDS (1 to 86400) under
        /// `<id>/answer/<caller>/<call id>`, where a caller reads it. An
        /// upgrade that names none keeps the spec's. Upgrade every node
        /// first: admission refuses it while a node cannot read it.
        #[arg(long, value_name = "SECONDS")]
        answers_keep_s: Option<u32>,
        /// Start a new workload from another's state (#480): `SOURCE@STEP`,
        /// the state of workload SOURCE after its step STEP, on its input
        /// or merge log, as `felixd seed` takes it. The module must be the
        /// one SOURCE ran at STEP. Settings, names and inputs are this run's;
        /// none of SOURCE's credentials go along. Upgrade every node first.
        #[arg(long, value_name = "SOURCE@STEP", value_parser = parse_start_from)]
        start_from: Option<(String, u64)>,
        /// The namespace whose admission decides this namespace's workloads
        /// (NineLives' decision 0036): the request goes to its intake,
        /// naming this namespace.
        #[arg(long, env = "FELIXD_ADMISSION_NAMESPACE")]
        admission_namespace: Option<String>,
        /// A setting the module is given, as `name=value`; repeatable. The
        /// name is 1 to 64 characters of a-z, 0-9 and '-', the value any text
        /// up to 4 KiB. The module must be on workload contract 0.5 or later, and one
        /// that refuses its settings is refused before anything is written.
        /// Settings are fixed for the inputs already run, so on a workload
        /// that has run any they change with `--upgrade-at`, where the ones
        /// not named stay as they are; without a module file, that changes the
        /// settings only. Everyone who may read `sys.specs` can read them:
        /// never a secret. Upgrade every node and admission first.
        #[arg(
            long = "set",
            value_name = "NAME=VALUE",
            value_parser = felixd_core::guest_settings::parse,
            conflicts_with_all = ["rollback_at", "confirm_upgrade", "withdraw_upgrade"]
        )]
        set: Vec<(String, String)>,
        /// All the module may touch, by the names it uses, as a JSON file
        /// (#454): `{"in": {"read": "orders"}, "model": {"ask": {"kind":
        /// "felixd:http/fetch@0.1.0", "target": "https://models.example/v1/",
        /// "credential": "model-key"}}}`. A target that ends in '/' covers
        /// what lies below it. The module must be on workload contract 0.6,
        /// which needs them. Like settings they are fixed for the inputs
        /// already run: on a workload that has run any, they change with
        /// `--upgrade-at`, and the streams it reads never do. A run without
        /// the flag keeps them. Upgrade every node and admission first.
        #[arg(
            long,
            value_name = "FILE",
            conflicts_with_all = [
                "inputs", "effects", "credentials",
                "rollback_at", "confirm_upgrade", "withdraw_upgrade"
            ]
        )]
        names: Option<PathBuf>,
        /// With `--upgrade-at`, drop this setting, so the module's own default
        /// holds from that input on. Repeatable.
        #[arg(long, value_name = "NAME", requires = "upgrade_at")]
        unset: Vec<String>,
        /// Replicas of felixd's caches and the workload's output and snapshot
        /// streams. More than one makes them `Quorum`. Use 1 against a single
        /// broker. Caches that already exist keep their replicas.
        #[arg(long, default_value_t = felixd_agent::submit::DEFAULT_REPLICATION_FACTOR)]
        replication_factor: u32,
        /// How long to wait for admission's decision and the spec record,
        /// in seconds, where admission runs.
        #[arg(long, default_value_t = 60)]
        wait_secs: u64,
        /// Make every check the run makes and print the spec it would write,
        /// as JSON, writing nothing: no stream, module, dead letter or spec
        /// record. Exits with an error where the run would refuse. A new
        /// workload where admission runs is decided by admission, which a
        /// dry run does not ask; it prints the spec it would request.
        #[arg(long)]
        dry_run: bool,
        /// Replace the module of the existing workload `--id` with this one
        /// from this input on. Earlier inputs keep their old module, so the
        /// outputs on the stream stay reproducible. Settings not given keep
        /// the spec's values; to unset one, run the current module again
        /// without this flag. Choose an input after
        /// everything the workload has run; check the module first with
        /// `felixd replay --diff --module`. Writes the spec directly, so it
        /// needs the operator's token and does not go through admission.
        ///
        /// `next` in place of a number takes the next input the workload
        /// steps: its holder stops there, tries the module with its settings
        /// and names on the state it has, and the upgrade is written at that
        /// input, or not at all where it cannot take over. The run waits up to
        /// `--wait-secs` for the holder.
        #[arg(long, group = "upgrade", value_name = "INPUT")]
        upgrade_at: Option<UpgradeAt>,
        /// Before an upgrade, run the new module over the last this many
        /// inputs on the workload's input stream, as far as it has run them,
        /// from the snapshot before them, and
        /// refuse the upgrade if any input fails it. Outputs that differ from
        /// the recorded ones are counted, not refused. Works with
        /// `--dry-run` and `--rollback-at`.
        #[arg(long, requires = "upgrade", value_parser = clap::value_parser!(u64).range(1..))]
        shadow: Option<u64>,
        /// Before an upgrade, wait for this many new inputs to arrive and the
        /// workload to run them under its current module, then run the new
        /// module over them as `--shadow` does over recorded ones, and refuse
        /// the upgrade if any fails it. `--upgrade-at` must come after the
        /// last of them. Works with `--shadow`, `--dry-run` and
        /// `--rollback-at` (#102). With `--provisional`, the upgrade is
        /// written first, provisionally, so no node runs its input while the
        /// shadow runs, and it is confirmed when every input passes and
        /// withdrawn when one fails or they do not arrive in time. A spec
        /// someone else writes meanwhile is never settled over: the run
        /// stops and says so.
        #[arg(long, requires = "upgrade", value_parser = clap::value_parser!(u64).range(1..))]
        shadow_live: Option<u64>,
        /// How long `--shadow-live` waits for its inputs, in seconds.
        #[arg(long, default_value_t = 600, requires = "shadow_live")]
        shadow_live_secs: u64,
        /// Allow `--upgrade-at` on a `felixd-sdk` module without a `--shadow`
        /// or `--shadow-live` check (#458). Without a shadow run, an SDK
        /// handler change that breaks in-flight calls is only discovered at
        /// the switch input, poisoning the workload.
        #[arg(
            long,
            requires = "upgrade",
            conflicts_with_all = ["shadow", "shadow_live"]
        )]
        without_shadow: bool,
        /// Pass over this step of the existing workload `--id`, which has
        /// failed at it: the input's offset, or the merge log's for a
        /// workload with several inputs. Repeatable. The input is copied to
        /// `wl.<id>.dead` first, and every later spec keeps the skip. Run
        /// the module the workload runs now; settings not given keep the
        /// spec's values. Writes the spec directly, so it needs the
        /// operator's token and does not go through admission.
        #[arg(long = "skip", value_name = "STEP")]
        skips: Vec<u64>,
        /// Run although the spec lowers the workload's fuel per call or
        /// maximum memory below its current spec's. Without it, such a run
        /// first replays the workload's last 500 inputs, from the snapshot
        /// before them, under the new limits, and is refused if one fails.
        /// A plain run that leaves out `--fuel` or `--max-memory` lowers them
        /// back to the defaults (#101).
        #[arg(long)]
        lower_limits: bool,
        /// Roll the existing workload `--id` back from this input on to the
        /// module and settings it ran before its latest upgrade, the module
        /// read from the `modules` cache, so no module file is given. It is an upgrade like any other,
        /// with the same checks: the old module must restore the current
        /// one's snapshot layout, and earlier inputs keep the module they ran.
        #[arg(
            long,
            group = "upgrade",
            conflicts_with_all = ["upgrade_at", "skips", "module"],
            value_parser = clap::value_parser!(u64).range(1..)
        )]
        rollback_at: Option<u64>,
        /// Write the upgrade as provisional (#102): no node runs its input,
        /// under either module, until a later run confirms or withdraws it
        /// with `--confirm-upgrade` or `--withdraw-upgrade`, or, with
        /// `--shadow-live`, this run does on the shadow's result. Inputs
        /// before it run as usual.
        #[arg(long, requires = "upgrade")]
        provisional: bool,
        /// With `--upgrade-at N`, the new module builds its state from the
        /// initial state instead of restoring the old one's: each node that
        /// reaches N runs it over every input before N first, dropping its
        /// outputs (#380). For a module that cannot read the old one's
        /// snapshots. Refused when any input before N is no longer on Felix,
        /// for a workload that binds effects or keeps a bounded number of
        /// snapshots, and with the shadow flags; check the new module first
        /// with `felixd replay --diff --from-start --module`.
        #[arg(
            long,
            requires = "upgrade_at",
            conflicts_with_all = ["shadow", "shadow_live", "rollback_at"]
        )]
        from_start: bool,
        /// Confirm the existing workload `--id`'s provisional upgrade: its
        /// module runs from its input on. No module file is given.
        #[arg(
            long,
            conflicts_with_all = ["upgrade", "skips", "module", "withdraw_upgrade"]
        )]
        confirm_upgrade: bool,
        /// Withdraw the existing workload `--id`'s provisional upgrade: the
        /// module before it runs on. No module file is given.
        #[arg(long, conflicts_with_all = ["upgrade", "skips", "module"])]
        withdraw_upgrade: bool,
        /// The workload, a WebAssembly component of at most 64 MiB. One over
        /// 8 MiB is stored in the `modules` cache as 4 MiB chunks and a
        /// manifest, and nodes join and check it when they run it. Not given
        /// with `--rollback-at`, `--confirm-upgrade` or `--withdraw-upgrade`,
        /// nor for an `--upgrade-at` that only changes settings or names.
        #[arg(required_unless_present_any = [
            "rollback_at", "confirm_upgrade", "withdraw_upgrade", "set", "unset", "names"
        ])]
        module: Option<PathBuf>,
    },
}

/// Where an upgrade takes over.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum UpgradeAt {
    Input(u64),
    /// At the next input the workload steps, which its holder names.
    Next,
}

impl std::str::FromStr for UpgradeAt {
    type Err = String;

    fn from_str(text: &str) -> Result<Self, Self::Err> {
        if text == "next" {
            return Ok(UpgradeAt::Next);
        }
        match text.parse() {
            Ok(0) => Err("no module takes over at input 0".to_owned()),
            Ok(at) => Ok(UpgradeAt::Input(at)),
            Err(_) => Err("an input's offset, or next".to_owned()),
        }
    }
}

/// The stack of each runtime thread. A held workload's task polls a deep
/// chain of futures: the agent's hold, the runner, a merged workload's step,
/// its snapshot, the trim's deletion of `.out` and `.placed`, and a Felix
/// read that opens a connection. Unoptimized, each of those frames keeps room
/// for the futures it awaits, and together they passed tokio's 2 MiB default,
/// so the agent aborted on a stack overflow. 8 MiB, the usual size of a main
/// thread's stack, leaves room for that chain with margin; it is reserved,
/// not used, until a thread needs it.
const THREAD_STACK: usize = felixd_agent::worker::THREAD_STACK;

/// `--workers`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, clap::ValueEnum)]
enum WorkersArg {
    Off,
    On,
    Required,
}

/// Where Wasm runs, for the agent and for the commands that run modules.
#[derive(Clone, Copy, Debug, clap::Args)]
struct WorkersArgs {
    /// Where Wasm runs: `off`, in this process; `on`, in worker processes
    /// that hold no credentials and sandbox themselves as far as the
    /// platform allows (#379); `required`, the same, refusing to start
    /// unless each worker applies no_new_privs, seccomp and Landlock.
    #[arg(long, env = "FELIXD_WORKERS", value_enum, default_value_t = WorkersArg::Off)]
    workers: WorkersArg,
    /// With workers on, the bound on nanoseconds per unit of fuel a call's
    /// deadline assumes: a call that may spend F fuel is given 4 × F × this,
    /// and at least 5 s, before its worker is killed.
    #[arg(
        long,
        env = "FELIXD_WORKER_NS_PER_FUEL",
        default_value_t = felixd_agent::agent::DEFAULT_WORKER_NS_PER_FUEL,
        value_parser = clap::value_parser!(u64).range(1..)
    )]
    worker_ns_per_fuel: u64,
}

impl WorkersArgs {
    fn workers(self) -> Workers {
        match self.workers {
            WorkersArg::Off => Workers::Off,
            WorkersArg::On | WorkersArg::Required => Workers::On {
                ns_per_fuel: self.worker_ns_per_fuel,
                required: self.workers == WorkersArg::Required,
            },
        }
    }
}

fn main() -> Result<()> {
    let cli = Cli::parse();
    if let Command::Worker = cli.command {
        // No runtime and no log setup: a worker reads frames and runs Wasm,
        // and writes nothing but its answers and, on stderr, its errors.
        return felixd_agent::worker_main();
    }
    tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .thread_stack_size(THREAD_STACK)
        .build()
        .context("starting the runtime")?
        .block_on(felixd(cli))
}

async fn felixd(cli: Cli) -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "felixd=info,felixd_agent=info".into()),
        )
        .init();
    if let Command::Check { workers, .. } | Command::Replay { workers, .. } = &cli.command {
        felixd_agent::commands_run_wasm(workers.workers());
    }
    match cli.command {
        Command::Worker => unreachable!("main serves a worker"),
        Command::Agent {
            connection,
            node_id,
            lease_ttl_ms,
            max_workloads,
            claim_delay_ms,
            assignment_bound_ms,
            assignment_grace_ms,
            group_bound_ms,
            facts_every_ms,
            stuck_after_ms,
            degraded_backoff_ms,
            metrics_bind,
            metrics_max_workloads,
            admission_token_file,
            admission_namespace,
            admission_for,
            refresh_token_file,
            labels,
            claims,
            workers,
            executor_services,
            executor_families,
            executor_service_limit_ms,
            executor_service_finish_ms,
        } => {
            let admission_token = admission_token_file
                .map(TokenSource::from_file)
                .transpose()?;
            let shutdown = shutdown_signal();
            let node_id = node_id.unwrap_or_else(default_node_id);
            if let Some(bind) = metrics_bind {
                felixd_agent::metrics::start(bind, &node_id, metrics_max_workloads).await?;
            }
            // Before the settings read the token file, which a first refresh
            // may be what writes.
            let refresher = match refresh_token_file {
                Some(file) => {
                    let mut refresher = connection.refresher(file)?;
                    refresher.prepare().await?;
                    Some(tokio::spawn(refresher.run()))
                }
                None => None,
            };
            let config = AgentConfig {
                node_id,
                lease: LeaseTiming {
                    ttl: Duration::from_millis(lease_ttl_ms),
                },
                placement: FirstClaimWins {
                    max_workloads,
                    max_delay: Duration::from_millis(claim_delay_ms),
                },
                assignment_bound: Duration::from_millis(assignment_bound_ms),
                assignment_grace: Duration::from_millis(assignment_grace_ms),
                group_bound: Duration::from_millis(group_bound_ms),
                facts_every: facts_every_ms.map_or(
                    3 * Duration::from_millis(lease_ttl_ms),
                    Duration::from_millis,
                ),
                stuck_after: stuck_after_ms.map_or(
                    felixd_agent::agent::DEFAULT_STUCK_AFTER
                        .max(Duration::from_millis(lease_ttl_ms)),
                    Duration::from_millis,
                ),
                degraded_backoff: Duration::from_millis(degraded_backoff_ms),
                admission_token,
                admission_namespace,
                admission_for,
                labels: labels.into_iter().collect(),
                claims,

                workers: workers.workers(),
            };
            let ran = match connection.settings() {
                Ok(settings) => {
                    configure_services(
                        executor_services,
                        executor_families,
                        executor_service_limit_ms,
                        executor_service_finish_ms,
                        &settings.tenant,
                    )?;
                    felixd_agent::agent::run(&settings, config, shutdown).await
                }
                Err(e) => Err(e),
            };
            if let Some(refresher) = refresher {
                // A refresh under way finishes on its blocking thread, which
                // the runtime waits for before the process exits.
                refresher.abort();
            }
            ran
        }
        Command::Check {
            connection,
            ids,
            complete,
            upstream,
            from_start,
            from_snapshot,
            workers: _,
        } => {
            let origin = match (from_start, from_snapshot) {
                (true, _) => Origin::Start,
                (_, true) => Origin::Snapshot,
                _ => Origin::Auto,
            };
            let reports = check(&connection.settings()?, &ids, complete, upstream, origin).await?;
            let mut found = false;
            for report in &reports {
                for (range, abi) in &report.other_abis {
                    eprintln!("{}: {}", report.output, other_abi_note(range, abi));
                }
                if report.findings.is_empty() {
                    let after = report.from_snapshot.map_or(String::new(), |input| {
                        format!(", checked after the snapshot of input {input}")
                    });
                    println!(
                        "{}: {} records, ok, from {}{after}",
                        report.output,
                        report.records,
                        report.inputs.join(", ")
                    );
                }
                for finding in &report.findings {
                    println!("{}: {finding}", report.output);
                    found = true;
                }
            }
            if found {
                std::process::exit(1);
            }
            Ok(())
        }
        Command::Abi => {
            println!("{}", felixd_runtime::abi());
            Ok(())
        }
        Command::Ps {
            connection,
            ids,
            labels,
            json,
        } => {
            let selector = labels.into_iter().collect();
            let report =
                felixd_agent::ps::labelled(&connection.settings()?, &ids, &selector).await?;
            if json {
                println!("{}", ps::json(&report));
            } else {
                print!("{}", ps::render(&report));
            }
            Ok(())
        }
        Command::Drain {
            connection,
            nodes,
            returning,
            wait,
            timeout_secs,
            settle_secs,
            replication_factor,
        } => {
            let settings = connection.settings()?;
            let report = felixd_agent::ps::ps(&settings, &[]).await?;
            if returning && !report.scheduled {
                eprintln!(
                    "no scheduler runs, so nothing sends its workloads back; submit the \
                     scheduler workload for --return to do more than a drain"
                );
            }
            if let [node] = &nodes[..] {
                mark_drain(&settings, node, returning, replication_factor).await?;
                warn_if_alone(&settings, std::slice::from_ref(node)).await?;
                if wait && !wait_drained(&settings, node, timeout_secs).await? {
                    std::process::exit(1);
                }
                return Ok(());
            }
            let stages = stages::stages(&nodes, &report);
            let before = stages::troubled(&report);
            for (index, stage) in stages.iter().enumerate() {
                let n = format!("stage {} of {}", index + 1, stages.len());
                for node in stage {
                    mark_drain(&settings, node, returning, replication_factor).await?;
                }
                warn_if_alone(&settings, stage).await?;
                for node in stage {
                    if !wait_drained(&settings, node, timeout_secs).await? {
                        eprintln!("halted at {n}; {}", left_alone(&stages[index + 1..]));
                        std::process::exit(1);
                    }
                }
                tokio::time::sleep(Duration::from_secs(settle_secs)).await;
                let after = stages::troubled(&felixd_agent::ps::ps(&settings, &[]).await?);
                let worse = stages::worse(&before, &after);
                if !worse.is_empty() {
                    eprintln!(
                        "halted after {n} ({}): {}; {}",
                        stage.join(", "),
                        worse.join(", "),
                        left_alone(&stages[index + 1..])
                    );
                    std::process::exit(1);
                }
                println!("{n} drained: {}", stage.join(", "));
            }
            Ok(())
        }
        Command::Call {
            connection,
            workload,
            what,
            key,
            body,
            body_file,
            id,
            by,
            within_secs,
            again_secs,
            input,
        } => {
            let body = match (body, body_file) {
                (Some(text), _) => text.into_bytes(),
                (None, Some(path)) => {
                    std::fs::read(&path).with_context(|| format!("reading {}", path.display()))?
                }
                (None, None) => Vec::new(),
            };
            anyhow::ensure!(within_secs > 0, "--within-secs must be above 0");
            let asked = felixd_agent::call::Asked {
                workload,
                what,
                key,
                body,
                id,
                by,
                within: Duration::from_secs(within_secs),
                again: Duration::from_secs(again_secs.max(1)),
                input,
            };
            let answered = felixd_agent::call::call(&connection.settings()?, &asked).await?;
            use std::io::Write as _;
            std::io::stdout().write_all(&answered.body)?;
            let code = match &answered.answer {
                felixd_core::calls::Answer::Answered => {
                    eprintln!("call {}: answered", answered.id);
                    0
                }
                felixd_core::calls::Answer::Refused { code, detail } => {
                    eprintln!("call {}: refused ({code}): {detail}", answered.id);
                    2
                }
                felixd_core::calls::Answer::Expired => {
                    eprintln!(
                        "call {}: it came after its time, and nothing was done",
                        answered.id
                    );
                    3
                }
                felixd_core::calls::Answer::Unknown { detail } => {
                    eprintln!(
                        "call {}: it was taken up and may or may not have happened: {detail}",
                        answered.id
                    );
                    4
                }
            };
            std::process::exit(code);
        }
        Command::Seed { connection, id, at } => {
            let seed = felixd_agent::replay::seed(&connection.settings()?, &id, at).await?;
            println!("{}", serde_json::to_string(&seed)?);
            Ok(())
        }
        Command::At { connection, id, to } => {
            let rendered = felixd_agent::at::rendering(&connection.settings()?, &id, to).await?;
            eprintln!(
                "workload {id}: the state after input {}, from the snapshot at {}:{}",
                rendered.input, rendered.stream, rendered.snapshot
            );
            if let Some(appended) = rendered.appended {
                eprintln!(
                    "the inputs before that time are deleted, so this is the archived state whose \
                     last input was appended at {}: inputs appended after it and before the time \
                     asked for may be missing from it",
                    rfc3339(appended)
                );
            }
            println!("{}", rendered.text);
            Ok(())
        }
        Command::Gc {
            connection,
            modules: _,
            grace_secs,
            dry_run,
        } => {
            let felix = Felix::connect(&connection.settings()?).await?;
            let report =
                felixd_agent::gc::modules(&felix, grace_secs.saturating_mul(1000), dry_run).await?;
            let verb = if dry_run { "would delete" } else { "deleted" };
            for key in &report.deleted {
                println!("{verb} {key}");
            }
            for key in &report.changed {
                println!("kept {key}: written again since it was found unnamed");
            }
            for (key, left) in &report.waiting {
                println!("waiting {key}: unnamed, deleted after {left} more seconds");
            }
            println!(
                "{} keys named by a spec, {} {verb}, {} waiting",
                report.live,
                report.deleted.len(),
                report.waiting.len()
            );
            Ok(())
        }
        Command::Undrain { connection, node } => {
            if drain::lift(&connection.settings()?, &node).await? {
                println!("node {node} is no longer draining");
            } else {
                println!("node {node} was not draining");
            }
            Ok(())
        }
        Command::Rm {
            connection,
            id,
            admission_namespace,
            wait_secs,
        } => {
            let settings = connection.settings()?;
            let removed = felixd_agent::submit::remove(
                &settings,
                &id,
                admission_namespace.as_deref(),
                Duration::from_secs(wait_secs),
            )
            .await?;
            match removed {
                felixd_agent::submit::Removed::Admitted(submitted) => {
                    println!("workload {id}: {submitted}");
                    if matches!(submitted, admission::Submitted::Rejected { .. }) {
                        std::process::exit(1);
                    }
                }
                felixd_agent::submit::Removed::Direct { record, superseded } => match superseded {
                    Some(newer) => println!(
                        "workload {id}: removed at spec record {record} (superseded by \
                             spec record {newer})"
                    ),
                    None => println!("workload {id}: removed (spec record {record})"),
                },
            }
            Ok(())
        }
        Command::Replay {
            connection,
            id,
            module,
            from,
            placements: true,
            json,
            drop_nodes,
            add_nodes,
            extra_workloads,
            extra_memory_mib,
            ..
        } => {
            if id != names::SCHEDULER {
                anyhow::bail!(
                    "--placements replays the scheduler; use --id {}",
                    names::SCHEDULER
                );
            }
            let settings = connection.settings()?;
            let scenario = Scenario {
                drop_nodes: drop_nodes.into_iter().collect::<BTreeSet<_>>(),
                add_nodes,
                extra_workloads,
                extra_memory_bytes: extra_memory_mib.map(|mib| mib.saturating_mul(1024 * 1024)),
            };
            let simulated = felixd_agent::replay::placements_with_scenario(
                &settings,
                module.as_deref(),
                from,
                scenario,
            )
            .await?;
            if json {
                println!("{}", placements::json(&simulated, module.as_deref()));
            } else {
                eprintln!("started from {}", simulated.start);
                print!("{}", placements::render(&simulated, module.as_deref()));
            }
            Ok(())
        }
        Command::Replay {
            connection,
            id,
            to,
            from,
            module,
            set,
            unset,
            names,
            what_if: true,
            json,
            ..
        } => {
            let settings = connection.settings()?;
            let asked = trial_settings(&settings, &id, set, unset).await?;
            let names = names.as_deref().map(read_names).transpose()?;
            let trial = Trial {
                module: module.as_deref(),
                settings: asked.as_ref(),
                names: names.as_ref(),
            };
            let (report, start) =
                felixd_agent::replay::what_if(&settings, &id, from, to, trial).await?;
            if json {
                println!("{}", whatif::json(&report, &start, module.as_deref()));
            } else {
                eprintln!("started from {start}");
                print!("{}", whatif::render(&report, module.as_deref()));
            }
            Ok(())
        }
        Command::Replay {
            connection,
            id,
            module,
            set,
            unset,
            names,
            skipped: true,
            ..
        } => {
            let settings = connection.settings()?;
            let asked = trial_settings(&settings, &id, set, unset).await?;
            let names = names.as_deref().map(read_names).transpose()?;
            let trial = Trial {
                module: module.as_deref(),
                settings: asked.as_ref(),
                names: names.as_ref(),
            };
            let reruns = skipped(&settings, &id, trial).await?;
            if reruns.is_empty() {
                println!("{id} has skipped no input");
                return Ok(());
            }
            let mut failed = false;
            for rerun in reruns {
                let said = match rerun.outcome {
                    Outcome::Runs { outputs: 1 } => "runs, 1 output".to_owned(),
                    Outcome::Runs { outputs } => format!("runs, {outputs} outputs"),
                    Outcome::Fails(reason) => {
                        failed = true;
                        format!("fails: {reason}")
                    }
                    Outcome::FailsEarlier(at, reason) => {
                        failed = true;
                        format!("not reached: input {at} fails first: {reason}")
                    }
                };
                println!("input {}: {said} (started from {})", rerun.at, rerun.start);
            }
            if failed {
                std::process::exit(1);
            }
            Ok(())
        }
        Command::Replay {
            connection,
            id,
            to,
            diff: false,
            module,
            set,
            unset,
            names,
            from_start,
            ..
        } => {
            let to = to.context("--to is required without --diff")?;
            let settings = connection.settings()?;
            let asked = trial_settings(&settings, &id, set, unset).await?;
            let names = names.as_deref().map(read_names).transpose()?;
            let trial = Trial {
                module: module.as_deref(),
                settings: asked.as_ref(),
                names: names.as_ref(),
            };
            let replayed = replay(&settings, &id, to, trial, from_start).await?;
            eprintln!("started from {}", replayed.start);
            for (range, abi) in &replayed.other_abis {
                eprintln!("{}", other_abi_note(range, abi));
            }
            eprintln!(
                "ran {} more of the inputs below {}",
                replayed.steps, replayed.end
            );
            println!("{}", replayed.state);
            Ok(())
        }
        Command::Replay {
            connection,
            id,
            to,
            from,
            module,
            set,
            unset,
            names,
            all,
            from_start,
            ..
        } => {
            let settings = connection.settings()?;
            let asked = trial_settings(&settings, &id, set, unset).await?;
            let names = names.as_deref().map(read_names).transpose()?;
            let trial = Trial {
                module: module.as_deref(),
                settings: asked.as_ref(),
                names: names.as_ref(),
            };
            let diffed = diff(&settings, &id, from, to, trial, all, from_start).await?;
            eprintln!("started from {}", diffed.start);
            for (range, abi) in &diffed.other_abis {
                eprintln!("{}", other_abi_note(range, abi));
            }
            if let Some(divergence) = diffed.divergence {
                println!("first divergence at {divergence}");
                for divergence in diffed.more {
                    println!("divergence at {divergence}");
                }
                std::process::exit(1);
            }
            println!(
                "inputs from {} below {}: {} outputs match",
                diffed.from, diffed.end, diffed.matched
            );
            Ok(())
        }
        Command::Run {
            connection,
            admission_namespace,
            id,
            inputs,
            read_outputs,
            snapshot_every,
            snapshot_every_ms,
            snapshot_every_fuel,
            keep_snapshots,
            archive_every,
            keep_archive,
            max_takeovers,
            takeover_window_ms,
            fuel,
            max_memory,
            snapshot_fuel,
            group,
            spread_by,
            effects,
            credentials,
            max_outstanding,
            abi,
            on,
            labels,
            render,
            view,
            answers_keep_s,
            start_from,
            set,
            names,
            unset,
            replication_factor,
            wait_secs,
            dry_run,
            upgrade_at,
            rollback_at,
            shadow,
            shadow_live,
            shadow_live_secs,
            without_shadow,
            skips,
            lower_limits,
            provisional,
            from_start,
            confirm_upgrade,
            withdraw_upgrade,
            module,
        } => {
            let settings = connection.settings()?;
            let settle = match (confirm_upgrade, withdraw_upgrade) {
                (true, _) => Some(Settle::Confirm),
                (_, true) => Some(Settle::Withdraw),
                _ => None,
            };
            let read_outputs = outputs_read(read_outputs)?;
            let mut wanted = Wanted::Changed(change(set, unset)?);
            let mut names = names.as_deref().map(read_names).transpose()?;
            // A name says which stream it reads, so nothing else has to.
            let inputs = match &names {
                Some(names) => names.reads().map(str::to_owned).collect(),
                None => inputs,
            };
            let at_next = upgrade_at == Some(UpgradeAt::Next);
            if at_next && shadow_live.is_some() {
                anyhow::bail!(
                    "a live shadow runs before the input an upgrade names, so --upgrade-at next \
                     has none; --shadow runs the module over recorded inputs"
                );
            }
            let upgrade_at = match upgrade_at {
                Some(UpgradeAt::Input(at)) => Some(at),
                Some(UpgradeAt::Next) | None => None,
            };
            // The module's bytes, and what a shadow run loads it by: the file,
            // or its hash in the `modules` cache where no file is given.
            let (bytes, candidate, upgrade_at) = match (rollback_at, module) {
                _ if settle.is_some() => {
                    let (hash, bytes) = provisional_module(&settings, &id).await?;
                    (bytes, hash, None)
                }
                (Some(at), _) => {
                    let (hash, bytes, before) = rolled_back(&settings, &id).await?;
                    eprintln!("workload {id}: rolling back to module {hash}");
                    wanted = Wanted::Exactly(before.settings);
                    names = Some(before.names);
                    (bytes, hash, Some(at))
                }
                (None, None) if upgrade_at.is_some() || at_next => {
                    let (hash, bytes) = running_module(&settings, &id).await?;
                    (bytes, hash, upgrade_at)
                }
                (None, Some(module)) => (
                    std::fs::read(&module).with_context(|| format!("read {}", module.display()))?,
                    module
                        .to_str()
                        .context("the module path is not UTF-8")?
                        .to_owned(),
                    upgrade_at,
                ),
                (None, None) => anyhow::bail!(
                    "give the module; only --upgrade-at changes the settings or names of the one \
                     running"
                ),
            };
            let restart_intensity =
                max_takeovers
                    .zip(takeover_window_ms)
                    .map(|(max_takeovers, window_ms)| RestartIntensity {
                        max_takeovers,
                        window_ms,
                    });
            let group = group.map(|g| match spread_by {
                Some(key) => g.spread_by(key),
                None => g,
            });
            if let Some(group) = &group {
                validate_group(&id, group)?;
            }
            let (abi, unpinned_abi) = match abi {
                Some(ref value) if value == felixd_agent::submit::UNPINNED_ABI => (None, true),
                other => (other, false),
            };
            let named = Named {
                snapshot_every,
                snapshot_every_ms,
                snapshot_every_fuel,
                keep_snapshots,
                archive_every,
                keep_archive,
                restart_intensity,
                fuel_per_call: fuel,
                max_memory_bytes: max_memory,
                snapshot_fuel,
                group,
                // Either flag names the whole set; an upgrade with neither
                // keeps the spec's.
                effects: (!effects.is_empty()
                    || !credentials.is_empty()
                    || max_outstanding.is_some())
                .then(|| Effects {
                    kinds: effects.into_iter().collect(),
                    credentials: credentials.into_iter().collect(),
                    max_outstanding,
                }),
                abi,
                unpinned_abi,
                // Like the effects, any label names the whole set.
                on: (!on.is_empty()).then(|| on.into_iter().collect()),
                labels: (!labels.is_empty()).then(|| labels.into_iter().collect()),
                render: render.then_some(true),
                view,
                answers: answers_keep_s.map(|keep_s| felixd_core::calls::Answers { keep_s }),
            };
            if let Some(effects) = &named.effects {
                effects.validate()?;
            }
            if let Some(abi) = &named.abi {
                felixd_core::spec::validate_abi(abi)?;
            }
            if let Some(on) = &named.on {
                felixd_core::labels::validate_all(on)?;
            }
            if let Some(labels) = &named.labels {
                felixd_core::labels::validate_all(labels)?;
            }
            if settle.is_none()
                && upgrade_at.is_none()
                && !at_next
                && skips.is_empty()
                && !lower_limits
            {
                let limits = named.over(None).limits;
                let checked = lowered(&settings, &id, limits, LOWERED_WINDOW)
                    .await
                    .context(
                        "the check of the lower limits against the workload's latest inputs \
                         failed, so nothing was written; pass --lower-limits to run it anyway",
                    )?;
                if let Some(checked) = checked {
                    let what = checked.limits.join(" and ");
                    if let Some((at, why)) = &checked.fails {
                        anyhow::bail!(
                            "workload {id}: the new spec lowers {what}, and input {at} fails \
                             under it: {why}; nothing was written. Run it with limits its inputs \
                             fit, or pass --lower-limits to run it anyway"
                        );
                    }
                    eprintln!(
                        "workload {id}: the new spec lowers {what}; inputs {} below {} still run \
                         under it, from {}",
                        checked.from, checked.end, checked.start
                    );
                }
            }
            if !names::is_system(&id)
                && settle.is_none()
                && upgrade_at.is_none()
                && !at_next
                && skips.is_empty()
            {
                let felix = Felix::connect(&settings).await?;
                let elsewhere = match &admission_namespace {
                    Some(namespace) => Some(felix.beside(namespace)?),
                    None => None,
                };
                if admission::runs(elsewhere.as_ref().unwrap_or(&felix)).await? {
                    let mut spec = admission::running(&id, &module::hash(&bytes), inputs);
                    spec.reads_output = read_outputs.clone().unwrap_or_default();
                    // Admission checks the seed against its policy's seeders,
                    // and the projector answers its outstanding requests.
                    if let Some((source, at)) = &start_from {
                        let seed = felixd_agent::replay::seed(&settings, source, *at).await?;
                        eprintln!(
                            "workload {id}: starts from the state of {source} after step {at}, in \
                             {} chunks",
                            seed.chunks.len()
                        );
                        spec.start_from = Some(seed);
                    }
                    // Not an upgrade, so nothing is kept.
                    let settings = named.over(None);
                    spec.snapshot_every = settings.snapshot_every;
                    spec.snapshot_every_ms = settings.snapshot_every_ms;
                    spec.snapshot_every_fuel = settings.snapshot_every_fuel;
                    spec.keep_snapshots = settings.keep_snapshots;
                    spec.archive_every = settings.archive_every;
                    spec.keep_archive = settings.keep_archive;
                    spec.restart_intensity = settings.restart_intensity;
                    spec.limits = settings.limits;
                    spec.group = settings.group;
                    spec.effects = settings.effects;
                    spec.abi = if named.abi.is_none() && !named.unpinned_abi {
                        felixd_agent::submit::default_abi(&felix).await?
                    } else {
                        settings.abi
                    };
                    spec.on = settings.on;
                    spec.labels = settings.labels;
                    spec.render = settings.render;
                    spec.view = settings.view;
                    spec.answers = settings.answers;
                    let Wanted::Changed(change) = &wanted else {
                        unreachable!("a rollback does not go through admission");
                    };
                    spec.settings = change.set.clone();
                    spec.names = names.unwrap_or_default();
                    if let Some(why) = spec.bindings_problem() {
                        anyhow::bail!("workload {id}: {why}");
                    }
                    configured(&bytes, spec.limits, &spec.given_at(0))?;
                    if dry_run {
                        eprintln!(
                            "workload {id}: a dry run; admission decides a new workload, and \
                             nothing was sent to it"
                        );
                        println!("{}", String::from_utf8_lossy(&spec.encode()));
                        return Ok(());
                    }
                    let within = Duration::from_secs(wait_secs);
                    let submitted = admission::request_of(
                        &felix,
                        elsewhere.as_ref(),
                        &id,
                        bytes,
                        spec,
                        replication_factor,
                        within,
                    )
                    .await?;
                    println!("workload {id}: {submitted}");
                    if matches!(submitted, admission::Submitted::Rejected { .. }) {
                        std::process::exit(1);
                    }
                    return Ok(());
                }
            }
            check_sdk_upgrade_shadow(
                &id,
                &bytes,
                upgrade_at,
                rollback_at,
                from_start,
                shadow,
                shadow_live,
                without_shadow,
            )?;
            // What a shadow runs is what the upgrade would: the module, and its
            // settings where they change, from the start of the window.
            let shadow_settings = match &wanted {
                Wanted::Exactly(settings) => Some(settings.clone()),
                Wanted::Changed(change) if change.is_empty() => None,
                Wanted::Changed(change) if shadow.is_some() || shadow_live.is_some() => {
                    Some(settings_after(&settings, &id, change).await?)
                }
                Wanted::Changed(_) => None,
            };
            let trial = Trial {
                module: Some(&candidate),
                settings: shadow_settings.as_ref(),
                names: names.as_ref(),
            };
            if let Some(window) = shadow {
                let shadowed = shadow_replay(&settings, &id, trial, window)
                    .await
                    .context("the shadow run of the new module failed, so nothing was written")?;
                for (range, abi) in &shadowed.other_abis {
                    eprintln!("{}", other_abi_note(range, abi));
                }
                let differ = shadowed.more.len() + usize::from(shadowed.divergence.is_some());
                eprintln!(
                    "workload {id}: the new module ran inputs {} below {} from {}; \
                     {} outputs match and {differ} differ",
                    shadowed.from, shadowed.end, shadowed.start, shadowed.matched
                );
            }
            // With `--provisional`, the upgrade is written first and the
            // live shadow settles it (#102); without, the shadow runs first.
            let shadow_first = !provisional || dry_run;
            if let (Some(window), Some(at), true) = (shadow_live, upgrade_at, shadow_first) {
                let from = live_from(&settings, &id).await?;
                if at < from + window {
                    anyhow::bail!(
                        "workload {id}: the live shadow runs inputs {from} below {}, so the new \
                         module cannot take over at {at}; choose input {} or later",
                        from + window,
                        from + window
                    );
                }
                eprintln!(
                    "workload {id}: waiting for live inputs {from} below {} for the shadow run",
                    from + window
                );
                let within = Duration::from_secs(shadow_live_secs);
                let shadowed = shadow_live_replay(&settings, &id, trial, from, window, within)
                    .await
                    .context(
                        "the live shadow run of the new module failed, so nothing was written",
                    )?;
                for (range, abi) in &shadowed.other_abis {
                    eprintln!("{}", other_abi_note(range, abi));
                }
                let differ = shadowed.more.len() + usize::from(shadowed.divergence.is_some());
                eprintln!(
                    "workload {id}: the new module ran live inputs {} below {} from {}; \
                     {} outputs match and {differ} differ",
                    shadowed.from, shadowed.end, shadowed.start, shadowed.matched
                );
            }
            let settle_with = (bytes.clone(), inputs.clone());
            let mut submission = Submission::new(&id, bytes, "");
            submission.inputs = inputs;
            submission.named = named;
            submission.replication_factor = replication_factor;
            submission.upgrade_at = upgrade_at;
            submission.skips = skips.iter().copied().collect();
            submission.provisional = provisional;
            submission.from_start = from_start;
            submission.settle = settle;
            submission.settings = wanted;
            submission.names.clone_from(&names);
            submission.reads_output = read_outputs;
            if let Some((source, at)) = &start_from {
                let seed = felixd_agent::replay::seed(&settings, source, *at).await?;
                eprintln!(
                    "workload {id}: starts from the state of {source} after step {at}, in {} chunks",
                    seed.chunks.len()
                );
                submission.start_from = Some(seed);
            }
            submission.at_next = at_next;
            if dry_run {
                let spec = plan(&settings, submission).await?;
                eprintln!("workload {id}: a dry run; every check passed and nothing was written");
                println!("{}", String::from_utf8_lossy(&spec.encode()));
                return Ok(());
            }
            if let (Some(window), Some(at), false) = (shadow_live, upgrade_at, shadow_first) {
                let from = live_from(&settings, &id).await?;
                if at < from + window {
                    anyhow::bail!(
                        "workload {id}: the live shadow runs inputs {from} below {}, so the new \
                         module cannot take over at {at}; choose input {} or later",
                        from + window,
                        from + window
                    );
                }
                let hash = submit(&settings, submission).await?;
                let written = current_record(&settings, &id)
                    .await?
                    .context("the provisional upgrade was written and its spec cannot be read")?;
                eprintln!(
                    "workload {id}: wrote the upgrade to module {hash} at input {at} \
                     provisionally; waiting for live inputs {from} below {} for the shadow run",
                    from + window
                );
                let within = Duration::from_secs(shadow_live_secs);
                let shadowed =
                    shadow_live_replay(&settings, &id, trial, from, window, within).await;
                let (bytes, inputs) = settle_with;
                let mut settling = Submission::new(&id, bytes, "");
                settling.inputs = inputs;
                settling.replication_factor = replication_factor;
                settling.expected_record = Some(written);
                let settled = |settle| {
                    let mut settling = settling.clone();
                    settling.settle = Some(settle);
                    settling
                };
                let shadowed = match shadowed {
                    Ok(shadowed) => shadowed,
                    Err(error) => {
                        let withdrawn = submit(&settings, settled(Settle::Withdraw)).await;
                        let said = match withdrawn {
                            Ok(_) => "the upgrade was withdrawn".to_owned(),
                            Err(e) => format!(
                                "withdrawing the upgrade failed too ({e:#}); withdraw it with \
                                 --withdraw-upgrade"
                            ),
                        };
                        return Err(error.context(format!(
                            "the live shadow run of the new module failed, so {said}"
                        )));
                    }
                };
                for (range, abi) in &shadowed.other_abis {
                    eprintln!("{}", other_abi_note(range, abi));
                }
                let differ = shadowed.more.len() + usize::from(shadowed.divergence.is_some());
                eprintln!(
                    "workload {id}: the new module ran live inputs {} below {} from {}; \
                     {} outputs match and {differ} differ",
                    shadowed.from, shadowed.end, shadowed.start, shadowed.matched
                );
                submit(&settings, settled(Settle::Confirm))
                    .await
                    .context("confirming the upgrade failed; confirm it with --confirm-upgrade")?;
                println!(
                    "workload {id} runs module {hash} from input {at}, confirmed by the live shadow"
                );
                return Ok(());
            }
            if at_next {
                let within = Duration::from_secs(wait_secs);
                let (hash, at) = change_next(&settings, submission, within).await?;
                println!("workload {id} runs module {hash} from input {at}");
                return Ok(());
            }
            let hash = submit(&settings, submission).await?;
            match (settle, upgrade_at) {
                (Some(Settle::Confirm), _) => {
                    println!("workload {id}: confirmed the upgrade to module {hash}")
                }
                (Some(Settle::Withdraw), _) => {
                    println!("workload {id}: withdrew the upgrade to module {hash}")
                }
                (None, Some(at)) if provisional => println!(
                    "workload {id} runs module {hash} from input {at} once the upgrade is \
                     confirmed; nothing runs input {at} until it is confirmed or withdrawn"
                ),
                (None, Some(at)) if from_start => println!(
                    "workload {id} runs module {hash} from input {at}, on the state it builds \
                     over every input before it"
                ),
                (None, Some(at)) => println!("workload {id} runs module {hash} from input {at}"),
                (None, None) if !skips.is_empty() => {
                    let skipped: Vec<String> = skips.iter().map(u64::to_string).collect();
                    println!(
                        "workload {id} running module {hash}, passing over {}",
                        skipped.join(", ")
                    );
                }
                (None, None) => println!("workload {id} running module {hash}"),
            }
            Ok(())
        }
        Command::Init {
            connection,
            replication_factor,
            grant_trim,
            grant_wide_publish,
            grant_drivers,
            copiers,
            admission_for,
            module,
        } => {
            // Runs once at startup, before any serving task exists.
            let bytes =
                std::fs::read(&module).with_context(|| format!("read {}", module.display()))?;
            let settings = connection.settings()?;
            let hash = module::hash(&bytes);
            felixd_agent::admin::refuse_legacy_streams(&settings).await?;
            let felix = Felix::connect(&settings).await?;
            felixd_agent::admin::ensure_namespace(&settings).await?;
            let extras = Extras {
                trim: grant_trim,
                wide_publish: grant_wide_publish,
                drivers: grant_drivers.clone(),
                admission_for: admission_for.clone(),
                admitted_by: None,
            };
            felixd_agent::admin::ensure_grants(&settings, extras.clone()).await?;
            // Made here, so modules put from now on keep their chunks under
            // keyed addresses (#77). A namespace from before gets one too.
            if felixd_agent::admin::ensure_chunk_secret(
                &settings,
                &felix,
                felixd_agent::admin::StreamKind { replication_factor },
            )
            .await?
            {
                println!("made the namespace's chunk secret");
            }
            // Made here too, so `init` on a namespace admission already runs
            // in adds it.
            felixd_agent::admin::ensure_cache(
                &settings,
                names::VIEWS,
                felixd_agent::admin::StreamKind { replication_factor },
            )
            .await?;
            for namespace in &admission_for {
                let mut there = settings.clone();
                there.namespace.clone_from(namespace);
                // The listed namespace gets what its own init would give it,
                // with the same drivers, and its nodes read this admission's
                // decisions: it runs no admission of its own (0036).
                felixd_agent::admin::ensure_namespace(&there).await?;
                felixd_agent::admin::ensure_grants(
                    &there,
                    Extras {
                        admission_for: Vec::new(),
                        admitted_by: Some(settings.namespace.clone()),
                        ..extras.clone()
                    },
                )
                .await?;
                felixd_agent::admin::ensure_workload_namespace(
                    &there,
                    felixd_agent::admin::StreamKind { replication_factor },
                )
                .await?;
                let felix_there = Felix::connect(&there).await?;
                if felixd_agent::admin::ensure_chunk_secret(
                    &there,
                    &felix_there,
                    felixd_agent::admin::StreamKind { replication_factor },
                )
                .await?
                {
                    println!("made namespace {namespace}'s chunk secret");
                }
                ensure_driver_streams(&there, &grant_drivers, replication_factor).await?;
                println!(
                    "made namespace {namespace}'s rules, caches and streams for admission's decisions"
                );
            }
            ensure_driver_streams(&settings, &grant_drivers, replication_factor).await?;
            // Admission takes the tenant's rules and revocations on
            // sys.intake only from the principals of its own role.
            let copiers = if copiers.is_empty() {
                felixd_agent::admin::admission_principals(&settings).await?
            } else {
                copiers
            };
            let wanted = admission_settings(&copiers, &settings.namespace)?;
            if let Lookup::Value(Some(found)) = felix
                .cache_lookup(names::WORKLOADS, names::ADMISSION)
                .await?
                && let Ok(current) = WorkloadSpec::decode(&found)
                && current.module == hash
                && current.inputs == [names::INTAKE]
                && current.state == WorkloadState::Running
                // A failed admission keeps its `running` spec; the failure is
                // on its output stream, and submitting again restarts it.
                && felixd_agent::ps::recorded_failure(&felix, names::ADMISSION, &current)
                    .await?
                    .is_none()
            {
                println!("admission already runs module {hash}");
                if *current.settings_at(u64::MAX) != wanted {
                    // Settings change at an input, as a module does, so an
                    // operator picks it.
                    eprintln!(
                        "warning: admission's settings are not what this init gives it: its \
                         copiers the principals of its role ({}), and its namespace. Give it them \
                         at an input with felixd run admission --upgrade-at <input> \
                         --set copiers={} --set namespace={}",
                        if copiers.is_empty() { "none" } else { "listed" },
                        copiers.join(","),
                        settings.namespace
                    );
                }
                return Ok(());
            }
            if copiers.is_empty() {
                eprintln!(
                    "warning: no principal holds admission's role, so admission takes no copy of \
                     the tenant's rules: it refuses every typed request and a revocation stops \
                     nothing. Assign the role, then run felixd init again"
                );
            }
            let mut submission = Submission::new(names::ADMISSION, bytes, names::INTAKE);
            submission.replication_factor = replication_factor;
            submission.named.fuel_per_call = Some(felixd_core::admission::FUEL_PER_CALL);
            submission.settings = felixd_agent::submit::Wanted::Exactly(wanted);
            submit(&settings, submission).await?;
            println!("admission running module {hash}; felixd run now submits through it");
            Ok(())
        }
    }
}

/// Admission's settings for `copiers`: none when there are none, so a module
/// from before settings, which takes none, still runs.
/// The caches the drivers' claims and states are in, and each plugin's
/// stream `obs.<plugin>`, where `grant_drivers` names any.
async fn ensure_driver_streams(
    settings: &felixd_agent::settings::Settings,
    grant_drivers: &[String],
    replication_factor: u32,
) -> Result<()> {
    if grant_drivers.is_empty() {
        return Ok(());
    }
    for cache in [
        names::DRIVER_LEASES,
        names::DRIVER_EPOCHS,
        names::DRIVER_HOSTS,
        names::DRIVER_HOST_EPOCHS,
        names::OBSERVED,
        names::DESIRED,
    ] {
        felixd_agent::admin::ensure_cache(
            settings,
            cache,
            felixd_agent::admin::StreamKind { replication_factor },
        )
        .await?;
    }
    for flag in grant_drivers {
        // Parsed already by the grants.
        let grant = felixd_core::grants::DriverGrant::parse(flag).map_err(anyhow::Error::msg)?;
        felixd_agent::admin::ensure_stream(
            settings,
            &felixd_core::grants::driver_events(&grant.plugin),
            felixd_agent::admin::StreamKind { replication_factor },
        )
        .await?;
    }
    Ok(())
}

fn admission_settings(copiers: &[String], namespace: &str) -> Result<GuestSettings> {
    let mut settings = std::collections::BTreeMap::new();
    if !copiers.is_empty() {
        settings.insert("copiers".to_owned(), copiers.join(","));
    }
    // So a request that names admission's own namespace is known as one for
    // here from the start (NineLives' 0036).
    settings.insert("namespace".to_owned(), namespace.to_owned());
    Ok(GuestSettings::try_from(settings)?)
}

/// Resolves on Ctrl-C or, on Unix, SIGTERM, which is what `docker stop` and
/// `systemctl stop` send. Either way the agent stops its workloads and
/// releases their leases. The handlers are installed here, not when the
/// future is first polled, so a signal during startup is not lost to the
/// default action.
#[cfg(unix)]
fn shutdown_signal() -> impl std::future::Future<Output = ()> {
    use tokio::signal::unix::{SignalKind, signal};
    let mut int = signal(SignalKind::interrupt());
    let mut term = signal(SignalKind::terminate());
    async move {
        match (&mut int, &mut term) {
            (Ok(int), Ok(term)) => {
                tokio::select! {
                    _ = int.recv() => {}
                    _ = term.recv() => {}
                }
            }
            _ => {
                let _ = tokio::signal::ctrl_c().await;
            }
        }
    }
}

#[cfg(not(unix))]
fn shutdown_signal() -> impl std::future::Future<Output = ()> {
    async {
        let _ = tokio::signal::ctrl_c().await;
    }
}

/// `name=a,b,c`: a group's name and its members.
fn parse_group(arg: &str) -> Result<Group, String> {
    let (name, members) = arg
        .split_once('=')
        .ok_or("a group is name=member,member,...")?;
    Ok(Group::new(name, members.split(',').map(str::to_owned)))
}

/// A time in microseconds since the Unix epoch, as RFC 3339.
fn rfc3339(micros: u64) -> String {
    i128::from(micros)
        .checked_mul(1000)
        .and_then(|nanos| time::OffsetDateTime::from_unix_timestamp_nanos(nanos).ok())
        .and_then(|at| {
            at.format(&time::format_description::well_known::Rfc3339)
                .ok()
        })
        .unwrap_or_else(|| format!("{micros} microseconds after the Unix epoch"))
}

fn parse_start_from(text: &str) -> Result<(String, u64), String> {
    let (source, at) = text
        .rsplit_once('@')
        .ok_or("give the source workload and its step as SOURCE@STEP")?;
    felixd_core::names::validate_id(source).map_err(|e| e.to_string())?;
    let at = at
        .parse()
        .map_err(|_| format!("{at} is not a step offset"))?;
    Ok((source.to_owned(), at))
}

fn parse_target(to: &str) -> Result<Target, String> {
    if let Ok(offset) = to.parse() {
        return Ok(Target::Offset(offset));
    }
    let at = time::OffsetDateTime::parse(to, &time::format_description::well_known::Rfc3339)
        .map_err(|e| format!("neither an offset nor an RFC 3339 time: {e}"))?;
    let micros = at.unix_timestamp_nanos() / 1000;
    u64::try_from(micros)
        .map(Target::Time)
        .map_err(|_| "the time is before 1970".to_owned())
}

/// The change `--set` and `--unset` ask of a workload's settings.
fn change(set: Vec<(String, String)>, unset: Vec<String>) -> Result<Change> {
    let mut named = BTreeMap::new();
    for (name, value) in set {
        if unset.contains(&name) || named.insert(name.clone(), value).is_some() {
            anyhow::bail!("setting {name} is given twice");
        }
    }
    let set = GuestSettings::try_from(named)?;
    Ok(Change { set, unset })
}

/// The outputs `--read-output` names, by the stream they are on. `None` when
/// it is not given, which keeps the spec's.
fn outputs_read(given: Vec<String>) -> Result<Option<BTreeMap<String, String>>> {
    let mut read = BTreeMap::new();
    for text in &given {
        let Some((stream, name)) = text.split_once('=') else {
            anyhow::bail!("--read-output takes <stream>=<name>, such as wl.temps.out=alert");
        };
        if read.insert(stream.to_owned(), name.to_owned()).is_some() {
            anyhow::bail!("--read-output names {stream} twice");
        }
    }
    Ok((!read.is_empty()).then_some(read))
}

/// The names a `--names` file holds.
fn read_names(file: &Path) -> Result<GuestNames> {
    let bytes = std::fs::read(file).with_context(|| format!("read {}", file.display()))?;
    serde_json::from_slice(&bytes).with_context(|| format!("the names in {}", file.display()))
}

/// The settings a replay runs in place of the recorded ones, if `--set` or
/// `--unset` names any.
async fn trial_settings(
    settings: &felixd_agent::settings::Settings,
    id: &str,
    set: Vec<(String, String)>,
    unset: Vec<String>,
) -> Result<Option<GuestSettings>> {
    let change = change(set, unset)?;
    if change.is_empty() {
        return Ok(None);
    }
    Ok(Some(settings_after(settings, id, &change).await?))
}

/// A `--label` or `--on` label: `KEY=VALUE`.
fn parse_label(label: &str) -> Result<(String, String), String> {
    felixd_core::labels::parse(label).map_err(|e| e.to_string())
}

fn default_node_id() -> String {
    let host = std::env::var("HOSTNAME")
        .ok()
        .or_else(|| std::fs::read_to_string("/etc/hostname").ok())
        .map(|h| h.trim().to_owned())
        .filter(|h| !h.is_empty())
        .unwrap_or_else(|| "node".to_owned());
    format!("{host}-{}", std::process::id())
}

/// Marks `node` as draining and says so.
async fn mark_drain(
    settings: &felixd_agent::settings::Settings,
    node: &str,
    returning: bool,
    replication_factor: u32,
) -> Result<()> {
    drain::mark(settings, node, returning, replication_factor).await?;
    match returning {
        true => {
            println!("node {node} is draining, and gets its workloads back once it is undrained")
        }
        false => println!("node {node} is draining"),
    }
    Ok(())
}

/// Warns when no node but `draining` is up and not draining.
async fn warn_if_alone(
    settings: &felixd_agent::settings::Settings,
    draining: &[String],
) -> Result<()> {
    let report = felixd_agent::ps::ps(settings, &[]).await?;
    if !report
        .nodes
        .iter()
        .any(|n| !draining.contains(&n.id) && n.up && !n.draining)
    {
        eprintln!("no other node is up and not draining, so its workloads wait until one is");
    }
    Ok(())
}

/// Waits up to `timeout_secs` until no live lease names `node` and it has
/// said it will claim nothing, or it is not up. Whether it got there.
async fn wait_drained(
    settings: &felixd_agent::settings::Settings,
    node: &str,
    timeout_secs: u64,
) -> Result<bool> {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(timeout_secs);
    let felix = felixd_agent::felix::Felix::connect(settings).await?;
    let mut last = None;
    loop {
        // Each read is bounded so the timeout holds; a failed one is
        // tried again until then.
        let left = deadline.saturating_duration_since(tokio::time::Instant::now());
        match tokio::time::timeout(left, drain::progress(&felix, node)).await {
            Ok(Ok(progress)) if progress.done() => {
                println!("node {node} holds no leases and claims nothing");
                return Ok(true);
            }
            Ok(Ok(progress)) => last = Some(progress),
            Ok(Err(error)) => eprintln!("reading the drain's progress: {error:#}"),
            Err(_) => {}
        }
        if tokio::time::Instant::now() >= deadline {
            eprintln!("node {node} has not finished draining after {timeout_secs} s");
            if let Some(progress) = last {
                if !progress.held.is_empty() {
                    eprintln!("it still holds {}", progress.held.join(", "));
                }
                if !progress.acknowledged {
                    eprintln!(
                        "it has not said it read this drain mark; a node of an older \
                         build, or one without read on the drains cache, never does"
                    );
                }
            }
            return Ok(false);
        }
        tokio::time::sleep(Duration::from_millis(500).min(left)).await;
    }
}

/// What a halted drain says of the stages it did not reach.
fn left_alone(later: &[Vec<String>]) -> String {
    let nodes: Vec<&str> = later.iter().flatten().map(String::as_str).collect();
    match nodes[..] {
        [] => "no stage was left".to_owned(),
        _ => format!("not drained: {}", nodes.join(", ")),
    }
}

/// Refuses `--upgrade-at N` on a `felixd-sdk` module without `--shadow` or
/// `--shadow-live` unless `--without-shadow` is explicitly passed (#458).
/// Without a shadow run, an SDK handler change that breaks in-flight calls is
/// only caught when `restore` traps at the switch input, poisoning the
/// workload.
#[allow(clippy::too_many_arguments)]
fn check_sdk_upgrade_shadow(
    id: &str,
    bytes: &[u8],
    upgrade_at: Option<u64>,
    rollback_at: Option<u64>,
    from_start: bool,
    shadow: Option<u64>,
    shadow_live: Option<u64>,
    without_shadow: bool,
) -> Result<()> {
    if upgrade_at.is_none()
        || rollback_at.is_some()
        || from_start
        || shadow.is_some()
        || shadow_live.is_some()
        || without_shadow
    {
        return Ok(());
    }
    if let Ok(Some(layouts)) = felixd_core::module::layouts(bytes)
        && layouts.format.starts_with("felixd-sdk.")
    {
        anyhow::bail!(
            "workload {id}: upgrading a felixd-sdk module (layout `{}`) with --upgrade-at \
             requires --shadow or --shadow-live so in-flight calls are tested before the switch \
             (pass --without-shadow to override)",
            layouts.format
        );
    }
    Ok(())
}

#[cfg(test)]
mod tests;

fn parse_service(arg: &str) -> Result<(String, PathBuf), String> {
    felixd_agent::executor::services::Services::parse(arg).map_err(|e| format!("{e:#}"))
}

/// Sets the node's executor services, if it has any, before its agent
/// starts.
fn configure_services(
    services: Vec<(String, PathBuf)>,
    families: Vec<(String, PathBuf)>,
    limit_ms: u64,
    finish_ms: u64,
    tenant: &str,
) -> anyhow::Result<()> {
    if services.is_empty() && families.is_empty() {
        return Ok(());
    }
    let mut sockets = std::collections::BTreeMap::new();
    for (kind, socket) in services {
        anyhow::ensure!(
            sockets.insert(kind.clone(), socket).is_none(),
            "--executor-service names {kind} twice"
        );
    }
    let mut prefixes = std::collections::BTreeMap::new();
    for (prefix, socket) in families {
        anyhow::ensure!(
            prefixes.insert(prefix.clone(), socket).is_none(),
            "--executor-services-of names {prefix} twice"
        );
    }
    felixd_agent::executor::services::configure(
        felixd_agent::executor::services::Services::with_families(
            sockets,
            prefixes,
            Duration::from_millis(limit_ms),
            tenant,
        )?
        .with_finish(Duration::from_millis(finish_ms))?,
    )
}
