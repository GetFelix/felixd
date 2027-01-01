# felixd design

felixd is the first piece of a distributed operating system whose state is a
log. This document covers where that is going, what felixd has to prove first,
and how it maps onto Felix. Felix references are to Felix 0.6 (`c3ec6f00e`).

## Goal

The operating system we want has one source of truth: an ordered, replicated
log of everything that happened. That includes what should run, which machine
runs it, every input a program received and every output it produced. All
other state, from the list of running programs to a program's memory, is
derived from that log and can be rebuilt from it.

That gives an operating system properties that cluster managers built on a
key-value snapshot (Kubernetes on etcd, Nomad on Raft state) don't have:

- A program survives the loss of its machine with no lost or repeated work.
  Restarting from scratch is no longer the only option.
- Moving a program between machines is the same operation as failover.
- Any program can be rebuilt as it was at any past moment.
- Every decision the system made is recorded, in order, with who made it.

Felix supplies the parts that are hard to build: durable streams, quorum
replication, conditional writes, leases with TTLs, resume from an offset, and
per-tenant grants. What it doesn't do is run programs. felixd fills that gap.

### Where Felix fits, and where it doesn't

Felix is the system bus and the system journal. It isn't the kernel. A round
trip through a broker costs far more than local IPC, so Felix carries
coordination and program-level input and output, never syscalls or memory
traffic. Each machine still runs an ordinary host OS. Felix itself is the base
layer and is not scheduled by felixd, much as etcd is not scheduled by
Kubernetes.

### The path

1. **felixd (this repo, milestones M0 to M5).** Deterministic Wasm workloads
   with failover, exactly-once output and replay.
2. **Placement.** Resource-aware scheduling, node labels, spreading and
   draining, all decided through records on the log.
3. **Services.** Workloads that answer requests, with request and reply over
   Felix and name-based discovery. Designed, not built:
   [requests with answers](proposals/457-requests-with-answers.md) and
   [an SDK for programs that wait](proposals/458-sdk.md).
4. **Effects.** Controlled access to the outside world (HTTP, files, clocks),
   with every response recorded as an input so replay stays exact.
5. **Native processes.** Programs that can't be made deterministic, run with
   checkpoint-and-restart semantics instead of replay.

Each step is a separate design. The rest of this document covers step 1.

### The long-term picture

This is where the path leads. It isn't a commitment, but it's the test
each step should pass: does it move toward this?

Every machine runs an ordinary host kernel and felixd. A few machines also run
Felix, which is the one layer the system doesn't schedule. Everything else is
a program on the log, including the scheduler, the name service and the shell's
history.

| OS concept | In an OS built on Felix |
|---|---|
| Process | A workload: a module plus its input streams. Its state is a fold over its inputs, so the record is the process. |
| PID | A workload id, independent of the machine running it |
| Address space | A local cache of the fold, rebuilt anywhere from a snapshot and the input |
| Pipes and IPC | Streams. `a \| b` makes b's input a's output, durable and across machines. |
| Signals | Records on a control stream, ordered with the workload's other input |
| Files | Streams are append-only files. A mutable file is a workload folding edits into contents, so old versions come for free. |
| Namespace | A tree of stream and cache names, with per-user views as in Plan 9 |
| Scheduler | A workload that reads heartbeats and demand and writes assignments, so scheduling decisions are recorded and replayable |
| System calls | Requests on a stream, carried out by a host service whose response comes back as input. Replay reuses the recorded response. |
| Time and randomness | Inputs like any other |
| Users and permissions | Felix tenants and grants. A program's token is its capability. |
| Boot | Reading the desired state and claiming leases. A cold start of the cluster is a replay. |
| Logs, `ps`, debugging | The log already is the history. Debugging is replay. |
| Upgrades | Run the new module over recorded inputs, compare, then switch at an offset (`felixd run --upgrade-at`) |

Programs come in three kinds today, matching steps 1, 4 and 5 of the path,
and a fourth is proposed:

1. **Deterministic** (pure Wasm): full replay, migration and time travel.
2. **Effectful:** replayable, because every effect is recorded, at the cost of
   a round trip through the log per effect.
3. **Native** (existing binaries, databases, GPUs): not replayable.
   Checkpoint-and-restart, with their I/O recorded.
4. **Driver** (proposal): carries out VMs, ports and volumes on one host, so it
   can't be replayed either, and it must not stop on silence. See
   [the rule for losing Felix](#native-programs-and-the-bootstrap-boundary).

A session might look like this. The shell is a later step and the names are
placeholders:

```
$ fx run stats.wasm --in /sensors/temp --as /proc/temp-stats
$ fx at "2026-10-24 14:02" /proc/temp-stats inspect
$ fx why /proc/temp-alerts@9412      # which inputs produced this record
```

The hard parts, besides determinism at the effect boundary:

- **Latency.** Every effect and IPC hop goes through a replicated log, so the
  cost is milliseconds, not microseconds. This is an OS for services, data
  processing, fleets and simulations, not desktops or tight loops.
- **History grows.** Snapshots, compaction and a policy for how far back time
  travel reaches are part of the design, not an afterthought.
- **The log as a bottleneck.** Shard along the namespace so unrelated subtrees
  never coordinate. Programs that span shards need a recorded merge order
  (#25).
- **Secrets on the record.** A replicated history of everything includes
  every secret that passed through it. Secrets stay out of the log
  ([Credentials](#credentials)), and records that are sensitive anyway need
  encryption and redaction.

### Lessons from Plan 9

Plan 9 is the closest ancestor, and it's a guide both to what to do and to
what to avoid. It's discussed in
[discussion #38](https://github.com/GetFelix/felixd/discussions/38).

What to do, as Plan 9 did:

- **One small protocol for everything.** Every resource is reached the same
  way. For us that's Felix's wire protocol. A read-only 9P or FUSE view for
  Linux tools is a later idea, kept off the data path (#78).
- **Names, not addresses.** A program names its inputs and outputs and doesn't
  know which machine serves them. That's what lets a workload move.
- **Per-program views of the namespace.** Isolation comes from what a program
  can see, backed by grants on its token.
- **History you can browse.** Plan 9's dump file system showed each past day.
  The log shows any past offset, and [history stays readable](#history-without-recomputation)
  without rerunning old code.
- **Programs never hold keys.** Plan 9's factotum ran authentication for
  programs. Here [credentials](#credentials) stay with executors and never
  enter the log.
- **Content addressing.** Venti stored blocks by the hash of their contents.
  Modules and snapshot chunks share [one such store](#content-addressed-storage).

What not to do, where Plan 9 went wrong:

- **Don't ask people to leave everything behind.** Plan 9 ran little existing
  software and lost to Unix being good enough. felixd runs beside an ordinary
  host OS, and the [native tier](#native-programs-and-the-bootstrap-boundary)
  runs existing programs unmodified.
- **Don't be distributed without being fault tolerant.** A dead Plan 9 file
  server hung every mount of it, and a lost root server meant a reboot. Here,
  a workload's state lives in the log, not on its server, and a node that
  loses Felix [stops and says so](#native-programs-and-the-bootstrap-boundary).
- **Don't make a remote effect look like a local call.** 9P made a remote read
  look like a local one, so a lost server had nowhere to show up but as a hang.
  [Effects](#effects) are requests with typed outcomes, and "unknown" is one of
  them.
- **Don't let interfaces become untyped strings.** Plan 9's `ctl` files each
  invented their own text commands and errors were strings. Records here have
  schemas and negotiated versions, and [errors have classes](#system-records-and-errors).
- **Don't hide latency behind a familiar interface.** 9P's request-reply
  style suffered over slow links. Every recorded effect costs a round trip
  through the log, so effects never block and that cost gets measured from
  the start.
- **Don't make a program's view of the world hard to see.** Per-process
  namespaces made "which `/net` is this?" a debugging question. A workload's
  bindings [name the stream incarnation](#names-and-incarnations) it reads,
  are on the record, and are shown by replay and, once it exists, `ps`.
- **Don't keep everything forever by accident.** Venti never forgot anything.
  Retention, compaction and redaction are designed in.
- **Don't fix one protocol version for good.** 9P forked into 9P2000.u and
  9P2000.L, and 9front had to replace Plan 9's DES tickets in place. Record
  formats, effect kinds and authentication are negotiated, as Felix's wire
  protocol is.
- **Don't make the system all-or-nothing.** Plan 9's ideas that survived (UTF-8,
  `/proc`, 9P in Linux, QEMU and WSL) could be adopted one at a time. Each part
  of felixd should be useful on its own.

Sources: Pike, Thompson and others, "Plan 9 from Bell Labs" (1995); Pike, TUHS
mailing list, 2023-01-31; Raymond, *The Art of Unix Programming*, ch. 20;
Guardiola, Cox and Van Hensbergen, "Persistent 9P Sessions for Plan 9" (2006);
Van Hensbergen and Minnich, "Grave Robbers from Outer Space" (2005); the 9front
dp9ik design notes. Each decision below cites its own.

### Lessons from Barrelfish

Barrelfish (ETH Zurich and Microsoft Research, 2009) treated one machine as a
distributed system: a kernel per core, no shared kernel state, and OS state
kept as replicas that change by agreement. It never caught on as an operating
system, but its authors wrote down what worked and what didn't, and the parts
that apply to felixd are these.

- **The scheduler's input is a recorded stream of node facts.** Barrelfish's
  System Knowledge Base held three kinds of fact: discovered (ACPI, PCI,
  CPUID), measured (message latency between core pairs), and asserted by hand,
  including quirks that correct wrong discovered data. Here the scheduler is a
  deterministic workload, so what it reads has to be on the record for its
  assignments to replay. Agents and operators append typed node facts:
  discovered ones (instruction set, determinism ABI, cores, memory, NUMA nodes,
  accelerators, effect kinds served), measured ones (broker round trip, step
  throughput, input lag) and asserted ones (failure domain, rack, drain intent,
  overrides). An asserted fact wins over a discovered one. `nodes` stays the
  liveness signal. There is no logic engine: the SKB's Prolog-based engine
  cost about 6,000 cycles for a trivial query and its authors saw "a tradeoff
  between expressiveness and performance", and our queries are filters plus
  a score (#60).
- **Policy stays off the mechanism path.** The SKB "is not directly involved
  in the underlying mechanisms", and the system ran without it, with a worse
  allocation. [Placement](#placement) already has this shape: first claim wins
  is the fallback. Barrelfish's device manager did end up booting devices
  through the SKB, which is the failure to avoid.
- **Every piece of state has a class.** Barrelfish chose a protocol per
  operation: one phase for unmap, two phases only for capability retype. It
  let closely coupled cores share a replica and centralised services that were
  not worth replicating. See [State classes](#state-classes) (#81).
- **Heterogeneity is a CI result.** The multikernel paper was evaluated only
  on x86, and its authors say reviewers caught that. Mixed-ISA boot stayed
  "in principle". Cross-ISA replay is checked in CI, not claimed
  ([Determinism](#determinism), #62). Built: the `cross-isa` CI jobs build
  the example workloads once, replay a fixed set of inputs through them on an
  x86_64 and an aarch64 runner, and fail unless the two digests match line
  for line. A digest line is the sha256 of one step's outputs or rejection,
  of a snapshot taken every 64 inputs (the replay carries on from a fresh
  instance restored from it, as a node does), of the final `inspect`, or the
  class of a failure, including where fuel and memory run out under small
  limits. The `numeric` fixture trains a tiny model in `f32` and `f64` on
  inputs that include signed zeros, infinities, subnormals and NaNs of every
  sign and payload, and outputs the raw bits of its results, so the NaN
  canonicalization the engine is configured with is part of what is checked
  (`cargo run -p felixd-runtime --example determinism` runs it). Stack depth
  is left out, since where a guest overflows still depends on the
  instruction set, so the identifier keeps naming it.
- **Don't build a distributed capability system.** Barrelfish's capability
  operations needed a blocking two-phase protocol, about 8,000 lines, and one
  of its authors calls the capability model "by far the biggest distraction".
  See [Credentials](#credentials) (#74).
- **Queues decide performance.** Barrelfish found "extreme sensitivity to
  message queue lengths". Outstanding effect requests are bounded and queue
  depth is a metric ([Effects](#effects), #71).
- **A machine is one failure domain, and a move can be temporary.** Barrelfish
  said outright that "the complete system is a failure unit", and its later
  work parked a core's state elsewhere during an upgrade and moved it back. See
  [Placement](#placement) and [Upgrading felixd and scale](#upgrading-felixd-and-scale)
  (#82).

What this confirms: placement as policy with a fallback, pinning by instruction
set, per-lease credentials that expire instead of being revoked, effects as
asynchronous requests, and keeping memory and syscall traffic off the log in
the native tier (Arrakis made the same split, the OS as control plane and
applications on the data path). Barrelfish's agreement was cheap because it
assumed the whole machine fails together; felixd pays for fault-tolerant
agreement on every log write, so the classes below matter more here.

Sources: Baumann et al., "The Multikernel", SOSP 2009; Schüpbach et al.,
"Embracing diversity in the Barrelfish manycore operating system" (2008);
Baumann, "Fish in a Barrel", SIGOPS blog (2021); Zellweger, Octopus MSc thesis
(ETH, 2012); Gerber, PhD thesis (ETH, 2018); Zellweger et al., "Decoupling
Cores, Kernels, and Operating Systems", OSDI 2014; Bhardwaj et al., "NrOS",
OSDI 2021; Peter et al., "Arrakis", OSDI 2014 (abstract only).

## What felixd has to demonstrate

- **Failover:** kill a node mid-run, and each of its workloads continues on
  another node. Its output stream has no gaps and no duplicates.
- **Fencing:** freeze a node (`SIGSTOP`) past its lease and resume it. Its
  stale workloads write no output. A snapshot it took before the freeze can
  still land, and is of a correct state (see Resume).
- **Replay:** rebuild any workload at any input offset or time, and print its
  state.
- **Pipelines:** one workload's output is another's input, and failover in the
  middle of the chain loses nothing.

Out of scope for felixd: placement policy beyond "first claim wins" and the
simple scheduler below, CPU and memory limits beyond Wasm fuel and memory
caps, networking, and native processes.

## Architecture

One Rust workspace and one binary.

```
felixd agent      run on every node
felixd run        submit a workload
felixd check      verify output streams against a replay of their inputs
felixd replay     rebuild a workload at an offset or time
felixd at         print a workload's state as of a snapshot, without its module
felixd ps         show workloads, holders, positions and nodes
felixd drain      move a node's workloads off it; felixd undrain lets it claim again
```

| Crate | Owns |
|---|---|
| `core` | Record formats, key and stream names, lease rules, the resume fold. No I/O. |
| `runtime` | The wasmtime host: loading, fuel and memory caps, `step`, `snapshot`, `restore`, `inspect` |
| `agent` | The node loop: watching workloads, leases, feeding input, writing output and snapshots |
| `felixd` | The CLI |

Felix is the only backend. felixd keeps no local state that matters: a node
can lose its disk and rejoin.

## The workload contract

A workload is a Wasm component that implements the WIT world in
`wit/0.6/workload.wit`, workload contract 0.6, or the world of 0.5, 0.4, 0.3 or
0.2 beside it, which the host still runs. [contract.md](contract.md) gives the
interface and what each side guarantees. In short, a fresh instance gets its
settings, from 0.5, and its names, from 0.6, and `step` gets one
input record with its stream (from 0.6, the workload's own name for it), offset, append time, key and, from 0.3, the
authenticated publisher, and returns outputs
addressed by name and key, or rejects the input, or poisons the workload. The
state is snapshotted and restored in chunks, and `inspect` returns it as JSON.
A component of the 0.1 contract is refused.

The component gets no WASI imports: no clock, no randomness, no files, no
network. Anything it needs from the world, including the current time, arrives
as an input record. With the same inputs, a workload therefore always produces
the same outputs and the same state, which is what lets a second node take
over and a replay land on the state the original had. Wasm floating point is
deterministic apart from NaN bit patterns, and wasmtime's NaN
canonicalization covers that.

Each call into the workload runs with a fuel limit and a memory cap. Both are
in the workload's spec, set by `felixd run --fuel --max-memory`, so every node
runs it under the same limits and fails it at the same step. The Wasm stack
size and the bounds on tables, table elements, instances and memories are
fixed in felixd itself. A whole snapshot or restore, every chunk call
together, runs under its own `snapshot_fuel`. A snapshot that runs out of it
is abandoned, not a failure: nothing is written, the previous snapshot stays
current, and the workload resumes from it. A restore that runs out leaves the
workload to an operator, who can raise the limit. A workload that runs out of
fuel in `step` or traps, in `step`, `snapshot` or `restore`, returns `poison`, or returns
something the contract forbids, is stopped and marked failed. It isn't retried,
because a deterministic failure would fail again on any node.

A call can run for as long as its fuel allows, so `step`, `snapshot` and
`restore` run on tokio's blocking threads, at most one per core at a time,
and each workload's lease renewals run in a task of their own. A long step
then delays only its own workload, never another workload's renewals or the
node's entry in `nodes`. A node compiles each module once: workloads that
need the same module at the same time wait for one compile, and at most one
compile per core runs at once.

Where fuel runs out and where the stack overflows depend on the code wasmtime
generates, so they can move between wasmtime versions. Every node must run the
same felixd build. Recording the build in the spec, so that a node running a
different one refuses the workload, is an open question.

## Data model

Everything lives in one Felix tenant, in a namespace per cluster. The
namespace must already exist: `felixd run` does not create it, and fails with
the control plane's HTTP error if it is missing. `felixd run` creates the
caches and streams below with three replicas and `Quorum`
consistency by default, so losing one broker loses no acknowledged write and
stops no claim. `--replication-factor 1` is for a single development broker.

| Resource | Kind | Key or name | Value | Written by |
|---|---|---|---|---|
| `sys.specs` | stream, 1 shard, `Quorum` | | spec records: workload id and spec. A record's offset is its version, so the stream is every workload's spec history | today `felixd run`; end state: admission ([Submitting work](#submitting-work)) |
| `workloads` | cache | workload id | the latest spec record's spec and offset, and the state (`running` or `stopped`; `failed` only where a build before #238 wrote it): module hash, input stream, output stream, snapshot interval, fuel and memory limits | admission, and the operator for admission's own spec. A failure stays on the output stream (#238) |
| `leases` | cache, TTL | workload id | owner node id, lease epoch (0 until the claim has taken one) | agents, with `cache_put_if` |
| `epochs` | cache | workload id | the last lease epoch handed out | agents, with `cache_put_if` |
| `nodes` | cache, TTL | node id | felixd version, `max_workloads`, workloads held | each agent |
| `modules` | cache | sha256 of the module; `<sha256>/<n>` for the chunks of a module over 8 MiB | the module bytes, or for a larger module a manifest and then its chunks ([Modules](#modules)) | submitters (`felixd run`) |
| `wl.<id>.out` | stream, 1 shard, `Quorum` | | output records | the lease holder, with `publish_if` |
| `wl.<id>.snap` | stream, 1 shard, `Quorum` | | snapshots | the lease holder |
| `wl.<id>.arch` | stream, 1 shard, `Quorum`, only with `archive_every` | | every Nth snapshot, whole ([History without recomputation](#history-without-recomputation)) | the lease holder |
| `wl.<id>.calls` | stream, 1 shard, `Quorum`, only with `answers` | | the calls other workloads asked of it, copied from their outputs, and the holders' claims ([operating.md](operating.md#calls-between-workloads), #457) | the lease holder |
| `wl.<id>.placed` | stream, 1 shard, `Quorum` ([Placement rules](#one-placement-authority-per-workload)) | | placement records, at least one per claim ([records.md](records.md#placement-records)) | the lease holder |

A workload's input is any stream: one written by an outside producer, or
another workload's `.out`. v0 reads one shard of one stream per workload.
Claim, failure and needs-operator records on another workload's `.out` are
not inputs, and neither are rejections or outputs under another name than
`out`: the owner, `felixd check` and replay pass over them, so only outputs
addressed to `out` reach `step` ([Pipelines](#pipelines)).

Each output record carries a small header: the input offset that produced it,
its index among that step's outputs, and the lease epoch of the owner that
wrote it. The output stream also holds claim records, one per takeover, which
carry the new owner's epoch and the `sys.specs` offset of the spec it runs,
and a failure record when the workload fails. Each snapshot carries the input offset it covers and the output tail
at that point.

Today `felixd run` creates the workload's streams through the control plane's
REST API (`/v1/tenants/{tenant}/namespaces/{namespace}/streams`). A workload
admitted through intake gets its streams from admission's projector instead, with
admission's credential ([Submitting work](#submitting-work)). Other agents never
create streams.

A create that Felix answers with 409 counts as done if its message says the stream or cache
already exists, even if it exists with other settings than felixd asked for. The shared system
streams and caches answer that way on every `felixd run`, so reading each back would send the
control plane a request for every one. Any other 409 counts only if the stream or cache can be read back. Felix
also refuses a stream under the name of a deleted one until the cluster has finalized stream
incarnations, and a control plane that no broker registers with, as in the single-broker test
stack, never does. `felixd run` then fails with Felix's reason, rather than going on to wait for
a stream that does not exist. Admission's projector, which creates an accepted workload's
streams, logs the same reason and retries every second, so later decisions wait behind it until an
operator finalizes incarnations.

Running `felixd run` again for an existing id appends a new spec record and
points `workloads` at it. The cache only moves forward: a write naming an
older record than the one there is dropped. Agents run a spec only if its
record says the same thing as the cache value, so everything that ran is in
the history. A running workload whose spec changes restarts under the new
one: the agent stops the task, releases the lease and claims it again, and
the next owner's claim names the new record. A new module or input stream
would not reproduce what the streams already hold, so `felixd run` refuses
that change once the output or snapshot stream has a record, unless it is an
[upgrade](#switching-to-the-new-module) at a later input, and an agent
refuses to run a spec whose module or input differ from the spec the output
stream's first claim names. Claims only move forward too: each claim carries
the highest spec record claimed so far, like the epoch floor, and an agent
refuses a spec record below the last claim's floor, which is what a node with
a stale watch holds. A floor is permanent: moving `workloads` back to an
older record below it is refused, and recovery is a new record above it. A
claim from an older build carries no floor and resets it to zero, which is
safe only because every node must run the same felixd build. `felixd check`
applies the same rule, so it judges a claim the agent refused as not run.
Finding the last claim pages back from the tail a few
records at a time. It checks both before its lease claim, so a
refused spec takes no epoch, and again once its own claim is on the stream,
when no other claim can still land first. Either way the workload is left to
an operator. `felixd run` refuses to point `workloads` at its record if the
entry already names a later one, which happens when another submit won or
`sys.specs` was recreated. New code goes under a new id.

`felixd check` and `felixd replay --diff` run the module and input of the
first claim's spec, and judge each input under the limits of the spec whose
claim covers it: a claim's spec applies from the input after the last output
before it. A claim its owner refused, under another module or an older
record, is passed over.

### Modules

A module is a WebAssembly component, named by the sha256 of its bytes. It can
be up to 64 MiB. Felix refuses a cache value that is too large (a 20 MiB one
was refused, below), and felixd writes at most 8 MiB to Felix at once, so a
large module cannot always be one cache value. The `modules` cache stores a
module like this:

| Module size | Under its sha256 key | Under `<sha256>/<n>` |
|---|---|---|
| up to 8 MiB | the module, raw | nothing |
| over 8 MiB | a manifest: the length and the sha256 of each chunk | chunk `n`, 4 MiB each and a shorter last one |

The 8 MiB line is the most a build from before chunking could store. Anything
such a build could hold stays one raw value, so running `felixd run` again on
a 6 MiB module with a new build cannot leave an older node a manifest it would
read as a module that does not match its hash.

A reader tells the two apart by the first bytes: WebAssembly starts with
`\0asm` and a manifest is JSON. It checks every chunk's length and hash as it
reads it, then the joined bytes against the key, so a missing chunk is an
error that names it (`chunk 2 of module <sha256>, in modules, is missing`)
and a wrong one fails the workload as poison. Nothing runs on a module that
fails a check. Every reader goes through `felixd_agent::module_store::fetch`:
nodes starting a workload, `felixd check`, `felixd replay` and admission's
projector. It reads four chunks at a time.

The writer, `module_store::put`, stores the chunks first and the manifest last,
so a manifest never names a chunk that was not written. Putting the same
module again rewrites the same bytes, which also repairs a chunk that was
lost. Nothing deletes chunks, so a put that fails part way, or a module admission
rejects, leaves chunks no manifest names. A submitter needs write on `modules`
as before; the chunks are keys in the same cache, so no grant changes.

Admission's projector, which records an accepted spec while it holds the lease,
reads the whole module with `fetch`, so a large module costs it the full fetch
once per accepted request. Cache keys cannot be probed without reading the
value, and the hash check is what makes a skip record, which is permanent, a
true statement: a spec whose module is missing or wrong is never recorded as
runnable.

Why 4 MiB chunks and 64 MiB: a chunk well under the largest value Felix took
keeps one write small. 64 MiB is sixteen chunks. Reading one chunk after
another cost about 70 ms per MiB (below), so a node that takes over a workload
with a module of that size waits several seconds before it can compile it, on
top of the lease timing; the limit stops that wait growing without bound.
Real components are far smaller, so this is headroom and not a target.

Admission's limit is `max_module_bytes` in its policy, 64 MiB by default and
compiled into the admission module. An admission module built before this
limit rose still rejects modules over 8 MiB with `module_too_large` until
`felixd init` runs with a newer one.

Measured on a GitHub Actions runner with one broker and one replica, by
`FELIXD_MEASURE_MODULES=1 cargo test -p felixd --test module_size --
--nocapture`. Times vary between runs. The chunked rows read and wrote one
chunk at a time; the build described above does four at a time, so it should
be faster, but that was not re-measured.

One cache value, written with a single put:

| Size | put | get |
|---|---|---|
| 1 MiB | 1.7 to 2.2 s | 30 to 40 ms |
| 5 MiB | 0.20 to 0.33 s | 120 to 150 ms |
| 20 MiB | refused after 0.7 to 1.1 s | |

The first put into a new cache pays for setting it up, which is why 1 MiB is
slower than 5 MiB. The 20 MiB put started sending before the broker stopped it,
so the refusal takes as long as it takes to push part of the value; Felix
drops the connection instead of answering with a clear error
([#196](https://github.com/GetFelix/felixd/issues/196)).

A chunked module, through `module_store`:

| Size | put | fetch |
|---|---|---|
| 20 MiB | 2.2 s | 1.4 s |
| 64 MiB | 7.2 s | 4.5 s |

Takeaway: values up to 5 MiB store in a fraction of a second, a 20 MiB value
does not store at all, and a module of any size up to 64 MiB takes a few
seconds to upload and about 70 ms per MiB to read back.

## Pipelines

A pipeline is workloads that read each other's `.out`. Nothing about a stage
is special: a downstream is an ordinary workload whose input stream happens to
be fenced by someone else. Its exactly-once output and resume rest on one
property of that stream, which the upstream's fencing gives: a record on it is
never rewritten or removed, so every reader at an offset sees the same record.

A downstream steps the outputs of one name: `out`, or the one its spec names
in `reads_output` (`felixd run --read-output wl.temps.out=alert`). The others
are passed over like claims. So an upstream that writes `errors` and
`warnings` feeds two workloads from one stream, and no module has to call its
output `out` for another to read it. The name is part of the input: once the
workload has output it can't change, as its input can't.

An upstream takeover leaves its marks on the stream, and a downstream reads
through them:

- A claim lands between two outputs, possibly in the middle of one step's
  batch when the previous owner left a prefix of it (Felix#1630). The
  downstream passes over the claim. Its inputs keep their offsets, gaps and
  all, so its own headers and the fold do not move.
- Outputs written by a stale owner before the claim are on the stream once,
  in order, by the upstream's fence. The downstream sees each once, wherever
  the claim fell.
- Generation-start records take offsets and are never read back, as on any
  input.

So a downstream's step sees the same inputs, with the same metadata, on every
node and in `felixd check` and replay, and its own fence makes its output
exactly once. `crates/agent/src/input.rs` is the one place that decides what a
record on another workload's `.out` gives a step.

Spec history applies to a downstream like any workload: its input is the
upstream's stream name, so pointing it at another upstream once it has output
is refused by `felixd run` and left to an operator by an agent. Recreating an
upstream under the same id is the incarnation problem ([Names and
incarnations](#names-and-incarnations)), solved only in part: a node that
finds its input ending before the inputs its output or snapshot shows it
stepped, when it resumes or when its subscription goes back below its
position, records needs-operator. A recreated input that has already grown
past that offset is not detected and
is read as if it continued the old one, until Felix exposes incarnations to
clients (#133).

`felixd check` judges each stage against its input as it stands, and checks
stages upstream first. Each stage's input is then read after the stage before
it was checked, so `--complete` on every stage says that every input on the
first stage's input when it was checked went through the last.
`felixd check --id <last> --upstream` checks a whole pipeline from its last
stage. `felixd replay` works stage by stage.

`tests/pipeline.rs` runs three stages, each on its own node with a spare,
and loses the holder of each in turn: stage one's new holder dies after half
a batch lands, stage two's is frozen past its lease and woken after a third
node took over, and stage three's is killed. Every stage must then hold what
an uninterrupted pipeline writes and pass `felixd check --complete` and
`replay --diff`. CI runs it on one broker and on three.

## Leases and failure detection

A lease is an entry in `leases` with a TTL (default 10 s, at least 2 s,
`felixd agent --lease-ttl-ms`). An agent claims a workload with `cache_put_if`
on "absent", which the broker grants only once it counts the previous lease as
expired or deleted. The holder renews every TTL/3 with `cache_put_if` at the
version it last wrote. A refused renewal means the lease is gone: the agent
stops the workload at once. A renewal whose answer is lost is read back: the
lease value names the holder's epoch, so finding it at a newer version means
a renewal landed. It is counted from the send of the earliest renewal still
unanswered, since that may be the one that landed. A claim whose answer is
lost is not adopted; it expires unused.

A claim that wins then takes its epoch: one more than the larger of the last
epoch in `epochs` and the epochs on the last records of the output and
snapshot streams. It
writes that to `epochs` with `cache_put_if` at the version it read, then
rewrites the lease with the epoch, again with `cache_put_if`, and only then
runs anything. A claimer that was frozen after winning and lost its lease
meanwhile fails one of the two writes and gives up. The counter makes epochs
unique and growing; the output tail keeps a new epoch above every epoch
already written even if `leases` or `epochs` is recreated and starts again.
The one assumption is that `epochs` is not recreated while a holder that has
not written anything yet may still be running: its epoch is then on no
record, so the next claim could get the same one.

A holder that finds a record from a later epoch on the output stream renews
its lease at once, conditional on the version it holds. A read would not do,
because Felix does not yet define how fresh a cache read is after a leader
change, and a stale read can still show the holder's own lease. If the
renewal is refused, a later owner has taken over and the holder stops. If it
is applied, the lease is still its own: epochs went backwards, which nothing
can repair automatically, so it logs an error and marks the workload failed
with that reason instead of stopping and claiming again.

An agent that cannot reach Felix pauses its workloads once its own clock says
two thirds of the TTL have passed since it sent the last successful renewal,
which is before any other node can claim. A paused workload writes nothing.
If a renewal it sent is then applied at the held version, the lease never
lapsed, so no other node can have claimed, and the workload carries on. It
stops when a renewal is refused, or when a renewal error comes after the
deadline, and a renewal unanswered for a TTL counts as an error. Stopping at
the first lapse would turn every slow renewal into a lost workload, a claim
and a replay: more load on a cluster that is already slow. The clock is a monotonic one, so a
change to the wall clock doesn't move it.

When Felix is slow, leases can lapse in bulk, and claiming them all back at
once makes it slower still: each claim is three writes plus reads of the
output stream, and the workload then replays. Three rules keep an agent from
feeding that loop. It makes at most 8 claims at once, counting the lease
writes and the drain mark and epoch floor reads they need; the earlier checks
of the spec and output stream are not limited, so one stream that hangs does
not block every claim. While any of its
renewals is slow (it took more than TTL/6, half the time a renewal has), new
claims wait for one renewal interval without a slow one, but at most TTL/3,
so a node on a cluster that stays slow still claims, only more slowly. And
after losing a workload, or failing to claim it, it waits before trying again:
TTL/12 to TTL/6 at random the first time, doubling with each loss in a row up
to one TTL. A claim held for six TTLs, however it ended, starts the count
again. None of this
changes who may hold a lease; it only delays claims. If the agent is frozen, its clock is
wrong, or the broker expires the lease early, fencing (below) still keeps the
output correct. The lease only decides who should run; it is not what keeps
the output correct.

Lease exclusivity rests on the clock of the broker leading the `leases`
shard. That leader decides when a TTL has passed and writes the expiry, and an
expiry is permanent once written: a leader whose clock jumps forward expires
leases early, and a later fix to the clock does not bring them back (Felix
`docs/cache-on-log.md`, the expiry pass under "TTL"). A leader change can move
the decision to a broker whose clock disagrees. So two agents can each believe
they hold the same workload for a while. That never makes the output wrong,
because output safety rests on the `publish_if` fence and the epochs below,
not on the lease. A wrong clock costs duplicate work and refused writes.

An agent never adopts a lease it finds under its own name. A restarted agent
waits for its old leases to expire, so two processes configured with the same
node id can't both believe they hold a workload. On a clean shutdown (Ctrl-C
or SIGTERM) an agent deletes its leases with `cache_delete_if`, so another
node can claim at once.
Only a holder fails a workload, and the failure is fenced by epoch like an
output. The holder renews its lease the same way first, and gives up if that
renewal is refused. Then it appends a failure record to the output stream
with `publish_if` at the tail it just read, unless the last record there is
from a later epoch. Everything below a later owner's claim is from earlier
epochs, so the record lands only before any later owner has begun. A node
frozen after the renewal, while another took over, therefore can't fail the
workload the other node now runs: its append is refused and it finds the new
owner's claim. The record names the spec version (the `workloads` cache
version) the workload failed under and the reason, and it is the only place
the failure is kept: no node writes the spec, which stays `running` (#238).
No claim is ever appended after a failure for its spec, so the failure stays
the last record until the spec is written again. An owner that finds a
failure record for its own spec version or a later one, while claiming or at
its expected tail, stops instead of running, and a node looks before it
claims, so a failed workload costs no epoch on each node. Every node then
leaves the workload alone until its spec changes or goes: the watch restarts
the task under a new spec, and a node also looks every 30 s, to catch a
rewrite of the same value at a later version. A failure record under an older
spec version is from a run before the spec was written again, and is passed
over. `felixd ps` reads the failure there. The holder keeps renewing the
lease until the failure is recorded, so a slow write doesn't let the lease
lapse before it lands.

A node of a build before #238 still writes `failed` into the spec after the
record, with the node role's old write on `workloads`. Every build reads that
`failed` as before, so a cluster mid-upgrade agrees on which workloads failed.
`felixd init` no longer grants that write, and does not take it back from a
namespace that holds it ([Grants](#grants)).

A workload that needs an operator is recorded the same way, with a
needs-operator record instead of a failure, and the spec is left `running`
([System records and errors](#system-records-and-errors)). The record lands
only before any later owner has begun, and a claimer that finds it last
before its claim, or past the tail when its claim is refused, stops instead
of claiming after it.

A workload whose replay differs from its output stream fails as poison, and
the holder writes a divergence record just before the failure record, the same
way, so the failure says where and on which build it happened
([System records and errors](#system-records-and-errors)). A build from before
the record reads it as an unknown kind, which matters only for a workload that
has failed already ([records.md](records.md)); there is no switch.

A holder retries a run that fails on an error from Felix, such as a broker
that is down or a stream it cannot read, because the next attempt resumes from
what the streams hold. It does not retry for ever. A run is stuck when its
attempts have failed for `--stuck-after-ms` (60 s by default, never below the
lease TTL) with no progress in between. An attempt makes progress if it steps
an input beyond the furthest any earlier attempt of this holder stepped, or
appends a record to the output stream; progress starts the count again. An
attempt that only reconnects, or replays inputs the stream already covers,
makes none. The holder remembers the furthest input in memory, so a long
replay that fails at its first new append counts as stuck one bound after
that first failure. A quiet workload makes no progress either, so an attempt
that ran for the whole bound before it failed also starts the count again:
time spent running well is not time spent stuck, and a quiet stream whose
connection drops now and then is left alone. `--stuck-after-ms 0` turns the
bound off.

When a run is stuck the holder:

1. Appends a degraded record, the way it appends a needs-operator record: it
   renews its lease, then writes with `publish_if` at the tail, behind
   everything of earlier epochs. It tries up to three times.
2. Deletes its lease with `cache_delete_if` at the version it holds, whether
   or not the record landed, so another node can claim. If Felix will not take
   the record, it is logged and the lease is released anyway.
3. Leaves the workload alone for `--degraded-backoff-ms` (120 s by default),
   which it keeps in memory, so another node gets a turn. A new spec record
   starts it afresh.

The spec stays `running` and no other node is held back. Another node claims
it after its random claim delay. While a scheduler runs and the workload is
assigned to the node that gave up, the others wait for that node, which still
says in `nodes` that it takes work, for up to `--assignment-bound-ms` first
([Placement](#placement)). The record is described under
[System records and errors](#system-records-and-errors).

A build from before the record cannot read it, and the holder cannot tell
which nodes are old. An old node that claims a workload whose last record is a
degraded one fails it as poison, because it reads the record as an unknown
kind. One that meets it as the first record of the stream never claims: it
logs that it could not read the output stream and tries again. A workload that
reads the stream needs an operator. So during a rolling upgrade, run the new
build with `--stuck-after-ms 0` until no old node is left.

Agents watch `workloads` with retained values. When a watch ends they open
a new one, which redelivers every current spec first and says how many. Once
all of them are in, the agent stops the workloads that were not among them:
they were deleted or stopped while no watch was open.

Agents watch `leases` with retained values. When an entry expires or is
deleted, any agent may claim it, after a random delay so that one node does
not grab everything. Takeover doesn't rely on the broker sending an
expiry event: each agent also knows `expires_at_millis` from the watch and
tries a claim after it passes. It waits at most one TTL between tries, so a
local clock behind the broker's, or a delete the watch missed, costs at most
a TTL. A clock ahead of the broker's costs a refused claim, never a second
owner, since only the broker decides that a lease is gone.

Each agent writes itself to `nodes` every TTL/3 with a TTL, so a dead node's
entry goes away about when its leases do. It says which agents are up and
how full they are, and `felixd ps` shows it. The only decision that reads it
is whether to wait for a workload's assignee ([Placement](#placement)).

Without a scheduler, placement is "first claim wins" with a per-node cap: an
agent holding `--max-workloads` (default 64) claims nothing more until one of
its workloads ends, and every claim waits a random time of up to
`--claim-delay-ms` (default 1 s). The agent sees placement only through the
`Placement` trait in `core`, so the scheduler ([Placement](#placement)) came
in without touching the lease code.

`felixd drain <node>` writes a mark under the node's id in the `drains` cache,
with no TTL; `felixd undrain` deletes it. Each agent reads its own mark every
second. Once it finds one, every workload it holds stops the way a clean
shutdown stops it: the work is dropped, renewals end, and only then is the
lease deleted with `cache_delete_if` at the held version, so another node can
claim at once instead of after the TTL. The mark is read again right before
every claim, since the last regular read can be a second old, or much older
in a process that was stopped, so a drained node takes no new work. A read
that fails means no claim, so a node needs read on `drains`. A broker that
answers that it does not know the cache counts as "not draining" only until
the node has once found the cache: after that it is a broker restarting or not
serving it yet, and the answer is unknown. That is kept per process, so a node
that restarts while the broker does not serve `drains` yet reads "not
draining" until it finds the cache. Tasks for new specs still start on a
drained node, but they wait until the mark is gone.

A claim that read the mark just before it was written can still land. So a
node counts its claims between that read and the end of the claim, and puts
the mark's nonce in its `nodes` entry as `draining` only once it has read the
mark and none are under way. Any claim it starts after that finds the mark.
`felixd drain` picks a new nonce for each mark, so an acknowledgement left
from an earlier drain, before an undrain, does not count for this one.

A drain needs nothing new for safety. Releasing is what a clean shutdown
already does, and a write the old holder still has in flight meets the new
owner's claim like any stale write
([Exactly-once output](#exactly-once-output)). In the TLA model it is a crash
followed at once by the lease expiring, which the model already explores. Two
things are not guaranteed: a node of an older build ignores the mark, and a
node that cannot read the mark keeps what it holds while its renewals still
succeed. `felixd drain --wait` returns once no live lease names the node and
the node acknowledges this mark, or it is down, since its leases expire. A node that
is stopped with a claim under way is not up and can land the claim when it
wakes; it releases it at its next read. `--wait` gives up after
`--timeout-secs` (300) with exit code 1, which is what a node of an older build
or one that cannot read `drains` gets, since it never says `draining`.
`felixd ps` shows such a mark as `pending`. Draining the last
node that is up leaves its workloads with no holder; they stay `running` and
`felixd ps` shows them waiting until a node can take them.

While a scheduler runs, a node that reads its mark appends a node fact saying
it is draining within half a second, and its `nodes` entry says so too, so no
node waits for it. The scheduler moves the node's assignments to other
nodes, so the workloads it releases go where the scheduler puts them instead
of to whichever node claims first. A node's assignments are left alone after
an undrain; nothing is moved back.

## Operating a cluster

`felixd ps` reads everything it shows from the caches and streams, so any
machine with read grants sees the same thing and no node's own view goes into
it. For each workload:

- **State.** `stopped` comes from the spec, and so does `failed` where a
  build before #238 wrote it there. Otherwise `failed`, with the class and
  reason, comes from the last record on the output stream when it is a
  failure under the spec's cache version or a later one. The next two also
  come from the last record, and only when it names the spec record the spec
  comes from. `needs-operator`, with the
  reason and detail, when it is a needs-operator record. `degraded`, with the
  class, node and detail, when it is a degraded record: the holder gave up on
  the workload and no holder has written its claim record since. Otherwise `running` when a lease
  with an epoch exists, `claiming` when the lease has no epoch yet, and
  `waiting` when there is none.
- **Divergence.** A line below the table with the input and output that
  differ, the node and epoch that found it, the digests of both sides and the
  build, when the output stream ends on a divergence record for this spec
  record, behind the failure record and any other note after it, within the
  stream's last 8 records. A claim or an output after it means a holder has run since, and it is not shown.
- **Holder and epoch.** The lease's owner and epoch, and whether that node is
  draining. With no holder, the epoch of the last record on the output stream.
- **Outputs.** The output stream's tail.
- **Positions.** For one input, the next input the workload steps: past the
  input of the last output or rejection, or of the latest snapshot, whichever
  is later. Lag is the input's tail minus that. A step that wrote no output
  and is in no snapshot does not show, so the position can be behind the
  holder by the steps since; it is never ahead. For several inputs, each
  input's position is how far it is merged (the last merge log record's
  `next`), and a separate line gives the next step on the merge log against
  its tail. Lag counts records on the stream, claims included when the input
  is another workload's output.

- **Assigned.** While a scheduler runs, an `ASSIGNED` column gives the node the
  scheduler assigned the workload to and the offset of that assignment on
  `wl.scheduler.out`, such as `node-2@912`. A holder that differs from it took
  the workload by first claim wins, or before the assignment changed.
- **Held at.** With a scheduler, `HELD_AT` is the holder's claim epoch and, when
  an assignment placed the claim, the assignment offset it acted on
  (`3@912`). `ASSIGN_LAG` is how many offsets of `wl.scheduler.out` that
  assignment is behind the one now in force for the workload (offsets need not
  be dense, so it is a difference, not a record count): `0` when current,
  `ahead` when the held offset is higher than the one in force (a restarted
  scheduler rebuilt its table from earlier output), `epoch` when the two were
  written by different scheduler epochs, so no difference is taken, `trimmed`
  when the held offset is below the oldest record `wl.scheduler.out` still
  holds, so what that assignment said can no longer be read (a line below the
  table says so; `HELD_AT` still shows the offset), and `-`
  when the claim was not placed by an assignment or none is in force. In
  `PLACED` and `HELD_AT`, `?` means the holder has a claim but its placement
  record could not be read (the line below the table says why), and `-` means
  nothing holds the workload. Both come from the
  placement record and the scheduler's output, so they show what was recorded,
  not what a node believes. A node's own `assignments` offset is in the nodes
  table below.
- **Stale spec.** A line below the table when the holder's latest fact names
  its claim, at the lease's epoch, with an older spec record than the one in
  force: `wl: running a stale spec: the claim names spec record 7, 12 is in
  force`. A holder of an older build, or one whose fact `ps` did not find,
  shows no line.

For each node: whether it has an entry in `nodes`, how many live leases name
it, its `--max-workloads`, its version and whether it is draining: `yes`, or
`pending` while it is up and has not said it read its mark. An entry this build
cannot read shows as up with its version unknown. Drains are
in [Leases and failure detection](#leases-and-failure-detection).

While a scheduler runs, three more columns say whether each node has read the
assignments naming it ([Status names what it acts on](#status-names-what-it-acts-on)).
`ASSIGNMENT` is the offset of the newest assignment in force that names the
node, in the table or a group record, or `-` for none. `READ_TO` is the
`assignments` of the node's latest fact: the next `wl.scheduler.out` offset it
had not read, `?` from a node of an older build, `-` when `ps` found no fact
within the last 4,096 records of `sys.facts`. `READING` is `current` when that
offset is past the assignment, `lagging` when a fact appended at least a second
after the assignment landed is not, `not-yet-reported` until such a fact
arrives, `unknown` for an older build, and `-` with no assignment. A line
below the table explains `lagging` and `not-yet-reported` when either shows.

A `degraded` workload needs no action to carry on: its spec is still
`running`, and any node may claim it. The state lasts until the next holder's
claim record is written. If it keeps coming back:

1. Read the line `ps` prints below the table. It has the class, the node that
   gave up and the error.
2. Search that node's log for `stuck, recording it and releasing the lease`.
   The line has the workload, the epoch and the node, and the `retrying`
   warnings before it show each error.
3. A node that cannot reach Felix at all loses its leases first, at two thirds
   of the TTL, so `degraded` usually points at the workload's own streams or
   module. If it comes back on every node, look there. Draining the node only
   moves the problem.

`felixd_degraded_total` on a node's metrics counts how often it gave up
([Metrics](metrics.md)). Cluster-wide counting, and keeping every node from
claiming a workload that fails everywhere, is
[#99](https://github.com/GetFelix/felixd/issues/99).

A `failed` workload whose failure is `replayed output differs` or
`records ... that differ from this workload's output` has a divergence line
under its failure line. The digests are of the output the stream holds and
of the one this node's replay produced, so a different build, or a module that
is not deterministic, shows as two different digests for one input. They
cover the whole output as compared, not only its payload, so they differ from
the payload digests `replay --diff` prints. To dig
further, `felixd replay --id <id> --diff` replays the inputs on your own
machine, names the divergence record when it finds the same output differing,
and `--module` tries another module against the recorded outputs.

## Exactly-once output

Every write to the output stream is a `publish_if` at the offset the writer
expects to be the tail. `publish_if` is a compare-and-set on the whole shard
(`crates/sdk/felix-client/src/client/commit.rs:162-181` in Felix), and every
`.out` stream has one shard.

The claim fences the stream. Before a new owner reads anything to resume
from, it appends a claim record carrying its epoch at the output tail it read
along with the epoch floor when it took the lease, not at a fresh tail. A
claimer frozen between taking its epoch and writing the claim would otherwise
land its claim after a later owner's. Once the claim is on the stream, a
resume after an error does not claim again. A refused claim means someone
else appended first, and the records past that tail decide: one from a later epoch means this owner is
superseded and stops, its own claim means an earlier attempt whose answer was
lost landed, and anything else is claimed after. Then:

- If a stale owner wakes up and writes, the write is refused, because the
  claim moved the tail past what the stale owner expects. The records it finds
  at its expected tail include the claim, from a later epoch, so it stops
  without writing anything more. This holds when the new owner has written no
  output, for example because its input is idle.
- If the stale owner writes before the claim lands, the claim is refused and
  lands after it. The new owner then resumes past those outputs like any
  others, and because the workload is deterministic they are what it would
  have written.

The safety argument has two layers. The fence alone guarantees that nothing
from a lower epoch lands after a claim, so the epochs on the stream never
decrease and two owners never take turns. Determinism adds that what a stale
owner wrote before the claim equals what the new owner would have written.
Anything recorded that is not a deterministic function of the input, such as
a merge order (#58) or an effect (#27), may rely only on the first.

Each input offset's outputs appear once, in order. Without the epoch, a stale owner that finds the new owner's
identical records would skip them and write after them, and the two would take
turns on the stream. A new owner that finds a later epoch already on the
output stream when it resumes stops too.

A refused or lost answer to `publish_if` is never retried blindly. The
writer reads the stream from the offset it expected, as the Felix docs say to
do, and decides on what is there:

- Its own records: the write landed. An output batch skips them and writes
  the rest, a claim counts as made, a failure record as written.
- A record from a later epoch: someone else owns the workload. The writer
  stops without writing anything more.
- Nothing: the write did not land, or has not yet. It is sent again at the
  same offset, so if the first one lands after all, one of the two is
  refused and the next read finds it.

`tests/answers.rs` covers each with faults that drop the request before it
lands (`drop-append`, `drop-claim`, `drop-failure`) or lose the answer after
it lands (`lose-append-answer` and the like), and with an owner frozen after
a lost answer while another takes over. That owner has a long TTL, so its
own lease check does not stop it: the later owner's records do.

A batch is not all or nothing. Felix ships a `Quorum` stream's records to
followers by bytes, so a batch of several records can reach a follower in
part, and a follower promoted with part of a batch keeps that part (Felix
`docs/atomic-commit.md`, What atomic covers). The writer gets an error, so
after a failed append any prefix of the batch may be on the stream. felixd
relies on two things here:

- An owner whose append fails reads the stream at the tail it expected, and
  `output::reconcile` skips the records of its batch it finds there. It
  writes only the rest.
- An owner that dies instead leaves the prefix to the next one. The fold
  skips outputs by `(input offset, index)`, not by input, so the next owner
  runs that step again, drops the outputs already on the stream and writes
  the rest. A resume can start in the middle of a step.

`tests/batches.rs` leaves a prefix with the `append-prefix` fault and checks
both cases with `felixd check --complete`, on one broker and on the
three-broker cluster. The model lands part of a batch with `DeliverPrefix`
(`FelixdPartial`). Whether Felix should make a conditional batch all or
nothing, or document the prefix as part of its contract, is GetFelix/felix#1630.

A workload with no output for an input writes nothing, so the output stream
alone cannot tell the new owner how far its predecessor got. That is fine: the
new owner replays from the snapshot and only skips outputs that are already on
the stream. Workloads that produce no output are replayed a little further,
not wrongly.

## Resume

A new owner:

1. Appends its claim to `wl.<id>.out`, as described above.
2. Reads the latest record on `wl.<id>.snap` and calls `restore`. With no
   snapshot it starts from the workload's initial state at input offset 0.
3. Reads the last output record, passing over claims. It names the input
   offset `k` that produced it.
4. Subscribes to the input with `subscribe_from(snapshot offset + 1)`. For
   inputs up to `k` it runs `step` and drops the outputs, which are already on
   the stream, after checking each against the record in its place. From
   `k + 1` on it writes them.

This is the fold in `core`, and the same fold drives replay.

While it is replaying inputs before `k`, the owner takes no snapshot. The
output stream's tail is ahead of the workload's state then, so a snapshot
would claim outputs it doesn't cover, and an owner that crashed after writing
it would resume past them and write them again.
`a_snapshot_is_not_taken_while_replaying` in `tests/restart.rs` covers it: a
first owner writes 100 outputs and no snapshot (`skip-snapshots`), a second
replays them all and crashes after its first snapshot, and a third must
produce the rest exactly once.

Felix drops records for a slow subscriber by default, and a jump in offsets is
how that shows. Offsets that hold no event also jump, so when the next input
offset is past the expected one the owner reads the range in between and runs
whatever records it finds first. It never steps past a missing record. A
read stops short at what the broker has committed, which can lag the tail
just after a leader change, so a page that makes no progress is read again
and, after 20 s, is an error rather than an empty range.

A stream's tail is not where its last output is. When a Felix broker starts
leading a shard at a new generation (a promotion after a broker is lost, either
end of a shard move), it appends a generation-start record. The record takes
an offset and is never read back, so `.out` and `.snap` can end in offsets
that hold no record. The fold compares the last output's offset with the
snapshot's output tail rather than the stream's tail, and a stream with no
output records is one with no outputs, whatever its tail. A conditional write
still expects the raw tail, so a refused write that finds no records in
between just retries at the new tail. `generation_starts_after_failover` in
`tests/cluster.rs` kills the broker that leads `.out` on a three-broker
cluster and checks the output with `felixd check`.

Some states can't be resumed from on any node, and the design is to refuse
them rather than guess: a snapshot or output record that doesn't decode, a
fold that finds outputs missing or out of place, a replayed output that
differs from the stream, a record at the tail that differs from the owner's,
or a step whose output (or a snapshot) is larger than one write to Felix may
hold (8 MiB, against Felix's 16 MiB frame limit). The owner logs an error and
marks the workload failed with the reason. Only Felix errors are retried.

Every write to Felix is measured first. A request that would not fit in the client's frame limit
(16 MiB by default; cache values and conditional publishes travel as base64, so about 12 MiB of
payload) fails with `TooLarge`, which names the key or stream and the most Felix takes. Felix
itself drops the connection for an oversized frame, which the client reports as a failed write
and reconnects on, so the caller could not tell it from a broker going away and would retry it
for nothing. `TooLarge` is never sent, so it never reconnects, and an output append that gets it
marks the workload failed at once. felixd's own writes stay under `MAX_WRITE_BYTES`, so this is the
backstop for a smaller frame limit and for any other caller of `Felix`.

Snapshots are written every N inputs (default 1000) and, with
`snapshot_every_ms`, at the first input of each interval of that length,
counted from the Unix epoch: an input whose append time falls in a later
interval than the previous input's. The append time is the broker's stamp on
the input record, so every node picks the same inputs, and a slow input still
gets snapshots. With `snapshot_every_fuel`, a snapshot is also written after
the input at which the fuel the steps spent since the last one reaches that
much ([State size](#state-size)). Any trigger restarts every count. Each carries the
writer's epoch and is appended with `publish_if` at the snapshot stream's
tail as the owner last saw it, so a stale owner cannot write a snapshot after
a later owner's. A refused write rereads the records past that tail: a
snapshot from a later epoch means this owner is superseded and stops; ones
from its own epoch or earlier are a stale owner's that landed first, which
determinism makes correct, so it writes after them. A new owner that finds a
snapshot from an epoch above its own stops at once, as it does for an output
record, rather than ignoring it: a later owner exists, and that owner's claim
on the output stream would stop this one at its next output anyway. The
snapshot stream has no claim of its own, so a stale owner can still append a
snapshot after the new owner's claim until the new owner writes one. That
snapshot is of a correct state, by determinism.

`tests/fence.rs` freezes nodes past their leases: a holder of an idle
workload, one frozen before its claim, two frozen in turn across two
takeovers, and one frozen with a snapshot taken, whose snapshot lands after
the takeover and which a third owner restores and resumes past. Most have a
long TTL and their lease ended early, so their own lease check passes when
they wake and only the streams can stop them. The cluster CI job runs them
on three brokers.

## Checking output

`felixd check` runs each workload's module over its whole input stream, from
its initial state, and lines the outputs it produces up with the records on
the output stream by their headers. Once Felix has deleted the head of the
output stream, it starts from the oldest snapshot the workload keeps instead
([Retention](#checking-from-a-snapshot)). Each record should match the next
replayed output. It reports:

- a gap: a replayed output missing from the stream while a later one is there;
- a duplicate: a second record for the same input offset and index;
- a record out of order: one for an output before one already on the stream;
- an epoch regression: a record, output or claim, whose epoch is below an
  earlier record's;
- a record that differs from the replay, or that the replay did not produce,
  or that does not decode;
- a snapshot whose output tail does not split the output stream at its input
  offset X: every record below the tail must be an output of an input up to
  X, and every record from it on an output of a later input. A resume from
  such a snapshot would skip or repeat outputs.

Claims are not outputs, so they are matched to nothing; only their epochs
are checked. With `--complete` it also reports outputs missing from the end of
the stream.
Without it those are not a finding, since a running workload may not have
caught up. The snapshot stream is read first, then the output stream, then
the input, so every output a snapshot counts is on the stream read and every
record checked was produced from inputs the replay sees. A step that fails ends the
replay there, as it ends the workload on every node. Every failover test ends
with `felixd check --complete`.

The M1 failover test (`crates/felixd/tests/failover.rs`) runs Felix, three
agents and six workloads on one input with a steady producer. Every 3 s it
SIGKILLs the live agent holding the most leases and starts it again 1.5 s
later under the same node id, which then waits for its old leases to expire
like any other node. A lease can still name a node that already died, so
only a live holder counts as a kill; with none, the loop looks again 250 ms
later. Every other restart sets `crash-after-append-sent`, so that node also
aborts by itself between sending an append and acting on its answer, and the
loop starts it again. Pull requests run the loop for 30 s and a nightly job
for 10 minutes. At the end every output stream must equal an uninterrupted run
and pass `felixd check --complete`.

## Replay

`felixd replay --id <workload> --to <offset | time>`:

1. Turns a time into an input offset with `offset_for_time`: the state as of a
   time includes every input appended before it. An offset includes that
   input.
2. Picks the snapshot with the highest input offset at or before that point
   and restores it on a fresh instance, under the limits in the spec. Without
   one it starts from the initial state.
3. Range-reads the inputs after the snapshot up to the target, runs `step`, and
   prints `inspect()`.

`felixd replay --id <workload> --diff [--from <offset>] [--to <offset | time>]`
replays the range the same way, from the nearest snapshot before `--from`, and
compares each output it produces with the one on the stream by input offset,
index and the sha256 of the payload. It stops at the last input with a
recorded output, since the workload may not have reached later ones. The first
divergence is reported with the input offset, the epoch of the record, the node
its epoch's claim names and both digests, and the command exits with 1. That
checks determinism; CI runs it on every example workload after a takeover.

With `--module`, the same comparison checks an upgrade; see
[Checking an upgrade](#checking-an-upgrade).

Replay needs no lease and writes nothing. It should run anywhere with read
grants, but it reads the input and snapshot streams' tails with a refused
conditional write, so for now it needs publish grants on those streams too
(Felix #1621). `felixd check` has the same gap. A node reads its input's tail
with a read past the end instead, which Felix refuses with the tail, so a node
needs only read on its inputs.

### Checking an upgrade

To see whether a new version of a workload's module still produces the outputs
on the stream, run it over the recorded inputs:

```
felixd replay --id orders --diff --from 120000 --module orders-next.wasm
```

`--module` takes a component file, or the sha256 of one in the `modules`
cache. The diff runs the new module from input 120000 on and compares each
output with the recorded one. If none differs it prints
`inputs from 120000 below 150000: 30000 outputs match` and exits with 0.
Otherwise it prints the first input whose output differs, with the node, the
epoch and both digests, and exits with 1. `--all` lists every input that
differs.

Before it can run input 120000, the new module needs the state the workload had
there. There are two ways to get it. The replay can restore a snapshot, which
is quick. Or it can start from the initial state and run every input before
120000, which takes as long as the history is long. Stderr says which, for
example for a workload that snapshots every 1000 inputs:

```
started from the snapshot of input 119999
```

**When a snapshot can be used.** A snapshot is the state the workload saved
after some input. Its layout is the format of that state: how it is split into
chunks and what the bytes mean. A new module can restore a snapshot only if it
understands the layout the old module wrote. A module says what it understands
in a custom section of its component named `felixd.snapshot`, which names the
layout it writes and the other layouts it can restore
([contract.md, Snapshot layouts](contract.md#snapshot-layouts)).

Every snapshot on the stream was written by the module that ran its input,
which is the one module in the spec unless an
[upgrade](#switching-to-the-new-module) took over earlier. `felixd run` refuses
a different module once the output or snapshot stream has a record, except as
an upgrade. So the question is whether the new module understands the layout
of the module that wrote the snapshot.

| The replay finds | It starts from | stderr says |
|---|---|---|
| `--from-start` | the initial state | `started from the initial state, as asked` |
| no snapshot before `--from` (always so with `--from 0`, the default) | the initial state | `started from the initial state` |
| a snapshot, and the new module is the workload's own or understands its layout | the nearest snapshot before `--from` | `started from the snapshot of input N` |
| a snapshot, and the new module does not understand its layout | the initial state | `started from the initial state, since ...` and the reason |
| a snapshot the new module says it understands, but its `restore` traps or runs out of fuel | nowhere: the command stops | `snapshot not readable by the new module` and the snapshot's input offset |

The reason in the fourth row is one of three. The module the workload runs
declares no layout, so only it can read its snapshots. The new module declares
no layout. Or the layout of the snapshots is neither the new module's `format`
nor in its `reads`.

The last row is an error, not a divergence of outputs. It exits with 1, as
every error and every divergence does, so tell them apart by the output: a
divergence is on stdout, and this is only on stderr. `--from-start` runs the
check without reading the snapshot.

A diff starts at input 0 unless `--from` says otherwise, and no snapshot is
before input 0. To check from a snapshot, pass a `--from` after one.

`--module` without `--diff` prints the new module's state at `--to`. It
restores the nearest snapshot before the end of the replay, by the same rules.
The new module runs every input of the replay, including ones after an upgrade
the spec already holds. Without `--module`, a replay switches modules where the
spec says.

### What-if: every decision a module would change

`--diff` answers "does the new module write the same records?" and stops at
the first that differs. Before switching a controller (admission, the
scheduler, any workload whose outputs are decisions) to another policy, the
question is wider: over the last month, which decisions would it have made
otherwise, and how? `--placements` answers that for the scheduler as a
fleet-level fold. What-if answers it for any workload, record by record:

```
felixd replay --id admission --what-if --module admission-next.wasm --from 2026-11-18T00:00:00Z
```

It runs the module over the recorded inputs exactly as `--diff --module`
does: the same snapshot rules, skips, limits and upgrades, and the same end,
the last input with a recorded output. For each input it lines up the
decisions the stream records (outputs, the rejection, effect requests) with
the module's, by index, and keeps the input when any differ. It writes
nothing, needs no lease and needs the same grants as `replay`.

The report starts with a summary and lists every changed input:

```
module admission-next.wasm over inputs 4120 below 9310: 5190 inputs, 37 with a changed decision; 31 changed, 4 added, 2 removed
  out: 29 changed, 4 added
  rejection: 2 changed, 2 removed
1 requests unanswered, 0 recorded responses withheld; changed decisions after the first are marked
input 4188 output 0: changed
  recorded:  rejection 3, "quota"
  candidate: out, key 7370656331, "accepted spec-c1"
input 5032 output 1: added, unanswered
  candidate: request felixd:time/now@0.1.0, no credential, body empty
```

Stderr says where the replay started, as for `--diff`.

A decision shows its address (output name and key, rejection code, request
kind and credential) and its bytes: UTF-8 text up to 120 characters, or
otherwise the first 16 bytes in hex with the length, and its sha256 in
`--json`. `--json` prints one object with the range, the start, the summary
and every changed input, for scripts, `fx` and mission control. The exit
status is 0 whatever changed, as for `--placements`: a changed decision is
the answer, not a failure. Use `--diff` to gate on "nothing changes".
A range with no recorded decision to compare is an error, since a report over
no inputs would read as a pass, and a `--to` past the last recorded decision
is said in the report and in `asked_end`.
Without `--module` the workload's own modules run, upgrades included, and
every decision matches, which checks the replay itself.

`--from` and `--to` take an input offset or an RFC 3339 time, so "the last
30 days" needs no offset lookup. `--from` takes a time for `--diff` and
`--placements` too.

**Effects are record-only.** Replay never calls an executor, and a what-if
does not either. A recorded response is an answer to one request, so the
module gets it only when it asked that same request at the same input and
index: the same kind, credential and body, held or not as recorded. Then it
reads the recorded answer, as on any replay. Otherwise:

- A request the module asks that the stream does not record (a new prompt, a
  different VM size, a request the old policy never made) is **unanswered**.
  Nothing answers it; it stays outstanding for the rest of the replay, as it
  would against an executor that never replied.
- A recorded response whose request the module did not ask, or asked
  differently, is **withheld**: the module does not step it.

The report lists both, and marks every changed decision on an input after
the first unanswered request or withheld response as `after an unanswered
request`, since the module may be acting on answers the history cannot
supply. Decisions before that point are exact.

Two alternatives were set aside. Answering the module's new requests with a
made-up outcome (`unknown` or `timeout`) keeps it going, but the report would
then present decisions taken on an answer nobody gave as what the policy
would do. Stopping at the first new request (the proposal in NineLives'
inference-as-effect.md) is exact but ends a month-long what-if at the first
changed prompt. Running on, marking what follows, keeps both the reach and
the honesty.

Not part of what-if:

- Comparing models or anything else that needs the effect performed again.
  That is a shadow evaluation: send the requests to an executor, write the
  answers to a separate stream, then replay over them. It writes, so it is a
  separate command.
- Live inputs after the command (#365) and the switch itself, which stays
  `felixd run --upgrade-at`, after `--shadow`.

### Switching to the new module

Once the diff matches, make the new module the workload's at an input:

```
felixd run --id orders --input orders-in --upgrade-at 150000 orders-next.wasm
```

Inputs from 150000 on run the new module, and every earlier input keeps the
old one, so the outputs already on the stream stay what a replay produces.
Choose an input after the last one the workload has run. `felixd run` refuses
an input at or below the highest one with an output or a snapshot, and a module
that cannot restore the state of the one it replaces (the same layout rules as
a diff from a snapshot). The workload keeps running throughout: the agent
restarts it under the new spec, as for any spec change, and the owner resumes
as before. The new spec keeps the old one's other settings
(`--snapshot-every`, `--keep-snapshots`, the limits, the group) unless the
command names them, and a flag it names replaces only that setting, so an
operator who means to change the module changes nothing else. An upgrade
cannot unset an optional setting: a run of the current module without
`--upgrade-at` writes every setting from its command, and one left out takes
its default.

The spec records the module that began the workload, in `module`, and a list of
`upgrades`, each an input offset and a module hash. For a workload with several
inputs the offset is the merge log's, as for outputs. Input `n` runs the module
of the last upgrade at or below `n`. Because `module` never changes, the rules
that compare it, the lineage and the refusal of a changed module, are the same
as before.

At the upgrade's input the owner takes a snapshot of the old module's state in
memory, starts the new module and restores that snapshot into it. Nothing is
written to the snapshot stream for the switch itself. A node that resumes from a snapshot
loads the module that ran the snapshot's input and carries on to the upgrade
the same way, so every node reaches the same state at the same input. If the
new module traps while restoring, the workload fails as poison, like any trap.
`felixd check` and `felixd replay` switch modules at the same inputs, using the
upgrades of the latest spec that ran.

The owner on the old spec keeps running until its agent sees the new one, and
it must not leave a snapshot past the upgrade's input: a node that resumed from
it would never run the switch. So `felixd run` writes an upgrade record to the
snapshot stream before the spec, with `publish_if` at the tail it checked. If a
snapshot landed after the check the write is refused and `felixd run` asks to
be run again. An owner whose spec record comes before the upgrade record writes
no more snapshots once it has seen it, either on the stream when it starts or
as the record that refused its own snapshot write. The spec naming the upgrade
is written after the record, so its owner is not held back, and neither is the
owner of any later spec. If `felixd run` stops between the two writes, the old
spec keeps running without snapshots until the next `felixd run`.

An upgrade can also change the workload's settings, with a new module or with
the one running: `felixd run --upgrade-at N --set limit=40` needs no module
file, and the settings it does not name stay. The switch is the same one, into
an instance that was given the new settings, so a limit changes at the same
input on every node and in every replay. `felixd replay --what-if --set
limit=40` lists first what the limit would have changed over the recorded
inputs, and `--shadow` checks it as it checks a module. What the workload's names
are bound to changes the same way, with `--names`.

`--upgrade-at next` names no input: the workload's holder picks it. `felixd
run` writes a spec whose `change` holds the module, and the settings and names
where they change. The next holder goes to the end of what an earlier one
stepped and stops there, before input N. It starts the new module with its
settings and names, restores the state into it as the switch would, and says on
`sys.facts` that the change can start at N, or in the module's own words why it
can't. It then waits as it does before a provisional upgrade. `felixd run` reads
the answer and writes a second spec, with the upgrade at N or without the
change, and the workload goes on under that. So:

- No input is guessed, and none runs under both. The holder that said N had not
  run it, and nothing runs it before the second spec.
- A change the module cannot make fails nothing. The workload runs on as it was.
- A holder that dies while it waits is followed by one that says the same. If the
  first answered N, inputs below N run under the old module whoever steps them.
- With several inputs, N is the entry after the last on the merge log.
- Two changes with no input between them are two upgrades at one input. The last
  one counts, and takes over from what ran the input before. Before the first
  input N is 0, and the workload begins with the change. A copy of another
  workload begins with the state of its seed, which the module has to read.
- An alarm that comes due while the workload waits is one more entry behind the
  change. The module that takes over is given it.
- The workload stands still between the two specs, and starts twice.
- When no node runs the workload, `felixd run` waits `--wait-secs` and takes the
  change back. If it dies between the two specs the workload waits: run it again,
  or `felixd run --withdraw-upgrade`. `felixd ps` says that it waits.

It needs record level 19. Admission refuses a request with a change, since it
could not settle one yet.

Outputs are not held back the same way. An output the old module writes at or
past the upgrade's input is replayed under the new module when the new spec
resumes, and a different result fails the workload as a divergence. Choose an
input far enough ahead of the live one that the agents have the new spec by
the time it arrives.

Every node must run a build that knows the upgrade record before anyone uses
`--upgrade-at`: an older build cannot read the snapshot stream once the record
is on it. A later spec must keep the upgrades already recorded, so `felixd run`
and the agents refuse one that drops or changes them once the workload has
output. Two `felixd run`s racing on one workload are not fenced against each
other: one that read the spec before the upgrade was recorded writes a spec
the upgrade record does not hold back. The new module's in-memory snapshot at
the switch is metered like any snapshot, and running out of snapshot fuel
there fails the workload, since the switch cannot be skipped.

A module that cannot restore the old one's state, because it changes the
snapshot layout and declares no reader for the old one, can still take over
with `felixd run --upgrade-at N --from-start` (#380). The new module builds
its state instead: each holder that reaches N runs it from the initial state
over every step before N, under the spec's skips, drops what it produces, and
then steps N. A replay or check that reaches N does the same, so all of them
agree. It is refused when any step before N is no longer on Felix (the input,
the merge log or a source of it), for a workload that binds effects, whose
recorded responses answer requests the new module never made, and for one
that keeps a bounded number of snapshots, whose nodes may delete those inputs
before every holder has rebuilt. A holder that rebuilds keeps its lease while
it does, and a step that fails there is poison, as it would be on any node.
Check the new module first with `felixd replay --diff --from-start --module`.
The spec needs record level 6. Admission moving to owners
([proposals/380-workload-owners.md](proposals/380-workload-owners.md)) is
what it was built for: `sys.intake` is never trimmed.

Upgrades are an operator action. `felixd run --upgrade-at` writes the spec
directly and does not go through admission, which rejects a request that names
upgrades. A rollback is a new upgrade to the old module at a later input.
`felixd run --rollback-at` writes one without the old module's file: it takes
the module and settings the spec ran before its latest change of either, the
module from the `modules` cache, and runs the usual upgrade checks, so an old
module that cannot restore the new one's snapshots is refused.
`felixd run --dry-run` makes the same checks against the live spec and history
(the input not yet run, the snapshot layout, the settings carried over) and
prints the spec it would write, without writing it, the module or any stream.
`felixd run --upgrade-at --shadow N` runs the new module over the last N
recorded inputs first, from the snapshot before them, and refuses the upgrade
if any input fails it; outputs that differ are counted, not refused. There is
no way yet to shadow-run the new module on live input after the command, up
to the switch (#102).

## Grants

`felixd init` writes these as Felix RBAC policies for three roles per
namespace, `role:felixd.<namespace>.node`, `.admission` and `.submitter`
(`felixd_core::grants`), and writing them again is a no-op. An operator
assigns principals to the roles. Felix grants a stream by name or a whole
namespace's streams, and allows only, so the `sys.*` streams live in their own
namespace, `<namespace>.sys`: a node's grant on every workload stream then
reaches none of them.

| Principal | May |
|---|---|
| Node | Read every stream of the namespace and of `<namespace>.sys`, and every cache; publish to `sys.facts`; write `leases`, `epochs`, `nodes`, `views` ([Views](#views)) and `chunks`, where a holder keeps the chunks of its archived snapshots (#77). A lease template for publish on each of `wl.{leases}.out`, `.merge`, `.placed`, `.snap` and `.resp`, from which the brokers mint a holder's lease token (#74); a template grants nothing by itself, so a node writes a workload's streams only with the token of a lease it holds. With `init --grant-wide-publish`, also publish to every stream of the namespace (`wl.*` and inputs too), for brokers that mint no lease tokens and leases under 3 s. No control plane rights, and nothing else in `<namespace>.sys` |
| Admission | Read `wl.admission.out`, `sys.specs`, `modules` and `chunks`; publish to `sys.specs`, the only role that may; read and write `workloads`; `stream.manage` over the namespace's streams, to create an accepted workload's streams (it can also delete or patch them, see below), and none in `<namespace>.sys`; read and publish `sys.revocations` and `sys.grants`, publish to `sys.intake` to hand them to admission, and `rbac.view` over the tenant, to copy Felix's revocations with the rules that reached each principal (#394), and the tenant's rules when they change ([typed requests](proposals/typed-requests.md)). A node holds it with `--admission-token-file` and its control plane token |
| Submitter (`felixd run`) | Put on `modules` and `chunks`, read `secrets` (#77); read `modules`, so a start that names a module it doesn't upload can see that it is there and its length, and with that the module of any workload whose spec it reads (#468); publish to `sys.intake`; read `wl.admission.out`, `sys.specs` and `workloads`. Nothing else. Admission records the requester, and the requester of a workload's first accepted request, or of a first request refused only for what it reads, owns it: a change or stop from any other submitter is rejected as `not_owner` unless the policy lists it as an operator (#380). A policy that lists requesters limits who may ask at all. A spec reads another workload's streams only if both have one owner or the policy lists the stream as shared, and other streams only if the policy allows them; otherwise `not_reader` |
| Operator (`felixd init`) | Create both namespaces, the caches and system streams, and the roles' policies (`rbac.view`, `rbac.policy.manage`); write admission's own spec directly. With `--grant-trim`, also the node's `stream.trim` on the namespace and `sys.facts` (below); with `--grant-wide-publish`, the node's publish on the namespace. The one direct write left. Not written by `init` |
| Operator (`felixd run` without admission, a system workload) | Read and write `workloads`, `sys.specs` and `modules`, and create streams and caches. Not written by `init` |
| Driver of a plugin, `driver-<plugin>` (a driver process, [driver workloads](driver-workloads.md)) | Written only by `init --grant-driver <plugin>[=<controller>[/<view>]]`, once per plugin. Read and write the plugin's keys, `<plugin>.*`, in `driver-leases` and `driver-epochs`, and no other plugin's; read `driver-hosts`, `observed`, and the plugin's keys in `desired`, where a controller that is not a workload writes what it wants of each resource; with a controller, also the plugin's keys of its view, `views/<controller>/<view>/<plugin>.*`, and its output stream, to read and check an entry's output. Publish on the plugin's event stream, `obs.<plugin>`. Lease templates for publish and subscribe on `drv.{driver-hosts}.actions`, so a host claim's token writes only that host's action log, and for write on `observed/{driver-leases}`, so a resource claim's token writes only that resource's entry. A host's key in `driver-hosts` and `driver-host-epochs`, `<host>.<plugin>`, is granted to that host's driver principal alone, by whoever makes it (`felixd_core::grants::driver_host_policies`). Nothing by wildcard but the plugin's key prefixes, and nothing in `<namespace>.sys` |
| Viewer (`replay`, `check`, `ps`, `at`) | Read every stream, `sys.specs` included, and every cache but `secrets` (named one by one, since Felix grants only allow and a wildcard would reach the chunk secret); write nothing. Written by `init` (#452). It reads every workload's inputs, outputs and snapshots. `check` and `replay` ask a stream's tail with a read past its end, so the read grant is enough |
| Operator (`felixd drain`, `felixd undrain`) | Write `drains`; create it through the control plane. Not written by `init` |

The node role's write on `workloads`, with which builds before #238 marked
a workload failed, is not in the table either: `felixd init` no longer writes
it, and a failure stays on the output stream. Running `init` on a namespace
that holds it is not an error and does not take it back, because an older
node still in the cluster needs it: without it, such a node that finds a
failure retries the write for as long as it holds the lease. `init` prints a
note while the rule is held. Once every node runs #238 or later, remove it with
the control plane's RBAC API. Do not run a node of a build before #238 against
a namespace that a later `init` set up.

The node role's `stream.trim` is not in the table because `felixd init`
leaves it out unless asked. (Admission's `stream.manage` includes trim, see
below.) `felixd init --grant-trim` adds two rules to the node role: it may trim every
stream of the namespace, and `sys.facts` by exact name (the one system stream
it may trim, so that `sys.specs` stays out of reach), which the scheduler's
holder trims under `--keep-snapshots`. Without it, history deletion stays off: a workload
with `--keep-snapshots` still records its floors, and its nodes delete nothing
(see [What a node needs](#what-a-node-needs)). Running `init` again without
the flag does not take the rules back; remove them with the control plane's RBAC
API. The nodes need new tokens to carry them, and Felix puts them in a token only
after the fleet has finalized `head_trim`.

Residual of `--grant-trim`: Felix grants a stream by its exact name or a whole
namespace's streams, so a node's credential can trim any stream in the
namespace, not only the ones felixd deletes from. felixd deletes inputs and
workloads' outputs, but only as far as the readers it knows allow
([Retention](#retention)); a compromised node, or any program holding the node's
token, can also trim a stream a reader felixd does not know needs, or
`wl.admission.out`, whose decisions spec records name for good. The node's publish grant
has the same reach, but publishing only appends, and a trim erases history for
every reader and cannot be undone. That is why it is opt-in. The rule on
`sys.facts` adds one more: any node's token can trim it above the scheduler's
floor, and the next scheduler resume then finds its history gone and needs an
operator, which leaves placement at first claim wins until it is fixed. A grant per
workload would need admission to write RBAC policies when it accepts a
workload, and putting `.snap` and the merge log in a namespace of their own
would rename every existing stream, so neither is done. Per-lease tokens
(#74) narrow publish ([Credentials](#credentials)); trim has no lease
template yet.

Residuals of `stream.manage`: Felix has no create-only stream action, and
`stream.manage` over `<namespace>/*` also covers deleting or patching a
stream and operating its consumer groups (`group.manage`). Admission's
credential can delete, patch or trim any workload stream, with or without
`--grant-trim`. Nothing in `<namespace>.sys` is in its reach.

`felixd init` audits before it writes. It lists every rule and role
assignment, needs `rbac.view` over the whole tenant because the control plane
filters the listing to the caller's scope, and refuses, writing nothing, if a
felixd role holds a rule `felixd_core::grants` does not give it, if a felixd
role inherits another role, or if one principal holds two of the roles.
Namespaces ending in `.sys` are refused everywhere, since `x.sys` is `x`'s
system namespace.

### Migrating the system streams

Before the split `sys.specs`, `sys.intake` and `sys.facts` lived in the
workload namespace, and a node's publish grant on every stream of it still
reaches them. `felixd init` is what grants nodes publish on
`<namespace>/*`, and it refuses, writing nothing, while any of them exists;
that check is what protects an upgrade. Agents hold no control plane rights
and do not check. A fresh namespace is the simplest move. To keep the namespace:

1. Stop every agent and every `felixd run`.
2. Delete `sys.specs`, `sys.intake` and `sys.facts` from the workload
   namespace through the control plane (`DELETE
   /v1/tenants/<tenant>/namespaces/<namespace>/streams/<stream>`). Their
   history goes with them: spec offsets restart, so a workload that ran
   before must be resubmitted under a new id.
3. Delete the `workloads` entries of the workloads you do not resubmit.
4. Run `felixd init`, which creates `<namespace>.sys` and writes the grants,
   then start agents and resubmit.

In v0 any node may write any workload's output. Fencing keeps that correct,
but a compromised node could write garbage. Per-lease tokens close that
([Credentials](#credentials)) once the namespace no longer holds the node's
wide publish rule.

## Retention

`keep_snapshots` (`felixd run --keep-snapshots K`) keeps a workload's last K
snapshots and deletes the history its resume no longer reads: from `.snap` and
the merge log, from the workload's own `.out` and `.placed`, and from its inputs. A stream
that other workloads read is deleted only as far as all of them allow, see
[Streams other workloads read](#streams-other-workloads-read). Without
`keep_snapshots` nothing is deleted and a workload's streams grow for as long as
it runs.

After each snapshot the holder writes, it appends a trim record to
`wl.<id>.out` ([records.md](records.md#output-stream-records)) naming the
floors below which this workload's resume reads nothing:

- `.snap` below the lowest offset any kept snapshot reads, its manifest or a
  chunk it shares with an older snapshot;
- the merge log below the oldest kept step, whose entry is kept for its
  `next` and its append time;
- each input below the record that step read, with one input, or below the
  entry's `next`, with several, the entry's own record kept.

The holder then deletes `.snap` and the merge log up to those floors, with
Felix's conditional head trim (`trim_before`; see "Conditional head trim" in
Felix's `docs/durable-storage.md`). Both streams are the workload's own, so
only its holder deletes from them, up to the floors in its own record. The
scheduler's holder also deletes `sys.facts`, below its floor for that input
([The scheduler's facts](#the-schedulers-facts)). The holder then goes on to its
`.out` and its inputs, which other workloads may read too.

```mermaid
sequenceDiagram
    participant H as Holder
    participant O as wl.id.out
    participant S as wl.id.snap and merge log
    H->>S: write a snapshot
    H->>O: trim record with the floors (publish_if at the tail)
    O-->>H: landed
    H->>S: trim_before the floors, at each stream's tail
    S-->>H: reads below the floors are refused
    H->>H: then .out and the inputs, below every reader's floor
```

The order is the point. The record lands on `.out` first, and only then does
the holder delete, so a crash at any moment leaves less deleted than the last
record says, never more. A holder that crashed between the two leaves a record
with floors not yet deleted. The next holder reads the last trim record when
it resumes and deletes up to its floors before it steps anything, so the
repair needs no new input. Deleting again below a floor already deleted to
writes nothing. The deletion is not fenced like the record is: a holder
superseded just after its record landed may still delete, which is safe
because its floors are below the snapshot the next holder resumes from, and
floors never go back.

A trim is itself a record on the stream it trims, at the stream's tail, and
Felix applies it only if the holder names that tail exactly. The holder
therefore asks at the tail it expects. Felix may answer that the tail is
different: another writer appended, or the holder's tail is stale, as a read
can be after a leader change. For the streams only the holder writes, `.snap`,
the merge log and `.out`, the holder does not retry at the tail Felix names.
Retrying would be safe for `.snap` and the merge log, because a trim only hides
offsets below a floor the record on `.out` already names, so giving up there is
a cheap, conservative choice. It costs at most one snapshot interval of extra
history: the next snapshot write refreshes the `.snap` tail, and a resume probes
the true tail. For `.out` the refusal is also the fence: a holder a later one
has superseded finds that the tail moved, and must not trim at the new one.
Streams that others append to, `sys.facts` and the inputs, are asked again at
the tail Felix names. The snapshot writer, the merge log append and the output
log, which also write at the tail, carry on from the tail Felix reports, or
past the trim record that landed on their own stream. Felix leaves trim records out of what it
returns to readers (felixd skips claims itself, not trim records on `.snap` or
the merge log), so a stream with a gap in its offsets is read as before.

A resume reads back the last stepped record for its append time
(`snapshot_every_ms`), so that record stays above the floor. Every read that
walks back from a tail stops at the oldest offset Felix holds rather than
asking below it. That holds for Felix's own age and size retention too: a walk
that used to fail on `CursorTooOld` now ends quietly. When retention has
removed the last stepped record, the resume has no append time for it, so the
next `snapshot_every_ms` snapshot can fall on a different input than an
uninterrupted run's. Outputs are unaffected.

A new owner reads the last trim record on `.out` when it resumes and never
writes floors below it. After `keep_snapshots` is raised the last trim stands
until the kept snapshots pass it. Snapshots already deleted do not come back,
so a raised value takes effect as new snapshots are written.

The oldest kept snapshot is the one with the lowest step among the last K on
the stream, not the first of them: a stale holder's snapshot can land after a
newer holder's and be behind it. A holder trims only once the newest snapshot
on `.snap` is its own. This is a second guard: a later holder's snapshot lands
only after its claim is on `.out`, and that claim makes this holder's trim
append fail. Once it is the holder's own, every snapshot written later is from
this epoch or a later one and at or past a kept step, so the floors never go
back, and `trim::plan` refuses one that would.

The record goes on `.out` with `publish_if` at the tail like an output, so a
stale holder's is refused by the next claim. A crash before it lands changes
nothing, and one after leaves a record the next holder passes over, like a
claim, and finishes the deletion for. Resume, reconcile, `felixd check` and
downstream readers pass over it. The TLA models include the deletion and check
these floors against it ([formal.md](formal.md#trimming)).

### What a node needs

Deleting needs two things from Felix, and a node without them still runs the
workload:

- **The fleet has finalized `head_trim`.** Until then a cluster refuses every
  trim, and a single broker allows them from the start. Finalizing it is a
  one-way step: a trim record is storage format v7, which an older broker
  cannot open, so take a backup first (see `head_trim` in Felix's upgrade
  guide). `deploy/compose.yaml` and the test stacks finalize it
  after the brokers are up.
- **The node's token carries `stream.trim`.** Run `felixd init --grant-trim`
  to give it to the node role over the namespace's streams and `sys.facts`,
  and read the residual under [Grants](#grants) first: it lets any node erase
  any stream in the namespace, and felixd itself then deletes inputs and other
  workloads' outputs, which readers it does not know about may still need. Then mint the nodes new tokens, and if the mint
  names the actions to request, add `stream.trim`. `stream.manage` includes
  `stream.trim`, and Felix's control plane mints it into broker tokens only
  after `head_trim` is finalized. A node whose token lacks it, for either reason, gets a refusal
  that looks the same, so the warning names both steps.

Without either, the holder logs one warning, and the workload
carries on with its streams growing as before. A token that lacks the grant on
`sys.facts` or on the inputs only holds that deletion back, with its own
warning: the other deletions go on. After ten
seconds, the first snapshot or resume tries again, so the deletion starts soon
after the fleet finalizes the feature or the grant arrives, with no restart. A trim whose answer times
out is not a failure either: the next snapshot asks again, and a trim that
had landed is then a no-op. The trim record is already on
`.out` in all these cases, so the next successful deletion catches up in one
call.

### The scheduler's facts

Every node appends a fact to `sys.facts` every `--facts-every-ms` while a
scheduler runs, and a node with a group member to hold or claim also while
it is stopped or was never started,
so the stream grows with the number of nodes. Only the
scheduler reads it: `felixd run` and admission refuse a system stream as the
input of any other workload. The scheduler's trim record names a floor for it like
for any input, and its holder deletes `sys.facts` below that floor, in the
same step as `.snap` and the merge log and only after the record has landed.
A scheduler restored from a snapshot reads facts from the snapshot's position
on, so what is below the oldest kept snapshot is never read again, and a
holder that dies mid-way leaves the next one to finish, as for the other
streams. With no scheduler ever submitted, the nodes that append facts trim
them instead, below two days back ([Placement](#placement), #274).

Because the stream has many writers, its tail moves between the holder reading
it and Felix applying the trim. For the streams the holder owns, a refused
tail is not chased. For `sys.facts` the holder asks again at the tail Felix
reports, up to three more times, and then leaves it to the next snapshot. That
is safe for the same reason as before: a trim only hides offsets below a floor
already on `.out`.

`felixd init --grant-trim` gives nodes `stream.trim` on `sys.facts` by exact
name along with the namespace ([Grants](#grants)); mint the nodes new
tokens afterwards. A node whose token lacks only that grant logs one warning, keeps its facts and tries again after ten seconds at
its next scheduler snapshot; it goes on deleting `.snap` and the merge log of
every workload it holds.

What stays: the facts from the oldest kept snapshot on, so at most about
`keep_snapshots` times `--snapshot-every` facts (`--snapshot-every` is 1,000 by default; the
scheduler counts spec records and facts together), whatever the number of
nodes. A fact is about 120 bytes for a node with a short id that holds
nothing, 150 with a 36-character id, plus each held workload's id and three
bytes. For example, `keep_snapshots 3` at the default keeps at most 3,000
facts; if each node holds 8 workloads with 20-character ids, a fact is about
330 bytes and the stream about 1 MB. A shorter `--snapshot-every-ms` keeps
less: about nodes x (`keep_snapshots` x interval / `--facts-every-ms`) facts,
so 10 nodes with `keep_snapshots` 3 at the default 30 s and a 10-minute
interval keep about 600.
Without `keep_snapshots` on the scheduler nothing is deleted and the stream
grows as under [Placement](#placement).

`wl.scheduler.out` is not trimmed: a node follows the scheduler's output from
its latest table on, so it keeps the output whole
([Streams other workloads read](#streams-other-workloads-read)).

### Streams other workloads read

An input is often a stream other workloads and programs read, and a workload's
`.out` is the input of every workload after it. A trim record says only what
its own workload's resume needs, so the holder deletes these streams below what
every workload that reads them needs, and no further.

| Stream | Deleted by | Below |
|---|---|---|
| `.snap` and the merge log | the workload's holder | its own floor |
| an input | the holder of any workload that reads it | the lowest floor of its readers |
| `.out` of a workload with `keep_snapshots` | that workload's holder | the lower of its own need and its readers' lowest floor |
| `.placed` of a workload whose `.out` is cut | that workload's holder | its first record from the epoch of the first record `.out` keeps |
| `sys.facts` | the scheduler's holder | the scheduler's floor, it is the only reader |
| `sys.facts` with no scheduler ever submitted | any node that appends facts | two days back by append time ([Facts with no scheduler](#placement)) |
| `sys.specs`, `sys.intake`, `wl.admission.out`, `wl.scheduler.out` | nothing | |

A holder acts only after its own trim record has landed, and only on streams of
the felixd namespace: an input that is a system stream, or one of a workload's
own streams (`wl.*`, handled through that workload's `.out` row), is not
deleted on the readers' word.

**Readers.** Every workload in the `workloads` cache whose spec lists the stream
counts, in any state. A reader's floor on the stream is the input floor in the
last trim record on its `.out`, read the way a resume reads it. The holder acts
only on evidence, never on silence, so a reader that shows none counts as
needing everything, a floor of 0:

- a workload with no trim record, such as one without `keep_snapshots` or one
  that has not yet taken K snapshots, including one that was submitted and has
  not run;
- a workload whose spec in the cache lists other inputs than its `.out` was
  written under (a conflicting spec parks it, and reverting resumes under the
  old inputs): it counts as needing the inputs of both from 0. Only a workload
  whose cached spec still lists the stream is looked at, so one edited away from
  it is not seen;
- a spec that does not decode, for example one written by a newer felixd. It
  may read any stream, so it holds every shared stream back;
- any failure reading a reader's trim record or the `workloads` cache, which
  leaves the stream alone until the next snapshot.

```mermaid
flowchart LR
    A["workload A<br/>trim record: input floor 40"] --> L{"lowest floor"}
    B["workload B<br/>trim record: input floor 12"] --> L
    L -->|"trim_before 12"| S[("in")]
    C["workload C<br/>no trim record: floor 0"] -.->|"would hold it at 0"| L
```

Whichever holder's floor advances does the deletion, so a stream is deleted as
far as its readers allow without any one node coordinating. Each pass is
conservative by itself: a reader's floor only goes up, so an older record than
the reader's latest is a lower bound, and a stale holder deleting on it deletes
no more than a current one would. The inputs are written by others, so a refused
tail is asked again at the tail Felix names, a few times, then left to the next
snapshot, like `sys.facts`.

**`.out`.** The holder of a workload trims its `.out` below the lower of two
things. Its own need is the output tail of the oldest snapshot it keeps, where a
resume of that snapshot and `felixd check --from-snapshot` read from. Everything
the resume reads back stays above it, and so does the last trim record, which is
written after a snapshot. The other is the lowest floor, on this `.out`, of the
workloads that read it, and of its own view ([Views](#views)). Two rules guard it:

- The holder cuts the head only once its last trim record carries the first
  claim's spec ([Spec lineage](#spec-lineage)). A stream whose first claim
  named no spec keeps its head.
- A system workload's `.out` is never cut. Spec records name admission's
  decisions on `wl.admission.out` for good, and every node follows the
  scheduler's output from its latest table on.

Felix's trim lands as a record at the `.out` tail, so the holder moves its
expected tail past it and the next output is not refused for it.

**`.placed`.** Once a trim of `.out` lands, the holder trims `wl.<id>.placed`
(#237). `.out`'s epochs never go down, so every claim from an epoch below the
first record `.out` keeps is gone, and the placement records of those epochs
name nothing. The holder reads `.placed` from where it last trimmed it, a page
at a time, and trims below its first record that is not from such an epoch:
that epoch's own record stays even when its claim was cut, and so does every
record after it. A retried append that landed an older epoch's record after a
newer one waits behind it for a later trim, and a record this build cannot
decode, perhaps a newer build's, stays with everything after it. The holder's
own record is never below the floor, so `ps` and `felixd check` read what they
did, and `check` already passes over a record at or below the oldest epoch
`.out` keeps. A system workload's `.out` is never cut, so its `.placed` keeps
everything too. Group records are on `wl.scheduler.out`, not `.placed`, so this
trim never touches one a running member needs. Only the holder writes `.placed`
when it is current, so a refused tail is not chased; what does not land waits for
the next trim of `.out`. A workload admitted before `.placed` existed has none.

**Readers felixd does not know.** Another program that subscribes to an input or
to a workload's `.out`, and a `felixd replay` or `felixd check` that asks for an
old offset, are not workloads in the `workloads` cache, so their floors are
unknown. A stream they read may be deleted past them, and they get Felix's "too
old" answer when they next ask for those offsets. That is the
risk `--grant-trim` and `keep_snapshots` accept ([Grants](#grants)). A workload
that lists the stream and has never kept snapshots pins it whole, even stopped,
since every state counts; one that once did counts by its last trim record. A producer that publishes to an input with a
conditional write at its tail is refused once per trim, because the trim is a
record on the stream, and retries at the tail Felix reports.

**A reader added later.** A workload submitted after history was deleted starts
at the first input, finds it gone, and is recorded as needing an operator
(reason 9, history trimmed), as for any input that Felix has trimmed past what a
workload needs (see below). Deleted history does not come back. To avoid it,
submit a workload that needs the whole stream before the others delete: from the
moment its spec is in the `workloads` cache it has no trim record, so it holds the
stream at 0. A submission that lands while a holder is
deleting can still lose: the holder may have read the cache before the new spec
was in it.

**Cost.** A deletion pass reads the `workloads` cache once and the last trim
record of each workload that reads one of the streams, once per snapshot of each
workload that keeps snapshots, and again when a holder resumes. A reader with
no trim record is read back through its whole `.out` to find that out, so a
reader that never keeps snapshots makes every pass cost the length of its `.out`.

### Spec lineage

An owner refuses a spec whose module or input differs from the one the
stream's first claim names, so everything on `.out` was written under that
module and input. `felixd run`, the agent's spec checks and `felixd check`
read that claim to learn it. A cut head would take it away, so a trim record
carries the first claim's spec record forward unchanged from the trim before
it, and the first trim takes it from the claim itself. When Felix has deleted
the head of `.out`, a reader asks the oldest record it keeps. If that is a
claim or a trim, it names the spec. If it is an output, the reader goes on to
the first claim or trim after it: any claim's spec has the first claim's
module and input.

A trim record also carries the highest spec record claimed so far. The check
that refuses a stale node walks back from the tail to the last claim for its
floor, and stops at a trim record instead when that is nearer, so it never
needs a claim that has been deleted. Trim records written before these fields
existed carry neither, and read as if they named no spec.

### Checking from a snapshot

`felixd check` replays from the first input. That is the whole check, and it
stays the default while Felix holds the head of `.out`.

When the last trim record on `.out` names an oldest kept snapshot, the check
can start there instead: it restores the snapshot, steps the inputs after it,
and lines them up with the records on `.out` from the snapshot's output tail
on. With several inputs it starts the merge log check at the entry for the
snapshot's step, with each input's next offset from there. It does so by
default only when Felix has deleted the head of `.out`, since the first input
can no longer be replayed. `--from-snapshot` asks for it while the head is
still there, and `--from-start` refuses it.

A check from a snapshot verifies less. The snapshot's state is taken as given,
so a snapshot that does not hold what replaying the inputs before it would
give is not noticed. Records below its output tail are not compared, so a gap,
a duplicate or a misplaced record down there is not reported; an epoch below
the highest one below the tail is, at the first record compared. What follows
the snapshot gets the same verdict as a check from the start, and a record for
an input the snapshot covers that was written after it is found, as an output
the replay did not produce. If Felix keeps nothing of `.out` below an offset
above the snapshot's output tail, the check fails saying so, rather than
reporting the missing outputs as findings. `--from-start` fails the same way
once Felix has deleted history that replay needs, and says which stream and
which offset it still holds.

### `check` and `replay` after a deletion

`felixd check` and `felixd replay` read `.snap` from the oldest offset Felix
holds, so they work on a workload that has deleted its old snapshots, and
`felixd replay` otherwise reads each stream from the start while the records
are there. The scheduler's `sys.facts` is no exception: `replay` reads it only from the
snapshot it restores, which is above the floor, and `check` of a scheduler that
has deleted history stops on the merge log or on `sys.facts` and names the one it
needed. A replay to an offset restores the nearest snapshot that is still there and whole.
A snapshot that survives but shares a chunk with an older one that was deleted
is passed over. A merged workload's surviving snapshot whose step is below the
merge log's floor is not: replay picks it and then fails reading the merge log,
with the message below. A replay to an offset older than every snapshot left
starts from the initial state and replays the input, which works while the
input is still whole.

A check from the start needs the history that was deleted from the merge log,
an input or `.out`. It stops and says which stream it needed, the offset it
asked for and the oldest offset Felix holds, for example:

```
felixd check needs wl.orders.merge from offset 0, but Felix holds it only from
offset 412: the history before was trimmed; `felixd check --from-snapshot`
starts after a snapshot instead
```

`felixd check --from-snapshot` starts after the oldest kept snapshot instead
([Checking from a snapshot](#checking-from-a-snapshot)), and `check` does that by
default once the head of `.out` is gone. When only an input has been deleted, a
check from the start fails as above, and the message names the flag.
Once `.out` has been cut, `felixd replay --diff` compares from the input after
the oldest kept snapshot, the way `check` does, and says where it started;
`--from-start` stops as above. A plain `felixd replay` does not read `.out`, and
works from a snapshot's input on.

A replay to an offset older than the oldest kept snapshot, once the input
before it is deleted, says so and names the oldest offset it can reach:

```
felixd replay: input 40 is older than the oldest snapshot it can restore,
which is of input 120, and wl.orders.in no longer holds the inputs before
offset 110; the oldest offset replay can reach is 120
```

A workload whose input Felix has trimmed past what it still needs, through
retention or a later trim, is recorded as needing an operator (reason 9)
rather than skipping records, as `subscribe_from` refuses with `CursorTooOld`.

`tests/retention.rs` and `tests/merge.rs` run a failover after the deletion,
and a crash between the record and the deletion. `tests/retention.rs` also
covers the streams other workloads read: two workloads on one input, a pipeline,
a reader with no `keep_snapshots`, a failover after the record, and a workload
added late. `tests/trim.rs` and `tests/merge.rs` also resume with every read
below the floors refused (the `enforce-trim-floors` fault), and the
`skip-deletion` fault writes the records and deletes nothing, for tests that
read a whole stream. The `skip-shared-deletion` fault deletes `.snap`, the merge
log and `sys.facts` but leaves `.out` and the inputs, which every test agent has
by default. The `enforce-trim-floors` fault also refuses reads of `.out` below the
oldest kept snapshot's output tail, where a cut of the head would leave it.

## Build order

| M | Milestone | Done when |
|---|---|---|
| 0 | One node, one workload | A counter workload runs against a local Felix; killing and restarting felixd resumes at the right offset with no repeated output |
| 1 | Leases and failover | On 3 nodes, killing one moves its workloads within one TTL, verified by a checker that reads every `.out` |
| 2 | Exactly-once output | A node frozen past its lease and resumed writes nothing once the new owner has claimed, even with no new input; a fault-injection test runs this in CI |
| 3 | Replay | `felixd replay --to` an offset or a time prints the state the live workload had there; `--diff` finds no differences |
| 4 | Pipelines and operations | A three-stage pipeline survives failover at each stage; `ps`, `drain`, metrics and snapshot trimming work (pipelines, workloads with several inputs, `ps` and `drain` are built, [Pipelines](#pipelines), [Several inputs](#several-inputs) and [Operating a cluster](#operating-a-cluster); metrics are built, [Metrics](metrics.md); `felixd replay --diff --module` checks an upgrade from a snapshot, [Replay](#replay); `--keep-snapshots` deletes `.snap`, the merge log, the workload's own `.out` and its inputs below the floors it records and its readers allow, [Retention](#retention)) |
| 5 | Self-hosting | A compose file and docs bring up Felix and three felixd nodes; release binaries are published |

## Risks, and what this surfaces in Felix

- **A stream per workload.** Conditional publish is per shard, so every
  workload needs its own single-shard output and snapshot streams, created
  through the control plane. That's fine for hundreds of workloads. 1000
  settled on Felix 0.6.2 and 0.7.2 but not on 0.7.0-preview.2, and 10000 was
  not reached in 20 minutes on 0.6.2 or 0.7.0-preview.2 (0.7.2 was run at 1000 only): see [Scale](#scale).
- **Module size.** Wasm modules can be tens of megabytes, more than one frame
  to Felix holds. Measured, and answered by chunking: see [Modules](#modules).
- **Batch atomicity.** A `publish_if` batch can land in part on a `Quorum`
  stream when its leader changes, and the writer gets an error. felixd copes
  (see Exactly-once output), but anything that cannot re-read and compare
  what landed needs an all-or-nothing batch (GetFelix/felix#1630).
- **Determinism slips.** A host that hands the workload anything outside its
  inputs breaks replay quietly. The `--diff` check exists to catch it, and CI
  runs it on every example workload.

Anything Felix doesn't do yet that felixd needs gets an issue labelled
`felix-gap`, with the Felix code it refers to.

## Scale

Every workload is three single-shard streams (output, snapshot and placement), so N workloads are 3N streams with
three replicas each, plus one lease renewal per workload every TTL/3. The
`Scale` workflow measures what that costs: it starts three Felix brokers, a
control plane and three agents on a 4 vCPU, 16 GB GitHub runner, creates N
counter workloads, and then kills an agent and a broker in turn
([how to run it](../CONTRIBUTING.md#running-the-scale-test)). Each count runs
on a fresh cluster with a 10 s lease TTL. Times are from the first
`felixd run`. The brokers, control plane, agents and the test all share those
4 vCPUs, and the load average was 16 to 29 at 1000 workloads, so the runner
was saturated. Runner speed also varies, so read these as orders of magnitude.

On Felix 0.6.2:

| Workloads | Streams | Create | All running | First output | Peak broker memory | Peak agent memory | Agent failover |
|---|---|---|---|---|---|---|---|
| 100 | 210 | 29 to 33 s | 33 to 37 s | 2.3 s | 111 to 155 MiB | 73 to 96 MiB | 10 to 13 s |
| 250 | 510 | 73 s | 73 s | 3.1 s | 235 MiB | 148 MiB | 12 s |
| 500 | 1010 | 161 s | 237 s | 6.9 s | 290 MiB | 98 MiB | 17 s |
| 1000 | 2010 | 373 to 424 s | 435 to 489 s | 6.8 to 19.6 s | 428 to 533 MiB | 123 to 200 MiB | 85 to 143 s |
| 10000 | 2462 reached | 1211 submitted in 1200 s | 167 running | not measured | 447 MiB | 120 MiB | not measured |

On Felix 0.7.0-preview.2:

| Workloads | Streams | Create | All running | First output | Peak broker memory | Peak agent memory | Agent failover |
|---|---|---|---|---|---|---|---|
| 100 | 210 | 44 to 58 s | 44 to 60 s | 2.4 to 2.6 s | 87 to 88 MiB | 70 to 74 MiB | 12.5 to 12.7 s |
| 500 | 1010 | 350 s | 361 s | 282 s | 233 MiB | 98 MiB | 28 s |
| 1000 | 2010 | 578 to 1046 s | never; 1 to 15 running at 1200 s | not measured | 370 to 377 MiB | 104 to 107 MiB | not measured |
| 10000 | 1840 reached | 901 submitted in 1200 s | 890 running | not measured | 358 MiB | 107 MiB | not measured |

On Felix 0.7.2 (one run):

| Workloads | Streams | Create | All running | First output | Peak broker memory | Peak agent memory | Agent failover |
|---|---|---|---|---|---|---|---|
| 1000 | 2010 | 649 s | 655 s | 8.3 s | 460 MiB | 184 MiB | 29 s |

On Felix 0.8.0-preview.4 (one run, with placement records, so three streams a
workload):

| Workloads | Streams | Create | All running | First output | Peak broker memory | Peak control plane memory | Agent failover | Broker failover |
|---|---|---|---|---|---|---|---|---|
| 1000 | 3010 | 397.9 s | 402.1 s | 5.1 s | 692 MiB | 148 MiB | 17.6 s | not within 300 s; 2 s after the broker restarted |

A range is the lowest and highest of the runs for that count. One of the two
1000-workload runs on 0.7.0-preview.2 had a submit fail with a lost
connection (w895), which is part of its 1046 s.

"First output" is the time for every workload to answer one input, once all
are running. "Agent failover" is the time from killing the agent holding the
most workloads until every workload has answered an input published right
after.

"Peak" is the largest reading in any phase, for the largest of the three
brokers (an idle broker uses about 8 MiB) and of the three agents. On 0.6.2
the broker peak came during the broker failover, when the surviving brokers
take over the dead one's shards; at 10000 it came while the workloads
started. The 0.7.0-preview.2 runs at 1000 and 10000 never got past starting,
so their peaks are from that phase.

What the numbers say:

- **Memory did not limit these runs.** With all workloads running, a broker
  holds about 0.3 to 0.4 MiB per workload at 500 to 1000 workloads (0.39 at
  500, 0.29 to 0.37 at 1000; the broker's reading minus its idle baseline,
  divided by the count), and about 0.7 at 100 where the fixed cost weighs
  more. Peaks are higher, as the table shows. An agent used 67 to 107 MiB
  while running on 0.6.2 and 0.7.0-preview.2, 110 to 111 MiB on 0.7.2, and up to
  200 MiB in a failover on 0.6.2. This was only measured up to
  1000 workloads.
- **Creating streams is slow.** The control plane placed 6.4 to 7.2 streams a
  second at 100 workloads on 0.6.2, 4.7 to 5.4 at 1000 and 2.0 at 10000. On
  0.7.0-preview.2 it was 2.9 at 500, 1.9 to 3.5 at 1000 and 1.5 at 10000. So
  about 1.5 to 7 streams a second, falling as the cluster fills (the saturated
  runner may play a part). At that rate the 20,000 streams of 10,000
  workloads take several hours. See
  [felix#1761](https://github.com/GetFelix/felix/issues/1761). `wl.<id>.placed` ([Placement rules](#placement-rules)) makes it three
  streams per workload, so creating them takes half as long again: 30,000
  streams for 10,000 workloads. A 1000-workload run with placement records
  created its 3010 streams in 388.5 s (7.7 a second) and had all running at
  393.4 s, faster than the 0.7.2 run's 655 s at 3.1 a second, so the third
  stream per workload cost nothing measurable on the nightly images.
- **1000 workloads settle on 0.8.0-preview.4,** all running at 402.1 s,
  and an agent's workloads moved in 17.6 s. A broker failure did not end in
  the 300 s window: the dead broker's leaders moved in 103.8 s, but outputs
  came back only once it restarted, 2 s later. That matches the preview.4
  client, whose reads keep dialling the broker they started from when it dies
  ([felix#3959](https://github.com/GetFelix/felix/pull/3959), fixed after
  preview.4); the same run on Felix main had outputs back 108.9 s after the
  kill.
- **Starting is slow on 0.7.0-preview.2.** Its 500-workload run took 282 s to
  first output, against 6.9 s on 0.6.2.
- **1000 workloads settle on 0.7.2.** The run claimed exactly 1000 times
  and had all running at 655 s, slower than 0.6.2's 435 to 489 s because
  creating the streams was slower (3.1 a second). An agent's 344 workloads
  moved in 29 s. The claim spiral below did not happen; since
  [#210](https://github.com/GetFelix/felixd/pull/210) agents degrade under
  load instead of churning leases.
- **At 1000 workloads, 0.7.0-preview.2 often does not settle.** A run that
  does not settle claims about 13,000 to 23,000 times in the 20 minute window,
  against about 1,100 over the 7 to 8 minutes 0.6.2 needed to get all running,
  and almost nothing is running when the window ends. Nine runs on
  0.7.0-preview.2 with the read back after a 409 removed ([#207](https://github.com/GetFelix/felixd/pull/207)),
  spread over felixd commits from before degraded releases (#188) to current
  main, settled in three and collapsed in six, with both outcomes on the same
  commit. Turning degraded releases off (`--stuck-after-ms 0`) did not change
  that, so no felixd change decides it. 500 workloads settle on both. See
  [felix#1760](https://github.com/GetFelix/felix/issues/1760).
- **A node failure takes longer with more workloads.** An agent's workloads
  moved within 30 s up to 500 workloads and took 85 to 143 s at 1000 on 0.6.2 (29 s on 0.7.2),
  probably because the survivors claim and restore hundreds at once. A 30 s
  TTL at 1000 workloads left 119 without output after the first input.
- **A broker failure is slow.** The harness kills a broker (they lead equal
  numbers of shards, 70 at 100 workloads and 670 at 1000; ties go to the
  highest name). Its leaders moved in 99 to 207 s at 100 workloads. From 250
  workloads up they had not moved when the 300 s limit ended the wait, so the
  longer waits are unknown. Outputs resumed within 300 s in only one of four
  100-workload runs. The wait was longer with more shards, but the runner was
  saturated and there are few data points, so the cause is not isolated. The
  control plane's lease path described in
  [felix#1009](https://github.com/GetFelix/felix/issues/1009) is the likely
  place to look. With the broker started again, outputs resumed within 40 s
  at 500 workloads or fewer; at 1000 on 0.6.2, hundreds of workloads still
  had none after 300 s. On 0.7.2 at 1000 the dead broker's 670 leaders
  moved in 27 s, but 208 workloads still had no output at 300 s. With the
  broker started again, all had output within 14 s.

So plan for up to about a thousand workloads per cluster on Felix 0.7.2,
fewer if a broker failure must heal without restarting the broker, and not
tens of thousands, and keep long-lived workloads fewer and bigger where you can. The
measurements are the evidence behind the "A stream per workload" risk above.

## Determinism

A workload must produce the same outputs on any node, after any history of
failovers. Three rules hold that:

- **Snapshot points are a function of input offsets**, never of when a node
  happened to start. After a snapshot point, execution always continues from a
  fresh instance restored from that snapshot, so an instance's age can't change
  where a memory or stack limit trips. `restore(snapshot())` must behave as the
  identity, and `snapshot` must not change state. Built (#62): snapshot points
  (by input count, input append timestamps, and step fuel) are evaluated the
  same way during replay using the exact checked output stream offset, and
  after each snapshot point the holder replaces its running instance with a
  fresh one restored from that snapshot.
- **A determinism ABI**
  ([#62](https://github.com/GetFelix/felixd/issues/62)) names everything that affects results: the felixd
  runtime version, the wasmtime version and its settings, limits, and the
  instruction set while stack depth still depends on it. It is recorded in the
  spec, in each snapshot header and in `nodes`. A node never claims a workload
  pinned to an ABI it doesn't implement. Until stack depth is deterministic,
  mixed x86_64 and aarch64 clusters pin workloads by instruction set. The pin
  comes off only when CI replays the same recorded inputs on x86_64 and aarch64
  and the output and snapshot digests match; native workloads stay pinned
  regardless.

  Built (#62, first part): the identifier and the pin. A build names its ABI
  as `felixd-<revision>/wasmtime-<version>/<instruction set>`, which `felixd
  abi` prints. The revision is a number in the runtime crate, raised by hand
  in any change to the engine settings, how fuel and memory are limited, how
  traps are classed or what the host gives the guest; a release that changes
  none of them keeps it, so a pin outlives the upgrade. Limits are in the spec
  already and the workload contract version is the module's, so neither is in
  the identifier. A spec's `abi`, set with `felixd run --abi`, pins the
  workload. A node whose build implements another ABI leaves it alone, waits
  on no assignee that implements another, and says which ABI it implements in
  its facts and its `nodes` entry; the scheduler counts only the nodes whose
  facts name the pinned ABI, and takes the workload off one that does not.
  Moving a workload to a new ABI is a spec record with the new pin, like a
  new limit, so the record says from where it ran under which. A pinned workload's
  snapshots name its ABI. A node does not restore a snapshot of another ABI
  when outputs follow it, since it would replay them under its own ABI and
  could trip a limit at another input; it records that the workload needs an
  operator (`snapshot of another determinism ABI`) instead, and pinning the
  workload back runs it again. With no output past the snapshot it restores,
  as there is nothing to diverge from.

  Built (#62, second part): the switch at a recorded input, as
  [docs/proposals/62-snapshot-abi.md](proposals/62-snapshot-abi.md) picks.
  `felixd run --abi B --upgrade-at N` writes an upgrade whose `abi` is B: the
  pin stays what it was for every input before N, and inputs from N run under
  B. The module may be the one already running. The holder of the ABI before
  runs up to N, writes a snapshot of the state before N under its own ABI and
  leaves the workload, and a node of B resumes from that snapshot. So nothing
  is replayed under an ABI that did not first run it. A node of either ABI may
  claim the workload, and the scheduler counts both, but a node whose ABI is
  not the one in force where the workload resumes, the input after its
  latest snapshot, leaves it, names it in `leaves` in its facts, and takes it
  back once that changes: a node of B that claims before the snapshot is
  written waits for it, and the node of the ABI before waits until a later
  spec. A snapshot taken under the ABI its input runs under restores on any
  node; one taken under another still needs an operator when outputs follow
  it, as above. An upgrade's `abi` needs record level 4. As with a module
  upgrade, an output an owner of the spec before writes past N is replayed
  under B. `felixd check` and `felixd replay` run every input under the
  build they are, since runtimes are not kept per ABI yet, and say so: each
  names on stderr the ranges of the inputs it ran that ran under another ABI,
  from the pin and the switches in the spec, so a check that passes there is
  not taken for an exact replay.

  Built (#62, third part): default ABI pinning and mixed-version floor safety.
  New workloads submitted with `felixd run` pin to this build's determinism ABI
  by default whenever every node that is up reads record level 1 or higher;
  `--abi any` leaves a workload unpinned. Legacy kind-1 claims without a spec
  floor (#119) no longer stop the backward floor scan, so a mixed-version
  cluster cannot reset a higher spec floor to zero. Not built yet: taking the
  instruction set out of the identifier. The `cross-isa` CI jobs already replay
  the same inputs on x86_64 and aarch64 and match ([Lessons from
  Barrelfish](#lessons-from-barrelfish)), but they leave out stack depth,
  which still depends on the instruction set, so the identifier keeps naming
  it. A divergence record still names the three versions it did.
- **Trap classes**
  ([#98](https://github.com/GetFelix/felixd/issues/98)). A trap that depends only on the inputs (a guest panic,
  running out of fuel) is a poison input and fails the workload. A trap that
  can depend on the host is retried once, on another node. The agent releases
  the lease and records the trap, so the second try runs in a different
  environment and the count is on the log rather than in one node's memory. A
  poison input is never retried (#98). Built: a stack overflow, the one trap
  whose outcome the build and the instruction set decide, is such a trap. The
  holder appends a host trap record naming the step
  ([records.md](records.md)), releases the lease and backs off for
  `--degraded-backoff-ms`, so another node usually claims first; a cluster of
  one node tries again itself after the wait. The holder that traps at the same
  step again finds the record and fails the workload as poison, naming the
  node that trapped first. Built: a host resource failure, memory the caps
  allow that the host cannot give, is told apart from a guest trap. wasmtime
  answers such a `memory.grow` `-1` as it does one the caps refuse, so a guest
  that aborts on `-1` would trap as poison at an input another node gets past.
  The store's limiter instead stops the call with a host resource error. It is
  not the input's fault, so it is transient, not a host trap: the holder
  retries from the last snapshot and, stuck for `--stuck-after-ms`, records it
  as degraded and lets the workload go. A growth past the caps or the module's
  maximum is still answered `-1`, the same on every node. A broken compile
  cache is not told apart yet.

## State size

State is not capped by the size of one record. Snapshots are written in chunks,
and a snapshot writes only the chunks that changed since the last one, with
separate fuel from `step`. A module is stored the same way, in chunks
([Modules](#modules)). Snapshots are taken by input count and by time,
`keep_snapshots` deletes old snapshots, the merge log, the workload's `.out`
and its inputs, as far as every reader allows
([Retention](#retention)), and each workload has a
recovery time budget that bounds how far a resume may replay. Built (#63): the
budget is in fuel, not time, since time is not the same on every node and
snapshot points must be. With `snapshot_every_fuel` (`felixd run
--snapshot-every-fuel`), the owner also takes a snapshot after the input at
which the fuel its steps spent since the last snapshot point reaches the
budget. Fuel is metered per Wasm instruction, so every node counts the same.
It is the trigger for
workloads whose steps vary widely in cost, where a count of inputs bounds the
replay's length but not its work.

## The workload contract, version 0.2

Before anything is built on it, the contract moves to a versioned interface:
exports carry their version, `step` receives the input's offset and time,
outputs are addressed (a key and a named output) rather than a single stream,
a workload can `reject` one input without failing, and snapshots are exported
in chunks. Upgrading a running workload's module is a recorded change that
takes effect at a stated input offset, after `felixd replay --module` shows the
new module agrees on the inputs it has already seen
([Switching to the new module](#switching-to-the-new-module)).

The interface, the guarantees and the record formats are in
[contract.md](contract.md).

## The workload contract, version 0.3

Policy has to depend on who asked, and a step could not see that: the
requester of a request cannot come from the payload, which any publisher can
fill with anything. Version 0.3 adds one field, `publisher`, to the record a
step reads: the principal the broker authenticated the write from, as the
broker stored it. Because the host reads it from the stored record, a live
step, a takeover, a snapshot resume, `felixd check` and `felixd replay` all
pass the same value, so a workload that decides on it stays deterministic.

The publisher is `none` when the broker recorded none, and for the output of
another workload, which a node wrote and which names no one useful to the next
stage. A workload that needs an identity treats `none` as unknown. The host
runs 0.2 and 0.3 workloads side by side, so only a workload that wants the
publisher is rebuilt. [contract.md](contract.md#the-publisher) has the rules.

## The workload contract, version 0.5

One module should serve many workloads: an alert needs a limit, a summary the
length of its windows, and both the name of the field to read. Built into the
module, every limit is another module, with nothing to say that two of them are
the same program. Read from an input, a change of limit races the records it is
meant for. So settings are in the spec, positioned in the input like the module
([Switching to the new module](#switching-to-the-new-module)), and version 0.5
adds the export that takes them. [contract.md](contract.md#settings) has the
rules.

A workload may also read a stream of its own, `wl.<id>.in`, which `felixd run`,
or admission's projector for an accepted request, makes with its other streams.
Admission makes no other input. The name holds the workload's id, so the stream
belongs to whoever owns the workload, by the rule that decides who may read
`wl.<id>.*`: a request that names another principal's is refused as
`not_reader`, whether that workload exists yet or not, and one principal cannot
take a plain name another was going to use. Making a stream grants nobody
publish on it; an operator does that, as for any input.

## The workload contract, version 0.6

Before 0.6 a spec said what a workload may touch in places that did not meet: a
list of streams, a list of effect kinds and a list of credentials. A module told
its inputs apart by names that belong to one deployment, it could send any
credential it was granted with any request, and nothing in the spec said what a
request may act on. That matters most once a request leaves the cluster: a
credential for one host could be sent to another by a mistake in a module, or by
whoever wrote it.

So a spec may give a workload `names` (#454), each bound to one stream, or to one
effect with its target and its credential. The guest knows only the names. The
host looks each up in the spec, writes the request record it always has, with the
target and the credential filled in, and fails the step for anything no name
covers. The lookup is in the spec in force at the input, so a resume and a replay
make the same one, and no name is resolved while a workload runs
([Names and incarnations](#names-and-incarnations) says why). Admission's policy
lists a kind, a target and a credential together (`Policy::asks`), which decides
what a requester may bind. A holder checks what a worker process says a step asked
for against the same names, so a guest that broke out of its sandbox gains no
other pairing either.
[contract.md](contract.md#names) has the rules.

## Upgrading felixd and scale

A node that meets a record version it doesn't understand stops claiming that
workload; it never marks it failed. New record formats are written only after
every node advertises that it reads them. Nodes advertise their versions and
labels (failure domain, instruction set) in `nodes`.

Built (#65, first part): record levels. A build reads records up to a level,
raised by hand in any change an earlier build would misread, refuse or
ignore, and says it in its `nodes` entry. `felixd run`, the one writer of
specs, refuses a spec that needs a level some node that is up reads below,
and `felixd ps` names such nodes ([records.md](records.md#record-levels)).
Level 1 covers what so far said "upgrade every node first": groups, ABI pins,
effect bindings and skipped inputs. Level 2 adds node labels (#100). Built
too: admission's module says its level in each decision, and `felixd run`
refuses a spec that needs more before it asks. Built too: a holder writes
a host trap record only while every node that is up reads level 1, since a
node from before levels may refuse it; while one is up, the trap fails the
workload as poison, as it did before the retry. A held request needs no
check of its own: only a spec that binds effects writes one, and that spec
needs level 1 already.

Built (#65, second part): a spec says the record level it needs, and a node
whose build reads less leaves the workload, as it leaves one pinned to
another ABI; its facts say its level, and the scheduler assigns such a spec
only to nodes that read it. So a node that was down when the spec was
written, or meets a spec from a newer build, leaves the workload rather than
run it without a field it does not know.

Built (#65, third part): a holder that meets a record of a version or kind
its build does not know, on an input, a response stream, the merge log, its
own output or its snapshots, releases the lease and leaves the workload
while a node whose build reads more is up, writing nothing to its streams.
Its facts name the workloads it leaves, and the scheduler gives them to
other nodes. With no such node up, the record is what it was before: an
input stops the workload for an operator, and its own output or a snapshot
fails it as poison. A node that leaves a workload checks once a lease TTL
whether such a node is still up, and takes the workload back when none is.

Built (#65, fourth part): a needs-operator record that an input was
unreadable is passed over once. A node of a newer build may read the record
that an older build could not, so a node that finds such a record last on
the output stream, under the spec record it runs, claims and runs the
workload instead of leaving it parked. If the input is still unreadable it
writes the record again, and that one stays: a needs-operator record of the
same reason and spec record with only a claim after it, and no output,
rejection or effect request, means a node has already tried. So an upgrade
resumes workloads that an older build parked, and a node of the same build
runs at most once more before the workload waits for an operator. Other
reasons are left for an operator, since a spec change is what clears them.
`felixd ps` shows such a workload as needing an operator until a node runs
it.

The control plane must not grow as nodes times workloads. Nodes hold one
session lease each, and assignments (from the scheduler in #60) replace every
agent watching every workload lease.

### State classes

Agreement costs a quorum round trip, so only state that needs it pays for it.
Each piece of system state has one class (#81):

| State | Class | Why |
|---|---|---|
| Workload inputs, outputs, snapshots | Log record | Replay and exactly-once output depend on one order |
| Epochs, claims, fences, grants | Log record (conditional write) | Two nodes must not both believe they hold a lease |
| Placement assignments, node facts in `sys.facts` | Log record | The scheduler is a workload and has to replay |
| Spec history in `sys.specs`, stream incarnations | Log record | Inputs bind to them |
| Requests to run, change or stop workloads in `sys.intake` | Log record | Admission decides them in order and has to replay |
| Node presence and versions in `nodes` | TTL cache entry | Stale means absent; nothing replays from it |
| Drain marks in `drains` | Cache entry, no TTL | Operator intent; each node reads its own and nothing replays from it |
| Workload leases in `leases` | TTL cache entry (conditional write) | Today each workload renews its own; the target is one session lease per node |
| Last epoch per workload in `epochs` | Cache entry, no TTL (conditional write) | An epoch must outlive the lease that used it |
| Current specs in `workloads` | Cache entry, no TTL | The latest version of what `sys.specs` records, for nodes to read |
| Module bytes in `modules` | Cache entry, no TTL | Content-addressed by sha256; a missing entry is fetched again |
| Per-workload lease renewals beyond the node session | Avoid | Replaced by one session lease per node |
| Instance pools, compiled modules, local metrics | Node-local, never agreed | Derived from the log and rebuilt after a restart |
| Credentials | Node-local, outside the log | Secrets never enter the log |

A new feature picks a row before it picks a mechanism. The default is not the
log.

A test in `crates/core/src/names/tests.rs` fails when a cache or system stream
name has no row here.

### One machine, one failure domain

A machine runs one agent and holds one session lease. Several agents on a
machine would look like independent failure domains and are not. NUMA nodes and
accelerators are node facts for the scheduler and for the agent's instance
pools, which pin an instance to a NUMA node over local shared memory, never
over Felix. A GPU or DPU host is an effect executor that advertises its effect
kinds like any other.

Built (#82, first rule): seeing it. Each node says in its `nodes` entry which
machine it runs on, a hash of the running kernel's boot id, so agents on one
machine say the same id, containers on it included, and nothing about the
machine is published. An agent warns once its own entry is written if another
node up says its machine, and `felixd ps` names the nodes up on one machine
as one failure domain.

- Warn, not refuse. A node restarted under a new id finds its old entry up
  until it expires, and a test or a laptop runs several agents on one
  machine on purpose, so a second agent starts and is named.
- The kernel, not the machine id. `/etc/machine-id` is often missing in a
  container and differs between containers on one host, which share one
  kernel and fail together. The boot id is the host's in every container
  and changes on a reboot, which is the failure it stands for.
- A placement preference, not a rule. Each node says its machine in its
  facts too, and the scheduler places a group's members on machines no
  other member of the group uses while one with room does, so a machine
  going down takes one member, not the group. Where only a machine a member
  already uses has room, the member goes there: a group on one failure
  domain beats one that never starts. Only group members are spread; a
  single workload goes where load says, and a node that says no machine
  shares none.

A planned upgrade drains the node with a return intent (`felixd drain
--return`). The node's mark says so, and its facts say `returning` while it
drains, and name in `drained` what it let go for the mark, so a workload it
claimed too shortly before the mark for any fact to list it is not missed.
The scheduler records, from those facts, what the node held, and when
a fact says the node takes work again it sends those workloads back with a
`return` record on `wl.scheduler.out` instead of leaving them where first
claim put them. The node now holding one releases it once that node shows
the scheduler answering its facts (`Coming`), so the move happens once and
only to a node ready to claim, and the returning node claims it as its
assignee. The return set lives in the scheduler's state, not the agent's, so
it survives the agent restarting for the upgrade. This is a scheduler input,
not lease machinery (#82).

- Group members and the scheduler are never sent back. A group moves as a
  whole by its own record, and the scheduler is placed by first claim wins.
- A workload that stopped, or that the node holds again by then, is not sent
  back. A node back with less room gets back what fits, in id order.
- A plain drain, or a node forgotten as silent, cancels the return, and a node
  that drains again before claiming has its returns withdrawn and sent later.
- A return counts as a takeover for the workload's restart intensity, as a
  drain does. `specs/FelixdPlacement.tla` (`FelixdPlacementDrainReturn`)
  models `drain --return` alongside group placement and verifies return
  intent, replay agreement, target readiness, and group invariants.

## Several inputs

With one input, replay is deterministic because the input's offsets fix the
order. With two, arrival order depends on timing, so a replay could see
another interleaving. felixd records the order instead (#58). A spec may name
up to 64 inputs (`felixd run --input a --input b`), and such a workload gets a
merge log, `wl.<id>.merge`.

The lease holder subscribes to every input, and as records arrive it appends
an entry for each to the merge log, naming the input and the record's offset
and append time, then steps them. The merge order is a record like any other:
the entry's offset on the merge log is the step's offset, which outputs and
snapshots name. Each entry also carries every input's next offset, so the
last record alone says where each input carries on. The layout is in
[records.md](records.md#merge-log-records).

The merge log is fenced like the output stream. After its claim on `.out`
lands, a holder appends a claim to the merge log at the tail it reads, having
checked that the last record there is from an epoch no later than its own,
and merges only after that. Every append is a `publish_if` at the tail it
expects, so once the claim is on, a stale holder's append is refused and it
finds the later epoch and stops. Entries a stale holder appended before the
claim stay: they are the order it chose, and the new holder steps them as its
own. Since entries land before their steps, a holder that dies between the two
leaves merged records without outputs. The next holder resumes as usual from
the snapshot and the last output, steps every entry the log holds from there,
and only then subscribes to the inputs, each from its next offset.

Replay, the resume fold and `felixd check` read the merge log, not the raw
inputs, and step the records it names in its order. `felixd check` also checks
the log itself: every record of every input merged once and in its input's
order, `next` offsets that follow from the entries, and epochs that never go
backwards; with `--complete`, that no record is left unmerged. `felixd replay
--to` takes a merge log offset for such a workload, and a time there covers
the entries merged before it, not the records appended to their inputs before
it: entries are not in their records' time order.

This rests on the first layer of the safety argument ([Exactly-once
output](#exactly-once-output)) only: the merge order is not a function of the
inputs, so a stale holder's entries are kept, not recomputed.
`specs/FelixdMerge.tla` models the merge log ([formal.md](formal.md#several-inputs)).

A deterministic merge by timestamp is not planned: one idle input would stall
the workload, and it depends on clocks. A workload with one input has no merge
log and runs as before.

## Placement

Without a scheduler, agents place workloads by first claim wins: when a lease
is free or expired, an agent with room claims it after a random delay, and the
broker's conditional write picks one winner. It sits behind the `Placement`
seam.

Built (#60): placement can come from a scheduler that is itself a felixd
workload, `scheduler`, submitted with `felixd run --id scheduler --input
sys.specs --input sys.facts scheduler.wasm`. It writes assignments as
records, so placement is replayable and survives failover like any workload.
Agents still claim through the lease, so the scheduler decides where work runs,
never whether output is correct. A scheduler outside felixd is not planned.

- **Inputs.** Spec records on `sys.specs`, and node facts on `sys.facts`.
  While the `scheduler` workload runs, each agent appends a fact: its id,
  how often it appends, its `--max-workloads`, the ids of the workloads it
  holds however it claimed them, and whether it is draining or cannot claim
  (it cannot read its drain mark). It appends one every
  `--facts-every-ms` (three lease TTLs by default) and within half a second
  of a change. The scheduler's clocks are the append times of the inputs it
  steps, never a wall clock, so a replay assigns the same way. A node takes
  work while its last fact is within three of its intervals of the latest
  `sys.facts` append time and says it is neither draining nor blocked.
  Silence is measured on `sys.facts` alone, which one shard leader stamps,
  so a broker clock that runs ahead on `sys.specs` cannot make every node
  look silent. The skew left is a leader change on `sys.facts` to a broker
  whose clock is behind or ahead, which can shift one node's silence by that
  much. Nodes silent for thirty intervals are forgotten.
- **Policy.** A running workload with no assignment, or one assigned to a node
  that no longer takes work, goes to the node with the lowest load and room,
  the lowest id first. A node's load is every workload assigned to it or held
  by it, counted once, so workloads it took by first claim wins, the
  scheduler included, count. A node over its room loses the assignments it
  does not hold, highest ids first, to nodes with room or to none. Nothing
  else is moved off a node that still takes work, and a returning node gets
  nothing back, unless it drained with `--return`
  ([One machine, one failure domain](#one-machine-one-failure-domain)). A stopped workload's assignment is dropped. The scheduler
  never assigns itself; it is always placed by first claim wins.
- **Output.** An assignment per change, keyed by workload. Each output also
  says how far the scheduler has read `sys.specs`, and a spec record that
  changes nothing still gets a progress record, so a node can tell "not yet
  assigned" from "left unassigned". The whole table is written again at
  each tick ([Reconsideration is a recorded input](#reconsideration-is-a-recorded-input)):
  the first fact, then the first fact past each ten-minute boundary. A takeover is not an
  input, so a table written on takeover would not replay; the timed table is
  the deterministic way to the same end. Readers start from the latest table,
  so `wl.scheduler.out` can be trimmed below it (#19).
- **Agents.** Each agent reads `wl.scheduler.out` a page at a time every half
  second, starting from the latest table, and keeps its place across failed
  reads and across the scheduler stopping and starting. A read changes the
  node's view only once it reaches the tail it saw when it started, kept across
  failed reads, so a node restarted behind a backlog never claims on a
  record a later one, written before the read began, replaces (#248). A node
  that stops reading while the scheduler is down is #247. A node follows
  assignments only while the scheduler is healthy: its spec says `running`
  and its holder renewed the lease lately: within the freshness window W, one
  renewal interval (TTL/3) plus 1 s for the renewal's round trip, watch delay
  and skew, at least TTL/2 and at most five sixths of a TTL. That is 5 s at
  the default 10 s TTL. A lease that has only not yet expired is not enough,
  since its holder may have died up to a TTL ago. Then a node claims a free
  workload assigned to it at once. It leaves one to another node only while
  that node's `nodes` entry says it takes work (under `--max-workloads`, not
  draining, not blocked) and was rewritten lately: a read gives no expiry, so
  an entry whose version has not changed for W since this node first read it
  counts as gone. That wait lasts at most `--assignment-bound-ms`
  (15 s). It leaves a workload with no assignment only while the scheduler
  has not read its spec record, for at most `--assignment-grace-ms` (2 s): a
  healthy scheduler assigns a new spec in well under a second. Both are
  counted from when the node first saw the workload free, whatever the
  assignment did meanwhile.
- **Fallback.** Everything else is first claim wins at once: no healthy
  scheduler, an assignee that is down, silent, full, draining or blocked, an
  entry that cannot be read, a workload the scheduler read and left
  unassigned, and a wait past the bound or the grace. An assignment cannot
  make two owners, since the lease and the `publish_if` fence still decide.

What this adds to a failover or a new workload, compared with first claim
wins:

| Case | Added wait |
|---|---|
| No scheduler, or its holder not renewing | None once its lease has gone W without renewal |
| Assignee down, full, draining or blocked | None (one `nodes` read) |
| Assignee died but its `nodes` entry has not expired | At most W from this node's first read, plus a second between reads |
| Assigned to this node | Less: it claims with no random delay |
| Scheduler read the spec and left it unassigned | None |
| Healthy scheduler not yet at the spec record | Until it is, typically under a second, at most the grace (2 s) |
| Assignee healthy, with room, but does not claim | The bound (15 s) |

When the scheduler's own node dies, nodes stop counting on it once its lease
has gone W without renewal, W after its last renewal. Until then a new workload waits at most the grace, and a workload
on a dead node is first claim wins at once as before.

The scheduler's own view of a dead node is slower: three fact intervals,
90 s by default. That is deliberate. It only decides where new assignments
go, while each node's check of the assignee's `nodes` entry decides whether
anyone waits, so a dead assignee costs a claim at most W whatever
the scheduler thinks. Matching the scheduler's view to the lease TTL would
mean a fact per node per TTL, three times the growth below.

Growth. `sys.facts` gets one record per node per `--facts-every-ms`, about
2,900 a day per node at the default 30 s, plus one per claim or release, at
most two a second per node. A fact is about 150 bytes plus each held
workload's id and three bytes: about 1.6 KB for a node holding 64 workloads
with 20-character ids, and at most about 4.5 KB with 64-character ones. A
full node at the defaults so writes about 4.6 MB a day. The agent refuses a
`--max-workloads` whose largest possible fact would not fit in one record
(about 125,000). `wl.scheduler.out` gets one
record per spec record, one per assignment change and a table every ten
minutes of input time. With `keep_snapshots` on the scheduler, `sys.facts` is
trimmed to what the oldest kept snapshot reads ([The scheduler's
facts](#the-schedulers-facts)); `wl.scheduler.out` is never trimmed
([Retention](#streams-other-workloads-read)).

Mixed versions. A node from before the scheduler ignores assignments and
claims by first claim wins. That only takes work an assignment meant for
another node; the lease still picks one owner. It writes no facts, so the
scheduler never assigns to it.

Built of the node facts below: labels ([Node labels](#node-labels)), and
the cores and memory a node finds it may use, which it says in its facts and
`nodes` entry and `felixd ps` prints. The scheduler gives a node that says
how much memory it may use only work that fits ([Fitting in a node's
memory](#fitting-in-a-nodes-memory)); it does not read cores yet. What is not
built yet: the other facts, and replacing
per-workload lease watching with assignments ([Upgrading felixd and
scale](#upgrading-felixd-and-scale)). The scheduler moves running
workloads only at a tick, to even out load ([Rebalancing at a
tick](#rebalancing-at-a-tick)).

### Placement rules

Part built (#100). Built: the placement record on `wl.<id>.placed`, its
check in `felixd check` and the PLACED column of `ps`, ticks from
`sys.facts`, rebalancing at a tick, and groups: the `group` field of a spec, the scheduler's `group`
record, the agents' barrier with `--group-bound-ms`, the reason `group-bound`,
and the `ps` group table. Built from recorded state: the `HELD_AT` and `ASSIGN_LAG` columns of `ps`, with `trimmed` for an assignment offset `wl.scheduler.out` no longer holds, and the `.placed` head trim.
Built for the status records (#246): the fact fields `assignments` and
`held_at`, `assignments` in `nodes`, and the node lag and stale spec they
bound in `ps`. Modelled: `specs/FelixdAssignments.tla` checks one authority
per claim, the reason order, status offsets and liveness when agents disagree
about the scheduler, beside `specs/FelixdPlacement.tla` for groups
([formal.md](formal.md#placement-rules)). Built for #238: only admission writes `workloads`, and a failure
stays on the output stream. These rules fix what the scheduler and the agents
may assume about each other before rebalancing, groups and moving a running
workload are built on them. One thing does not change: the lease and the
`publish_if` fence decide who owns a workload. Placement only decides who
tries first, so every rule below can be wrong in a running cluster and cost
time, never output.

#### Keyed per workload

An assignment is one output record keyed by the workload id, as `assign` is
today ([records.md](records.md#node-facts-and-assignments)). There is no
per-node record or per-node version to bump, so placing two workloads on one
node never conflicts. Omega's schedulers, which shared one versioned record
per machine, conflicted two to three times as often as with per-task
records. The lease is per workload already (`leases/<id>`).

What Felix provides: a single-shard stream keeps a total order of keyed
records ([Pub/Sub](https://docs.getfelix.dev/features/pubsub/)), and the
`leases` cache gives each workload its own conditional write
([Cache, conditional writes](https://docs.getfelix.dev/features/cache/)).
felixd adds the key, the fold from the latest `table`, and nothing else.

#### Incremental by default, a group all or nothing

Each `assign` record stands alone: a scheduler that stops halfway through a
batch has placed a prefix of it, and every placed workload is valid on its
own. That is the default because most workloads do not care where their
neighbours run.

A group is declared in the spec: `group: {name, members}`, where `members`
lists every member's workload id and each member's spec carries the same
list. The scheduler places a group with one `group` record that names every
member and its node, or not at all: it writes one only when every member
fits. One record lands whole or not at all, so no reader can see half a
group, and no cross-key or cross-shard transaction is needed. A `publish_if`
batch can land in part on a leader change
([felix#1630](https://github.com/GetFelix/felix/issues/1630)); a single
record cannot. A group is bounded by `MAX_GROUP_MEMBERS`, 256 members.

A group is a barrier on the start. A node does not first-claim a free member
until a `group` record in its view places the whole group, and then claims
only the member placed on it. It holds the member for at most
`--group-bound-ms` (180 s), whatever the scheduler's health. The bound starts
when the node first sees the member free with the group complete, that is
with every listed member admitted, so a group admitted slowly does not use up
its bound before the scheduler can place it. Past the bound the node claims
by first claim with reason `group-bound`, so a group that never fits still
runs, split. The clock lives in the agent's memory, so a restart starts the
bound over, as it does `--assignment-bound-ms`.

A group with a member that is never admitted does not hold the others for
ever. While some listed member is not admitted, the bound runs from when the
node first saw the member free, so after `--group-bound-ms` the members that
are admitted are claimed `group-bound` and run split. When the last member is
admitted the bound starts again from that moment. `felixd run --group
name=a,b` and admission both refuse a group that lists fewer than two
members, lists the workload being submitted nowhere, or names a system
workload.

A group is split when its members are not all on the nodes of one `group`
record. While members run the scheduler writes a `group` record for the group
only if it keeps every running member on its node, which is how a member
freed elsewhere is placed again. No assignment moves a running member, so a
split group stays split. Its `group-bound` members' placement records
say so, and `felixd ps` shows the group as `split` with each member's node.
The scheduler counts the members as load like any first-claim placement, and
writes a `group` record for a split group again only once no member runs, so
it joins up once every member has stopped and been freed.

For a group, no move may take a member off a node that may still run it, or
be about to claim it under the record (#247). Silence is measured on
`sys.facts`, while the lease is renewed on its own, and a claim under way
shows in no fact until it lands. So the scheduler counts a member as running:

- where a node's latest fact says it is held, silent or not. If two nodes say
  so, the newer fact wins, since the lease is exclusive and the older one is
  gone;
- on the node the group's record places it on, while that node does not take
  work and is not known to be draining: it is silent or blocked.

The second hold ends only when the node takes work again (the record then
stands, and leaving the member there is safe), when it writes a draining
fact while not silent, or when it is forgotten after thirty intervals. An
agent says it is draining in its facts only once no claim is under way, and
reads what it holds after that, so a draining fact lists everything the
node runs and the node claims nothing more. A blocked node gives no such
proof: it cannot read its drain mark, and a claim that read the mark just
before the node went blocked can still land. A claim that starts while it is
blocked fails at its own read of the mark, so no new one begins. A node
that comes back and goes silent again is held again. Moving the group sooner would let the new node claim the free members while
the old one keeps or lands its own, running the group split before the bound.

Forgetting is the one release that rests on time alone, so the agent closes
it (#251). An agent none of whose facts has
landed for ten of its intervals (at least one slow append plus a
second, and never more than fifteen) fences itself: its group members stop and
release their leases, and it claims no group member until a fact lands
again. An agent with a group member to hold or claim appends facts whether
or not a scheduler is wanted, so a stop of the scheduler never fences it.
Ten is a third of the thirty the scheduler waits before it forgets a
node, so a node that is alive has stopped its members well before they can
be moved, with room left for a slow append and a broker clock that runs
ahead. A fence also takes a new relist nonce, so once facts land again the
node claims a member the record places on it only after the scheduler has
answered a fact sent after the fence. Other workloads keep running: their
output is fenced by epoch, and only a group can run split.

The scheduler's half is that a gap with no facts from any node does not
count toward forgetting. When no fact has landed for longer than any node's
silent window, as while no scheduler was wanted and agents sent none, the
next fact finds every node silent but not nearer to being forgotten. So a
node is forgotten only after its own facts stop while others' land, which
is exactly when it fences itself. Each node goes by its own silent window,
so one with a long interval does not turn the pause off for the rest.

The agent's fence clock never pauses, not even for a stop of the
scheduler. A pause would have to match the scheduler's, and the scheduler
cannot see a stop when one agent's watch has fallen behind: that agent
still sees the scheduler wanted and keeps appending facts, so on restart
there is no gap and every node that went quiet counts as silent (#271).
Instead a node with a group member to hold or claim keeps appending through
the stop, so its own facts say it is alive, and a fence it took lifts as
soon as one lands. A node with no group member at all goes quiet, may be
forgotten, and fences itself after ten intervals; it has nothing to stop.
When a member appears it appends again, and claims a member the record
places on it once the scheduler answers.

With no scheduler ever submitted, these facts have no reader, so a node that
appends them also deletes those older than two days, looking about once an
hour (#274). It finds that floor by append time first, then reads that
`workloads` holds no `scheduler` key, then trims at the tail it reads. A
scheduler started for the first time reads `sys.facts` from its first fact of
the last day, or from the oldest Felix holds if that is later, rather than from
offset 0, and its first merge claim records where it started. A fact older
than a day says nothing a newer one of the same node has not replaced: a node
silent for three of its intervals is not placed on, so a day covers any
`--facts-every-ms` up to eight hours. Because the floor is found before the
`workloads` read, and a scheduler submitted after that read starts at most a
day back, a node never deletes a fact a new scheduler reads, whatever the gap
between its read and its trim. A stopped scheduler keeps its spec, and resumes
from its last snapshot with every fact since, so nodes delete nothing while
one exists; its facts grow until it runs again and trims them itself.
`felixd check` reads `sys.facts` from where the first claim started it, and
takes a first claim that starts no other input past 0 as clean.

The cost is on a node death. A member on a dead node is not placed again
until the node is forgotten (15 min at the default `--facts-every-ms`), which
is longer than `--group-bound-ms`. So the member waits up to the bound and is
then claimed `group-bound`, and the group runs split until no member runs.

A node's own view has the mirror problem after a drain is lifted (#256,
#257). Until the scheduler steps a fact of the node that does not say
draining, its last fact of the node may still say so, and with another taker
up it moves the group off the node, since a draining node holds nothing. The
node's view may also predate a move made on that fact. So a node claims no
member that its group's record places on it until its view holds the
scheduler's `relisted` answer to the nonce in its facts. It takes a new
nonce when it starts, since it cannot know what its last fact said, and on
every lift, before anything sees the lift. The scheduler writes the answer
after every other output of the step that read the fact, so a view that has
it has every move made on the node's draining fact. Until then the member
waits as if unplaced, so with no scheduler it waits for the bound at most.

A race the agents handle the same way: a member is claimed `group-bound`, and
then a `group` record lands. The other members are claimed as `assigned` to
that record, on the nodes it names, and the claimed member stays where it is.
`ps` shows the group as `split` unless the result is on the nodes of one
record.

Mixed versions. An agent from before groups skips records it cannot decode
(`Followed::fold` in `crates/agent/src/assignments.rs`), so it ignores
`group` records, sees each member as unassigned and claims it after the
grace. Such a node starts a group split at once and writes no placement
record, so `ps` shows its members as `unknown` and the group as
`split` if they run on more than one node. Run groups only once every node
has the new build.

#### One placement authority per workload

For a given workload at a given moment exactly one of two authorities
applies: the scheduler, through the assignment in force, or first claim, when
there is none or it is stale ([the agent rules above](#placement) list when).
The agent decides which by its own reading, so two nodes can disagree for a
moment. That is allowed, since the lease picks one owner either way, but it
must be visible after the fact.

The claim record stays as it is: its binary format is frozen, and an older
node that met a new kind of record on `wl.<id>.out` would fail the workload
as poison ([System records and errors](#system-records-and-errors)). So the authority goes in
a placement record on a stream of its own, `wl.<id>.placed`, which the new
holder appends right after its claim record lands. Admission creates the
stream with the workload's other streams (and `felixd run` does, without
admission). Nodes already publish on the namespace's `wl.*` streams, so no
grant changes, and no older build reads the stream.

The holder does not wait on the append before it steps: placement never
decides output. It retries the append until it lands or the holder loses the
lease, so a slow broker delays the record rather than losing it. A workload
admitted before the upgrade has no `.placed` stream; its holder writes no
placement record and `ps` shows `unknown`. The append is a plain
publish, not fenced: like the any-node writer to `wl.scheduler.out` below, a
node can write there without the lease, and `felixd check` catches a record
whose epoch names no claim.

The record carries the claim's epoch, which ties it to its claim, and:

- `placed`: `assigned`, with `assignment` and `scheduler_epoch`; or
  `first-claim` with one reason.
- `assignment`: the `wl.scheduler.out` offset of the latest record in the
  claimer's view that put the workload on this node. That is the `assign` or
  `group` record when the agent read it, or the `table` it started from when
  that is newer. Once `wl.scheduler.out` is trimmed below it (#19) the offset
  still names the record but nothing can read it.
- `scheduler_epoch`: the epoch of the scheduler holder that wrote that record.

The reasons, in the order the agent checks them; the first that holds is
recorded:

1. `scheduler`: the workload is the scheduler itself, which is never
   assigned, so its holder always claims by first claim.
2. `group-bound`: a group member held past `--group-bound-ms`.
3. `no-scheduler`: the scheduler is not healthy.
4. `unreadable`: the assignee's `nodes` entry could not be read, or is in a
   format this build does not know. A failed read of `wl.scheduler.out` is
   not a reason of its own: the node keeps the assignments it has read.
5. `unassigned`: the scheduler read the spec record and left it unassigned.
6. `assignee-unavailable`: the assignee is down, silent, full, draining or
   blocked.
7. `grace`: the scheduler had not read the spec record within the grace.
8. `bound`: the assignee looked able but did not claim within the bound.

A placement record names one authority, so no claim was placed by two.
`felixd check` reads `wl.<id>.placed` beside `.out`: a placement record must
name the epoch of a claim on `.out`, and one that does not is reported. A
claim with no placement record (an older holder, or a crash between the two
appends) is `unknown` in `ps`, not an error, since placement never decides
output. `.placed` is trimmed with the head trim of `.out`, below the first
record from the epoch of the oldest record `.out` keeps
([Streams other workloads read](#streams-other-workloads-read)).

Handing over. The scheduler's authority is its lease: a new scheduler holder
takes the next epoch, resumes, and its first output lands only after its
claim record, so the old holder's later assignments are refused
([Exactly-once output](#exactly-once-output)). Its replay produces the same
assignments for the same inputs, so the hand-over adds no new placement.
While the old holder's lease goes unrenewed, agents count the scheduler as
unhealthy after W and use first claim; once the new holder renews, the
records that landed stay in force, each workload's latest one in the agent's
view, until the new holder writes a newer one.

A hand-over that is also an upgrade of the scheduler's build is the same
until the new build's fold differs. If it replays the landed records
differently, the new holder fails the scheduler as `replayed output differs`
([System records and errors](#system-records-and-errors)); agents then see no healthy
scheduler and use first claim for every workload until an operator acts.
Placement is slower, never wrong. A build that changes the fold, as the tick
rule below does, must switch with `--upgrade-at` at an offset on the
scheduler's merge log, as a module upgrade does ([Switching to the new
module](#switching-to-the-new-module)). The timed table and the scheduler's
mixed-version rule are under [Placement](#placement).

Authority over one workload passes from the scheduler to first claim only
through the agent rules, and back when the scheduler writes a newer
assignment for it. The scheduler learns of a first-claim placement from the
holder's fact and counts it as load; it never moves a workload it did not
assign off a node that still takes work, so the two do not fight. At a tick
it may move one it assigned there ([Rebalancing at a
tick](#rebalancing-at-a-tick)).

#### Reconsideration is a recorded input

The scheduler reconsiders placement, the timed table and rebalancing, only
on recorded input, never on a timer of its own. A tick is
the first `sys.facts` record whose append time crosses a multiple of the
period (ten minutes): with `m` the largest fact append time seen before it,
a fact at `t` is a tick when `floor(t / period) > floor(m / period)`, or when
no fact has been seen yet (`m` absent). `m` is scheduler state carried in its
snapshot, so a replay resumed from a snapshot ticks where the original run
did. `m` only grows, so a broker clock that
steps back does not fire a second tick. Every node appends a fact at least
every `--facts-every-ms`, so the time keeps moving while any node is alive,
and a replay crosses the same boundaries at the same records.

This changes the timed table built today
(`crates/core/src/schedule.rs`, `step`): there a table is due on any input,
`sys.specs` included, once the largest append time of either stream is ten
minutes past the last table, and the first input writes one. Under the rule
`sys.specs` records never tick, and ticks fall on fixed boundaries instead
of ten minutes after the last table. The rule is in the scheduler module,
so a cluster switches to it by submitting the new `scheduler.wasm` with
`felixd run --id scheduler --upgrade-at <offset>` on its merge log; replay
below that offset runs the old module. A snapshot from the old module
restores, and its next fact ticks once.

A separate tick stream was considered and rejected: it would be one more
writer kind, and one more broker clock that can disagree with `sys.facts`. If
no node appends a fact, there is nowhere to place anything and nothing to
reconsider.

#### Rebalancing at a tick

Built (#100). Placing a new workload on the least loaded taker leaves a
cluster uneven once a node joins, comes back after a crash or a plain drain,
or is given more room: what the others took meanwhile stays with them. At
each tick, after it has placed what is free, the scheduler moves running
workloads from the takers fullest for their room to the emptiest, at most
`MOVES_PER_TICK` (four) a tick, each move a restart from the workload's
snapshot on the new node. It needs no new record and no agent change: a held
workload is moved by the `return` record of [#82](#one-machine-one-failure-domain), whose
holder lets it go once the target takes work and the scheduler answers it,
and one assigned but not yet held is assigned again.

- What counts. A taker's count is what is headed for it: what it holds and
  is not assigned elsewhere, what is assigned to it, held or not, and the
  group members placed on it. A workload on its way is counted where it is
  going, so moves under way are never made twice and the next tick does
  not overshoot.
- When a move is made. From a taker holding `s` with room `S` to one with `t`
  below its room `T`, only while `(s - 1) * T >= (t + 1) * S`: the source
  stays at least as full for its room as the target becomes. A move so never
  calls for the move back, and takers of one size end at most one apart.
- Which. The fullest taker gives first, its highest id first, as a taker over
  its room loses the highest ids, to the emptiest taker that may run it (its
  ABI pin, its effect kinds and its labels), the lowest node id on a tie.
- What stays. Group members, as a group moves only whole; a workload with no
  assignment, which the scheduler did not place; one already on its way; one
  waiting to go back to a node drained with `--return`; and the scheduler.
- When it ends. Once the target's fact says it holds the workload, a plain
  assignment ends the move, as it ends a return.

Four a tick, every ten minutes of fact time, evens a node that comes back
empty beside two holding fifteen each in three ticks. A move counts as a
takeover for the workload's restart intensity, as a return does, and each
workload moves at most once a tick. An agent from before #82 cannot decode a
`return` and keeps the workload; the scheduler counts it at its target and
the move never ends, which costs only that count. The TLA model does not
cover moves.

#### Fitting in a node's memory

Built (#100). Each spec caps its workload's linear memory (`felixd run
--max-memory`, 64 MiB by default), and each node says in its facts the
memory it may use. The scheduler gives a node work only while the caps of
what it holds, what is assigned to it and the group members placed on it,
with the new one, fit in that memory. The rule is a filter beside room,
ABI, effect kinds and labels, and it holds wherever the scheduler places:
a new or freed workload, a return to a node drained with `--return`, a
group and a move at a tick. Load is still the count, so a node with memory
to spare is not preferred for it.

- Caps, not use. A cap is the most a workload may grow to, and every node
  fails it at the same step past it, so summing caps never overcommits a
  node, at the cost of leaving memory a workload never touches unused.
- Nothing is moved for memory. A node that comes back with less keeps what
  it holds and what is assigned to it, and gets nothing more until it fits;
  a return that does not fit waits, and one after it that fits goes first.
- One that fits nowhere is left unassigned, and is taken by first claim
  wins, as in a full cluster: placement is policy, and the lease, not the
  scheduler, decides who runs it. It is assigned once a node has room.
  `felixd ps` names a workload whose cap is more than every node that is up
  may use.
- A node from before it says no memory and is limited by `--max-workloads`
  alone, so mixed versions only place more freely. The scheduler, held by
  first claim, is not counted.

#### Node labels

Built (#100). An operator labels a node with `felixd agent --label key=value`,
repeated, such as its failure domain (`zone=b`) or its disk (`disk=ssd`), and
the node adds its instruction set as `arch`. A spec's `on`, from `felixd run
--on key=value`, places the workload on nodes that have every label it lists.
The node says its labels in its facts and its `nodes` entry, so the
scheduler's view of them replays.

- Matching. Equality on every listed label, nothing more: no sets, no
  negation and no preference. A spec with no `on` runs anywhere, as before.
  Groups are spread over machines (#82), and over a label such as `zone`
  when the group names it with `felixd run --spread-by zone`: members go to
  nodes with a value no other member's node has while one with room does,
  then off the machines the others use. A node without the label shares no
  value. Like the machine spread it is a preference, not a rule, and a
  scheduler from a build before it spreads over machines alone.
- Who decides. Both ways of placing filter on it, as on the ABI pin and the
  effect kinds: the scheduler assigns the workload only to a taker with the
  labels, and an agent never claims one whose labels it lacks, by first claim
  or past the assignment bound. A node waits on no assignee whose entry lacks
  them.
- Changing them. A node's labels are its flags, so changing one is a
  restart. The scheduler reads the new set from the next fact and, at once,
  not at a tick, takes a workload off a node that no longer has its labels
  and places it where they are. A new spec record with other labels moves the
  workload like any spec change.
- Limits. At most 16 labels a node, `arch` among them, so its fact keeps a
  bound size. A key is 1 to 63 bytes of `a-z`, `0-9`, `-`, `.` and `/`,
  starting and ending with a letter or digit; a value is 1 to 63 bytes of
  letters, digits, `-`, `.` and `_`. `arch` is the node's own and an operator
  cannot set it.
- Mixed versions. The spec field needs record level 2, so `felixd run`
  refuses `--on` while a node that is up reads level 1 or below. A node of an
  older build that comes back says no labels and is given no labelled
  workload, and the scheduler, which reads facts, places nothing on it that
  lists one.

#### Status names what it acts on

Every status record names the spec record and the assignment it acts on, so
`felixd ps` can show "running spec 7, assignment 912" and a node that lags is
visible instead of wrong:

| Record | Adds |
|---|---|
| Placement record on `wl.<id>.placed` | `placed`, `assignment`, `scheduler_epoch` (above). The spec record is on the claim already. |
| Fact on `sys.facts` | `assignments`, the `wl.scheduler.out` offset this node has read up to, and `held_at`, each held workload's spec record and claim epoch |
| Entry in `nodes` | `assignments`, as in the fact |

The fact and `nodes` fields are optional in the current formats, defaulting
to "not known", as `draining` was added to facts. `assignments` is the next
offset the node has not read, taken once a read reaches the tail it aimed at,
so every assignment below it is in the view the node claims by. `held_at`
names a claim only once it is on the output stream, and only while the
workload is still in `holding`. `held_at` makes a full fact larger, so the
agent's cap on `--max-workloads` drops to what still fits in one record: about
43,000 workloads with the longest ids, down from about 125,000, far above the
default of 64. A fact's `assignments` never decreases within one agent
process; after a restart the agent reads again from the latest table and may
report a lower offset.

Reading an assignment does not trigger a fact, which would add a fact per
assignment change. So `ps` bounds lag by time instead: a node is lagging
when a fact it appended at least one second after an assignment naming it
landed still reports `assignments` below that assignment. Until such a fact
arrives, within `--facts-every-ms` (30 s) or at its next claim or release,
`ps` shows the assignment as `not-yet-reported`. A workload whose claim names
an older spec record than the one in force shows as running a stale spec.
`ps` reads each node's latest fact from the last 4,096 records of `sys.facts`
and the time the newest assignment naming it landed from `wl.scheduler.out`
([Operating a cluster](#operating-a-cluster)); a fact that says the node read past the
assignment settles it however soon it was appended.

A stale status is a status, not a command. The scheduler counts a node's load
from its last fact and its own assignments, each counted once, so a fact from
before a claim or a release can only over-count load until the next fact
(within half a second of the change). That delays new work on that node and
never puts two owners anywhere.

#### One writer kind per system stream

Each system stream and cache has one kind of writer, and the grants say so
([Grants](#grants)):

| Stream or cache | Writer kind | Enforced by |
|---|---|---|
| `sys.intake` | Submitter | Grant: submitter publishes, nodes and admission do not |
| `sys.specs` | Admission | Grant: admission is the only role that publishes. The operator's bootstrap (`felixd init`, `run` of a system workload without admission) is the one exception |
| `sys.facts` | Node | Grant on the exact name; each node writes only its own facts by convention |
| `wl.scheduler.out` | Node holding the `scheduler` lease | The epoch fence only; see below |
| `leases`, `epochs`, `nodes` | Node | Grant |
| `drains` | Operator | Grant |
| `workloads` | Admission, and `felixd init` for admission's own spec | Grant |

Readers keep refusing a format they do not know, so a writer of another kind
or build that gets past a grant still cannot be misread.

One row does not meet the rule yet:

- `wl.scheduler.out`. Its writer kind is the scheduler holder, but Felix
  grants allow only and name a stream or a whole namespace
  ([Security](https://docs.getfelix.dev/features/security/)), and every node
  needs publish on the namespace's `wl.*` streams, so every node may publish
  there. The fence stops a deposed holder; nothing in the broker stops a node
  that never held the lease. felixd issue #229 (`felix-gap`) asks Felix for a
  grant that excludes a stream or is bound to a lease holder. Per-lease tokens
  (#74) close it from felixd's side: the node role has no publish on `wl.*`,
  so only the scheduler's holder writes there. A namespace that still holds
  the wide rule (`init --grant-wide-publish`, or one an earlier `init` wrote)
  keeps the gap, and it is accepted there. A node that writes there
  without the lease writes at whatever epoch it likes; its record is refused
  behind any later scheduler claim, and before that agents would follow it.
  It can only steer who tries first, never make two owners, and every node is
  already trusted with the namespace's workloads.

`workloads` met it with #238: the failure stays where it is recorded, on
`wl.<id>.out`, `ps` reads it there, and only admission writes `workloads`.
The proposal was to bump the cache format so an older node that would still
write `failed` is refused. #238 does not: a node reading a format it does not
know refuses the value, so a bump would stop every older node from running
anything until the whole cluster was upgraded, and the specs already written
would have to be written again. Instead every build still reads `failed`,
which only an older node writes, and the grant is what keeps nodes out: `init`
no longer gives it, and an operator removes it from a namespace that holds it
once every node runs #238 or later.

#### Failure cases

- **The scheduler's holder crashes mid-batch.** The `assign` records that
  landed are a prefix and each stands alone. The next holder replays,
  produces the same records, compares them with what landed and writes the
  rest. A `group` record landed whole or not at all. Agents meanwhile treat
  the scheduler as unhealthy after W and use first claim.
- **Two schedulers after a partition.** Only one holds the lease at a time.
  A holder cut off from the broker cannot write; one that can still reach the
  broker after losing its lease is refused at the tail behind the new
  holder's claim. Agents read only records that landed, so they never follow
  a refused assignment.
- **A node follows the scheduler while another uses first claim**, because
  their reads or clocks differ. Both claims go through the lease; the loser
  backs off. The winner's placement record names its authority, and the scheduler sees
  the holder in its next fact and counts it.
- **An assignment to a node that died.** Other nodes wait at most W after
  they first read its unchanged `nodes` entry, then use first claim. The
  scheduler reassigns the workload once its facts show the node gone.
- **A stale status.** A fact or `nodes` entry that predates a claim, a
  release or a spec change shows as lagging in `ps` by its offsets, and only
  over-counts load in the scheduler.
- **A group member's assignee cannot claim.** Its node is placed by the
  `group` record, so other nodes hold the member until `--group-bound-ms`.
  If the scheduler sees the node gone in time it writes a new `group` record
  that keeps the running members in place; otherwise the member is claimed
  by first claim with reason `group-bound`, and the group runs split until
  every member has stopped.
- **A group that never fits.** No `group` record is written; every member is
  held for the group bound and then starts split.

#### What Felix provides and what felixd adds

| Need | Felix | felixd |
|---|---|---|
| One owner per workload | Conditional cache writes on `leases`, `publish_if` on the output ([Cache](https://docs.getfelix.dev/features/cache/)) | Epochs, the claim record, the fence |
| Who placed a claim | A stream per workload | The placement record on `wl.<id>.placed` |
| A total order of assignments | A single-shard stream | The scheduler as a fenced, replayed workload |
| An atomic group | One record | The `group` record, and holding members until it lands or the group bound passes |
| A recorded clock | Broker append times stored with each record | Ticks from `sys.facts` append times |
| One writer kind | Allow-only grants by stream or namespace, and lease templates that mint a token for one lease's streams ([Security](https://docs.getfelix.dev/features/security/)) | The role table above; only the scheduler's holder writes `wl.scheduler.out`, unless the namespace keeps the node's wide publish rule ([Credentials](#credentials)) |

The scheduler reads a recorded stream of node facts (discovered, measured and
operator-asserted, with asserted winning), not the `nodes` cache, so its view
replays. See [Lessons from Barrelfish](#lessons-from-barrelfish).

[formal.md](formal.md#placement-groups) models groups, and
[the rules for a workload in no group](formal.md#placement-rules).

## Effects

A workload reaches the outside world by asking, never by calling. These rules
settle #27 and are tracked in #71:

- **An effect is a request written as an output, and its response is an
  input.** There are no blocking host calls inside `step`. The response comes
  back on the workload's response stream and enters the fold through the
  recorded merge order (#58), so replay reads the recorded response and never
  performs the effect again.
- **The effect id is the output header**: workload, input offset, output index
  and epoch. It is unique and deterministic, so executors pass it on as the
  idempotency key.
- **Every response has a typed outcome**: `ok`, `error` with a code,
  `timeout`, or `unknown` when the executor was lost after it may have acted.
  The workload decides what `unknown` means for it. The runtime never guesses.
- **Targets check epochs.** Every actuation carries a fencing token, the
  workload and the holder's epoch, and its target refuses a token below the
  highest it has seen for that workload. The response stream's claim fences
  the log; a holder frozen after its start landed can still reach the world
  when it wakes, so the next holder raises every fenced target to its epoch
  before it answers or performs anything (NineLives decision 0013).
- **Guarantees are per effect kind**, and the kind's WIT type states which one:
  idempotent (the target dedupes on the effect id), fenced (the target refuses
  a lower epoch), at-most-once or at-least-once. Nothing promises "exactly
  once" with a target that doesn't help.
- **WASI only as a shim inside the guest.** A ported program that makes WASI
  calls links a guest-side layer that turns each call into a request and
  suspends the step until the response arrives. When WASI's async support is
  stable, the shim uses it rather than a hand-made blocking bridge.
- **Effect kinds and credentials are bound in the spec.** The spec records the
  kinds (with versions) and credential names the component's WIT declares.
  An executor refuses a request outside that set and resolves only bound
  credentials, so its authority is never ambient from the workload's point of
  view (#97).
- A workload may have many requests outstanding at once, and executors
  advertise the effect kinds and versions they serve, so a node never claims a
  workload whose effects nobody can execute. Per-effect latency is a metric
  from the first version.
- **Outstanding requests are bounded.** The spec sets a limit per workload,
  which is a determinism input because hitting it changes when requests are
  issued. Each executor has its own limit and answers an excess request with a
  typed backpressure outcome. Queue depth is a metric per workload and per
  executor. Barrelfish found its performance anomalies in queue lengths.

Designed, not built: calling the web
([proposals/455-web-calls.md](proposals/455-web-calls.md)) and one alarm per
workload ([proposals/456-alarm.md](proposals/456-alarm.md)), and a node
whose effect kinds change while it runs
([proposals/382-kinds-that-change.md](proposals/382-kinds-that-change.md)).

Built (#71, first part): the request record. A request is an output of kind
10 on `.out` ([records.md](records.md)), matched, skipped, reconciled and
compared like any output by `felixd check`, `replay --diff` and a new owner,
and passed over by a workload that reads the stream. The runtime checks a
request's kind and credential against what the caller binds and fails the
workload otherwise. Built (#97): the binding. A spec's `effects` lists the
kinds and credential names it binds, set with `felixd run --effect` and
`--credential`; every node, `felixd check` and `replay` run each step under
the binding of the spec that step ran under, as they do limits. Admission
allows only the kinds and credentials its policy lists, none by default, and
rejects the rest as `effect_not_allowed`. The binding is not taken from the
component's WIT yet: the operator names it. Built (#71, second part): the
response stream. A spec that binds effects has `wl.<id>.resp`, merged into its
input after its inputs through the merge log, so a response is a step like any
input record, numbered, checked and replayed by its merge entry, and a replay
reads the recorded response. Built (#71, third part): the executor. The
node that holds a workload whose spec binds effects runs its executor beside
its steps: it claims `wl.<id>.resp` at the tail under the holder's epoch, as
the merge log is claimed, finds the requests already answered, reads `.out`
from the oldest record Felix holds and answers each other request with a
`publish_if` at the tail. One kind is served, `felixd:time/now@0.1.0`, which
answers `ok` with the executor's clock in microseconds; any other kind is
answered `error` 1, and a credential `now` takes none of `error` 2. A result
too large for one response record, as a misbehaving service can return, is
answered `error` 3 in its place (#446): written as it is, its publish would fail
after the start, and again after every settle. Built
(#71, fourth part): `unknown`. The executor appends a start for a request
before it performs it, and the next holder's executor answers a request
started and not answered `unknown` instead of performing it again, so every
kind is at most once. Built (#71, retry): a kind safe to perform again, as
`now` is, is performed with no start, so one whose executor was lost before
it answered has neither a start nor a response, and the next holder's
executor performs it again and answers it as usual instead of `unknown`.
Built (#456): one alarm per workload, `felixd:time/alarm@0.1.0`. The alarm in
force is part of the fold, the request that set it named by its header, and a
snapshot manifest carries it (kinds 6 and 7). The executor does not perform
it from `.out`: the holder tells it the alarm in force once it has resumed,
and it answers the request with `fired` once the holder's clock, or the
newest append time it has read, reaches the time, unless `.resp` answers it
already. A step passes over a firing of an alarm that is no longer in force,
so a firing that crosses a step replacing the alarm reaches nobody. A request
for an alarm counts as answered once the executor has read it, so an alarm
set an hour ahead does not keep `.out` from being trimmed
([formal.md](formal.md#alarms)).
`now` is the only such kind. A start an older build wrote for one is still
answered `unknown`. Built (#71, metrics): each node counts
the responses its executors append by kind and outcome, times each effect
from its start to its response, and reports each workload's executor queue
as the records on its output stream the executor has not read
([metrics.md](metrics.md)). A kind this build does not serve is counted as
`other`, so a spec cannot add series. The bound's queue depth per executor
waits for an executor's own bound. Built (#71, the bound): a spec's
`effects.max_outstanding`, set with `felixd run --max-outstanding`, bounds the
requests a workload has outstanding: asked for and not yet answered by a
response it has stepped. The runtime counts them in the fold, so every owner,
`felixd check` and `replay` count the same, and a snapshot's manifest records
the count so a restore carries it on. A request asked for at the bound is
held: written as kind 12 on `.out` and compared like any request, never
performed, and answered `held` at once by the executor, which the workload
reads as `backpressure`. A held request takes no place, and its answer frees
none; any other answer frees one. The guest has no call that returns an error
when it asks, since a request is an output, so the answer is how it learns.
Built (#71, retention): the holder deletes the head of `.out` no further than
its executor has answered every request, since no executor reads below the
head and a request deleted unanswered would wait for its answer for good.
Until the executor's claim on the response stream lands, it keeps `.out`
whole. Then it deletes the head of `.resp`, below the trim's floor for it
and below the first start or response about a request `.out` still keeps,
found by the header of the first output `.out` keeps: a request before it
is gone from `.out`, and was answered before it went. The next holder's
executor reads `.resp` and then `.out` from their heads, and the holder
deletes `.out` before `.resp`, so it never finds a request whose answer is
deleted, and never misses a start. Not built: dropping a second
response to the same request, which a holder only writes when a
`publish_if` refused for another reason lands later; each executor's own
bound and its queue depth; and resolving credentials. Built (#71, advertising): each
node says in its facts and `nodes` entry which kinds its executor performs, and a workload that
binds kinds runs only where every one is performed. A node that lacks one never claims it, the
scheduler assigns it only to a node that performs them, takes it off one that stops performing
one and gives a node back from a drain only what it performs, and no node waits on an assignee
that lacks one. A node that performs a kind is the only one that runs a workload binding it,
because a request answered `error` 1 for want of an executor is history that every replay keeps.
`felixd ps` names a bound kind no node that is up performs. A node from before it says nothing,
so the scheduler gives it none of these workloads, though it still claims one by first claim.
Built (fencing, ninelives#260 and #261): the executor performs each request under a token, the
workload as `namespace/id` and the holder's epoch, and hands it to the request's target. Once its
claim on `.resp` lands, and before it answers a lost request `unknown` or performs one, it raises
every fenced target the node acts on to its epoch for the workload; a target already past it has
seen a later holder, so the executor stops as superseded. A holder frozen between its start and
its action then wakes to a target that refuses it, answered `error` 3, and its response is
refused by the stream. It fences every target, not only those of the kinds the spec binds now,
because an upgrade can bind another. `now` acts on nothing. The only fenced target is the test
target, which the `test-target` fault turns on: kind `felixd:test/actuate@0.1.0`, kept in a
directory the nodes of a namespace share, which records each fence, action and refusal. A real
target keeps its epoch in its own store and does the compare-and-raise atomically with the action.
The token is not yet signed, so a target trusts the caller's identity for it.

Built (executor services, #382, NineLives decisions 0013 and 0015): a node can perform a kind
through a local service instead of in the agent, one service per kind or set of kinds, under its
own user with only those kinds' credentials. `felixd agent --executor-service KIND=SOCKET` names
the Unix socket of each; the node then says it performs the kind. The executor reaches a service
with `felixd_core::service` calls, one per connection, a length-prefixed frame each way. To the
executor a service is a fenced target: the holder raises a service to its epoch before the first
request of its kinds under each claim, and on a claim that answers a lost request `unknown`, the
services its start names (kind 3, at record level 9), or every service when a start does not name
its kind. A service it cannot reach stops the
executor, which starts again and answers nothing, so a service that is down holds only the requests
that would reach it, and those after them on `.out`; a workload that binds none of its kinds, or
asks for `now` before it, is answered as usual. A perform carries the token, the tenant, the credential's name
(never a secret: the service resolves it), an idempotency key and a deadline. The key is the
request's effect id, `namespace/id/<input offset>:<index>:<epoch>`, the same for every holder
that performs it. The deadline is when the call was sent plus `--executor-service-limit-ms`;
past it the service does not start and says so, which is answered `timeout`. The executor
connects before it writes the start, so a service it cannot reach never gets the call and the
request is not answered `unknown` for it; once the call is sent, a lost connection, or no reply by
the deadline and 30 s more, is `unknown`. A service refusing a lower epoch is answered `error` 3,
as for the test target. The server side is the `felixd-service` crate: it answers only
connections from the agent's user (`SO_PEERCRED`), refuses a call past its deadline before the
target sees it, and hands the rest to the service's `Target`, which compares and raises the epoch
in one step with the action. Each node has its own service and a new holder fences the one on its
node, so those epochs are kept with what is acted on, or in a store every node's service shares,
never in the service alone: else a frozen holder that wakes on another node is not refused. Built too (#382, pieces 1 to 3 below): a start for a
call to a service names its kind and deadline, once every node that is up reads it, and a claim
settles such a lost call with its service once the deadline has passed, answering `timeout` when
the service never started it and what came of it when it did; and a workload on contract 0.4 names
what a request acts on and the key its target deduplicates on. Not yet: credentials are resolved by each service, not a credential
agent (#97); and replies are not signed (#74).

Built (web calls, #455): `felixd-http`, an executor service on `felixd-service`, performs
`felixd:http/get@0.1.0` and `felixd:http/fetch@0.1.0` ([operating](operating.md#web-calls)). A
`get` is among the kinds safe to perform again: it gets no start, and a call lost with its service
stops the executor, which starts again and performs it again, as after a lost holder. The kinds are
not fenced: the service raises no epoch, since a web server knows nothing of one. The request and
answer formats and the codes are `felixd_core::web`.

Built (kinds that change while the agent runs, #382): `felixd agent --executor-services-of
PREFIX=SOCKET` names a family, such as one kind per VM on the machine. The agent sends the
service `Kinds` once, and the service answers with the kinds under the prefix it performs now, at
most 256, and again with the whole list at each change, on the same connection. A list out of
order, too long, or with a kind outside the prefix is taken as none. A service that goes away
keeps its last list for 10 s while the agent connects again. The node's facts and `nodes` entry
carry the fixed kinds and the lists, so placement needs nothing new. A change reads every
workload again: one whose kind appeared is claimed, and one whose kind went is let go, at once,
as in a drain. A request of a family's kind the node no longer performs is never answered `error`
1; it waits for the next holder. A lost call is settled with the service on the new holder's
node, which answers `unknown` for a key it never saw (`felixd-service`'s default). Admission's
policy allows a family with a kind ending in `*`. No record changes, so this needs no record
level.

Proposed (#382, the rest, one pull request each, in this order):

1. **A start that names its kind and deadline.** Built. A new record on `.resp`, kind 3, start with a
   deadline: the request's id, the deadline (8, microseconds since the Unix epoch) and the kind, to
   the end. The executor writes it in place of kind 2 for a kind a service performs, and only while
   every node that is up reads the record level that adds it, as a holder writes a host trap only
   while every node reads level 1. A claim that answers lost requests then fences only the services
   of their kinds, and a lost request of a kind no service performs, such as the test target's,
   fences none.
2. **Settling a lost request instead of guessing.** Built. With the kind and deadline on the start, a new
   holder asks that kind's service about the request once its deadline has passed: a new call,
   `Settle`, with the tenant, the domain, the key and the deadline. Past the deadline a service never
   starts the call, so it can say for certain that it never did, and the request is answered
   `timeout`, which 0013 allows only on that word from the target; or it gives the outcome it
   recorded, written as the response; or it cannot tell, and the request is answered `unknown` as
   now. The service says that it never did only once its own clock is past the deadline, and its target
   refuses the key from then on for any call due by that deadline, so a perform still on its way, or a
   clock set back, starts nothing after the answer. A later request that names the same key (piece 3)
   is due later, and is a call that may start: `timeout` said that nothing happened. A target keeps the keys it started, with their outcomes, for at least the limit;
   it deduplicates on them already. The holder that was lost may have run on another node and called
   that node's service, so the keys are kept where the epochs are: with what is acted on, or in a
   store every node's service shares. A `Target` that keeps them in its own memory, or restarted
   without them, cannot tell, and one that does not keep them at all settles nothing. A service that
   cannot be reached, or does not answer, leaves the request `unknown` too, which is true of any lost
   call; the claim has just fenced that service, so this is rare, and holding the claim for it would
   hold every request of the workload.
3. **The resource and the workload's key on the request.** Built. Workload contract 0.4 adds two optional
   fields to `effect-request`: `target`, the stable id of what the call acts on (`vm/7f3c…`,
   `bmc/rack3-u12`), and `key`, the bytes the target deduplicates on, which a workload derives from
   the resource and its intent so a request reissued after `unknown` names the same key. Request
   records carry them as new kinds, 13 and 14 (held), with the target and key before the body, at
   record level 10, which a spec whose module is on contract 0.4 and binds effects needs: `felixd
   run` refuses it while a node that is up reads below, and a node below leaves it. Both are 1 to
   255 bytes of printable ASCII, so a log shows them as they are. The service call carries both,
   the key as `namespace/workload/key:<key>`, scoped to the workload; with no key, the key is the
   effect id, as now, which starts with a digit and never reads as a named one. A start at a service
   carries the key too, so a later holder settles the call with it. A target answers a key it has
   finished with the outcome it had, so a key names one attempt at one intent: a request that is
   answered `unknown` or `timeout` is asked for again with its key, and one answered `error` is tried
   again with a new one. A target checks that `target`
   belongs to the tenant before it acts. Admission does not compile the module, so the CLI asks
   for the level in the request, and admission keeps a requested level above what the spec's
   fields need.
4. **Signed replies.** A service signs the request's key and its outcome with its machine's
   identity, and the executor writes the signature beside the outcome, so a holder that was broken
   into cannot record an outcome the service did not give. It waits for machine keys to be issued
   (NineLives #16) and is not built until then.

Plan 9 made a remote file look like a local one, and most of its clients did
not plan for a lost server: programs had to be restarted. Octopus replaced 9P
with Op because 9P took too many round trips for interactive use at WAN
latency.

Sources: Waldo, Wyant, Wollrath and Kendall, "A Note on Distributed Computing"
(1994); Ballesteros et al., Octopus Op protocol, `O/0intro`; Guardiola, Cox and
Van Hensbergen, "Persistent 9P Sessions for Plan 9" (2006).

## Names and incarnations

A name is resolved once, when a spec is written, and the result is recorded
(#72):

- A spec stores each input stream's name and the Felix incarnation it resolved
  to. A stream deleted and created again under the same name is a different
  stream. A node refuses to resume a workload whose input's incarnation has
  changed and records it as needing an operator.
- The output stream is derived from the workload id (`wl.<id>.out`), so the
  spec's `output` field goes away.
- Every spec change that can affect results (module, inputs, limits,
  determinism ABI) is a versioned record that takes effect at a stated input
  offset. Spec history is kept as those records, not as the latest cache
  value, so `check` and replay judge each output under the spec that applied.
  `felixd ps` shows the bindings.

Built: spec records on `sys.specs`, claims that name the record they run,
and `check` and `replay --diff` judging each input under the limits that
applied ([Data model](#data-model)). The offset a spec takes effect at is
where its owner's claim lands, not one the submitter states, except for a module
upgrade, which states its input ([Switching to the new
module](#switching-to-the-new-module)). Not built: incarnations, which Felix
does not expose to clients yet (#133), and dropping `output` from the spec.

[proposals/454-names-in-a-spec.md](proposals/454-names-in-a-spec.md) goes one
step further: a workload's streams, effects, targets and credentials become one
list of local names, and the guest sees no others. Accepted, not built.

Plan 9 resolved a name at every `open`, so a rebind silently changed what a
program read. Felix fixed the same class of bug for forwards in #1324.

Sources: Pike, Presotto, Thompson, Trickey and Winterbottom, "The Use of Name
Spaces in Plan 9" (1993); Pike, "Lexical File Names in Plan 9" (2000).

## System records and errors

Payloads stay opaque bytes. The system's own records do not (#73):

- Specs, leases, failures, effect requests and effect responses are versioned
  typed records. Today they are defined once, in `core`, and every write goes
  through them: the cache values carry a format number under which the value
  sits, so an older build refuses them instead of reading what it can, and a
  failure carries its class ([records.md](records.md)). Defining them in WIT
  with the workload contract waits for the effect records, which are not
  built.
- Every error has a class: **transient** (retried while the lease is held, up
  to the stuck bound below),
  **needs operator** (a missing module, an input past retention, a changed
  incarnation) or **poison** (an input the workload deterministically fails on).
  The [trap classes](#determinism) map onto these. The text is detail, never
  what a program compares. A needs-operator error also has a reason code.
- **Needs operator is recorded** (#112). It is an observation, not spec
  state: a record on `wl.<id>.out` naming the spec record, the reason and
  detail, appended by a holder and fenced by epoch like the failure record
  ([Leases and failure detection](#leases-and-failure-detection)). A node that
  finds the problem before claiming claims only to write it. Every node whose
  spec names that record finds it last on the stream and leaves the workload
  alone, so it is written once per workload, spec record and reason. It is
  not a takeover, so it does not count toward restart intensity. Only a spec
  change, which is a new spec record, or removing the workload clears it. A
  module still missing after 30 s, a module this build refuses, a spec that
  is not in the history or conflicts with the output, and a restore out of
  fuel are recorded. A stale spec is not, since only the node holding it sees
  it. The record raises the spec floor like a claim and is passed over when
  finding the first claim, so it neither hides the history nor lets a stale
  node claim after it. A spec record still read as past the tail of
  `sys.specs` after 30 s is recorded, so a lagging spec-history read stops the
  workload cluster-wide until the spec is submitted again. `felixd ps` shows it
  as `needs-operator` with the reason and detail.
- **A workload stuck on a transient error releases its lease and is recorded
  `degraded`**, so it is visible instead of retrying silently on one node.
  `degraded` says that a holder gave up and another node may try. It is an
  observation, not a stop: the spec stays `running`. This is built per holder.
  Once a run's attempts have failed for `--stuck-after-ms` with no progress
  between them, the holder appends a record on `wl.<id>.out` with the spec
  record, the class, its node id and the detail, fenced by epoch like the
  needs-operator record, and deletes its lease
  ([Leases and failure detection](#leases-and-failure-detection) has the
  steps). The record lands before any later owner's claim or not at all. It is
  never written behind a failure or needs-operator record, which it would hide
  from the nodes that read the last record. The state `felixd ps` shows lasts
  until the next holder's claim record is written, and `felixd_degraded_total{class}` counts releases. Only
  the transient class is written today; a failure, poison or needs-operator
  error never produces one. Keeping every node from claiming past a limit
  is the restart intensity below.
- **Restart intensity is counted cluster-wide** (#99). The release above is
  per holder, so a workload that fails everywhere would bounce between nodes,
  each spending its own budget. The class is log record: the count is derived
  from the claim records on `wl.<id>.out` and nothing else holds it, so there
  is no counter to agree on, lose or repeat. The rules:
  - The spec sets `restart_intensity: {max_takeovers, window_ms}`
    (`felixd run --max-takeovers N --takeover-window-ms MS`). Unset, nothing
    is counted and the spec encodes as before.
  - A takeover is a claim record naming the same spec record as the one before
    it, with no output or rejection between them: the earlier holder got
    nowhere. A run of claims starts at the stream's newest claim and walks
    back over failure, needs-operator, degraded and divergence records. It
    ends at an output or rejection, a trim (written after a snapshot, so
    progress), a claim of another spec record or of none, a record this build
    cannot read, or a record appended more than `window_ms` before the newest
    claim, by the append times the broker stores with each record. A claim of an epoch already counted
    is not counted again. The first claim of the run is its start, so a run of
    n claims is n - 1 takeovers.
  - Every holder counts right after its claim lands and its spec is checked
    against later ones, and on every retry. Past `max_takeovers` it records
    needs operator with reason 11, restart intensity, fenced by epoch like
    every needs-operator record: it renews, appends with `publish_if` at the
    tail and is refused behind a later claim, so a deposed holder writes
    nothing. It then releases the lease and every node leaves the workload
    alone until a new spec record, as for any needs-operator record.
  - Every node agrees on whether a claim is past the limit, because the verdict
    is a function of the records up to it and their append times, which every
    node reads alike. A holder that crashes before recording the verdict leaves
    its claim on the stream, and the next holder's walk counts it, so a
    takeover is neither lost nor counted twice across a crash. A deposed owner
    adds to the count only by a claim that lands, and a claim is a conditional
    append at the tail, so it lands before the later owner's claim or not at
    all. Its holder then got nowhere, which is what the count measures. A
    deposed owner's verdict is refused behind the later claim.
  - Reusing kind 6 instead of a new kind keeps older builds out: a build that
    does not know reason 11 still reads the spec record from the header and
    leaves the workload alone. Kind 8 would not have, since it never blocks.
  - Drains, lost leases and scheduler moves are takeovers too, as the stream
    cannot tell them from a crash. Progress is only an output, rejection or
    trim, so a workload that is idle, or that steps inputs but rarely writes
    (a filter, a rare aggregate with no `keep_snapshots`), counts every such
    move. A rolling restart of n nodes can take it over n times in a row; set
    the limit above that.
  - Only the holder's verdict matters: its fenced record settles it. A build
    from before the field ignores it, and an admission holder of that build
    drops it from the spec it accepts. Upgrade every node before setting it.
  There is no escalation tree. The counter is modelled in
  [the formal model](formal.md#restart-intensity) (#104).
- **Poison has a recorded way out.** The failing input is in the log, so every
  replay reaches it. An operator resolves it with a spec change at offset N
  that either skips input N, copying it to a dead-letter stream, or switches
  the module from N. Both take effect at a stated offset ([Names and
  incarnations](#names-and-incarnations)), so `check` and replay judge outputs
  under the spec that applied and the skip replays. `failed` and `degraded`
  stay observations; the spec change is the only action (#98). Built: the
  skip. `felixd run --skip N` on a workload failed under its current spec,
  with `N` after everything it has run, copies step `N`'s input to
  `wl.<id>.dead` and writes a spec whose `skips` holds `N`. Every node,
  `check` and `replay` pass over a skipped step unread, before an upgrade at
  it, so an input that does not even decode can be skipped. Skips are
  history: a later spec that drops one conflicts with the output, and
  admission rejects a request naming any, as it does upgrades. The retry of a
  host-dependent trap on another node is built too ([Trap classes](#determinism)).
- **Failure modes are versioned.** The set of outcomes an effect kind can
  return is part of that kind's WIT version and is negotiated like any record
  format. Adding an outcome is a new version. Contract 0.2 already treats
  running out of snapshot fuel as an abandoned snapshot and out of restore fuel
  as needs operator (`docs/contract.md`); this section does not change that.
- **A divergence is recorded** (#73). When a holder's replay produces an
  output that differs from what the stream holds, or finds records at its
  tail that are not its output, the workload fails as poison. Before the
  failure record the holder appends a divergence record on `wl.<id>.out`,
  fenced by epoch like the needs-operator and degraded records, with the spec
  record, the input offset and index of the output, the input offset of the
  snapshot the replay restored (or none), its node id, the determinism ABI of
  its build, the sha256 of the output the stream holds and of the one the
  replay produced, and the detail ([records.md](records.md) has the layout).
  The ABI is three strings for now: the workload contract version, the
  wasmtime version and the felixd version; one identifier for all of it waits
  for the determinism ABI ([#62](https://github.com/GetFelix/felixd/issues/62)).
  The failure record that follows keeps its class, poison. The divergence
  record is an observation: it is passed over by every reader, raises no
  floor, and a node that cannot read it does not take the workload. It is
  best effort, so the workload fails with or without it, and a deposed node
  writes neither. `felixd ps` shows it under the failure, `felixd replay
  --diff` names it, and `felixd_divergences_total` counts them. It exists so
  the question after a poison failure from replay, whether the module, the
  inputs or the build changed, can be answered from the log: the record has
  the digests of both sides and the build that found it, and `felixd replay`
  can reproduce the rest. A merge log that holds records its holder did not
  write is a different fault, retried as transient and recorded as degraded
  when stuck, not as a divergence.
- **What #73 leaves out on purpose.** Two things. The system records are
  defined once in `core`, not in WIT, because WIT definitions go with the
  effect records, which are in `core` too until a kind's WIT type states
  its guarantee. Metrics are scraped from each
  node as Prometheus text, which an OpenTelemetry Collector reads; felixd does
  not push OTLP. The rest is built: typed spec and failure records, error
  classes, and the needs-operator, degraded and divergence records.
- Metrics are Prometheus text per node, which an OpenTelemetry Collector
  scrapes with its Prometheus receiver; [Metrics](metrics.md) lists them.
  Input lag, claims, handoffs, steps, step latency, outputs, refusals and
  snapshots are built ([#18](https://github.com/GetFelix/felixd/issues/18)),
  and so are effects by kind and outcome, per-effect latency and each
  workload's executor queue (#71), and how long a holder takes to resume
  and how many steps it replays. Pushing OTLP from felixd and traces are
  not.

Plan 9's `ctl` files each had their own text commands and `errstr` returned a
string that callers matched by text. Linux sysfs had to impose one value per
file to keep the same idea readable.

Sources: Plan 9 `errstr(2)`; Linux `Documentation/filesystems/sysfs.rst`.

## Credentials

Tracked in #74. Built so far: felixd reads its tokens only from files, never
from arguments or the log, and holds them in a type that formats as a
placeholder, so no log line, error or panic message carries one. An
integration test (`crates/felixd/tests/secrets.rs`) runs a workload through a
failover with every log turned up and scans every record, cache entry, metric
and log line for the token bytes, including a token file rotated under a
running agent. The broker and control plane token files are read again each
time a token is used, so an operator rotates a credential in place and the
agent keeps its leases; a file caught missing or half written keeps the
previous token. Brokers are addressed by `ip:port` or `host:port`, and a name
is resolved again when no known broker answers. felixd presents a client
certificate to the brokers and to the control plane when given one (#275), so a
broker that binds tokens to certificates refuses a copied token on another
machine; the certificate files are read again for each new connection, like
the token files. With a refresh token file, the agent refreshes its own node
token before it expires (#276), writing the single-use refresh token back
before it adopts the new node token, so a crash between the two costs one node
token rather than the chain. A holder writes its workload's streams with a
lease token when the brokers mint them, and the node's own token may not write
there, see below.

- **Secrets never enter the log.** A workload names a credential in an effect
  request; the executor resolves the name through a credential agent on its
  own node and runs the authentication itself. Response records exclude
  credentials by construction.
- **Names are bound in the spec.** A workload can name only the credentials its
  spec binds ([Effects](#effects), #97); the executor resolves nothing else.
- **Tokens are per lease.** A claim gets a short-lived token scoped to that
  workload's streams and epoch, so a node can write only the outputs it holds.
  This closes the v0 grant that lets any node write any output, and needs
  scoped token minting from Felix
  ([GetFelix/felix#1625](https://github.com/GetFelix/felix/issues/1625)).
  Felix's token exchange can narrow a token to named streams, but only from an
  upstream identity token whose grants already cover every output, so a node
  minting its own per-lease token would still hold the authority to mint one
  for any workload, and every claim would wait on the control plane, which
  failover does not today. The mint has to check the lease itself, and refuse
  a holder whose epoch is no longer the latest.

  Felix 0.8 mints lease tokens. Built (#74, first part): the node role holds
  a lease template for each stream a holder writes,
  `stream:<tenant>/<namespace>/wl.{leases}.<kind>`, and the write that makes a
  node the holder is `cache_put_if_lease`, which the broker applies and mints
  on together. The token names the four streams of that workload and expires
  with the lease entry (at most 300 s). Each renewal mints a fresh one, and the
  holder's streams move to it through a client acting as the token's identity
  over the same connections; reads and every other write stay on the node
  token. Felix's client moves a stream to a newer token only when a request
  comes and at most every 5 s, a write forwarded with an expired token is
  refused, and an idle stream ends 2 s after its token expires, so before a
  write a holder whose client opened its streams with a token within 6 s of
  expiring opens a new client with the newest one. A token lives at least a
  TTL less a second past each renewal and a holder stops two thirds of a TTL
  after its last, so holders ask only when leases live at least 3 s, and then
  never run on an expired token. Brokers that mint none, or a node
  token without the templates, leave the node on its own token, checked again
  after 10 minutes. A renewal applied without a fresh token keeps the lease and
  the old token.

  Built (#74, last part): the node role has no publish on the namespace, which
  closes the v0 grant and #229 (only the scheduler's holder writes
  `wl.scheduler.out`). A node asks a stream's tail with a read, so the steps
  before its claim need no publish. Brokers without lease tokens and leases
  under 3 s need the old rule, so `init --grant-wide-publish` writes it and an
  agent with a shorter TTL warns. `init` never takes a rule back, so a
  namespace an earlier `init` set up keeps it, with a warning, until the
  operator removes it; there output stays protected only by the `publish_if`
  fence.
- **Workload identity in the SPIFFE style.** Nodes and workloads have
  identities that executors and grants check, issued by the cluster rather than
  configured by hand. Authentication stays negotiable, so a weak scheme can be
  replaced without a flag day.
- **Tokens are not delegable.** A token is never copied or handed to another
  workload. A stale one is refused by expiry and by the epoch fence, so there
  is no revocation protocol. Delegation is a grant record written at the
  control plane, the one authority. Barrelfish's distributed capabilities
  needed agreement for every copy and revocation.

Plan 9's factotum held each user's keys and ran authentication protocols on
behalf of programs, so programs never saw secrets. Its original DES tickets
later had to be swapped out in place.

Sources: Cox, Grosse, Pike, Presotto and Quinlan, "Security in Plan 9" (2002);
the 9front dp9ik design notes and `authsrv(6)`; the SPIFFE specification;
Gerber, PhD thesis (ETH, 2018), ch. 4; Baumann, "Fish in a Barrel" (2021).

## Submitting work

Decided. Today `felixd run` uploads the module, creates the streams with the
control plane token and writes the spec into `workloads` last, so anyone who
can submit work holds admin rights. Who may change system state is the part
hardest to retrofit, and admission is where placement constraints, guarded
operator actions (#101) and staged rollouts have to live, so the path is fixed
now:

1. **Spec history is records first** (#72). Versioned spec records take effect
   at a stated input offset ([Names and incarnations](#names-and-incarnations)).
   Agents act on spec records, not on the latest `workloads` value. Built:
   agents run only what a record says; `workloads` is still how they learn of
   a change.
2. **Requests go to an intake stream, `sys.intake`.** A request carries the
   module hash and the spec. The requester is the record's authenticated
   publisher and never in the payload. Changes, stops and removals of
   workloads are requests on the same stream.
3. **Admission is an ordinary deterministic felixd workload**, like the
   scheduler (#60). It reads `sys.intake`, checks the module is present and
   within size and quota, and checks limits, grants, quotas and names. It
   writes an accepted spec record or a rejection record with a reason code to
   `sys.specs`, each naming the request it answers, so the submitter reads the
   outcome back. Admission is the only writer of `sys.specs`, enforced by
   grants ([Placement](#placement)). Because it replays, a policy change can be
   checked against past requests.
4. **Admission holds the stream-creation credential**, bound in its spec
   ([Credentials](#credentials), #97). Agents never hold control-plane rights.
   Built: a separate credential a node is given, granted as in
   [Grants](#grants); binding it by name in the spec is #97.
5. **Modules stay in the `modules` cache**, uploaded by hash, in chunks above
   8 MiB ([Modules](#modules)). The store is content-addressed, so a submitter
   cannot overwrite another's module, and binaries stay off the log. Admission
   verifies presence, size and hash, reading the chunks of a large module.
6. **`felixd run` is a thin client:** it uploads the module, publishes the
   request, waits for the accepted or rejected record and prints it.
7. **Bootstrap.** `felixd init` writes admission's own spec directly with
   operator credentials. That is the only direct write left and it is the
   [bootstrap boundary](#native-programs-and-the-bootstrap-boundary) for
   workload submission.

Built (#114): `sys.intake`, the admission workload and `felixd init`, and
`felixd run` submitting through intake wherever admission runs. Admission
outputs a decision per request, and one per item a typed request has, on `wl.admission.out`, written once under
its lease and fence; the node holding its lease records each accepted one on
`sys.specs` as a spec record naming the decision, after checking the module's
hash and length in `modules` and creating the streams. Rejections stay on
`wl.admission.out` rather than `sys.specs`, so every reader of the spec
history, the scheduler included, reads only specs. Once admission's own
record is on `sys.specs`, a node runs a record of any other workload, one
written before admission's included, only if the decision it names accepted
that workload and exactly that spec, so a record written around
admission, by a stale tool or a submitter with direct write rights, never
runs or claims, and a record runs only if no record of the workload anywhere
on `sys.specs` names a later decision that verifies, so an old acceptance
cannot run again over a later change or stop, whether it is appended again
or `workloads` is pointed back at it. Nodes read each workload's decisions
newest first and stop at the first that verifies, so a check reads about one
decision however long the history. An accepted decision whose module does
not match gets a skip record on `sys.specs` instead (`skipped`), which no
reader treats as a spec, and a projector resumes after the newest decision any
verified record names, so an acceptance passed over stays passed over. A record whose decision Felix no longer
holds needs an operator; no admitted workload may read admission's streams,
so no trim record marks a decision trimmable, and `felixd init` sets no
`keep_snapshots` on admission. System workloads (`admission`, `scheduler`,
and `names`, a NineLives namespace's name service, #465)
are refused through intake: an operator writes their specs directly, and the
gate lets those through by id alone, so whoever can write `sys.specs` can run
any module with any inputs as the scheduler, as before admission. Admission and
the scheduler read the system streams; `names` reads only its own requests,
`sys.names.in`, which `felixd run` creates in the system namespace and the
submitter role may publish to, and no other workload reads that stream. Its
output is trimmed as a user workload's is. Only records
whose decision accepted exactly their spec count as later decisions, so a
forged record naming a huge or absent decision blocks nothing. The gate and
the projector read `sys.specs` from its first record, so it must never be
trimmed. The scheduler reads every spec record, admitted or
not, so it can assign one admission did not accept; the assignee refuses it
at the gate, and the assignment only delays others until the bound.
`felixd replay --id admission --diff --all --module <hash>` lists the recorded
requests a new policy decides otherwise.

`specs/FelixdAdmission.tla` models the gate and the projector against a writer
that can append any record to `sys.specs` and point `workloads` anywhere
([formal.md](formal.md#admission)), and the code follows it: the gate is on
once `felixd init`'s marker, admission's own record, is anywhere on
`sys.specs`, so a record written before it needs a decision too; it reads
every record up to the tail it read; it reads a record naming a decision past
the tail again on each check rather than keeping it unverified; and the
projector appends a skip record for an accepted decision whose module does not
match, and takes its progress from the latest decision any verified record,
skip records included, names.

Built (#117): the [grants](#grants). `felixd init` writes the roles'
policies, and the system streams live in `<namespace>.sys`, apart from the
workload streams. Only admission's credential may
publish to `sys.specs`; a submitter or a node is refused there and on creating
streams. That closes most of what the gate had to tolerate from #114: no
submitter or node can append a forged record, an old acceptance again, or a
system workload's spec directly. A node can still forge a decision on
`wl.admission.out`, which the projector then records on `sys.specs`, only
where the node role keeps its wide publish rule ([Credentials](#credentials)). Admission's credential and the operator still can, and
the gate lets a system workload's record through by id alone, so admission's
credential is as strong as the operator's for `admission` and `scheduler`.
Nodes can still point `workloads` at an old record, which the gate refuses as
before, and it still checks every record, so a deployment that grants more
than this table is no less safe than before.

Built (#182): the requester. A broker stores a record's publisher when it is
set up to (`FELIX_RECORD_PUBLISHERS=true` on a lone broker, the
`publisher_principal` fleet feature in a cluster), and the workload contract
0.3 hands it to a step ([contract.md](contract.md#the-publisher)). Admission
runs on 0.3. Its decision records the requester, the principal that published
the request, whether it accepts or rejects. Policy can depend on it in two
ways:

- A request whose publisher the broker did not record is rejected as
  `no_requester`. Admission fails closed because without a requester there is
  nobody to hold to a rule, and a broker not yet set to record publishers
  would otherwise let anyone with publish rights through unseen. A deployment
  that enables admission must enable recording first.
- `Policy::requesters` lists the principals allowed to ask. Empty, the default,
  allows any recorded requester, as before: the grants on `sys.intake` already
  decide who can publish at all. With a list, any other requester is rejected
  as `not_permitted`. The list is compiled into the admission module like every
  other limit, so changing it is a module change that `felixd replay --diff
  --module` checks against past requests.

The requester in the payload is not read, and a payload that claims one is
ignored. Only admission's holder writes `wl.admission.out`, with its lease
token (#74), unless the node role keeps its wide publish rule, and admission's
projector records what it finds there. Admission's credential is node configuration
(`--admission-token-file` and the control plane token) rather than a name bound
in admission's spec (#97), so a node given it holds it whether or not it holds
admission's lease.

Open: the quota model (per tenant, per submitter, or per namespace, and what
it counts: workloads, module bytes, fuel and memory limits).

## Native programs and the bootstrap boundary

Deterministic Wasm is not the only tier (#75). Programs that can't be made
deterministic run as **supervised native processes** beside Wasm workloads.
They fail over through the same lease and fence, but felixd makes no replay
promise for them: a new owner restarts the program, or restores a checkpoint
where the host supports one, and their I/O is recorded at the stream boundary.
The first native goal is running an unmodified existing program, such as a
database, from an OCI image through an OCI runtime (runc or crun, for example).
Images are referenced by digest and their signatures are checked before they
run.

NineLives runs existing software in small VMs first ([its decision
0028](https://github.com/GetFelix/ninelives/blob/main/docs/decisions/0028-small-vms-before-the-native-tier.md)).
This tier starts when their measured cost calls for it.

Some things are not felixd workloads, because felixd depends on them: the Felix
brokers and control plane, felixd itself, each node's credentials and the base
image they come in. Admission's own spec, written by `felixd init`, is the one
workload that is not submitted through admission ([Submitting
work](#submitting-work)). They are installed and upgraded with the image. felixd
release binaries are built reproducibly and signed (#23).

**When a node can't reach Felix**, each class has one rule:

- **Deterministic Wasm and effectful Wasm** (built): the agent pauses the
  workload once two thirds of the lease TTL have passed since its last
  renewal, and stops it when a renewal is refused
  ([Leases](#leases-and-failure-detection)).
- **Native** (not built): the same rule as Wasm. The supervisor stops stepping
  the program at two thirds of the TTL.
- **Driver** (proposal, [driver-workloads.md](driver-workloads.md#losing-the-lease-on-a-host)):
  a different rule. The host keeps its VMs and containers running, takes no
  new work, and fences storage writes. It never kills on silence alone,
  because the thing it runs holds a user's disk and connections, and the
  fencing token at the storage layer, not the host's clock, keeps a second
  copy from writing.

For the first two, the node reports itself as `degraded` locally, a node
state apart from the workload state `felixd ps` shows, marks nothing failed,
and claims again when Felix is back. Recovery is resume from an offset, which
is the normal path. If the whole Felix quorum is gone, every workload stalls
until it returns, and that is visible on every node.

Built: the local state. The node is degraded once a call it makes to Felix
has failed, or a read of its drain mark has waited, and no call has been
answered for two thirds of the lease TTL, the time a holder runs without a
renewal, so by then every lease it holds is paused. The calls are the read of
its drain mark every second, its `nodes` entry, its renewals, its claims and
its facts. Any answer ends it, a refused renewal included. It is
`felixd_node_degraded` and `felixd_node_degraded_total` on the node's metrics
([metrics.md](metrics.md)) and a warning in its log, since the node can't
write it to Felix for `ps` to show. Native workloads are not built, so the
rule covers Wasm only.

Plan 9 lost to Unix being good enough. Its POSIX layer, APE, could not emulate
much of what existing programs needed, and losing the root file server meant
rebooting the machine.

Sources: Pike, TUHS mailing list, 2023-01-31; Raymond, *The Art of Unix
Programming*, ch. 20; Trickey, "APE: The ANSI/POSIX Environment"; the OCI
runtime and image specifications.

## Views

A workload's state is read by replaying it or from a snapshot's rendering,
and its outputs by reading the stream. A client that wants one key's current
value, such as a name in NineLives' name service, should not have to do
either. A spec's `view` names the outputs whose latest per key the holder
keeps in cache `views` (`felixd run --view NAME`, record level 8).

- **The holder folds.** Beside the work, for as long as it holds the
  workload, the holder reads its output stream from the view's cursor and
  writes each keyed output under that name as the entry for
  `<id>/<name>/<key>`,
  then moves the cursor. Only outputs that landed are folded, so a stale
  holder's refused writes never reach the view.
- **Folding again changes nothing.** An entry names the output offset it came
  from and is written only over one from an earlier offset; the cursor only
  moves forward. Both are conditional on the version read, so a new holder
  that folds again from an older cursor, or two holders at once, end with the
  same cache. An output with an empty payload deletes its key, and its entry
  stays as a deletion, so an older output folded late cannot bring the key
  back.
- **The node's token writes it.** Felix's lease templates grant a lease token
  single cache keys, and a cache grant names a cache whole, so a holder's
  token cannot be limited to its own view's keys: the node role writes all of
  `views`. A node could write another workload's entries, so an entry is a
  claim the stream backs: it names the output record it came from, which only
  the workload's holder writes, and a reader that must be sure reads that
  record, for as long as `.out` keeps it. A payload too large for a cache
  value is only there too, so a workload with such outputs keeps its `.out`
  whole. What a view leaves out, an entry not yet folded, the stream shows
  too.
- **Another name is another view.** The name is in the keys, so a spec that
  comes to name other outputs folds those from the start and mixes none into
  the view before, whose entries stay as they were.
- **Trims wait for it.** With `keep_snapshots`, the holder trims `.out` no
  further than the view has folded, so a view that is behind loses nothing. A
  view asked for after a trim starts at the oldest output still held: a key
  whose last output was trimmed before is not in it.
- **Readers.** Every key of a view starts with `<id>/<name>/`, so a grant on that
  prefix of `views` lets a principal read one view and no other.
- **What it is not.** It folds one workload's outputs of one name. It indexes
  nothing else, joins nothing, and is not a record: the stream is, and the
  view is rebuilt from it by removing the cursor. A workload that stops may
  leave its last outputs unfolded until it runs again. Entries outlive the
  workload until an operator removes them.

## History without recomputation

Tracked in #76.

- **Each snapshot carries a plain rendering beside it**, the output of
  `inspect()` at that point, which can be read without the module or the
  runtime.
- **Two tiers.** Frequent ephemeral snapshots exist for resume and are trimmed
  quickly. A sparser archive tier is kept for time travel. Each tier states its
  own retention (#63).
- **Runtimes are kept per determinism ABI** (#62), in the
  [content-addressed store](#content-addressed-storage), for as long as
  retained inputs need them, so old history stays replayable after felixd
  moves on.
- Looking at a past state should be an everyday command (`fx at`), not a
  debugging session.

Built (#76, first part): renderings. A spec with `render`, set with `felixd
run --render`, has each snapshot's state rendered beside it: the holder
restores the snapshot's chunks into a fresh instance of the module that wrote
them, calls `inspect` there and writes the text as a rendering record right
after the manifest, in the same write ([records.md](records.md)). The instance
that steps never calls `inspect`, so a node that renders steps the same as one
that does not. A rendering that fails or is longer than 4 MiB is left out with
a warning, since the snapshot is whole without it; the cost is a second
restore per snapshot, in time and in memory while it lasts. `felixd at <id>`
prints the latest snapshot's rendering, and `--to N` that of the latest
snapshot of input `N` or below, read from the snapshot stream alone. Retention
keeps a rendering as long as its snapshot. A spec with `render` needs record
level 3. Built (#76, second part): `--to` also takes a time, as `replay` does.
The state as of a time is after every input appended before it, so `at` asks
Felix for the first input at or after the time, on the one input or the merge
log, and prints the latest snapshot of an input before that. When Felix has
deleted the input before that one, nothing left shows when the deleted inputs
were appended, so `at` and `replay` refuse the time rather than take the
oldest input held as the answer; past the last committed input, they read the
append times back from the tail rather than count records that commit while
they run (#397). A snapshot can
be older than the inputs it is read for, so `at` says which input the state is
after; `replay --to` the same time runs the inputs in between. Not built: the
two tiers and runtimes kept per ABI.

Proposed (#76, the two tiers), one pull request each:

1. **An archive stream.** Built. `wl.<id>.arch` beside `wl.<id>.snap`. `felixd run --archive-every N`
   has the holder copy every Nth snapshot it writes to it whole: every chunk, not only the ones
   that changed, then the manifest and the rendering if the spec has `render`. A whole snapshot
   stands alone, so the archive is trimmed at its head like any stream and never needs a chunk an
   earlier archived snapshot held. `--keep-archive N` keeps the archived snapshots of the newest N
   inputs covered.
   - *The time goes with it.* The copy also records the append time of the input the snapshot
     covers, as a record of its own after the manifest and rendering. `at --to` a time works from
     the inputs' append times today and refuses a time whose inputs Felix has deleted, which is
     every time an archive is for.
   - *The copy is made inline.* It is written after the snapshot is on `.snap`, from the state
     already in memory, as a rendering is, so the holder holds the whole state for as long as it
     takes to write, and steps wait for it. `keep_snapshots` alone never does that, so archive
     only as often as a whole state's write can be afforded.
   - *A copy that fails is left out* with a warning, as a rendering is: resume never reads the
     archive, and the count starts again, so the next copy is a full round later. The holder
     writes under its lease token with `publish_if` at the tail. A copy a superseded holder still
     lands is a true one, so readers and `keep_archive` count the inputs covered, not the
     manifests.
   - *The first snapshot after a claim.* A new holder does not know how far the last one counted.
     Its first snapshot is archived when the archive is empty, or its newest snapshot is N
     snapshot intervals of inputs behind, or, with `snapshot_every_ms`, N intervals of time old
     by the inputs' append times. So a holder that takes over neither archives on every claim nor
     leaves a workload that moves often without an archive.
   - *Its own retention.* The holder trims `.arch` below the lowest offset any kept archived
     snapshot reads, with or without `keep_snapshots`. No record on `.out` names that floor, since
     resume reads nothing there, and `keep_snapshots` goes on trimming what it does now.
   - *Rights and upgrades.* `.arch` is one more stream the holder writes, so the node role needs its
     lease template: run `felixd init` again before setting the field. Without it each copy is
     refused, with the warning. Both fields need a new record level, 11, as an older node would
     ignore them.
2. **`at` and `replay` read both.** Built. `felixd at --to` takes the latest snapshot at or below the
   input from `.snap` or `.arch`, whichever is newer, so a past state stays readable after `.snap`
   has been trimmed past it. A time whose inputs are deleted is answered from the archived
   snapshots' own times: the latest one before it, and `at` says which input and time the state is
   of, since later inputs before the time asked for may be missing from it. `replay` restores the
   nearest snapshot on either, the snapshot stream's where both hold the same input, so it can
   start from an archived snapshot when the inputs after it are still held; when they are not, it
   says so as for any trimmed input. Inputs are not kept for the archive: it is for reading past
   states, and a replay of old history needs a `keep_snapshots` high enough to hold its inputs.
   Without `render` an archived state can be read only by replaying from it.
3. **Runtimes kept per ABI.** Waits on the content-addressed store (#77): an archived snapshot
   names its determinism ABI already, and a runtime is kept while a retained snapshot or input
   needs it. The same goes for the module that wrote it.

Plan 9's dump showed each past day as a directory that `cat` could read years
later, without the file server that wrote it. Fossil kept frequent local
snapshots and archived a subset to Venti.

Sources: Quinlan, McKie and Cox, "Fossil, an Archival File Server"; Plan 9
`yesterday(1)`.

## Content-addressed storage

Modules, snapshot chunks and archived runtimes live in one content-addressed
chunk store (#77):

- **Retention is by marking.** A chunk is kept while a module, a snapshot
  manifest or a runtime still in retention refers to it, so trimming and
  redaction actually free data. What is live is found by marking from the
  specs, not by a count (see below).
- **Addresses are keyed per tenant**: a keyed hash of the contents with a
  per-tenant secret. Two tenants storing the same bytes get different
  addresses, so the store leaks no equality across tenants, and deleting a
  tenant's key and chunks removes its data.
- Modules over 8 MiB are already cut into hashed chunks in the `modules` cache
  ([Modules](#modules), #21). This store shares those chunks across
  modules and frees what nothing names.

Status of the rest of this section: accepted (#77); pieces 1, 2 and 3 are built. It changes the first point
above: chunks are found unused by marking, not by a reference count. Four pieces, one pull
request each:

1. **Collecting unreferenced module chunks.** Before any new store, free what the `modules` cache
   leaks today: chunks no manifest names, from a put that failed part way or a module admission
   rejected. Liveness is found by marking, not counted: a collector reads every spec in
   `workloads`, the upgrades in each, and the requests still waiting in `sys.intake`, and marks
   the modules they name and their chunks. A cache entry carries no write time, so it takes two
   runs. The first records every key not marked, with its version and the time, under
   `gc.modules` in the cache. A run a grace period (an hour) later marks again and deletes the
   keys still not marked, a module's own key before its chunks, each only at the version
   recorded. `--dry-run` writes nothing. Built: requests waiting are those from the one whose
   spec admission's projector recorded last, which `workloads` may not name yet if the projector
   stopped there. A refused request's module is kept until a later spec is recorded. A put still under
   way, or one that wrote the same chunk again in between, has changed the version, so its chunks
   stay. Counting references would need every writer to update a count in the same step as its
   write, which a Felix cache cannot do across keys; a mark is wrong only by keeping too much. It
   runs as `felixd gc --modules`, an operator command, not inside the agent. A module that only
   `replay --module` names is collected too, and has to be put again.
2. **Keyed addresses per tenant.** A new `chunks` cache in the workload namespace, keyed by
   HMAC-SHA256 of the bytes under a 32-byte secret of the namespace's tenant. `felixd init`
   makes the secret once and keeps it in a cache only the node and submitter roles of that
   namespace read, beside the other credentials of #74. A manifest names chunks by keyed
   address and keeps the plain sha256 of the whole module, which is what a spec names and what a
   reader checks. Two tenants storing the same module get different addresses, and a probe of
   the store with a known file's hash finds nothing. New module puts go here; old manifests
   stay readable where they are.
3. **Snapshot chunks in the store.** Archived snapshots (#76) first, whose chunks are written
   whole and kept longest: an archived manifest names keyed addresses instead of offsets, so the
   archive stream holds only manifests, renderings and stamps, and the collector marks through
   them. `.snap` keeps its
   chunks on the stream, which resume reads in one pass. Nodes and submitters write the `chunks`
   cache whole, so either could overwrite or delete a chunk that another workload's archive or a
   module names. A reader checks each chunk against the sha256 in its manifest, so it never takes
   wrong bytes, but that past state, or a start from that module, then fails until the chunk is
   written again. Resume reads `.snap`, which only the holder writes, so no running state depends
   on it.
4. **Runtimes per ABI** (#76, piece 3) are the store's next user, once a runtime can be loaded
   from bytes.

Deleting a tenant would then mean deleting its secret and its namespace's `chunks` cache; with
the secret gone, nothing can compute an address to ask for what is left.

Venti never deleted a block, which made it simple and made deletion
impossible. Plain content hashes also let anyone who can probe the store
confirm that someone else stored a known file.

Sources: Quinlan and Dorward, "Venti: a new approach to archival storage"
(FAST 2002).

## Later

Submission through intake and admission is decided and is built in the order
of the issues under [Submitting work](#submitting-work): spec history (#72),
intake and admission (#114), the thin `felixd run` (#115), `felixd init` (#116)
and the grants wiring (#117). The items below are not designed yet. Each has an
issue and a rough shape.

- **Guarded operator actions and a small operator surface** (#101). Operator
  actions become typed records with a precondition and a dry-run, and are
  refused when they would break a running workload. `felixd run --dry-run` is the
  first of these, and `felixd replay --skipped` runs the poison inputs an
  operator skipped again, as a regression corpus for a new module. Fleet changes go one
  failure domain at a time and halt when `degraded` or `failed` counts rise:
  `felixd drain` of several nodes does, by the machine each node's entry
  names, and halts once a workload is newly failed, needing an operator or
  degraded.
  System records share one metadata, spec and status shape, and nothing
  extends the claim or fence path. `felixd run --label` puts the operator's
  own labels on a spec and `felixd ps --label` selects by them; nothing
  places by them or passes them to the guest, so they need no record level.
  A `felixd run` that lowers fuel per call or maximum memory first replays
  the workload's last 500 inputs under the new limits, from the snapshot
  before them restored under them, and is refused if one fails;
  `--lower-limits` runs it anyway.
- **Provisional module upgrades with forward-only rollback** (#102, #65). The
  new module shadow-replays live inputs for a stated window before the switch
  record is written. Rollback writes the old module at a later offset from a
  state it can restore; it never replays over outputs already written.
  `felixd run --rollback-at` writes that rollback.
  `felixd run --upgrade-at --shadow` covers recorded inputs, and
  `--shadow-live` the next ones to arrive before the switch record is written.
  `felixd run --upgrade-at --provisional` writes the upgrade first and holds its
  input: no holder steps it until `--confirm-upgrade` or `--withdraw-upgrade`
  settles it. `--shadow-live --provisional` does both in one run: it writes
  the upgrade provisionally, so N can be the first input after the window,
  runs the live shadow, and confirms on a pass or withdraws on a failure or a
  timeout, refusing to settle a spec someone else wrote meanwhile
  ([proposals/102-provisional-upgrades.md](proposals/102-provisional-upgrades.md)).
- **Driver workloads** (proposal, [driver-workloads.md](driver-workloads.md)).
  Processes that own VMs, containers, network ports and volumes on one host,
  whose actions cannot be replayed. They keep the lease, add a fencing token
  that storage and the network check, act at least once with idempotency keys
  taken from log offsets, and reconcile desired state from caches against what
  they observe.
- **Scheduler replay as a simulator, and a measured envelope** (#103).
  Done: `felixd replay --id scheduler --placements` replays recorded `sys.facts`
  and `sys.specs` in memory with `--module`, synthetic perturbations
  (`--drop-node`, `--add-node`, `--extra-workloads`, `--extra-memory-mib`),
  capacity/headroom summaries, and `--json` output. CI tracks the scaling
  envelope across workloads, nodes, merge streams, spec sizes, and scheduler
  Wasm step fuel/snapshot size via `capacity_envelope` in
  `crates/felixd/tests/scale.rs` and the weekly `envelope` job in
  `.github/workflows/scale.yml`.

Requirements recorded for the native tier and NineLives, whose kernel, init and
images are undecided:

- A process boundary between tenants on a node, so a sandbox escape in one
  tenant's workload does not reach the tokens of another's. Proposed in
  [proposals/379-credential-free-workers.md](proposals/379-credential-free-workers.md):
  Wasm runs in worker processes, one per owner and grant set, that hold no credentials.
- A restart policy for native workloads in the spec: restart type and
  intensity, the first restart in place and the next on another node, counted
  on the log like the Wasm limit above.

Declined: the runtime does not snapshot a guest's linear memory by default.
Linear memory changes almost everywhere between snapshots, which defeats the
chunk-hash skipping that contract 0.2 relies on. It could return as an opt-in.

## Open questions

- A read-only 9P or FUSE view of the namespace, so `ls`, `cat` and `tail -f`
  can browse streams (#78). For people and tools, not a data path.
