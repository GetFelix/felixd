# Proposal: run Wasm workloads in worker processes that hold no credentials (#379)

Status: proposed. It also covers the executor's side of #382: which fields of
a request the agent fills in and which come from the workload.

## The problem

Every workload a node holds runs inside the agent's process, under the
agent's uid and cgroup. The same process holds the node token, the refresh
token, every lease token it was minted, the client certificate's key, the
executor and the fenced targets' handles. A workload imports nothing, so the
only way out of the sandbox is a bug in wasmtime or Cranelift. But one such
bug, reached by any module on the machine, gets all of that: the memory and
state of every co-located workload, and a node token that can read any
workload's streams and claim any workload's lease in the namespace. The
NineLives threat model lists this as T11, and [design.md](../design.md#later)
records "a process boundary between tenants on a node" as a requirement.

The compiler is part of the same surface. A module is compiled in the agent
(`Modules::compiled` in `runner.rs`), so a module that makes Cranelift use
too much memory or crash takes the agent down with it, and every workload on
the node fails over.

## Proposal

The agent keeps everything it holds today: the Felix connections, tokens,
leases, fences, the executor, the snapshot and output writes. Wasm runs in
worker processes that hold nothing. A worker is the `felixd` binary started
as `felixd worker`, so it always has the agent's build, wasmtime and
determinism ABI. It gets one connected Unix socket to the agent and nothing
else. Over it the agent sends module bytes, inputs, responses and snapshot
chunks, and the worker answers with outputs, effect requests, snapshot chunks
and failures. The agent checks every answer before it writes anything.

### Which workloads share a worker

| Granularity | Isolation | Cost |
|---|---|---|
| One worker per node (only the credentials move out) | Workloads still reach each other | One process |
| **One per owner** | An escape reaches only workloads the same principal owns | One process per owner on the node, one compile per module per owner |
| One per operator-defined trust class | As good as the class mapping; a class with two owners lets one reach the other | Fewer processes than per owner |
| One per workload | Best | One engine and one copy of compiled code per workload, and more processes than a NineLives pool has slots |

**Pick: one worker per owner.** The owner is the `owner` field a spec has
since record level 7 (#380): the requester of the workload's first accepted
request. A workload with no owner (created before admission ran, or written by
an operator, as the system workloads are) gets a worker of its own, keyed by
its id.

Reasons:

- **It matches the authority that already exists.** An owner can replace,
  upgrade or stop every workload it owns (#380). A module that escapes into
  its owner's worker can make those workloads compute the wrong thing, which
  the owner could already do by submitting another module. What it cannot do
  is reach another owner's state, read anything outside its owner's inputs,
  or touch Felix. The one thing it adds is nondeterminism, and a replay finds
  that (see [What a hostile worker can still do](#what-a-hostile-worker-can-still-do)).
- **It fits a slot pool.** NineLives' child pools (ninelives#344, decision
  0017) have a fixed number of slots, at most 256, and a node in the scale
  test held 344 workloads. A node usually holds the workloads of far fewer owners than that.
- **Compiled code is shared where it is safe to share.** Workloads of one
  owner often run the same module, and a worker compiles each module once.

A trust class coarser than an owner is not offered: a class holding two
owners lets either one reach the other. A spec flag asking for a worker
of its own (per workload) is a possible later addition for an owner who runs
a module it does not trust; it is not in this proposal.

When a node has no free slot for an owner it has no worker for, it does not
claim that workload, as it does not claim past `--max-workloads`. It says how
many slots it has free in its facts, so the scheduler can account for it
later. A worker whose last workload leaves the node exits, and on NineLives
the agent sends `reset` for the slot before another owner gets it.

### The channel

The channel is a `socketpair(AF_UNIX, SOCK_STREAM)` the agent makes before it
starts the worker, at fd 3 in the worker. A NineLives pool passes a child
only fds of the kinds it lists, and a Unix socket is one of them while a pipe
is not. A socket can also carry a sealed `memfd` with `SCM_RIGHTS` later, for
large payloads, if the bench says copies matter. The worker never calls `socket` or `connect`, it only reads and writes
the fd it was given.

**Framing.** Each frame is `len (4) | call (8) | kind (1) | body`, big endian,
the encoding written once in a new `felixd_core::worker` module (no I/O, like
the record codecs). `call` is chosen by the agent and echoed in the answer,
so calls on different instances can be in flight at once and answered out of
order. Calls on one instance are never concurrent, as `&mut Workload` makes
them today.

**What crosses, agent to worker:**

| Frame | Body |
|---|---|
| `hello` | the agent's ABI string, build id, thread count, frame limits |
| `compile` | module hash and bytes (at most `MAX_MODULE_BYTES`, 64 MiB) |
| `instantiate` | instance handle, module hash, `Limits` |
| `run_under` | instance, `Limits` and `Effects` (kind and credential *names* only) |
| `restore` | instance, chunk count, then one `chunk` frame per chunk (each at most 4 MiB) |
| `step` | instance and the `Input` fields: stream name, incarnation, offset, timestamp, key, payload, publisher, response |
| `snapshot` | instance |
| `inspect` | instance |
| `set_outstanding` | instance and count |
| `drop` | instance |

**What crosses, worker to agent:**

| Frame | Body |
|---|---|
| `ready` | the worker's ABI string, build id, and the sandbox it applied |
| `compiled` | hash, contract version, or a `LoadError` |
| `stepped` | `Outputs(emits)` or `Rejected { code, detail }`, plus `step_fuel` and `outstanding` |
| `failed` | a `Failure { kind, message }` or `SnapshotOutOfFuel` |
| `chunk` | a snapshot chunk, one per frame, then `chunks_done` |
| `inspected` | the inspect string |

Snapshots stream chunk by chunk because a snapshot can be up to 65,536 chunks
of 4 MiB, far more than one frame should hold.

**Who checks what.** The worker is trusted until it reads its first frame,
and untrusted from then on, since any frame may be the one that compromises
it. So:

- The agent never parses module bytes. It fetches them, checks them against
  their hash as `module_store::fetch` does today, and sends them. `check_code`
  and the compiler both run in the worker.
- The agent reads a frame's length first and refuses anything over the bound
  for that frame kind before it allocates: a `stepped` frame over
  `MAX_WRITE_BYTES` (8 MiB) plus framing, a `chunk` over 4 MiB plus framing,
  an `inspected` over a fixed cap, any `call` it has not sent, any kind it did
  not ask for.
- It checks every answer as it would a guest's: output names by
  `validate_name`, requests by `validate_request` against the `Effects` of the
  spec the step runs under (the runtime checks this too, but the worker's
  check is not one the agent can rely on), chunk sizes and counts against
  `MAX_CHUNK_BYTES` and `MAX_CHUNKS`, `step_fuel` no more than
  `fuel_per_call`, and `outstanding` against its own count. The agent keeps
  that count itself from the requests and responses it has seen, so a worker
  cannot move the bound that decides when a request is held.
- The agent alone builds records: the header (input offset, output index),
  the epoch, the effect id, and the `publish_if` against the tail. The worker
  never names an epoch, an offset to write at or a stream.
- The worker checks the agent's frames against the same bounds. The agent is
  trusted, so this only turns an agent bug into an error instead of a crash.

### The sandbox

The worker sandboxes itself at start, before it reads the `hello` frame, and
reports in `ready` what it applied. Since it has read nothing untrusted yet,
that report is honest. Then:

- **`no_new_privs`**, and no capabilities (none to drop when the agent has
  none, which it should not).
- **Landlock**: read and execute on the `felixd` binary and the libraries it
  maps, and nothing else; every network right the kernel's Landlock ABI
  knows is denied too. The worker opens nothing after start, so in practice
  the ruleset only matters if the seccomp filter is wrong.
- **seccomp**, default action kill process, applied after start so the loader
  and allocator have done their opens. An allowlist, per architecture
  (x86_64 and aarch64): `read`, `write`, `readv`, `writev`, `recvmsg`,
  `sendmsg` on the channel; `mmap`, `munmap`, `mprotect` (wasmtime maps and
  protects code and guard pages), `madvise`, `mremap`, `brk`; `futex`,
  `sched_yield`, `sched_getaffinity`; `clone3` and `clone` only with
  `CLONE_THREAD` and no `CLONE_NEW*` flag; `rt_sigaction`,
  `rt_sigprocmask`, `rt_sigreturn`, `sigaltstack` (wasmtime turns traps into
  signals); `membarrier` (code publication on aarch64); `getrandom`,
  `clock_gettime`, `gettid`, `getpid`, `set_robust_list`, `rseq`, `exit`,
  `exit_group`; `tgkill` only on its own pid. Everything else is denied,
  which includes `socket`, `connect`, `bind`, `execve`, `execveat`, `open`,
  `openat`, `openat2`, `ptrace`, `process_vm_readv`, `process_vm_writev`,
  `kill`, `mount`, `unshare`, `setns`, `bpf`, `perf_event_open`, `keyctl`,
  `userfaultfd` and every `io_uring` call. The exact list comes from running
  the test suite under the filter with `SECCOMP_RET_LOG` first, then switching
  to kill, as step 5 of the order of work says.
- **A uid and a cgroup per worker**, where the platform gives them (see
  [Platforms](#platforms)). The cgroup's `memory.max` is the sum of its
  instances' `max_memory_bytes` plus a fixed allowance for the engine and the
  compiler, set by the agent as instances come and go.
- **`oom_score_adj` raised** in the worker (an unprivileged process may raise
  its own), so the kernel's OOM killer picks a worker before the agent.
- The agent sets `PR_SET_DUMPABLE` to 0 on itself, so even a same-uid worker
  that got past seccomp could not ptrace it or read its `/proc` files.

The worker learns nothing of the machine it is on. It does not call
`available_parallelism`, which reads cgroup files: the agent tells it how
many threads to run in `hello`.

### Compiling in the worker

`compile` runs `check_code` and `Component::new` in the worker, under the
worker's memory limit. The agent's per-node compile cache (`Once<Compiled>`)
becomes a per-worker one, keyed by hash, so a module two owners run is
compiled twice, once in each worker. A compile bomb, or a module that crashes
the compiler, costs that owner's worker and nothing else. The compile
semaphore stays in the agent and still bounds compiles per node.

`felixd run` still compiles the module on the submitter's machine to refuse a
bad one early; that is the submitter's own module and own machine.

### Failure handling

The agent holds the lease and the fence the whole time, so nothing below
touches either unless it says so. Outputs reach the log only after the agent
has a valid answer, so a step whose worker died wrote nothing.

| What happens | How the agent sees it | What it does |
|---|---|---|
| Worker crashes (a wasmtime or compiler bug, a signal) | EOF on the channel, or the pidfd says it exited | Every instance in it is lost. The agent starts a new worker and resumes each of those workloads in place, from its newest snapshot, through the resume path it already has: restore, step the inputs the output stream covers again, compare each result with the record in its place, carry on. No new claim, the epoch stays. |
| Worker OOM | the same, and `memory.events` counts an `oom_kill` | The same as a crash; the reason is only for the metric and the log. |
| Worker hangs | a call past its deadline | The agent kills the worker (`cgroup.kill` where it has a cgroup, else the pidfd) and treats it as a crash. |
| Answer breaks the protocol | a frame over its bound, an unknown call or kind, an answer that fails a check | Kill the worker. The workload whose answer it was gets a needs-operator record, reason `worker_protocol`, naming the input. The others resume as after a crash. |
| Lease lost during a call | the agent's fence | The answer is dropped when it comes, and the instance with it. |
| Agent crashes | the worker reads EOF | The worker exits. On NineLives the restarted agent learns which slots still run from the launcher's `slots` message and kills them before it uses a slot. |

**Deadlines.** Fuel already bounds how long a call runs, so the deadline is
there for a worker that stopped answering, not for a slow step. Defaults:
30 s for a step, inspect or snapshot call, 120 s for a compile, settable with
`--worker-call-timeout-ms`. Today a step that hung in the host would hold a
blocking thread for good; with workers it costs one restart.

**Repeat crashes.** After a crash, the agent resumes the workloads that had a
call in flight one at a time, each the only call in flight in the new worker,
before it lets the rest run in parallel again. A second crash is then
attributable to one workload and one input. A step that crashes its worker
twice on this node is handled as a host trap (#98): the holder lets the
workload go for one more try on another node, and fails it as poison if that
was the try. A compile that crashes twice is the same, except that the last
try ends in needs operator, not poison, since a crash in the compiler says
nothing about the inputs. Worker restarts back off from 100 ms, doubling up
to 10 s.

**Determinism and replay are unchanged.** The worker runs the same
`felixd_runtime` code with the same `Runtime::new` config, the same limits,
the same wasmtime version and the same fixed Wasm stack. The `hello` and
`ready` frames carry both sides' ABI string and build id, and the agent
refuses a worker whose values differ. Worker threads are given the same stack
size as tokio's blocking threads, so a stack overflow happens at the same
depth. No record format changes, `DETERMINISM_REVISION` stays, and a workload
moves freely between a node that runs workers and one that does not. A crash
is a transient error inside a held run, which resume already handles; replay,
`check` and `replay --diff` read the recorded outputs as before.

### What a hostile worker can still do

For the workloads of its own owner on this node: write wrong outputs, and
requests within the kinds and credential names their spec binds. Any later
replay finds wrong outputs as a divergence: the next holder's resume, or
`felixd check`. It can use CPU and memory up to its cgroup's limits, and make
the agent read frames up to their bounds.

It cannot read another owner's inputs, state or snapshots, see any token or
key, write to Felix, claim or renew a lease, reach the executor, a target,
the network or the file system, or start a process.

### Credentials and effects

The worker never holds a secret. It sees module bytes, the input records of
its own workloads (stream name, offsets, time, key, payload, publisher), the
responses to their requests, their snapshots, and their spec's limits and
bindings, which name credentials but do not hold them.

Effects stay as they are: a request is an output. The worker returns
`Request { kind, credential, body, held }`; the agent checks it against the
spec's `Effects`, writes it to `.out` behind its fence with the lease token,
and the executor, in the agent, performs it. For #382 the executor moves its
calls out of process, to one local service per effect kind behind a Unix
socket that accepts only the agent's uid (`SO_PEERCRED`), with a credential
agent that turns a bound name into a short-lived handle. That is #382's
design. What this proposal settles is which fields of the request come from
where:

| Field | Comes from | Checked by |
|---|---|---|
| tenant | the agent, from the spec's `owner` (or the workload id when it has none) | the target, against the resource |
| idempotency key | the agent: the effect id, from the output header | the target, for dedupe |
| fencing token | the agent: the workload and its epoch | the target, against the highest it has seen |
| deadline | the agent, from the spec and the kind's default, as a duration so every holder writes the same record | the executor service |
| kind, credential name | the workload | the agent against the spec's binding, then the executor service |
| resource, body | the workload | the target: the resource must belong to the tenant, and the body must parse as the kind's type |

So a worker can choose only what its workload could already choose: the
request's kind (among those bound), the credential name (among those bound)
and the body. Everything that decides whose authority a request runs under
comes from the agent. On a node where workers run as the agent's uid, the
executor services' `SO_PEERCRED` check cannot tell a worker from the agent;
the worker's seccomp filter, which denies `socket` and `connect`, is what
keeps it from reaching them there.

### What to measure before choosing

felixd has no steady-state throughput benchmark today: the `Scale` workflow
measures start-up, first output and failover. So the first part of the work
is one, and every comparison is paired, run on the same machine in the same
job, in-process against worker:

- `cargo bench -p felixd-worker --bench round_trip`: the counter and window
  workloads stepped in process and through a worker, with payloads of 64 B,
  4 KiB, 64 KiB and 1 MiB; snapshot and restore of 1, 16 and 256 MiB of
  state; compile time of the example workloads. Reports time per call and
  bytes per second.
- `crates/felixd/tests/throughput.rs`, skipped unless `FELIXD_THROUGHPUT` is
  set, like the scale harness: one counter workload with 100,000 inputs
  already on its stream against a local broker, run to the tail, and the same
  with eight workloads of one owner and eight of eight owners. Reports steps
  per second and `felixd_step_duration_seconds`.
- The idle memory of a worker with one counter instance, which with the slot
  count decides how many owners a node can host.

The decision rule: workers go on by default once the end-to-end steps per
second with workers are within 5% of in process at 4 KiB inputs, and within
20% at 1 MiB. If large payloads miss that, payloads over 64 KiB move to a
sealed `memfd` passed over the socket before the default changes. The copy
cost is the same per step whichever granularity is chosen; what per owner
against per workload changes is the memory per process and the duplicated
compiles, which the third measurement covers.

### Platforms

- **Linux** first. seccomp and `no_new_privs` everywhere; Landlock needs 5.13
  or later, and its network rights are not relied on, since seccomp denies
  `socket`. Without Landlock the worker says so in `ready`.
- **On NineLives** a worker is a child of a pool (decision 0017): `exec` is
  `/usr/bin/felixd`, args `worker`, the channel is the one fd the start
  passes, and the pool's own seccomp and Landlock apply before `execve`; the
  worker's filter stacks on top. Each slot has its own uid and cgroup, so a
  worker cannot signal or ptrace the agent or another worker, and the agent
  stops a worker through the slot's `cgroup.kill`. This needs ninelives#344.
- **Plain Linux without a pool**: the agent starts workers itself, under its
  own uid. With a delegated cgroup (systemd's `Delegate=yes`) it puts each
  worker in a group of its own with `CLONE_INTO_CGROUP`; without one, workers
  share the agent's group and only `oom_score_adj` protects the agent.
  Separate uids need a pool or a privileged helper, and this proposal adds no
  helper. `nodes` says which of these a node runs.
- **macOS**, for development: `--workers on` runs workers with no sandbox,
  which tests the channel, the pool and the failure handling, and says
  `sandbox: none` in `nodes` and in a warning at start. The default there
  stays in process. Seatbelt could come later; nobody runs production
  workloads on macOS.

### Rollout

- **The flag.** `--workers off | on | required`. `off` runs Wasm in process
  as today. `on` runs workers with whatever sandbox the platform gives, and
  warns about what is missing. `required` refuses to start unless the worker
  reports `no_new_privs`, seccomp and Landlock, and, with `--worker-pool`, a
  uid and cgroup per worker. NineLives images set `required`.
- **Default.** `off` in the release that adds workers, with CI running the
  whole integration suite a second time with `on` and the Linux sandbox. `on`
  for Linux in the next release, once the bench meets the rule above and the
  nightly soak has run with workers for a release cycle. macOS stays `off`.
- **Migration.** There is none to do. No record, record level or ABI
  changes, so a cluster can mix nodes with and without workers, and turning
  the flag back off is the rollback. Each node's `nodes` entry and facts say
  `isolation: in-process | worker | sandboxed-worker`, so an operator can see
  which nodes run what. Letting an admission policy require isolated nodes
  for some owners is a later change.
- `felixd check` and `felixd replay` run modules too, on an operator's
  machine that holds an operator token. They use a worker under the same flag,
  from step 8 below.

## Is a formal model needed

No new TLA+ model. The worker takes no part in the claim, the fence, the
lease or any write: it is a function the agent calls, and the agent checks
what comes back. A worker crash is a transient error inside a held run, after
which the holder resumes in place without claiming again, and that is the
`Probe` path `Felixd.tla` already checks; a protocol violation ends in a
needs-operator record, which the model's `NeedsOperator` covers. The risk
here is in parsing and in the sandbox, which a fuzz target on the frame
decoder and the escape probes below test better than a model would.

## Order of work

1. **One seam for running a workload.** An `Engine` and `Instance` in the
   agent with async `compile`, `instantiate`, `step`, `snapshot`, `restore`,
   `inspect`, and an in-process implementation that wraps what `runner.rs`
   does today with `blocking`. `runner.rs`, `upgrade.rs`, `check.rs` and
   `replay.rs` call only the seam. Tests: the existing unit and integration
   suites, unchanged, since nothing behaves differently.
2. **The frame codec**, in `felixd_core::worker`: frames, per-kind bounds, and
   the checks on each answer. Tests: a round trip of every frame; a refusal
   for each bound and each check (an invalid output name, an unbound effect
   kind or credential, a chunk over 4 MiB, more than 65,536 chunks, fuel over
   the call's, an outstanding count that disagrees, an unknown call); a fuzz
   target on the agent-side decoder, run in CI for a fixed time.
3. **The worker and the pool, unsandboxed.** `felixd worker`, the pool in the
   agent (start, `hello`/`ready` with the ABI and build check, one worker per
   owner, call ids, deadlines, exit on EOF), and `--workers on|off`. Tests:
   the runtime's `example_workloads`, `limits`, `contract` and
   `snapshot_layouts` tests run against both implementations and compare
   every output, rejection, failure, fuel count and snapshot byte for byte;
   the `determinism` example gains a worker mode, and CI compares its digest
   with the in-process one on x86_64 and aarch64; the integration suite runs
   once more with `--workers on`.
4. **Failure handling.** Crash, OOM, hang and protocol violation as in
   Failure handling, with new faults: `worker-crash-at=N`, `worker-hang-at=N` and
   `worker-garbage-at=N`. Tests, with a broker: a worker killed mid-step,
   after which `felixd check` passes and the output stream has no second
   claim; a crash at the same input twice ending in the host-trap path; a hang
   killed after the deadline; garbage ending in needs operator for that
   workload only; and in every case a second owner's workload on the same
   node keeps stepping without a gap.
5. **The Linux sandbox.** `no_new_privs`, Landlock, the seccomp allowlist for
   both architectures, `oom_score_adj`, and `PR_SET_DUMPABLE` on the agent,
   with `--workers required`. The allowlist is first collected with the
   filter in log mode over the whole integration suite. Tests: a probe built
   only with the `faults` feature that, inside a sandboxed worker, tries
   `socket`, `connect`, `execve`, `openat`, `ptrace` and `kill` on the agent,
   and `process_vm_readv`, and must be killed or refused for each; a CI job
   that runs the integration suite with `required`.
6. **Cgroups and uids.** The delegated-cgroup backend (`memory.max` per
   worker, `cgroup.kill` for a hang) and the NineLives pool backend (start
   through the launcher's `start` with the socket as the fd, `slots` after an
   agent restart, `reset` when a slot changes owner). Tests: a fault that
   makes a worker allocate past its `memory.max`, after which only that
   owner's workloads resume and the agent's memory is untouched; on a
   NineLives test image, the probe from #344 run as a worker, showing it
   cannot signal the agent or another worker or leave its group.
7. **Measure and decide.** The `round_trip` bench, the throughput harness and
   the idle-memory reading, paired, with the results in
   [design.md](../design.md#scale) and the decision on the default recorded
   there. Add `felixd_workers`, `felixd_worker_restarts_total{reason}` and
   `felixd_worker_bytes_total{direction}` to [metrics.md](../metrics.md).
8. **`check` and `replay` through workers**, under the same flag. Tests:
   `check` and `replay --diff` give the same report in both modes on the
   example workloads.
9. **The executor's fields (with #382).** The agent fills tenant, deadline
   and idempotency key as the table under Credentials and effects says, in a new request
   record level. Tests: two holders of the same workload write byte-identical
   request records; a target refuses a resource of another tenant; a
   sandboxed worker cannot connect to an executor service's socket.
10. **Default on** for Linux, and the docs: design.md's Credentials section
    and its "Later" entry, [operating.md](../operating.md) for the flags and
    the systemd unit, and the NineLives T11 row.

## Open questions

- **Memory allowance per worker** for the engine and the compiler, on top of
  the instances' `max_memory_bytes`. A number comes from step 7; until then
  256 MiB.
- **Workloads without an owner** get a worker each. If a cluster has many
  of them (it was created before #380), that may use slots fast. An operator
  could set an owner on them by writing their specs; whether `felixd` should
  offer a command for it is open.
- **A worker per workload on request**, for an owner who runs a module it
  does not trust, needs a spec field, so a record level, and the scheduler
  to count slots.
- **Plain Linux without uids.** Workers there share the agent's uid, and only
  seccomp stands between a worker and the agent's process. Whether felixd
  should ship a small setuid-free helper for that case, or point operators at
  NineLives or a systemd setup, is open.
