# The workload contract, version 0.6

This is the interface between felixd and a workload, and what each side
promises. `wit/0.6/workload.wit` holds the WIT below. Version 0.7
(`wit/0.7/workload.wit`) is 0.6 with one more kind of input, a call from
another workload: [Version 0.7](#version-07) says what it adds. Version 0.8
(`wit/0.8/workload.wit`) adds `step-offset` to `input` so a guest can match
out-of-order responses such as alarm firings and workload-to-workload calls:
[Version 0.8](#version-08) says what it adds.

Version 0.6 goes by **names** (#454): the guest reads its streams and asks for
effects by names of its own, and the workload's spec says which stream, service
and credential each is. So one module runs against a test service and the real
one, and a credential goes nowhere but to the target it is bound with. Version
0.5 added **settings**: names and values in the workload's spec that the
host hands the guest before anything else, so one module can serve many
workloads that differ in a limit or a field name. Version
0.4 added two optional fields to an effect request: its **target**, what
the call acts on, and its **key**, what the target deduplicates on, so a
request the workload asks for again after `unknown` reaches the target as the
same call (#382). Version 0.3 added the **publisher** of
each input record, the identity the broker authenticated the write from. felixd
runs workloads built against 0.8, 0.7, 0.6, 0.5, 0.4, 0.3 and 0.2, so no existing workload has
to be rebuilt; a 0.5 workload has no names, a 0.4 workload takes no settings, a 0.3 workload never names a
target or key, and a 0.2 workload never sees the publisher.
[Upgrading from 0.5](#upgrading-from-05), [Upgrading from 0.4](#upgrading-from-04), [Upgrading from 0.3](#upgrading-from-03)
and [Upgrading from 0.2](#upgrading-from-02) say what to change in a workload that
wants them.

The contract settles the outline in
[design.md, The workload contract, version 0.2](design.md#the-workload-contract-version-02)
(#64) and leaves room for effects (#71) and typed records (#73) without
another breaking change.

## Naming and versions

The WIT package is `felixd:workload@0.6.0`. A workload exports three
interfaces and imports nothing:

| Export | Holds |
|---|---|
| `felixd:workload/step@0.6.0` | the input and output types and `step` |
| `felixd:workload/state@0.6.0` | `snapshot`, `snapshot-chunk`, `restore`, `restore-chunk`, `inspect` |
| `felixd:workload/settings@0.6.0` | `configure` |

The world is `felixd:workload/workload@0.6.0`. The types live in the `step`
interface rather than a types-only interface, because a component that uses
a types-only interface imports it, and a workload imports nothing.

The host identifies the contract by the exported interface names, which carry
the version. A component that exports the `@0.6.0` interfaces runs as 0.6; one
that exports the `@0.5.0`, `@0.4.0`, `@0.3.0` or `@0.2.0` interfaces runs as that
version, from `wit/0.5`, `wit/0.4`, `wit/0.3` or `wit/0.2`, which are unchanged. Anything
else is refused ([0.1 workloads](#01-workloads)). The versions run side by side
on one node, and a replay of a workload uses the
version its module was built against.

The core modules inside a workload may use WebAssembly 2.0 and nothing
newer: mutable globals, sign extension, saturating float-to-int, multi-value,
bulk memory, reference types and fixed-width SIMD. That is what Rust emits for
`wasm32-unknown-unknown`, plus SIMD a workload turns on with
`-C target-feature=+simd128`. Any other proposal, such as tail calls, extended
constants, multiple memories, 64-bit memory, relaxed SIMD, threads, exceptions
or GC, is refused when the module is compiled, so `felixd run` refuses it
before anything is written. The host keeps the compiler a module can reach to
what workloads use ([#381](https://github.com/GetFelix/felixd/issues/381)).

A workload's code is bounded too, so that compiling it costs every node about
the same, at most about 5 seconds and 600 MiB on one core. Over every core
module in the file, it may hold at most 8 MiB of function bodies and 100,000
functions, and one function at most 10,000 locals and 10,000 nested blocks,
loops and ifs. The host counts these before it compiles anything, so every node
and every replay refuses the same module, and `felixd run` refuses it before
anything is written. The example workloads hold under 600 KiB of code.

A minor version (0.6.x) may only add what an older guest never sees. Anything
that changes a type a guest already uses is a new version, as the component
model requires anyway: an added variant case or record field does not
typecheck against the old one. That is why 0.4 is a new version and not 0.3.1:
`effect-request` gained two fields, as `record-in` did in 0.3. It is also why `output` and `input` below already
have the cases effects need.

## The interface

```wit
package felixd:workload@0.6.0;

interface step {
  /// One input record and where it sits in the input.
  record input {
    /// Its place in the input: its offset in the one stream the workload
    /// reads, or in the order several were merged in.
    offset: u64,
    /// The broker's append time, in microseconds since the Unix epoch.
    timestamp-micros: u64,
    body: input-body,
  }

  variant input-body {
    /// A record from a stream the workload reads. `key` is the key it was addressed
    /// with, when it is another workload's output.
    %record(record-in),
    /// The answer to an effect request, read from the workload's response
    /// stream (#71).
    response(effect-response),
  }

  record record-in {
    /// The workload's own name for the stream it came from: one that
    /// `configure` was given as `read`. The stream's real name is in the
    /// spec, not here.
    name: string,
    key: option<list<u8>>,
    payload: list<u8>,
    /// Who published the record: the principal the broker authenticated the
    /// write from, as the broker stored it. `none` when the broker did not
    /// record one, and always `none` when the record is another workload's
    /// output. It vouches for the publisher only, not for the payload.
    publisher: option<string>,
  }

  /// Something a step produces.
  variant output {
    /// A record for the named output, under an optional key.
    %record(addressed),
    /// A request for an effect, by one of the workload's names (#454). The
    /// spec says what the name is bound to, and the holder's executor
    /// performs it (#71).
    request(effect-request),
  }

  record addressed {
    /// Lowercase ASCII letters, digits and `-`, 1 to 64 bytes.
    name: string,
    key: option<list<u8>>,
    payload: list<u8>,
  }

  record effect-request {
    /// One of the workload's names, which `configure` was given as `ask`. Its
    /// binding in the spec holds the effect's kind, its target and the
    /// credential it uses. The body follows the interface of the kind. Any
    /// other name breaks the contract and the workload fails.
    name: string,
    /// Which of the things below the name's target, when it is bound to all
    /// that lies below one (`https://models.example/v1/`, `vm/`), and `none`
    /// when it is bound to one thing. Printable ASCII without spaces, no
    /// empty, `.` or `..` segment, no `?`, `#` or `\`, and at most 255 bytes
    /// with the target.
    path: option<string>,
    /// What the target deduplicates on. Derive it from the resource and the
    /// intent, so a request reissued after `unknown` names the same key.
    /// Without it, the request's effect id is the key, which a reissued
    /// request does not share. 1 to 255 bytes of printable ASCII, no spaces.
    key: option<string>,
    body: list<u8>,
  }

  record effect-response {
    /// The request's id: the output header it was written with.
    request: effect-id,
    outcome: outcome,
  }

  record effect-id {
    input-offset: u64,
    index: u32,
    epoch: u64,
  }

  variant outcome {
    ok(list<u8>),
    error(error-code),
    timeout,
    /// The executor was lost after it may have acted.
    unknown,
    /// The executor's queue was full; nothing was done.
    backpressure,
  }

  record error-code {
    /// What a program compares.
    code: u32,
    /// Detail for people. Never compared.
    detail: string,
  }

  variant step-error {
    /// The input is bad and the workload carries on. Recorded on the
    /// output stream; produces no outputs.
    reject(error-code),
    /// The workload cannot go on. It fails with this reason.
    poison(string),
  }

  step: func(input: input) -> result<list<output>, step-error>;
}

interface state {
  /// Starts a snapshot and returns how many chunks it has. The host calls
  /// `snapshot-chunk` for each index in order before anything else.
  snapshot: func() -> u32;
  /// Chunk `index` of the snapshot `snapshot` started.
  snapshot-chunk: func(index: u32) -> list<u8>;
  /// Starts a restore of `chunks` chunks on a fresh instance. The host then
  /// calls `restore-chunk` for each index in order.
  restore: func(chunks: u32);
  restore-chunk: func(index: u32, chunk: list<u8>);
  /// The state as JSON, for replay and inspection.
  inspect: func() -> string;
}

/// What makes one module serve many workloads: the names and settings the
/// spec gives it.
interface settings {
  record setting {
    /// 1 to 64 characters of `a-z`, `0-9` and `-`. Each name comes once, in
    /// ascending order.
    name: string,
    value: string,
  }

  /// One thing the workload may touch. What it is bound to is in the spec.
  record name {
    /// 1 to 64 characters of `a-z`, `0-9` and `-`. Each name comes once, in
    /// ascending order.
    name: string,
    %use: binding,
  }

  enum binding {
    /// A stream whose records come as inputs under this name.
    read,
    /// Effects a step may ask for under this name.
    ask,
  }

  /// Gives the workload its names and settings, none of them left out. The
  /// host calls it once on every fresh instance, first of all calls: before
  /// `restore` when it resumes, and before the first `step` when it does not.
  /// New settings, or names bound to something else, come to a new instance,
  /// which is then restored from the old one's snapshot.
  ///
  /// An error says why they cannot be used, such as a number that does not
  /// parse, a name the workload needs and was not given, or one it does not
  /// know. `felixd run` refuses them then, before it writes anything.
  configure: func(names: list<name>, settings: list<setting>) -> result<_, string>;
}

world workload {
  export step;
  export state;
  export settings;
}
```

## What each side guarantees

### `step`

The host calls `step` once per input record, in input order, with the
metadata above. A workload with several inputs gets their records in the order
its merge log records ([Several inputs](#several-inputs)). Every field of
`input` is a function of the input streams, the merge log and the spec alone, so a replay, a resume after takeover, `felixd check` and
`felixd replay` pass identical values. The host never fills in a field from
the node it runs on, and `publisher` is the stored record's, not the node's
or the connection's.

The guest returns its outputs in order, or an error:

- **Outputs.** Each lands on the workload's output stream with the header it
  has today (input offset, index, epoch) plus its name and key. Index counts
  every output of the step, whatever its name. They are written exactly once,
  in order, across takeovers, as outputs are now.
- **`reject`.** The host writes one rejection record at that input's
  `(offset, index 0)`, fenced and reconciled like an output, and steps the
  next input. The guest's state stays as the step left it; replay reproduces
  it either way, so the host does not roll it back. A rejection is not a
  failure: the workload keeps its lease and stays `running`.
- **`poison`**, a trap or running out of fuel: the workload fails, with a
  failure record and `failed` in the spec as today, error class poison
  (design.md, Trap classes). A stack overflow, a trap that can depend on the
  host, is retried once first, on a fresh instance and usually another node.

A step whose result breaks the contract is poison too, since it would break
the same way on any node: an output name that is not valid, a request by a name
the workload does not have or one that is not to be asked ([Names](#names)), or
more output than one write to Felix may hold.

### The publisher

`record-in.publisher` is the principal the broker authenticated the record's
write from: the subject of the token the publisher connected with, such as
`p:alice`, exactly as the broker stored it. A workload can rely on it to
tell who asked, because it is not part of the payload and a publisher cannot
choose it. It is `none` when:

- the broker recorded no publisher. A Felix broker stores one only when it is
  set up to: `FELIX_RECORD_PUBLISHERS=true` on a lone broker, or the
  `publisher_principal` fleet feature finalized in a cluster. Finalizing is
  one-way: records with a publisher are storage format v6, which older brokers
  refuse to open, so take a backup and read [Felix's upgrades page](https://docs.getfelix.dev/deployment/upgrades/) first. Records written
  before that have none, and so do records from a connection with no
  principal;
- the input is another workload's output ([Inputs from another
  workload](#inputs-from-another-workload)). Whichever node held that
  workload's lease wrote the record, so its publisher names a node and says
  nothing about the data. The host leaves it out so that a pipeline's
  downstream sees the same thing wherever the upstream ran.

The publisher vouches for who wrote the record, not for what is in it: a
principal allowed to publish can publish anything. A workload that must refuse
records from an unknown publisher treats `none` as unknown and refuses, as
admission does.

The host reads the publisher from the stored record and passes the same value
live, after a takeover, from a snapshot resume, in a merged workload, in
`felixd check` and in `felixd replay`, including `replay --diff` against a
different module. A merge log entry names a record by input and offset, so the
publisher is read back from that record each time and is never copied into the
merge log.

### Names

A workload's `names` are all it may touch, by the names its module uses. They
are in the spec, and each is bound to one thing:

```json
"names": {
  "in":    {"read": "orders", "from": "/app/receipts/in"},
  "model": {"ask": {"kind": "felixd:http/fetch@0.1.0",
                    "target": "https://models.example/v1/",
                    "credential": "model-key"}},
  "clock": {"ask": {"kind": "felixd:time/now@0.1.0"}}
}
```

- **`read`** is a stream the workload is fed. Each of the spec's inputs has
  exactly one name, and a record comes with it in `record-in.name`. The guest
  is not told the stream's own name.
- **`ask`** is an effect it may ask for: a kind, what it acts on and the
  credential it uses, together. A request gives the name, and the host writes
  the kind, the target and the credential it is bound to into the request
  record, so an executor and a service see what they always have. A workload
  with names lists no kinds and no credentials in `effects`; the bound on
  outstanding requests stays there.
- **A target that ends in `/`** covers what lies below it, and a request's
  `path` says which: `chat` under the name above is
  `https://models.example/v1/chat`. A path is printable ASCII without spaces,
  does not begin with `/`, and has no part that is empty, `.` or `..`, written
  plainly or percent-encoded, or before a `;`. It holds no `?`, `#` or `\` and
  no percent-encoded `/`, `\` or `%`, which a server that decodes once more
  would read as other parts. With its target it is at most 255 bytes. Any other
  target is exact, and a request for it gives no path. A spec cannot bind `/`,
  or a scheme alone such as `https://`, which would be everything.
- **Anything else breaks the contract.** A name the spec does not have, one
  bound to a stream, a path that is not below its target, or a missing one fails the
  workload as poison, with the name in the reason, at the same input on every
  node and in every replay.
- **`configure` is given the names**, each with `read` or `ask`, beside the
  settings. A guest that needs one it was not given says so there, and
  `felixd run` refuses the spec before it writes anything.
- **They change as settings do**, at an input: `felixd run --upgrade-at N
  --names other.json`, with a new module or without. All of them are given
  again. An `ask` may be bound to something else, come or go; the first one
  cannot come later, nor the last one go, because answers are merged into the
  input. The streams a workload reads stay the ones it began with.
- **Limits.** At most 64 names, each 1 to 64 characters of `a-z`, `0-9` and
  `-`, and 32 KiB together with what they are bound to. `from` is the path a
  person or a tool resolved, up to 255 bytes, for people: nothing reads it.

`felixd run --names names.json` takes the object above from a file, in place of
`--input`, `--effect` and `--credential`. `felixd ps` lists each name and what it
is bound to, and `felixd replay --what-if --names other.json` lists which
requests would have gone somewhere else. A module on an older contract cannot be
given names, and one on 0.6 cannot run without them: `felixd run` and a node both
refuse the mix. The [`relay`](../workloads/relay/README.md) example is a module
that goes by names.

### `settings`

The host calls `configure` once on every fresh instance, before any other
call: before `restore` when the instance resumes from a snapshot, and before
the first `step` when it starts from the initial state. So a guest reads its
settings in one place, checks them once and keeps them for as long as the
instance lives. It runs under `fuel_per_call`.

- **Where they come from.** The spec's `settings` hold from the first input,
  and an upgrade may name others, all of them, from its own input on
  ([records.md](records.md#caches)). `felixd run --set limit=30` sets them for a
  new workload, and `--upgrade-at N --set limit=40` changes them for a running
  one, with a new module or without. A change is an upgrade like any other: the
  old instance's snapshot is restored into a new one, which was given the new
  settings, and every node, `felixd check` and `felixd replay` do so at the same
  input. `--from-start` builds the state over every earlier input under the new
  settings instead, for one the old state makes no sense under.
- **The settings are not part of the snapshot.** An instance is always given the
  ones in force at its input, so a snapshot need not hold them. What a guest
  derives from them and keeps in its state, such as the end of the window it has
  open, is state, and is restored as it was.
- **An error** says the settings cannot be used. `felixd run` gives them to the
  module before it writes anything and refuses the run with the guest's reason,
  so a node meets such settings only in a spec written some other way, and then
  the workload fails there as poison, as it would on any node. Refuse a value
  that does not parse, a missing one there is no default for, and a name the
  workload does not know, which is most likely a misspelled one.
- **Limits.** At most 64 settings, each name 1 to 64 characters of `a-z`, `0-9`
  and `-`, each value up to 4 KiB of UTF-8, and 32 KiB together.
- **They are not secret.** The spec record is on `sys.specs`, where everyone with
  a read grant sees it. A secret is a credential's name on an effect request
  ([Effects](#effects)).

A module on a contract before 0.5 takes no settings. A spec that gives it any is
refused, by `felixd run` and by a node, so they are never silently left out.

### `state`

Snapshots are taken where they are today (every N inputs, at interval starts,
never while replaying). Between `snapshot` and the last `snapshot-chunk` the
host calls nothing else. `snapshot` must not change the state, and restoring
a snapshot's chunks on a fresh instance must give a workload that behaves
exactly like the one snapshotted. A chunk may be empty. A chunk larger than
4 MiB, or more than 65,536 chunks, is poison.

The snapshot calls and the restore calls together run under
`limits.snapshot_fuel`, separate from `fuel_per_call` (design.md, State
size). The default is ten times the step default. `inspect` runs under
`fuel_per_call`.

Running out of snapshot fuel is not poison. A snapshot that runs out is
abandoned: nothing is written, the previous snapshot stays current, the host
counts and logs it, and the workload keeps running and replays from the older
snapshot if it restarts. A trap leaves the guest instance unusable, so the
agent drops it, resumes from the older snapshot and does not retry a snapshot
until `snapshot_every` more inputs have passed. A restore that runs out puts the workload in
needs-operator, not failed, so the limit can be raised and the workload
resumed. Fuel metering is deterministic, so every replica skips the same
snapshots.

Chunks are the unit a snapshot writes. A guest that keeps stable chunk
boundaries (by key range, say) lets the host write only the chunks that
changed: the host hashes each chunk and does not write one whose sha256 the
previous snapshot already holds.

## Snapshot layouts

A workload's snapshot is the state it saved after some input. Its snapshot
layout is the format of that state: how it is split into chunks and what the
bytes of each chunk mean. A new version of a module can start from the old
version's snapshot only if it understands the old layout.

A module says which layouts it knows in a custom section of its component
named `felixd.snapshot`. The section is optional. `felixd replay --module`
reads it to start a new module from a recorded snapshot instead of replaying
the whole history ([design.md, Checking an upgrade](design.md#checking-an-upgrade)).

### Declaring layouts

The section holds UTF-8 JSON with two fields:

```json
{"format": "counter.2", "reads": ["counter"]}
```

| Field | Meaning |
|---|---|
| `format` | The layout of the snapshots this module writes. |
| `reads` | Other layouts this module's `restore` accepts. A module always reads its own `format`, so `reads` may be left out. |

Here the module writes layout `counter.2` and can also restore snapshots of
layout `counter`, which an earlier version wrote.

A layout id is 1 to 128 bytes of printable ASCII without spaces. `reads`
lists at most 64. The section appears once and has no other fields.

### Adding the section

In Rust, a static with a `link_section` puts its bytes in a custom section of
the core module. The array length is the length of the JSON:

```rust
#[used]
#[unsafe(link_section = "felixd.snapshot")]
static SNAPSHOT_LAYOUT: [u8; 42] = *br#"{"format":"counter.2","reads":["counter"]}"#;
```

Build the core module and wrap it into a component as usual, with
`cargo build --release --target wasm32-unknown-unknown` and `wasm-tools
component new`. The wrapping keeps the section, inside the component's core
module. `strings counter.wasm | grep felixd.snapshot` prints the section's name
and JSON when it is there. The `counter` example in
[workloads/counter](../workloads/counter/README.md) wraps the static in a small
macro and builds the variants the tests use. Any toolchain that can add a
custom section to the core module or to the component will do.

### What a declaration promises

Two modules are involved: the one that wrote the snapshots, and the one that
restores them.

- The module that wrote a snapshot promises that the `format` it names is the
  layout of its snapshots. Two modules that name the same `format` promise that
  chunks of it mean the same state to both.
- The module that restores lists the layout in `reads` (or names it as its own
  `format`). It promises that `restore` on chunks of that layout gives the
  state the writing module had, and that `step` carries on from there.
- A module with no section writes a layout only the exact same module, by hash,
  can read. A recorded module that declares nothing therefore has no snapshot
  another module can start from.

The WIT is unchanged and a module without a section is still a valid 0.2
workload.

### What the host does with it

The host does not check the promise. It runs a workload without looking at the
section, and a workload resumes from its own module's snapshots.

`felixd replay --module` reads the section of the workload's module and of the
new module, but only when the new module is not the workload's own and a
snapshot lies before the replay's first input. It then starts the new module
from that snapshot if the layout of the snapshot is the new module's `format`
or in its `reads`, and from the initial state otherwise, saying why. With no
`--module`, with the workload's own module, with `--from-start`, or when no
snapshot qualifies (`--from 0`, the default, has none), the section is never
read.

If the new module declares the layout and then traps or runs out of fuel
restoring a snapshot, the command stops with "snapshot not readable by the new
module" and the snapshot's input offset. That is not reported as a divergence
of outputs. A module that restores a layout but misreads it shows up as
outputs that differ, so a declaration is worth no more than the tests behind
it.

A section that does not parse, in either module, is an error when it is read.
The message names the module and says that `--from-start` replays without
reading it. The module still runs.

### Limits

- The host takes the section from any core module or component inside the file.
  A composed component that holds two workloads with sections fails with "more
  than one `felixd.snapshot` section".
- A replay with another module reads and decodes the whole snapshot stream to
  find the nearest snapshot, as any replay does. A snapshot record that does
  not decode fails it even with `--from 0`.

## Records

The output stream moves to version 4 and the snapshot stream to version 3.
Older felixd builds already refuse a version they do not know, so they stop
on these records instead of misreading them. This build reads every older
version.

Output stream, version 4: `version | kind | epoch | body` as now, with:

| Kind | Body |
|---|---|
| 0, output | input offset (8), index (4), name length (1), name, key flag (1), key length (4) and key if the flag is 1, payload |
| 1, claim | unchanged |
| 2, failure | unchanged |
| 3, rejection | input offset (8), index (4, always 0), code (4), detail |

A version 3 output reads as name `out` with no key. Readers pass over claims,
failures and rejections when the stream is another workload's input; the
fold, reconcile and `felixd check` treat a rejection as that input's only
output.

Snapshot stream, version 3: a snapshot is chunk records followed by one
manifest record. Only the manifest makes a snapshot; chunks with no manifest
are ignored.

| Kind | Body |
|---|---|
| 0, chunk | sha256 (32), bytes |
| 1, manifest | input offset (8), output tail (8), chunk count (4), then per chunk its sha256 (32) and the offset (8) on `.snap` of a chunk record holding it |
| 2, upgrade | input offset (8) of the upgrade, `sys.specs` tail (8) when it was written. Epoch 0. Not a snapshot: an owner whose spec record is below that tail writes no snapshot once it has seen one |

Every record carries the writer's epoch after the kind and is appended with
`publish_if` at the snapshot tail, so the fence and the superseded check are
the ones snapshots have now. A manifest may name chunk records written for an
earlier snapshot. Restore reads the manifest, reads each chunk at its offset
and checks its hash; a mismatch is a resume error. A version 2 snapshot
restores as one chunk.

A chunk is held by offset on `.snap` until the content-addressed store (#77)
exists. The manifest already records each chunk's sha256, so moving to that
store is a storage swap, not a format change. A skipped snapshot writes no
chunks, since chunks go out only once the whole snapshot has run, so a
restore never sees a partial one. Retention (#63) must keep every chunk the
live manifest references.

## Inputs from another workload

A spec's input may be another workload's output stream, as now. It gets the
outputs addressed to one name, `out`, with their keys; a spec cannot name
another yet. Claims, failures, needs-operator, trim, degraded and divergence records,
rejections and other names are passed over ([design.md, Pipelines](design.md#pipelines)). Their
`publisher` is `none` ([The publisher](#the-publisher)).

## Several inputs

A spec may name several input streams. The lease holder merges their records
as they arrive and appends the order it chose to the workload's merge log,
`wl.<id>.merge`, before it steps any of them. Each step gets the record's own
`timestamp-micros` and `publisher`, and the workload's name for the stream it came
from, which tells a step its inputs apart (before 0.6, the stream itself, in
`source.stream`). Within one input the records come in offset order; across inputs
the order is whatever the holder recorded, and the guest must not assume
another. Replay, a resume after takeover and `felixd check` read the merge log
and step the same records in the same order. An output's input offset is the
step's offset on the merge log ([records.md](records.md#merge-log-records)).

## Version 0.7

0.7 is 0.6 with one more case of `input-body`, for a call from another workload
(#457), and its interfaces are `@0.7.0`:

```wit
  variant input-body {
    // record(record-in) and response(effect-response), as in 0.6
    /// A call another workload asked of this one (#457), when the spec takes
    /// calls. Answer it as any call, under the key `w/<asker>/<id>`.
    call(call-in),
  }

  record call-in {
    /// The id of the workload that asked. The platform says so, not the
    /// call: only that workload's holder could have written the request.
    asker: string,
    /// The call, a head and a body, as the asker wrote it.
    payload: list<u8>,
  }
```

It is a version of its own because 0.6 shipped without the case, and a component
built against 0.6 would not load against a variant with one more case. A module
on 0.6 or below that reads a calls stream passes each call over, as before. A
module on 0.7 needs record level 17 on every node, which `felixd run` asks for.
To take calls, point the bindings at `wit/0.7` and answer `call` inputs; nothing
else changes.

## Version 0.8

0.8 is 0.7 with one more field on `input`, `step-offset`, and its interfaces
are `@0.8.0`:

```wit
  record input {
    /// Its place on the stream it came from.
    offset: u64,
    /// The offset this step's outputs are written under: `offset` for a
    /// workload with one input, or the merge log offset for one with several
    /// (including any workload with effects). Matches
    /// `effect-id.input-offset` on the response to any request this step
    /// produces.
    step-offset: u64,
    /// The broker's append time, in microseconds since the Unix epoch.
    timestamp-micros: u64,
    body: input-body,
  }
```

On a merged workload (including any workload with effects), `offset` is the
source stream's offset while the step's outputs and effect requests are
written under the merge log's offset. Carrying `step-offset` lets a guest
match any out-of-order response — such as an alarm firing (#456) or a
concurrent call to another workload (#457) — by `(input-offset, index)`
against the exact request it emitted. A module on 0.8 needs record level 22 on
every node, which `felixd run` asks for.

## Upgrading from 0.5

A 0.5 workload keeps running as it is. To go by names, rebuild it against 0.6:

1. Point the bindings at `wit/0.6` instead of `wit/0.5`.
2. Take `names` in `configure`, and refuse a list that lacks one the workload
   needs.
3. Tell inputs apart by `record-in.name` instead of `source.stream`.
4. Ask for effects by name, with a `path` where the name is bound to all that
   lies below a target. The kind, target and credential leave the module.
5. Say in the workload's README which names it needs and what each is for.

A running workload moves over with an upgrade that has both the module and the
names: `felixd run --upgrade-at N --names names.json new.wasm`. Its `read` names
are the streams it already reads. What its spec said it may ask for before stays
on record for the inputs already run. A node or an admission that reads below
record level 14 ([records.md](records.md#record-levels)) knows neither, so upgrade
every node, admission and the `felixd` CLI first.

## Upgrading from 0.4

A 0.4 workload keeps running as it is. To take settings, rebuild it against 0.5:

1. Point the bindings at `wit/0.5` instead of `wit/0.4`.
2. Export `settings` with `configure`. A workload with no settings refuses a
   list that is not empty. One that has some keeps them outside its snapshot.
3. Say in the workload's README what each setting means and what it is when left
   out.

A node or an admission from before 0.5 knows neither the contract nor the
settings in a spec, so both need record level 12
([records.md](records.md#record-levels)): `felixd run` refuses the spec while a
node that is up reads below it, or admission's module does. Upgrade every node,
admission and the `felixd` CLI first.

## Upgrading from 0.3

A 0.3 workload keeps running as it is. To name what a request acts on, or the
key its target deduplicates on, rebuild it against 0.4:

1. Point the bindings at `wit/0.4` instead of `wit/0.3`.
2. Set `target` and `key` on an `effect-request` where they help, `None`
   elsewhere. Derive the key from the resource and what the request is for,
   such as `vm-7f3c-start-gen12`, never from the input offset, so a request the
   step asks for again after `unknown` or `timeout` names the same key. A
   target answers a key it has finished with the outcome it had, so a request
   that failed with `error` and is worth another try needs a new key, such as
   one with a count of tries in it. Both are 1 to 255
   bytes of printable ASCII with no spaces; anything else fails the step as a
   contract failure. A guest that builds an `effect-request` itself adds the
   fields.

An executor service gets the target, and the key in place of the effect id,
scoped to the workload as `namespace/workload/key:<key>`. The kinds felixd
performs itself use neither. A request with a
target or key is written as kind 13 (or 14, held) on the output stream, which
needs record level 10 ([records.md](records.md#record-levels)): `felixd run`
refuses a 0.4 module that binds effects while a node that is up reads below
it. Upgrade every node and the `felixd` CLI first. Through admission, the CLI
asks for level 10 in the request and admission keeps it in the spec it records,
so a node below leaves the workload; admission does not look at the nodes, so
upgrade them first there too, and admission's module to this build.

## Upgrading from 0.2

A 0.2 workload keeps running as it is. To read the publisher, rebuild it against
0.3:

1. Point the bindings at `wit/0.3` instead of `wit/0.2`. With `wit-bindgen`
   that is `path: "../../wit/0.3"` in `generate!`.
2. Read `record.publisher`, an `Option<String>` in Rust, wherever a decision
   depends on who published. A guest that only reads `record-in` needs no other
   change. A guest that builds a `record-in` itself, in a test say, adds the
   field.
3. Decide what `none` means for the workload and say it in its README.

The rebuilt component is a new module. Submit it under a new id, as for any new
code, or upgrade the running workload to it at a later input with `felixd run
--upgrade-at` ([design.md](design.md#switching-to-the-new-module)). A workload
that has already written output refuses a different module otherwise. An
upgrade needs the new module to restore the old one's snapshot layout.

Upgrade every node and the `felixd` CLI before submitting a 0.3 module or
running the 0.3 admission. A felixd from this release on that meets a contract
version it does not know leaves the module to an operator, as for a 0.1 module,
and does not fail the workload; earlier builds fail it as poison. The examples show every version: the `faulty` fixture is built
against 0.4, `admission` against 0.3, `counter`, `window` and `scheduler`
against 0.2, and `threshold` and the others that take settings against 0.5.

## 0.1 workloads

The host refuses a component that exports the interfaces of none of 0.5, 0.4,
0.3 and 0.2. It names what it found: a component with the 0.1 top-level `step`,
`snapshot`, `restore` and `inspect` functions is reported as "built against
felixd:workload@0.1.0, rebuild it against 0.5". `felixd run` refuses it
before storing anything. An agent that finds one in a spec does not run
the workload and does not mark it failed: it is a needs-operator condition,
recorded once on the output stream (design.md, System records and errors),
and the fix is a new module under a new id, as for any new code.

There is no shim. A 0.1 workload's outputs would need a name, its snapshots a
chunk layout and its errors a class it never stated, and a shim that chose
them would be a second contract to keep deterministic.

## Effects

The contract fixes where effects go, so that adding kinds needs no new
version:

- A request is an `output` of kind `request`. Its id is the output header,
  which is unique and deterministic, so executors use it as the idempotency
  key. It is written to the output stream exactly once like any output.
- A response comes back as an `input` whose body is `response`, from the
  workload's response stream through the recorded merge order (#58). Replay
  reads the recorded response and performs nothing.
- `outcome` has every case design.md names, including `unknown` and
  `backpressure`.

A request is checked against what the workload's spec binds (#97): a kind
that is not a versioned interface, a credential name that is not 1 to 64
characters of `a-z`, `0-9` and `-`, or a kind or credential the spec does not
bind breaks the contract and fails the workload. `felixd run --effect <kind>
--credential <name>` binds them ([records.md](records.md#caches)). A bound
request is recorded and checked like any output. A response written to the
workload's response stream is merged into its input and given to a step as
`response` ([records.md](records.md#response-records)).

The holder's executor answers each request (#71). It performs one kind,
`felixd:time/now@0.1.0`: `ok` with the time it was performed, in microseconds
since the Unix epoch as 8 bytes big endian. It takes no body; a request that
names a credential is answered `error` 2. A request of any other kind is
answered `error` 1, as no executor performs it. A result too large for one
response record (8 MiB), as a service can return, is answered `error` 3 in its
place, with the size in the detail. A request is performed at most
once: one whose executor was lost after it started it and before its answer was
written is answered `unknown`, since it may have been performed, and the
workload decides what that means for it. `now` is safe to perform again, so it
is the exception: one whose executor was lost before its answer was written is
performed again by the next and answered `ok`, never `unknown`.

A workload has one alarm (#456), set with a request of kind
`felixd:time/alarm@0.1.0` whose body is the time to be woken at, in
microseconds since the Unix epoch as 8 bytes big endian, and cleared with one
whose body is empty. It takes no credential, target or key; a body of any
other length breaks the contract. Asking again replaces the alarm, and within
one step the last request counts; what was replaced or cleared is never
answered. When the alarm is due, the step is given the answer to the request
that set it, `ok` with the time it fired, never before the time asked for, as
`now` answers. An alarm due while nobody holds the workload fires once the
next holder has resumed, late and once; a time already past fires at once. It
is late too while the holder's executor performs a request that takes long,
such as a web call through `felixd-http`, since the executor answers both in
turn; a call to another workload is waited on beside them and holds it up
for no time. An alarm is never held and does not count as outstanding. It
carries over an upgrade, and a spec or names that no longer bind the kind
clear it at their input.
A workload that wants many timers keeps them in its state and sets the alarm
to the earliest.

A spec may bound the requests a workload has outstanding, asked for and not
yet answered (`felixd run --max-outstanding <n>`). A request asked for at the
bound is held: recorded, never performed, and answered `backpressure` at once.
Its answer frees no place; every other answer frees one. Which requests are
held is decided in the step's fold, so every owner and every replay holds the
same ones. A workload that is answered `backpressure` should ask again later,
after an answer to another request.

## Not in this version

- The system records defined in WIT (#73). They wait for the effect records,
  which are not built. Until then they are defined once in `felixd-core`
  ([records.md](records.md)), and the error classes here are the ones they
  carry.

## Decisions

design.md fixes the outline. These are the choices this note adds:

1. One fenced output stream, `wl.<id>.out`, holds every named output, with the
   name and key in the header, instead of a stream per name. A stream per name
   would need a claim on each and a fold across several tails, and
   `publish_if` orders one shard only.
2. Rejections are records on the output stream at `(offset, 0)`, so they are
   exactly once and replay checks them.
3. Snapshot chunks are records on `.snap`, referenced by offset from a
   manifest that also records each chunk's sha256, until #77.
4. `snapshot_fuel` is one budget per snapshot or restore, default ten times
   the step default. A snapshot that runs out is skipped; a restore that runs
   out is needs-operator.
5. 0.1 components are refused, not shimmed, and the refusal does not fail the
   workload.
6. The default output name is `out`, and a downstream workload reads one
   named output of an upstream: the one its spec's `reads_output` names, or
   `out`. Reading several at once would have to tell the guest which one a
   record came from, and waits until something needs it.
7. Snapshot compatibility is declared in an optional custom section, not in the
   WIT, so declaring it needs no new contract version and a module without it
   stays valid.
8. The host serves 0.2 and 0.3 side by side, chosen by the exported interface
   names, instead of ending 0.2. A workload that does not need the publisher
   should not have to be rebuilt and resubmitted as new code.
9. `publisher` is a field of `record-in` and not of `input`, because it
   describes a record from a stream. A response to an effect request (#71) is
   not published by anyone.
10. The publisher of another workload's output is always `none`, so a
    pipeline's downstream does not depend on which node wrote the record.
11. Settings are an export the host calls once on a fresh instance, not an
    argument of `step` or an import. An argument would be lowered into the
    guest and read again on every step, and could be refused only at the first
    one. An import would end "imports nothing", which is what keeps the host
    from handing a guest anything its inputs and spec do not hold. Called again
    on a live instance, a guest could change its state in the call, and one
    that resumed after it would not have; with one call per instance, before
    `restore`, there is no such call to miss.
12. Settings are positioned in the input and not taken from the spec in force,
    as limits are. A resume steps the inputs since the last snapshot again: under
    other settings it would produce other outputs than the ones on the stream.
13. Settings are names and text, not a schema. What each means is the module's
    to say and to refuse; a catalogue that wants a form describes them beside
    the module.
