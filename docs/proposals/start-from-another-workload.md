# Proposal: a workload that starts from another workload's state (#480)

Status: proposed, 2026-12-26. It is what NineLives' copies of apps need of
felixd (decision 0035, docs/components/copies-and-undo.md in ninelives, "What
it needs that isn't there", first row).

## The problem

A copy of a program is the same module and settings with the same state, and
inputs that start empty. felixd can rebuild any past state of a workload
(`felixd replay --to`, `felixd at`), but a new workload always starts from the
initial state its module gives it. Nothing lets a spec say "start from what
workload X had after its input N".

## Proposal

### The seed

A copy starts from a **seed**: the source's state after its step `at`, taken
once and stored like a module's chunks, under the namespace's keyed addresses
in cache `chunks` (#77). The copy's spec names it:

```json
"start_from": {
  "workload": "orders",
  "at": 4812,
  "module": "<sha256 of the module the source ran at 4812>",
  "addresses": ["<keyed address of chunk 0>", "..."],
  "outstanding": [{"input_offset": 4790, "index": 0, "epoch": 3}],
  "alarm": {"request": {"input_offset": 4700, "index": 1}, "due": 1767000000000000}
}
```

Everything that starts the copy from its initial state starts from the seed
instead: the first holder, a holder that resumes before the copy's first
snapshot, `check`, `replay` and `at`. Each restores the seed's chunks into a
fresh instance of the module, as a restore of a snapshot does. So the copy
needs nothing of the source once the seed is taken, and trimming or deleting
the source can't hurt it.

Why a seed in the spec, and not a holder that rebuilds the source's state at
its first start:

- A holder's lease token covers its own workload's streams. Reading another's
  snapshots and inputs would need grants for every workload it might copy.
- `check` and `replay` of the copy would need the source's history for as
  long as the copy lives.
- The seed is content-addressed, as a module is, so every node and every replay
  starts from the same bytes.

### `at` is an offset

`at` is an offset on the source's step log: its one input, or its merge log
when it reads several or binds effects. An offset is exact: the seed is the
state after that step and nothing else. NineLives' `apps` notes the tail of
each program's step log at the copy's pause and asks for the state after the
step before it. A time would need the log searched, and two inputs appended
in the same microsecond would make it ambiguous.

### Taking a seed

`felixd seed --id <source> --at <offset>` rebuilds the state as
`felixd replay --to <offset>` does, stores its chunks in `chunks`, and prints the
`start_from` value. `felixd run --start-from <source>@<offset>` takes a seed and
submits the copy in one go. Taking a seed needs what a replay needs: read on
the source's snapshot stream, archive and step log, and write on `chunks`.

A workload can't read another's snapshots, so NineLives' `apps` program can't
take a seed itself. A native helper with those grants takes it, for `apps` to
put into the copy's request. That is NineLives' to place.

### What carries over

- **The module** the source ran at `at`, upgrades included. The copy's spec
  must name that module; another is refused before anything is written.
- **Settings and names** are the copy's own spec's. A copy that should behave
  as the source has the same settings; names that ask somebody outside can be
  bound to something that refuses, as copies-and-undo.md wants.
- **Requests the source had outstanding at `at`** belong to the source's output
  stream. The seed lists them, and the copy's executor answers each `unknown`
  before anything else, so a workload that waits for an answer doesn't wait for
  good. A workload has to handle `unknown` already.
- **The alarm in force at `at`** carries over if the copy's spec binds the
  alarm's kind, by the alarm's one rule (#456), and is dropped otherwise.
- **Inputs** are the copy's spec's own. felixd does nothing special with them: a
  copy reads its inputs from their start, as any workload does. NineLives gives
  a copy new, empty streams.
- **Nothing of the source's credentials.** A credential is bound by a name in
  the copy's own spec, or not at all.

### Admission

Admission refuses `start_from` by default, as it refuses upgrades: a policy
names the requesters who may give one (`Policy::seeders`), and NineLives' names
only the program that makes copies. Every requester reads the specs, and with
them each copy's seed, chunk addresses included; one allowed to give a seed
could name another workload's and read its state through a module of their
own, which is what keeping `chunks` from requesters (#468) is for. For the
requesters it names, admission checks the copy's spec as any other. It doesn't
check that the seed came from the source: `start_from` names its source so
that a person can see where a copy came from, not as a grant.

A copy admission accepts is recorded by its projector, which writes the
seed's `unknown` answers on the copy's `.resp` before the spec record, as an
operator's `felixd run` does, and only for a workload `workloads` doesn't
name yet. A projector that dies between the two finds them there and goes
on; a `.resp` that holds another's records is a skip record, not a copy that
waits for good.

### Record level

`start_from` is a new spec field that a build without it would ignore, starting
the copy from an empty state. So it takes the next free record level when it
lands.

### Garbage collection

`felixd gc --modules` marks the seed's chunks from live specs, as it marks a
module's, so a seed is kept as long as a copy names it.

## Not in this

- Copying a workload's streams. A copy's streams are new.
- A copy that keeps the source's position on a stream it shares with it.
- Moving a workload to another namespace.

## Order of work

1. The spec field, its level, and every start from the initial state starting
   from the seed (runner, `check`, `replay`, `at`).
2. `felixd seed` and `felixd run --start-from`.
3. The outstanding requests answered `unknown`, and gc's mark.

## As built

All three steps. Where it differs from the text above:

- **Outstanding requests** are named by a replay: those a step asked for and no
  answer stepped before `at` gave. One asked before the snapshot the replay
  starts from has no name there, so the replay then starts from the first
  input, and the seed is refused if Felix no longer holds it. Each one's epoch
  is read from its record on the source's `.out`; one no longer there is
  refused too.
- The `unknown` answers are written by `felixd run --start-from`, on the new
  copy's `.resp` before its spec, at epoch 0, which no holder takes. So they
  are written once: a later holder's executor reads them as answered, and the
  trim deletes them once stepped, since `.out` never held their requests. A
  copy whose seed carries requests must ask for effects, or the answers would
  never be stepped.
- A copy's holders take epochs above the greatest one the seed's requests
  name, so none of the copy's own requests has the id of one the seed carries,
  for its executor or for the program.
- **The alarm** in the copy goes by the source's step and index 4294967295
  (`seed::ALARM_INDEX`), which no step's request can have, so neither its
  firing nor one of an alarm the copy sets is taken for the other. The seed
  keeps the source's index, for people.
- **Admission** refuses `start_from` from any requester `Policy::seeders`
  doesn't name; felixd's own admission names none.
- **Another module** from the start of a copy, as `replay --diff --module` or a
  shadow tries, restores the seed where it declares it reads the seed
  module's layout, as with a snapshot, and is refused in words where it
  doesn't. An upgrade from the start of a copy stays refused.
- **At most 256 chunks**, so a spec stays near 40 KB.
- `felixd seed <id> --at <step>` takes the workload as an argument, as
  `felixd at` does.
- The seed names each chunk by its sha256 and its keyed address, and is read
  as an archived snapshot whose chunks are in `chunks` is. Taking one needs the
  namespace's chunk secret.
- A copy can't be upgraded from the start: a new module would have no state to
  start from. A later upgrade hands the state over as any upgrade does.
- Record level 18 on the branch, after answers (17); it moves to the next free
  one if another lands first.

Tests: the seed's form and checks; the spec's level and that its start never
changes; the trim passing a seed's answers; on a broker, a source frozen after
starting a request: the copy is answered `unknown` for it once, its own request
is asked at a later epoch and is the only one the target sees for it, and a
copy that asks for nothing is refused; a copy taken after a counter's third step goes on from 3
on its own input while the source goes on from 5, a second `--start-from` on
the copy is refused, the copy's `check` and replay `--diff` pass, and a copy on
another module is refused.
