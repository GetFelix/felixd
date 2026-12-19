# Proposal: workload owners in admission (#380)

Status: proposed. 1 of the order of work, `--upgrade-at N --from-start`, is #386.

## The problem

Admission decides who may ask (`Policy::requesters`), not who may change what
is already running. Any principal the policy lets ask can replace or stop a
workload another principal submitted, and `felixd run` gives it the same
response it gives the owner. The NineLives threat model lists this as T14, and
[design.md](../design.md) says so in its table of roles: "the shipped policy has
no ownership rule".

Admission cannot add the rule as it stands, because it keeps no state.
`decide` reads one request, its publisher and the policy, so it does not know
whether a workload exists, let alone who submitted it. That is also why a
replay of admission can start anywhere today.

## Proposal

1. **The owner.** A workload's owner is the requester of the first request
   admission accepted for its id. A request that names an id admission has
   accepted before is a change.
2. **Who may change it.** A change is accepted only from the owner or from a
   principal `Policy::operators` lists. Anyone else gets the new reason
   `not_owner` (code 11), whose detail names the owner. A stop is a change. A
   module upgrade or a skip is not a request at all: admission already refuses
   those, and they stay operator writes to `sys.specs`.
3. **Where the owner is recorded.** `WorkloadSpec` gains `owner: Option<String>`.
   A request may not set it (`invalid_spec`); admission sets it in the spec it
   accepts, to the owner from 1 for a change as well as a creation. The
   projector writes that spec, so the spec record, `workloads`, `felixd ps`,
   `check` and `replay` all show the owner, and `admits` compares it with the
   rest of the spec. A spec with an owner needs record level 7, so a node
   whose build reads less leaves the workload rather than run a spec it reads
   in part. Specs without an owner keep the level they had.
4. **Admission's state.** Admission keeps one entry per workload it has
   accepted: the id and its owner. Its snapshot is that map, under a declared
   layout, `felixd.admission.owners/1`. A replay of admission now starts from
   a snapshot or the initial state like any stateful workload, and
   `replay --diff --module` still shows which recorded requests another
   policy, including another `operators` list, would decide differently.
5. **Workloads from before.** The admission built today declares no snapshot
   layout, so a module that keeps state cannot restore its snapshots, and
   `felixd run --upgrade-at` refuses the switch. `felixd run --upgrade-at N
   --from-start` makes it possible: the new module starts from the initial
   state and runs every input before N without writing any output, then takes
   over at N. That is the same choice `felixd replay --from-start` makes,
   and the upgrade needs record level 6.
   It is refused when any input before N has been trimmed, and `sys.intake`
   is never trimmed, so admission can always rebuild. Rebuilt this way, every
   workload admission ever accepted gets the owner of its first accepted
   request. The first request for an id is never one admission refuses for
   ownership, so the old and new modules agree on it.
6. **Workloads with no owner.** A workload that has a spec record but no
   accepted decision, such as one written before admission ran, has no owner.
   Admission learns of it only from a request, so it would take the first
   requester as owner. To avoid that, the projector refuses to record a
   creation for an id that already has a spec record: the decision is on the
   output stream, the spec is not written, and `felixd run` says the workload
   exists and has no owner. An operator can still change it, by writing its
   spec directly as today.

## What it costs

- Admission's state grows by one entry per workload ever accepted: an id of at
  most 64 bytes and a principal name. 100,000 workloads is a few MiB.
- A node of a build before level 7 stops running workloads whose spec names an
  owner, which after the upgrade of admission is every workload changed or
  created from then on. A cluster upgrades its nodes before admission.
- `--from-start` runs every input before N again, once, on the holder. For
  admission that is every request ever made, which decides in microseconds
  each.

## Not in this proposal

- A group as owner, named in the request. Felix has no groups a workload can
  check membership of today; the owner is one principal.
- Handing a workload to another owner. An operator can, by writing its spec;
  a request for it can come later.

## Order of work

1. `--upgrade-at N --from-start`, useful on its own for any workload that
   changes its snapshot layout without a reader for the old one.
2. The owner field and level 7, `ps`, `check` and `replay` showing it.
3. `decide` with state, `operators`, `not_owner`, and the admission
   workloads keeping and snapshotting the map.
4. The projector's refusal of a creation over an existing record (6), and
   the change to [design.md](../design.md)'s table of roles.
