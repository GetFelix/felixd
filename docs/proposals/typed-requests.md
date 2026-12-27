# Proposal: admission decides typed requests, against grants it reads from the log

Status: proposed.

## The problem

Admission decides one thing: a workload spec. NineLives needs the same
decision for its other requests, such as creating or stopping a VM, letting a
machine join, adding a library entry or starting an app. Its
[plugins.md](https://github.com/GetFelix/ninelives/blob/main/docs/plugins.md)
already names them: a request type on intake (`ninelives:vm/create@1`), the
grant it needs (`vm.create`), and checks such as quotas, made by admission
and recorded with their reason. Mission Control and `fx` can drive nothing
until admission decides these.

A workload request needs no grant beyond publishing to `sys.intake`, plus the
policy admission is built with. A VM request does: `vm.create` is a Felix
grant of the requester's, and a Wasm step cannot ask Felix. The same gap is
in #394's last slice, which re-checks a running workload's inputs against the
grants its owner still has.

## Proposal

1. **A typed request on `sys.intake`.** Beside today's workload request, a
   second record format:

   ```json
   {"format": 2, "type": "ninelives:vm/create@1", "key": "7f3c", "body": {...}}
   ```

   `type` is `publisher:resource/action@major`. `key` names the resource the
   request is about, unique among that publisher's resources of its kind. `body` is the type's
   own schema, which felixd does not read. An admission module that does not
   know format 2 rejects it as unreadable, as it does any request it cannot
   decode, so the refusal is recorded.

2. **One rule set per type, built into the admission module.** felixd-core
   gives admission a table: request type, the grant it needs, and a pure
   check of the body against admission's state (quotas, a machine that can
   hold it, a key that exists or does not). felixd's own `admission` module
   has no types; NineLives builds its admission module from felixd-core with
   its rule sets, as `admission-strict` is built today with another policy.
   A type the table does not list is rejected as `unknown_type`.

3. **Grants read from the log.** The node that copies revocations (#394
   slice 2) also polls the tenant's policies and role assignments every 2 s
   and, when they change, appends them to `sys.grants`, with the tenant and
   namespace, split over records as a large revocation is. That stream is
   the copier's ledger: where it carries on after a change of holder.

   Admission cannot read a second stream. A spec's inputs cannot change once
   it has output (`conflicts_with_history`), and admission has output on
   every cluster. So the copier appends each copy, and each revocation, to
   `sys.intake` as well. A revocation goes there first and then to its
   ledger, so a holder that dies between the two copies it again, which
   admission takes as one it already has. A copy of the rules goes the other
   way: to the ledger first, with the conditional append only the holder that
   read the ledger's tail can make, then to `sys.intake` marked with where it
   landed. Admission keeps a copy only from later in the ledger than the one
   it has, so a holder that read the rules, stalled and lost its lease can't
   put old rules back, and it puts together each copy by its hash and that
   place, so two holders' records may interleave. A new holder hands over the
   ledger's last copy when it starts. Records are at most 64 KiB, which
   admission reads within a step whatever the tenant's size.

   Anyone who may ask admission may publish to `sys.intake`, so admission
   takes such a record only from a publisher it is told to trust: the
   principals that hold admission's role, which `felixd init` names in
   admission's spec settings (`copiers`), with the settings in a spec that
   the workload library needs anyway. `felixd init --copier` names them
   instead, for a holder whose principal reaches the role through a group. Until a copy from such a publisher
   arrives, every typed request is refused as `no_grant`, and a revocation
   stops nothing.

   A copier may also be named by a role, `role:<name>`: then every principal
   that admission's latest copy of the rules assigns that role by name
   copies too. A machine that joins again under a new principal then needs
   no change to admission's settings once a copier admission already takes
   brings a copy that names it. A lone machine has no such copier, so its
   first copy after joining again still needs an operator to name it, as
   the first copy of all does.

   Only an assignment that names the principal itself counts, never one
   through a group, since a group's members are not in the copy. So
   whoever admits a machine to the role has to assign it by name as well:
   in NineLives, where core machines reach their roles through a group,
   `fx` assigns `role:<system>-felixd-admission` to each core machine's
   principal when it approves the machine's join, and `fx cluster init` to
   the first. Without that, naming a copier by role helps nobody.

   A typed request is accepted only if its requester, or a role it reaches,
   holds the type's grant on its key, matched as Felix matches (Casbin's
   `keyMatch2`). Felix accepts only its own actions in a rule, so a type's
   grant, such as `vm.create`, is written as `stream.publish` on a name in
   the system namespace that no stream has: `ask.vm.create=<key>`. A rule on
   `stream:{tenant}/{namespace}.sys/ask.vm.create=.*` lets its holder create
   any VM; one on `.../ask.vm.create=web-1` that one VM. The `=` is in no
   grant name or key, so the rule reaches no grant whose name only starts
   with `vm.create`. In the pattern `.` is any one character and `*` repeats
   what is before it, so `web-.*` is every key starting `web-` and `web-*` is
   not a prefix; an admission module refuses a table whose grants a `.` would
   mix (`overlapping_grants`). A plugin's own actions in Felix would read
   better and can replace this later without a change to requests.

   A request can name more than its own key: a VM is on a network and starts
   from an image. The type's rule asks for a grant on each
   (`network.attach` on the network), and lists those grants beside the
   type's own, so that one that a `.` would mix is found in the table and
   not in a rule someone wrote.

   A grant held through an IdP group gives a typed request nothing: who is in
   the group can't be told from here, so the refusal says to assign the
   person or a role. Taking away is the other way round: a group's grant may
   still reach anyone, so a re-check counts it as held.

   A workload request can need a grant the same way. A policy that sets
   `workload_grant` (say `workload.run`) accepts a workload, alone or as an
   item of a typed request, only from a requester who holds that grant on its
   namespace and id (`ask.workload.run=<namespace>_<id>`), so a namespace whose nodes are a cluster's
   core machines runs only the code its operators allow. felixd's own policy
   sets none. A grant taken away later stops nothing that runs: as with a
   type's grant, it decides the request.

4. **The decision.** An accepted typed request is a decision like a
   workload's, with the type, the key and the body. A system program for the
   type (`vm-placement` for VMs) reads accepted decisions from
   `wl.admission.out` and writes desired state; admission writes nothing
   else. Its policy lists that stream in `shared_inputs`, since no workload
   reads admission's streams otherwise. Whoever may submit reads the decisions
   anyway, so this shows nobody more than they could see. A rejection names its reason: `unknown_type`, `no_grant` or the
   rule's own reason with detail for people.

   The projector of an older felixd stops at a decision it cannot read, so,
   as for every change to `decide`, nodes are upgraded before admission's
   module.

   **A request that starts several things.** An app is several workloads and
   VMs, started whole or not at all. The rule for its type accepts it with a
   list of items, each a workload request or a typed one. Admission decides
   each by its own type's rule and grant, with the same requester, against
   what the ones before it did. If one is refused the request is, and the
   state is as it was. Otherwise the request's own decision is followed by one
   per item, as if each had been asked for alone. The projector, a controller
   and the check that a spec record has its decision see what they always see,
   and need to know nothing of apps. The outputs of one step are written in
   order and once, so no reader finds some of them and never the rest.

   Two more things follow from an app's update, which goes in steps that a
   program asks for one by one. A rule can have items *tried*: decided, and
   undone, so an update is refused at once if its person may not have one of
   its steps. And a rule can say as whom an item is decided, so that a step
   needs the grants of the person who asked for the update and not the
   program's, and what it makes is theirs. No request can say so of itself.

   **Two people who edit one thing.** Admission keeps, for each key, the
   offset of the latest request it accepted about it, and who made it. A
   request may say which one its person was looking at (`if`), and is refused
   as `changed_since` if there is a later one.

   A rule's refusal has a word for programs, such as `exists`, beside its
   text for people: felixd's own reasons can't name what only the type knows.

5. **#394 slice 3 on the same grants.** A revocation is checked against the
   grants it carries, which the copier reads after the feed row, and the
   copy's group grants: admission's copy can be older than the revocation.
   Each running workload of the revoked principal (every owner for `*`)
   whose inputs it may no longer read gets a `stopped` decision, which the projector records as the spec with
   state `Stopped`. A request stamped before the principal's cutoff and
   decided after it gets the same check. Nodes let go of any stopped spec in
   `workloads`, so older nodes stop it too and no record level is needed.

   A stop isn't a ban. A request after the cutoff comes with a token Felix
   issued under the rules as they now are, and is decided as any request is:
   admission checks inputs against the owner's grants only for requests
   stamped before a cutoff. Checking every accept would refuse any owner
   without `stream.subscribe` on its inputs, which the submitter role doesn't
   carry.

   Admission's steps grow with the tenant: a revocation of everyone checks
   every running workload. `felixd init` gives admission four times a
   workload's default fuel a step, and 1,000 workloads with 5,000 rules take
   under a quarter of it (`crates/felixd/tests/admission_fuel.rs`).

## Why a log of grants

- Replay decides the same: the grants a decision used are on the log, as the
  request is.
- Admission stays a pure function of its inputs. Asking Felix from the host
  would make a decision depend on when it was made.
- Grants added in Felix reach admission within one poll, so a person given
  `vm.create` can create a VM without a restart.

The price is a copy of the tenant's rules on the log at every change. A
tenant's rules are hundreds of rows, not millions.

## Alternatives

- **Admission reading `sys.grants` as a second input.** Simplest, and what
  #394's proposal assumed, but a running admission's inputs cannot change,
  so every cluster would need a new admission with a new output stream, and
  the gate checks past spec records against the old one.
- **A stream per request type, guarded by Felix's `stream.publish`.** Felix
  enforces the grant itself, with no copy. But one grant per action means a
  stream per action, admission's inputs grow with every plugin, and a request
  published before a revocation is still decided after it.
- **One decision that holds an app's items as a list.** Every reader of
  decisions, the projector, the gate and each controller, then has to look
  inside a type it doesn't know, and an older one misses what is in there.
- **Grants listed in the admission module's policy.** Deterministic and
  simple, but every change of who may create a VM rebuilds and upgrades
  admission.

## Slices

1. felixd: `sys.grants` and the copier's poll, beside the revocation copier.
   Built.
2. felixd: the copier also appends to `sys.intake`, admission takes
   contract 0.5 and its copiers from its settings, and `init` names them.
3. felixd-core: the typed request, the rule table, grant matching, and
   admission taking copies from its copiers; `unknown_type` and `no_grant`.
   Then further grants, items and `if`.
4. felixd-core and agent: the `stopped` outcome and its projection (#394
   slice 3).
5. ninelives: the admission module with rule sets for VMs, machines, library
   entries and apps, agreed with the threads building each.
