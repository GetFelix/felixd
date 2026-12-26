# admission

Admission (#114). It is a felixd workload like any other, so its decisions are written exactly
once, fail over and replay. The policy is `felixd_core::admission`; this crate wraps it as a
[contract 0.5](../../docs/contract.md) component, which is what lets it see who asked and take
its settings. Its spec is the one spec not submitted through
it: `felixd init` writes it.

## What it does

- **Setting `copiers`:** the principals, separated by commas, whose copies of the tenant's Felix
  rules and revocations on `sys.intake` it takes ([typed requests](../../docs/proposals/typed-requests.md)).
  `felixd init` sets it. A copy from anyone else is a request that does not read. Without it,
  every typed request is refused as `no_grant`, and a revocation stops nothing.
- **Typed requests:** `felixd_core::admission::Policy::types` holds a rule per type; this module
  has none, so it refuses each as `unknown_type`. `admission-types` has two, for the tests.
- **Revocations (#394):** a revocation from a copier stops each running workload whose owner may
  no longer read one of its inputs by the latest copy of the rules, one `stopped` decision each.

- **Input:** `sys.intake`, where `felixd run` publishes requests: a workload id, the spec it
  asks for (state `running` or `stopped`), the module's length and the replication factor.
- **Requester:** the principal that published the request, as the broker authenticated and stored
  it. Admission reads it from the record's publisher, never from the payload, which anyone who can
  publish can fill with anything. It needs a broker that records publishers: `FELIX_RECORD_PUBLISHERS=true`
  on a single broker, or the `publisher_principal` fleet feature finalized in a cluster. Without
  that, every request is rejected as `no_requester`.
- **Output:** one decision per workload request under the name `out`, keyed by the workload id, accepting
  the spec or rejecting it with a reason code, and recording the requester. Formats are in
  [docs/records.md](../../docs/records.md#requests-and-decisions).
- **Policy:** the request has a recorded requester (a request with none is rejected as
  `no_requester`, so admission fails closed; an empty name counts as none), and the requester is on the policy's list when it has
  one (`Policy::requesters`, empty by default, so any recorded requester; another is rejected as
  `not_permitted`). A spec binds only the effect kinds and credentials the policy lists
  (`Policy::effect_kinds` and `Policy::credentials`, both empty by default, so a spec that binds
  any is rejected as `effect_not_allowed`). A spec with names binds only what `Policy::asks` lists,
  empty by default: a kind, a target and a credential together, where a target that ends in `/`
  covers what lies below it. A kind the list does not have is `effect_not_allowed`, and any other
  pairing `name_not_allowed`. The id is valid and not a system workload's (`admission`, `scheduler`), whose specs
  only an operator writes; the inputs are 1 to 64 different streams, none of them a `sys.` stream
  or one of admission's own, except its decisions (`wl.admission.out`) where `Policy::shared_inputs`
  lists them, for the controllers that act on accepted typed requests; the output stream is `wl.<id>.out`; the
  state is `running` or `stopped`; snapshot settings are at least 1; fuel per call is at most ten
  times the default, memory at most 1 GiB, snapshot fuel at most ten times the default, the module
  at most 64 MiB and the replication factor 1 to 7. The request names no owner.
- **Owners (#380):** the requester of the first request admission accepts for an id owns that
  workload, and so does the requester of a first request refused only for what it reads (see
  Inputs). A later request for it is a change, a stop included, accepted only from the owner or a
  principal the policy lists as an operator (`Policy::operators`, empty by default); anyone else's
  is rejected as `not_owner`, and the detail names the owner. The accepted spec names the owner in
  `owner`, at record level 7, and a change keeps it. A decision reads nothing but its request,
  its publisher and the owners, which earlier requests decided, so the same requests always get
  the same decisions, live and on replay.
- **Inputs:** the requester may have its workload read only what it could be expected to read
  itself, because the agent reads every input with the node's own grant on the whole namespace,
  not the requester's. A workload stream (`wl.<id>.<kind>`, any name under `wl.`) is readable
  only by workloads of the same owner, or of the workload itself, unless the policy lists it in
  `Policy::shared_inputs`. Any other stream is readable by everyone by default; with
  `Policy::listed_inputs_only` it too must be listed. A workload stream admission knows no owner
  for, such as one of a workload not yet created, is nobody's to read. A request from an
  operator is not held to this, and neither is a stop, which reads nothing. Anything else is
  rejected as `not_reader`, and the detail names the stream. For a change, the owner it is
  checked against is the workload's owner, not the requester. A creation refused only for what
  it reads still makes its requester the owner, so rebuilding the owners over history never
  leaves a running workload without one.

  Admission learns of workloads only from requests, so it takes the first requester of a workload
  an operator wrote directly for its owner, though the node then skips that spec (below). Each
  accepted decision therefore lists the inputs it allowed as the owner's (`owned_inputs`), and the
  node checks each against the workload's recorded spec before recording the decision: the
  workload must be recorded as that owner's, or have been created through admission before it
  recorded owners. Otherwise the node skips the spec for good, as it does a wrong module. Streams
  the policy shares and an operator's requests are not listed, so the node does not check them.
- **State:** the owners, a JSON map from workload id to principal, in 1 MiB snapshot chunks under
  the declared layout `felixd.admission.owners/1`.

The node holding admission's lease records each accepted decision on `sys.specs`, after checking
the module in `modules` has the hash and length the request gave and creating the workload's
streams. It skips, for good, an accepted spec that would give an owner to a workload that has
none and whose every spec an operator wrote directly, such as one run before admission: admission
learns of a workload only from requests, so it would take the first requester as its creator. A
skip record names a decision but recorded nothing, so it does not count as a spec admission wrote.
An operator still changes such a workload directly. A node runs a spec record written after admission's own only if it names an accepting
decision for exactly that spec.

## Allowing only some requesters

To let only certain principals ask, build a module whose `policy()` lists them, the way
`admission-strict` lowers the fuel limit. `admission-requesters` is such a module, listing
`p:alice` and `p:bob`:

```rust
use felixd_core::admission::Policy;

fn policy() -> Policy {
    Policy {
        requesters: &["p:alice", "p:bob"],
        ..Policy::default()
    }
}

include!("../../admission/src/component.rs");
```

The module also needs `felixd-core` and `wit-bindgen` as dependencies, like the crates beside it.

Names are matched exactly as the broker records them, which is the subject of the requester's
token. A request from anyone else is rejected as `not_permitted`, and the decision still records who
asked. A new deployment can start from this module. An existing deployment keeps the module it
has: a workload's module cannot change once it has written output, and admission's id is fixed, so
switching waits for module upgrades.

## Changing the policy

A policy change is a new module. Before switching, replay it over the recorded requests. Replaying
this 0.3 module over decisions a 0.2 admission wrote differs on every line, because those decisions
have no requester and the 0.3 module rejects them as `no_requester`:

```
felixd replay --id admission --diff --all --module <hash of the new module in modules>
```

It prints each request the new policy decides otherwise. `admission-strict` is such a module,
allowing no more than the default fuel per call; the tests use it. A module that keeps the owners
the same way reads admission's snapshots ([contract.md](../../docs/contract.md#snapshot-layouts)),
so a replay with it can start from one.

## Moving from the admission of 0.2

The admission of felixd 0.2 kept no state and declared no snapshot layout, so this one cannot
restore its snapshots. Switch with an upgrade from the start, which builds the owners over every
request before the input it names. `sys.intake` is never trimmed, so every workload admission ever
accepted gets the owner of its first accepted request, or of its first request refused only for
what it reads:

```
felixd run --id admission --input sys.intake --upgrade-at <an input ahead of the live one> \
  --from-start admission.wasm
```

Check it first with `felixd replay --id admission --diff --all --from-start --module <hash>`: it
lists each recorded change from someone other than the workload's first requester, which the new
module would refuse. Upgrade every node to this build first; the specs admission accepts from
then on need record level 7.

## Moving to the input rule

Admission decides requests, not workloads that already run. A spec accepted before this rule
keeps its decision, so a workload already reading another owner's stream goes on reading it
after the upgrade until someone stops it. What changes is every request from then on: a change
to such a workload, by its owner, is rejected as `not_reader` until it reads only what it may,
while a stop is still accepted from its owner or an operator.

1. Decide which streams are shared, and whether other streams must be listed too. List them in
   the module's `policy()`, the way `admission-requesters` lists requesters:

   ```rust
   fn policy() -> Policy {
       Policy {
           shared_inputs: &["wl.prices.out", "orders"],
           listed_inputs_only: true,
           ..Policy::default()
       }
   }
   ```

2. Build the module and put it on `modules`. Then list what it would refuse that the deployed
   module accepted:

   ```
   felixd replay --id admission --diff --all --module <hash of the new module in modules>
   ```

   The rule keeps the owners' snapshot layout, so the replay starts from admission's snapshots.
   From the admission of 0.2, which kept no owners, add `--from-start` and follow
   [Moving from the admission of 0.2](#moving-from-the-admission-of-02) instead: that upgrade
   brings in owners and this rule together.

3. For each workload whose latest accepted request is now refused, choose before the switch:
   stop it, have its owner submit it again reading only what it may, or list the stream it reads
   as shared. `felixd ps` names each workload's inputs and owner.

4. Upgrade admission:

   ```
   felixd run --id admission --input sys.intake --upgrade-at <an input ahead of the live one> \
     admission.wasm
   ```

5. Stop, through admission, any workload from step 3 you chose to stop and have not yet. A
   workload that keeps a refused input keeps running on its old decision; nothing stops it for
   you.

Upgrade every node first. Decisions gain `owned_inputs`, which a node of an older build ignores:
it would record a spec that reads a workload an operator wrote directly once its requester has
claimed that workload's id. To find such a spec afterwards, look in `felixd ps` for a workload
that reads another workload's stream, the policy does not share that stream, and the other
workload has another owner or none; stop it. Specs are unchanged and no record level is raised. A `felixd run` of
an older build shows the new rejection as reason code 0 rather than `not_reader`.

## Build

```
cargo build --release --target wasm32-unknown-unknown --package admission
wasm-tools component new target/wasm32-unknown-unknown/release/admission.wasm -o admission.wasm
```
