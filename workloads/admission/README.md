# admission

Admission (#114). It is a felixd workload like any other, so its decisions are written exactly
once, fail over and replay. The policy is `felixd_core::admission`; this crate wraps it as a
[contract 0.3](../../docs/contract.md) component, which is what lets it see who asked. Its spec is the one spec not submitted through
it: `felixd init` writes it.

## What it does

- **Input:** `sys.intake`, where `felixd run` publishes requests: a workload id, the spec it
  asks for (state `running` or `stopped`), the module's length and the replication factor.
- **Requester:** the principal that published the request, as the broker authenticated and stored
  it. Admission reads it from the record's publisher, never from the payload, which anyone who can
  publish can fill with anything. It needs a broker that records publishers: `FELIX_RECORD_PUBLISHERS=true`
  on a single broker, or the `publisher_principal` fleet feature finalized in a cluster. Without
  that, every request is rejected as `no_requester`.
- **Output:** one decision per request under the name `out`, keyed by the workload id, accepting
  the spec or rejecting it with a reason code, and recording the requester. Formats are in
  [docs/records.md](../../docs/records.md#requests-and-decisions).
- **Policy:** the request has a recorded requester (a request with none is rejected as
  `no_requester`, so admission fails closed; an empty name counts as none), and the requester is on the policy's list when it has
  one (`Policy::requesters`, empty by default, so any recorded requester; another is rejected as
  `not_permitted`). The id is valid and not a system workload's (`admission`, `scheduler`), whose specs
  only an operator writes; the inputs are 1 to 64 different streams, none of them a `sys.` stream
  or one of admission's own; the output stream is `wl.<id>.out`; the
  state is `running` or `stopped`; snapshot settings are at least 1; fuel per call is at most ten
  times the default, memory at most 1 GiB, snapshot fuel at most ten times the default, the module
  at most 64 MiB and the replication factor 1 to 7. A decision reads nothing but its request and
  its publisher, so the same requests always get the same decisions, live and on replay.
- **Inputs:** the agent reads every input with the node's own grant on the whole namespace, not
  the requester's, and this build records no owners, so admission cannot tell whose a workload
  is. A spec may read its own workload streams; any other workload's stream (`wl.<id>.<kind>`,
  any name under `wl.`) only when the policy lists it in `Policy::shared_inputs`, a pipeline of
  one requester's workloads included. Any other stream is readable by default; with
  `Policy::listed_inputs_only` it too must be listed. A stop reads nothing and is never refused
  for its inputs. Anything else is rejected as `not_reader` (code 12, as in later builds), and the
  detail names the stream.
- **State:** none. A snapshot is empty.

The node holding admission's lease records each accepted decision on `sys.specs`, after checking
the module in `modules` has the hash and length the request gave and creating the workload's
streams. A node runs a spec record written after admission's own only if it names an accepting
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
asked. A new deployment can start from this module. An existing deployment switches to it with an
upgrade, as [Changing the policy](#changing-the-policy) says.

## Changing the policy

A policy change is a new module. Before switching, replay it over the recorded requests. Replaying
this 0.3 module over decisions a 0.2 admission wrote differs on every line, because those decisions
have no requester and the 0.3 module rejects them as `no_requester`:

```
felixd replay --id admission --diff --all --module <hash of the new module in modules>
```

It prints each request the new policy decides otherwise. `admission-strict` is such a module,
allowing no more than the default fuel per call; the tests use it. Admission keeps no state, so its
snapshots are empty, and it says so by declaring the layout `felixd.stateless` (see
[contract.md](../../docs/contract.md#snapshot-layouts)). A module that declares it takes over from
any module, so an upgrade can switch admission's module, including from admission as 0.1.1
shipped it, which declared no layout:

```
felixd run --id admission --input sys.intake --upgrade-at <an input ahead of the live one> \
  admission.wasm
```

`felixd run` refuses an upgrade to a module that declares no layout, so a policy of your own needs
the declaration too; the crates here get it from `component.rs`.

## Moving to the input rule

Admission decides requests, not workloads that already run. A spec accepted before this rule
keeps its decision, so a workload already reading another workload's stream goes on reading it
after the upgrade. What changes is every request from then on: a change to such a workload is
rejected as `not_reader` unless the stream is listed, while a stop is still accepted.

That includes pipelines. A downstream workload reading `wl.<upstream>.out` is refused even when
one requester runs both, because this build cannot tell that they share a requester. List each
such stream as shared, or move to the 0.2 line, whose admission records owners and lets one
owner's workloads read each other.

1. List the streams workloads may share, and whether other streams must be listed too:

   ```rust
   fn policy() -> Policy {
       Policy {
           shared_inputs: &["wl.prices.out"],
           listed_inputs_only: false,
           ..Policy::default()
       }
   }
   ```

2. Build the module, put it on `modules`, and list what it would refuse that the deployed module
   accepted:

   ```
   felixd replay --id admission --diff --all --module <hash of the new module in modules>
   ```

3. For each workload whose latest accepted request is now refused, choose before the switch: list
   the stream it reads as shared, or stop it.

4. Upgrade every node to this build, which lets a module that keeps no state take over from one
   that declares no layout, then upgrade admission with `felixd run --id admission --input
   sys.intake --upgrade-at <an input ahead of the live one> admission.wasm`. Requests from that
   input on are decided by the new module.

5. Stop any workload from step 3 you chose to stop. A workload that keeps a refused input keeps
   running on its old decision until it is stopped.

The spec and decision formats are unchanged. A `felixd run` of an older build shows the new
rejection as reason code 0 rather than `not_reader`.

## Build

```
cargo build --release --target wasm32-unknown-unknown --package admission
wasm-tools component new target/wasm32-unknown-unknown/release/admission.wasm -o admission.wasm
```
