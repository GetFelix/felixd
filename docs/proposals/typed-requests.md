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
   {"format": 2, "type": "ninelives:vm/create@1", "key": "vm/7f3c", "body": {...}}
   ```

   `type` is `publisher:resource/action@major`. `key` is the resource the
   request is about, unique within the type's resource. `body` is the type's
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
   and, when they change, appends them to a new stream, `sys.grants`, with the
   tenant and namespace, split over records as a large revocation is.
   Admission reads `sys.intake`, `sys.revocations` and `sys.grants`, and keeps
   the latest grants in its state. A typed request is accepted only if its
   requester, or a role it reaches, holds the type's grant on
   `{resource}:{tenant}/{namespace}/{key}`, matched as Felix matches
   (Casbin's `keyMatch2`). A grant held through a group counts as held, since
   admission cannot tell who is in it.

4. **The decision.** An accepted typed request is a decision like a
   workload's, with the type, the key and the body. A system program for the
   type (`vm-placement` for VMs) reads accepted decisions from
   `wl.admission.out` and writes desired state; admission writes nothing
   else. A rejection names its reason: `unknown_type`, `no_grant` or the
   rule's own reason with detail for people.

5. **#394 slice 3 on the same grants.** With grants in admission's state, a
   revocation is checked against them: each running workload of the
   revoked principal (every owner for `*`) whose inputs it may no longer read
   gets a `stopped` decision, which the projector records as the spec with
   state `Stopped`. A request stamped before the principal's cutoff and
   decided after it gets the same check. Nodes let go of any stopped spec in
   `workloads`, so older nodes stop it too and no record level is needed.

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

- **A stream per request type, guarded by Felix's `stream.publish`.** Felix
  enforces the grant itself, with no copy. But one grant per action means a
  stream per action, admission's inputs grow with every plugin, and a request
  published before a revocation is still decided after it.
- **Grants listed in the admission module's policy.** Deterministic and
  simple, but every change of who may create a VM rebuilds and upgrades
  admission.

## Slices

1. felixd: `sys.grants` and the copier's poll, beside the revocation copier.
2. felixd-core: the typed request, the rule table, grant matching, and
   admission reading three streams; `unknown_type` and `no_grant`.
3. felixd-core and agent: the `stopped` outcome and its projection (#394
   slice 3).
4. ninelives: the admission module with rule sets for VMs, machines, library
   entries and apps, agreed with the threads building each.
