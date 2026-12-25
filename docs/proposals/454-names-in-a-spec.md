# Proposal: a workload's names, in its spec (#454)

Status: accepted, 2026-12-25. Nothing here is built yet. It builds on settings
(contract 0.5) and takes the next contract and record level after them. The
web calls of #455 and the requests with answers of #457 are written against
it.

## The problem

A spec says what a workload may touch in three places that don't meet:

- `inputs` holds stream names, and a step sees the stream's real name as
  `source.stream`. A module that reads two streams tells them apart by names
  that belong to one deployment.
- `effects.kinds` and `effects.credentials` are two flat lists. A workload
  that binds two hosts' worth of requests and two credentials may send either
  credential with either.
- A request's `target` is whatever the guest writes. Nothing in the spec says
  what a workload may act on, so neither admission nor a person reading the
  spec can.

The third matters most once a request can leave the cluster. A credential
bound for one web host could be sent to any other by a bug in the module, or
by whoever wrote it.

## Proposal

1. **`names` in the spec.** A map from a local name to one binding:

   ```json
   "names": {
     "in":     {"read": "orders", "from": "/app/receipts/in"},
     "model":  {"ask": {"kind": "felixd:http/fetch@0.1.0",
                        "target": "https://models.example/v1/",
                        "credential": "model-key"}},
     "clock":  {"ask": {"kind": "felixd:time/now@0.1.0"}}
   }
   ```

   A name has a setting's form: 1 to 64 characters of `a-z`, `0-9` and `-`.
   A spec has at most 64, and 32 KiB of them together. `from` is the path a
   person or a tool resolved, up to 255 bytes, kept for people. Nothing in
   felixd reads it.

   `read` binds an input stream. `ask` binds an effect kind, with the target
   and the credential the kind takes. There is no `write` in this version: a
   workload writes to its own output stream only, and the names it gives its
   outputs are labels on that stream.

2. **`inputs` stays, and has to agree.** The merge log numbers a workload's
   inputs by their place in `inputs`, and admission, the archive and older
   tools read that list. In a spec with `names`, each input has exactly one
   `read` name and each `read` name is an input. `effects.kinds` and
   `effects.credentials` are left out, since the `ask` names replace them.
   `effects.max_outstanding` stays as it is. A spec that says both is refused
   when it is decoded.

3. **The guest uses local names only.** Contract 0.6 changes three things:

   - An input record carries `name` in place of `source.stream`. The stream's
     real name is not given. An answer carries its request's id, as today.
   - An effect request is `{name, path, key, body}`. `kind`, `target` and
     `credential` are gone from it.
   - `configure` takes the workload's names, each with `read` or `ask`, beside
     its settings. A module that needs a name it wasn't given refuses there,
     so `felixd run` refuses the spec before it writes anything. A module with
     an optional name learns whether it has it.

4. **The host fills in the rest, and records what it filled in.** For a
   request the runtime looks the name up in the spec's binding, and writes the
   effect request record there is today: kind, credential, target, key and
   body. The executor, the services, `felixd check` and the merge log don't
   change. Replay looks the name up in the same binding and gets the same
   bytes.

5. **What lies under a target.** Some programs act on many things of one
   kind: a placement program on every VM, a client on every path of one web
   service. A bound target that ends in `/` covers what is below it, and the
   request's `path` says which. The target recorded is the two joined. A path
   is printable ASCII without spaces, does not begin with `/`, and has no
   empty, `.` or `..` segment, in plain or percent-encoded form, nor one that
   is `..` up to a `;`, where some servers cut a segment. It holds no
   `?`, `#` or `\`, and no percent-encoded `/`, `\` or `%`: a server that
   decodes before it splits would read `a%2f..%2f..` as a way out of the
   prefix. The joined target keeps today's limit of 255 bytes.
   A bound target without the final `/` is exact, and a request that gives it
   a path breaks the contract. `/` alone, an empty target that ends in `/`,
   and a bare scheme such as `https://` are refused in a spec, so "everything"
   can't be bound.

6. **A name the spec doesn't hold fails the step.** So does asking a `read`
   name or giving a path that breaks the rules above. Each is a breach of the
   contract, as an unbound kind is today: the workload fails with class poison
   and the reason names the local name. Every node and every replay fails at
   the same input.

7. **Rebinding.** An `Upgrade` may carry `names`, all of them, in force from
   its input on, exactly as it may carry settings. The module may be the one
   already running. `ask` names may change, come and go, with one limit that
   exists today: the first `ask` can't be added to a workload that had none,
   nor the last one dropped, since answers are merged into its input.

   `read` names may not change their streams in the first version. For a
   workload with several inputs or any `ask` it can be added later: inputs are
   numbered in the merge log, so an upgrade at merge offset N can add a stream
   at the end of the list and stop reading another. A workload with one input
   and no answers numbers its steps by that input's own offsets, which a
   second stream can't continue. It has to become a new workload.

   A rename that keeps the binding is a change of `names` like any other.

8. **Admission decides on the bindings.**

   - `read`: the rules for inputs, unchanged.
   - `ask`: the policy lists kind, target and credential together, where it
     lists kinds and credentials apart today. A target in the policy that ends
     in `/` covers what is below it. An operator may bind anything it lists.
     When grants are on the log (#394), the check is the requester's grant
     `effect.ask` on `<kind>:<target>` and `credential.use` on
     `credential:<name>` instead of the compiled list.
   - Two new refusals: `name_not_allowed`, with the local name, and the
     existing `effect_not_allowed` for a kind the policy doesn't have at all.

   Admission can't know what a credential is for. The service that resolves
   it does, so **a credential is kept with the targets it may be sent to**,
   and the service refuses any other with `error` before it resolves it. That
   is a rule for each service that takes credentials, starting with #455, and
   `felixd-service` gives them the check.

9. **On the command line.** `felixd run --names names.toml` reads the table
   above in TOML. `--input`, `--effect` and `--credential` stay for modules on
   older contracts and can't be combined with it. `felixd ps` lists a
   workload's names, each with what it is bound to and `from`.
   `felixd replay --what-if --names other.toml` shows which requests would
   have gone somewhere else.

## Older modules and specs

- A module on contract 0.5 or older can't be given names, and a module on 0.6
  can't run without them. `felixd run` and a node both refuse the mix, as they
  refuse settings for a module that takes none.
- A running workload moves over by an upgrade whose module is on 0.6 and which
  carries `names`. Its `read` names have to be the inputs it already has.
- A spec without `names` keeps its fields and its meaning for good. It is not
  rewritten, since a rewrite would change what recorded inputs ran under.
- A spec with `names` needs the next free record level, by the order of
  merging: 12 is settings, and the two pieces of the chunk store in flight
  take the ones after it.

## What it costs

- One more contract version, soon after 0.5. Putting names into 0.5 was the
  alternative. Settings are finished, four modules use them, and waiting would
  hold them back for something that only pays off with the first effect that
  leaves the cluster.
- The input list is in the spec twice, as `inputs` and as `read` names, with a
  check that they agree. Deriving one from the other would save the check and
  touch every reader of a spec.
- A module can't log or put in its output which stream a record came from. A
  view that needs it has the spec.
- Reading the spec shows every target. Targets are not secret, and a spec is
  readable by whoever may read `sys.specs`.

## Alternatives

- **Resolve names while the workload runs**, as Plan 9 does at `open`. Turned
  down in [design.md, Names and incarnations](../design.md#names-and-incarnations):
  a rebind would change what a program reads without a record of it.
- **Handles the guest gets from the host.** A component-model resource per
  binding reads well in the guest. A handle has to survive a snapshot and a
  restore into another module, so it ends up being a name.
- **Patterns such as `https://*.example`.** One line would cover more, and
  nobody could say what a workload reaches without knowing the zone. A prefix
  that ends at a `/` is the only pattern.
- **Record the local name in the request record too.** It would save views a
  lookup, at the price of a format that every reader has to learn. The spec in
  force at the record's input has it.

## Not in this proposal

- Incarnations of streams (#133). When Felix shows them, a `read` binding has
  a field for one.
- Which program answers an `ask` that names another workload: #457. It is a
  kind of its own, with the workload as its target.
- Limits per name, such as requests outstanding. One bound for the whole
  workload is enough until two names compete for it.

## Order of work

1. felixd-core: `names` in the spec and in an upgrade, their checks,
   `names_at(offset)`, and the level.
2. Contract 0.6 and the runtime: the lookup, `path`, the names in `configure`,
   and an example with one module run twice under different bindings.
3. `felixd run --names`, `ps`, `replay --what-if --names`, and admission's
   policy.
4. `felixd-service`: a credential's targets, with #455.

Tests that say it is done: one module run twice with one local name on
different streams and targets; a request for an unknown name fails at the same
input on two nodes and in replay; `replay --diff` across a rebinding uses each
input's own binding; a path with `..`, `%2e%2e`, `..%2f` or `%252e` never
reaches a service.
