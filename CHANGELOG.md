# Changelog

## Unreleased

## 0.2.0-preview.8 - 2026-12-31

A maintenance preview on Felix 0.8.1 that improves live progress visibility and startup resilience for node agents. Record formats, workload contracts, and worker frame protocol (version 6) are unchanged from `0.2.0-preview.7`.

### Added
- Lease renewal heartbeats now carry the live `step` offset processed by the holding agent (`LeaseValue.step`), allowing readers (`felixd ps`, Mission Control) to compute observed input lag directly from active lease heartbeats even when a workload produces no outputs (#503).

### Fixed
- `felixd agent` now retries its initial broker connection for up to 15 seconds with backoff on startup instead of exiting immediately when the broker is still coming up (#504).
- Tolerated brief lease-renewal gaps in `abi` hold-window integration tests (#501) and added curl retries when downloading `tla2tools.jar` in `scripts/check_tla.sh`.

## 0.2.0-preview.7 - 2026-12-29

A preview on Felix 0.8.1, in which one admission can decide workloads for several namespaces
(NineLives' decision 0036), with grants to run and to operate a workload; a workload can call
another and wait for its answer, read any named output of another workload, start from another's
state, change at its next input, and be removed once stopped (`felixd rm`); a node performs kinds
whose service says which it has now; and the Rust SDK (`felixd-sdk`) adds durable per-key timers,
typed workload-to-workload calls, state versioning/migration, eager restore validation, and
bounded module compilation on workload contract 0.8. This build reads records up to level 23, and
its agent and workers speak frame protocol 6, so a node's agent and workers are upgraded together.
To upgrade from preview.6: first run `felixd init` of this version again on each namespace, before
any node of this version starts, so lease tokens can carry a workload's calls stream; then upgrade
every node; then upgrade admission's module, with
`--set copiers=<its copiers> --set namespace=<its namespace>` as `felixd init` prints, at its next
input with `felixd run admission --upgrade-at next`. Nothing else changes for a namespace whose
admission lists no other namespaces.

### Added
- `felixd-sdk` adds durable per-key timers (`Ctx::sleep_until`, `Ctx::sleep`) multiplexed onto the workload's single `#456` alarm, typed workload-to-workload calls (`Ctx::call_workload`, `Ctx::call_workload_with`, `CallError`) under `#457`, and full `Harness` support for advancing time, firing alarms and delivering out-of-order responses (#458, #496).
- Workload contract 0.8 (`wit/0.8/workload.wit`, record level 23) adds `step-offset` to `input` so guests can match out-of-order alarm firings and concurrent workload-to-workload call responses by `(input-offset, index)` (#458, #496).
- Added SDK snapshot state layout versioning (`Service::STATE_VERSION`, `Service::migrate`) and eager validation of in-flight and queued calls during `Workload::restore` so incompatible handler changes fail immediately on restore (#458, #498).
- Bounded Wasmtime module compilation with a 30-second wall-clock deadline in both the worker and agent pool, and added a `MAX_MODULE_BYTES` pre-check in `Runtime::compile` before parsing or compilation (#381, #498).
- Exposed pending workload alarm deadlines from the latest snapshot in `felixd ps` text output and added `felixd ps --json` (#456, #498).
- Added `WorkloadState::Removed` (record level 22) and `felixd rm <id>` (alias `felixd remove`) to remove stopped workloads from the `workloads` cache while recording a tombstone on `sys.specs` and keeping ownership in admission so another user cannot hijack the workload ID (#497).
- A workload can read any named output of another one: a spec's `reads_output` (`felixd run --read-output <stream>=<name>`) says which, and without it the workload reads `out` as before. So `threshold`'s `alert`, `summary`'s `summary` and each of `route`'s outputs can feed another workload. Fixed like the inputs once the workload has output. Needs record level 21 on every node and in admission's module (#495).
- An admission whose policy lists other namespaces (`Policy::namespaces`) decides workloads for them too, as NineLives' decision 0036 has one admission decide for a cluster: a workload request may name its `namespace`, one that names none runs in `Policy::unnamed` or admission's own, and the decision names the namespace (record level 20). Owners, inputs and `workload_grant` go by that namespace; the grant's key is `<namespace>_<id>`. A node runs such a spec only in that namespace. felixd's own policy lists none, so nothing changes for it.
- Nodes and `felixd run` take `--admission-namespace` (`FELIXD_ADMISSION_NAMESPACE`), the namespace whose admission decides theirs: a node there runs a spec only if that decision accepted exactly it for this namespace, and `felixd run` asks that admission. The node that holds admission takes `--admission-for` (`FELIXD_ADMISSION_FOR`), the other namespaces whose specs its projector records, each record naming `admitted_in`. `felixd init --admission-for <namespace>` makes each such namespace's caches, `sys.specs` and `sys.facts`, which the projector needs before it records anything.
- One admission for several namespaces (NineLives' decision 0036): `felixd init --admission-for <ns>` on admission's namespace gives each listed namespace its caches, streams, chunk secret, driver caches and its roles' rules, admission's role what it needs there, and the listed namespace's nodes the right to read admission's decisions. Every `felixd run` names its namespace, and admission takes its own from the new `namespace` setting, which `felixd init` writes; upgrading admission's module, give it `--set namespace=<its namespace>`. In a listed namespace a stream that is no workload's is read by whoever may read it there by the tenant's rules.
- `felixd agent --executor-services-of PREFIX=SOCKET` names a family of kinds whose service says which it performs now, and again when that changes, such as one kind per VM on the machine (#382). The node performs those kinds, a workload whose kind appears is claimed and one whose kind goes is let go, and a request of a kind the node no longer performs waits for the next holder rather than being answered that no executor performs it. A service that restarts keeps its list for 10 s. `felixd-service`'s `Target::kinds` serves the list, and admission's policy allows a family with a kind ending in `*`.
- Calls with answers (#457, first part): a spec's `answers` (`felixd run --answers-keep-s`, record level 17) has its holder keep the workload's `answer` outputs in cache `views` for that long, under the caller the broker recorded and the call's id, and `felixd call` publishes a call, waits for its answer and asks again with the same id. The call and answer formats are in `felixd_core::calls`.
- One workload calls another (#457): a name bound to `felixd:workload/call@0.1.0` and a workload's id asks it, the callee's holder copies the call to the callee's new calls stream, `wl.<id>.calls`, merged into its input after its responses, and the asker's executor gives the asker the callee's answer, waiting beside its other requests. Past `by` with no answer the asker is told `timeout` when no copy can still be taken up and none was trimmed away, `error` 35 when the answer is there and can't be read, and `unknown` otherwise; a callee that can't be read holds up no other request, and an asker whose output can't be read no other asker. The new workload contract 0.7, 0.6 with a `call` input, gives such a call with the asker's id; a module below 0.7 passes it over, and one on 0.7 needs record level 17. Admission lets a workload call its owner's own workloads, or one whose calls stream the policy lists as shared. Needs record level 17. Run `felixd init` again before the first node of this version starts: a lease token now asks for the calls stream of every workload, and a role without that grant gets tokens without it, so a workload that takes calls gets none (its holder logs that copying calls failed, less and less often) and its callers are answered `unknown`; workloads that take no calls run as before.
- `felixd-sdk` takes calls with a head (#457): each is answered under its caller's key with `answered`, `refused` or `unknown` (`Refused::unknown`), the ids it took up are kept until the call has ended and its `by` is a minute past, so the same call again starts nothing, late or not, and the same id with other contents is refused as `id_reused`, and a new call that comes late is answered `expired`. Calls are judged by the latest append time read, since a workload with two inputs reads records whose own times can go back (#458).
- `felixd-sdk`, the first slice of the Rust SDK (#458): a workload written as things kept by key, each with its own state and one call at a time, its state in 1,024 groups so a snapshot writes only the groups that changed, and a test harness that restores every step into a new instance and fails when the two differ. `workloads/accounts` is its example.
- A call written with `felixd-sdk` can ask for effects and wait for their answers (#458): it is run again from the state it began with each time an answer comes, a run that asks for something else poisons the workload, and calls to a thing that is in a call wait their turn. The harness answers requests by hand or with a function. `workloads/accounts` waits for the time on each change.
- A workload can start from another's state (#480): `felixd seed <id> --at <step>` takes the state of workload `id` after a step of its input or merge log, as `felixd replay --to` rebuilds it, keeps its chunks in cache `chunks` under the namespace's keyed addresses, and prints the `start_from` a spec names it by; `felixd run --start-from <id>@<step>` takes one and submits a new workload that starts from it. The copy runs the module the source ran at that step, with its own settings, names and inputs, and none of the source's credentials. A holder, `check` and `replay` start the copy from the seed, so it needs nothing of the source afterwards, and `felixd gc --modules` keeps a seed while a spec names it. The requests the source was waiting on at that step are answered `unknown` in the copy, once, and never performed by it, whether an operator ran it or admission accepted it; a copy's own requests are asked at epochs above theirs. Admission refuses `start_from` unless its policy names the requester in `seeders`. A trial on another module from a copy's start restores the seed where that module reads its layout and is refused otherwise. Needs record level 18 on every node and in admission's module, and the chunk secret `felixd init` makes.
- Admission's `copiers` (and `felixd init --copier`) may name a role, `role:<name>`: every principal that admission's latest copy of the tenant's rules assigns that role by name is a copier too, so a machine that joins again under a new principal copies without a change to admission's settings once a copy naming it is in. A group's members still don't count, and the first copy comes from a principal named directly.
- An admission policy can name a grant that makes whoever holds it on a workload one of its operators (`Policy::operator_grant`): it may change or stop that workload whoever owns it, as a listed operator may, so a second operator can manage the workloads the first one started without a new module. It is held as a typed request's grant is, `stream.publish` on `ask.<grant>=<namespace>_<workload id>` in the system namespace, by the principal or a role it is assigned and not through an IdP group, and may be written on some workloads only. Unlike a listed operator, its holder's own workloads read nothing more. `None`, the default, keeps the list alone.
- `felixd run --upgrade-at next` changes a workload's module, settings or names at the next input it steps, so nobody has to guess one that has not run yet. The node running the workload stops there, tries the change on the state it has, and the upgrade is written at that input. If the module refuses, or cannot restore the state, nothing changes and the run prints the module's own words. `--withdraw-upgrade` takes back a change whose run died before it was settled. Needs record level 19.
- An admission policy can set `workload_grant`, a grant a requester needs on a workload's id, asked for as a typed request's grant is (`ask.<grant>=<namespace>_<id>`), before admission accepts the workload, alone or as an item of a typed request. felixd's own policy sets none, so nothing changes for it. It is for a namespace where only some may run code, such as one whose nodes are a cluster's core machines.

### Changed
- The worker frame protocol is version 6, carrying each step's `step_offset` in `Call::Step` for workload contract 0.8 (#458, #496), and the workload that asked for calls copied to the calls stream (#457). Agent and workers of one build always match.

### Fixed
- An owner can stop a workload that an operator upgraded or skipped an input of (#483). Admission no longer refuses a stop whose spec carries upgrades or skips, since leaving them out would lose what the workload's history ran under; the projector records the stop only if they are the workload's own, and otherwise skips it, which the requester is told. A request that runs a workload still can't name either.
- A workload whose stream has a stretch of offsets with no record starts again within seconds. Felix leaves such a stretch, of over a million offsets, when it forms a shard again after a power cut, and an agent looking for the last claim walked it 16 offsets at a time, for hours and without a word in the log. A driver opening its action log walked it 256 at a time, and a workload's view went over it 256 at a time as well, with a write to its cursor each time, so its readers got nothing new for hours.

## 0.2.0-preview.6 - 2026-12-25

A preview on Felix 0.8.1, in which admission decides typed requests, such as those for a VM, a
network or a whole app, by the requester's grants in the tenant's rules, and stops workloads whose
owner lost the right to read an input; controllers that are workloads read those decisions and
reach drivers through their views; a workload can set an alarm; archived snapshots share their
chunks; and people who submit workloads can read every stored module of the namespace. Upgrade
every node first, then admission's module, as workloads/admission/README.md says, with
`--set copiers=<admission's principal>` on that upgrade, so that it takes the tenant's rules and
revocations. Then run `felixd init` again on each namespace: for `sys.grants`, the nodes' right to
write `chunks`, the submitter role's read on `modules`, and each plugin's stream `obs.<plugin>`
with `--grant-driver`; it says so if admission still has no copiers. This build reads records up
to level 16: upgrade every node before a spec binds the alarm. Drivers publish on `obs.<plugin>`
and no longer on `obs.<host>.<plugin>`, so upgrade them with whatever reads their events.

### Added
- A revocation that takes away a grant a running workload's owner needs to read one of its inputs stops the workload (#394): admission decides `stopped` for it, and the projector records its spec with state `stopped`. A revocation is checked against the grants it carries, read after Felix's feed row, so a grant taken away just before it counts as gone. A request appended before its requester's revocation and decided after it gets the same check. A stop isn't a ban: a request after the cutoff is decided as any other. This takes effect once admission's setting `copiers` names who copies them: `felixd init` sets it on a new namespace, and an upgrade of admission's module with `--set` on one from before.
- A workload can set one alarm with an effect request of kind `felixd:time/alarm@0.1.0`, whose body is the time as 8 bytes, and is answered `ok` with the time once it is due (#456). Asking again replaces it and an empty body clears it; a firing that crosses the step replacing its alarm is passed over. The alarm is part of the step's fold and of snapshots, fires once through a takeover, never holds `.out` and needs record level 16. `specs/FelixdAlarm.tla` models it.
- With the namespace's chunk secret, and every node that is up at record level 15, an archived snapshot keeps its chunks in the `chunks` cache under keyed addresses, so the archive holds only manifests, renderings and stamps and a chunk two archived snapshots share is stored once; `felixd gc --modules` keeps what an archive names (#77). Nodes now also write `chunks`: run `felixd init` again. Until then a node says so in a warning and copies the chunks onto the archive as before.
- An admission policy can list `wl.admission.out` in `shared_inputs`, so that a controller that is a workload reads admission's decisions and acts on the typed requests it accepted. Without that no workload reads them, as before, and admission's other streams stay unreadable.
- A driver can read its desired entries from a controller's view: `felixd init --grant-driver <plugin>=<controller>[/<view>]` grants the plugin's keys of workload `<controller>`'s view (`desired` unless named) and its output stream, and `felixd_driver::desired::Place::View` reads there. The version is the output's offset, so it survives a recreated cache; a deleted key is an entry that says so and is acted on at once; no entry means the view is behind and the driver waits. Every entry is read through the output record it names, and one the record doesn't bear out is waited on, never acted on, since any node can write cache `views` and only the controller's holder its stream. A delete carries its version, so an old one is refused before a step that can't be undone. Don't trim a controller's output stream past what its view names. This is how a controller that is a workload, such as NineLives' VM placement, reaches its drivers.
- Admission decides typed requests on `sys.intake` (format 2, such as `ninelives:vm/create@1`), by a rule per type built into the admission module and the requester's grant on the request's object in the tenant's rules that a trusted copier put on `sys.intake`. felixd's own admission has no types and refuses each as `unknown_type`. A grant given to an IdP group gives a typed request nothing, since admission can't tell who is in the group; the refusal says to assign the person or a role. New rejection reasons: `unknown_type` (14), `no_grant` (15) and `refused` (16). Upgrade nodes before admission's module: an older projector stops at a `granted` decision.

  `felixd init` gives admission four times a workload's default fuel a step, since a revocation of everyone re-checks every running workload: 1,000 workloads and 5,000 rules take under a quarter of it.
- Admission's module is on workload contract 0.5 and takes the setting `copiers`: the principals whose copies of the tenant's rules and revocations it takes from `sys.intake`. The node holding admission's lease hands each revocation to `sys.intake` before its own stream, and each copy of the rules after `sys.grants`, marked with where it landed there; admission keeps a copy only from later on `sys.grants` than the one it has, so a holder that lost its lease can't put older rules back. Copies and revocations go in records of at most 64 KiB, and `felixd init` names the copiers, from `--copier` or the principals assigned to admission's role. A type's grant is written in Felix as `stream.publish` on `<namespace>.sys/ask.<grant>=<key>`, such as `ask.vm.create=.*` for every key; in that pattern `web-.*` is every key starting `web-`, and `web-*` is not.
- The node holding admission's lease copies the tenant's Felix rules to a new stream, `sys.grants`, whenever they change, so admission can decide what a requester may do from the log. Run `felixd init` again on a namespace set up before this, to create the stream and give admission's role its rights.
- A type's rule in an admission module can accept a typed request with items, such as an app's workloads and VMs: each is decided by its own type's rule and grant, all or none, with a decision of its own after the request's. A rule can ask for grants on what else a request names (`network.attach` on a VM's network), and a request can say which decision its person was looking at (`if`), to be refused as `changed_since` when someone else changed the key since. A rule's refusal has a `word` for programs, such as `exists`, beside the `detail` for people.

### Changed
- The submitter role reads cache `modules`, so a tool that starts a workload from a module already in the cluster, such as NineLives' `fx library start`, can see that the module is there and its length without the viewer role (#468). A submitter reads the specs too, which name each module's hash, so it can read the module of every workload in the namespace. It still reads no `chunks`, where archived states are. Run `felixd init` again on a namespace set up before this.
- Drivers publish their events on one stream per plugin, `obs.<plugin>`, with their own principal, in place of `obs.<host>.<plugin>` through the host claim's token. A controller is a workload whose inputs can't change once it has output, so it reads the plugin's stream from the start and machines that join later reach it; it checks each event's recorded publisher against the host the event names. `felixd init --grant-driver` makes the stream and grants publish on it; run it again on a namespace set up before this. In `felixd-driver`, `observed::events` takes the plugin alone, `FelixEvents::of` replaces `FelixEvents::under`, `desired::Source::get` returns `Found`, `Desired::Deleted` carries its version, and `desired::Felix` has a `place`.

## 0.2.0-preview.5 - 2026-12-25

A preview on Felix 0.8.1, with names a workload goes by, bound in its spec to the streams it
reads and the targets and credentials of the effects it asks for; `felixd-http`, an executor
service for web calls, and an `alert` example that posts to a webhook through it; and five more
library workloads, shipped with the first four in each release. `felixd-http` is not in the
release archives: build it with `cargo build --release -p felixd-http`. Upgrade every node
first, then admission's module, as workloads/admission/README.md says. This build reads records
up to level 14: upgrade every node and admission's module before a spec binds names. Nothing
new needs `felixd init` again.

### Added
- A workload can go by names of its own (#454): `felixd run --names names.json` binds each name a module uses to a stream it reads, or to an effect with its target and its credential, and the module is told only the names. So one module runs against a test service and the real one, and a credential is sent nowhere but to the target it is bound with. A target that ends in `/` covers what lies below it, and a request's path says which; a path that leaves it, or a name the spec does not have, fails the workload at the same input on every node. For modules on the new workload contract 0.6, which need them; 0.2 to 0.5 run as before. They change at an input as settings do (`--upgrade-at N --names other.json`), `felixd ps` lists them, and `felixd replay --what-if --names other.json` lists which requests would have gone somewhere else. Admission's policy lists the kinds, targets and credentials a name may be bound to together (`Policy::asks`). Needs record level 14 on every node and in admission's module.
- `felixd-http`, an executor service that performs `felixd:http/get@0.1.0` and `felixd:http/fetch@0.1.0` for a node's agent: credentials sent only to their targets and tenants over TLS, every resolved address checked before it is called, no redirects or proxies, bounded calls and answers, and a `get` performed again after a lost service or holder (#455).
- `felixd-http`'s `slow` gives some targets a longer time limit than `limits.call_ms`, up to ten minutes, for a model that answers at length (#455, NineLives #552), and `felixd agent --executor-service-finish-ms` waits that long for a service's reply past a call's start deadline. Above its default each call tells the service when the agent stops waiting, so the service answers before then; only a service built with `felixd-service` from this release on reads it.
- The `alert` example workload posts each record it reads to a webhook through `felixd-http`'s `felixd:http/fetch`, with the input's place as the post's key, and writes down under `sent`, `failed` or `unknown` what came of each post (#455). `docs/operating.md` has it under "Posting an alert".
- `join`, a workload that is used as it is, with settings: it adds to each record what a slower stream, such as a product list, last said of the same thing (#454).
- Four more workloads that are used as they are, with settings: `dedupe` (a record once, and not the ones like it for a while), `changes` (a record when its value differs from the last one of its key), `mask` (fields taken out, or replaced by a digest) and `validate` (records of a given JSON Schema, the rest rejected with the reason). Releases ship them with the first four.

## 0.2.0-preview.4 - 2026-12-25

A preview on Felix 0.8.1, with workload settings and four library workloads that use them,
shipped in each release with their hashes in the signed `SHA256SUMS`; a workload's own input
stream; the name service reading its own requests as a system workload; keyed chunk addresses
for large modules and `felixd gc --modules`; snapshots archived past `--keep-snapshots`; and a
viewer role. Upgrade every node first, then admission's module, as workloads/admission/README.md
says. This build reads records up to level 13: upgrade every node before a spec uses settings,
archives snapshots, or names a module stored with keyed chunks. Run `felixd init` again on each
namespace, for the archive in lease tokens, the chunk secret, the viewer role and
`sys.names.in`.

### Added
- `felixd init` writes a viewer role, `role:felixd.<namespace>.viewer`, that reads every stream and every cache but the chunk secret and writes nothing, for `ps`, `check`, `replay` and `at`; `init` binds no principal to it (#452).
- `names`, a NineLives namespace's name service, is a system workload: an operator runs it with `felixd run`, it may read its own requests on `sys.names.in` (created by `felixd run`, published to by the submitter role) and no other system stream, nothing else may read that stream, and nodes with `--claims system` claim it. Rerun `felixd init` to give submitters the publish grant (#465).
  A workload of your own named `names` can't be changed through admission after this, since the id is now a system one: run it under another id first.
- `felixd at --to` a time whose inputs Felix has deleted reads the latest archived snapshot whose last input was appended before it, by the time the archive records beside each snapshot, and says that later inputs may be missing (#76).
- `felixd at` reads the newer of the latest snapshot on the snapshot stream and the latest on the archive, so a past state stays readable after `--keep-snapshots` has trimmed it, and says which stream it read (#76).
- `felixd replay` restores the nearest snapshot on the snapshot stream or the archive, so a replay to a past input can start from an archived snapshot after `--keep-snapshots` has trimmed the snapshot stream (#76).
- `felixd run --archive-every N` copies every Nth snapshot whole to the workload's archive stream, `wl.<id>.arch`, where it outlives `--keep-snapshots` for reading past states; `--keep-archive K` keeps the archived snapshots of the newest K inputs. Each archived snapshot records when its last input was appended. Best effort: a copy that fails is a warning. Needs record level 11 on every node, and `felixd init` again so lease tokens cover the archive (#76).
- `felixd gc --modules` deletes what the `modules` cache holds that no workload's spec names, nor any request still waiting in `sys.intake`, once it has been found unnamed and unchanged for `--grace-secs` (an hour by default); `--dry-run` writes nothing (#77).
- With the chunk secret `felixd init` now makes, a module over 8 MiB keeps its chunks in the `chunks` cache under HMAC-SHA256 addresses keyed per namespace, and its spec needs record level 13; `felixd gc --modules` collects that cache too (#77). Run `felixd init` again to make the secret on a namespace from before, and upgrade admission before running such a module.
- `felixd_driver::reconcile::settle_others` settles the open intents on a host's action log for resources the host runs no loop for, such as a VM that moved away, by the plugin's probe, so a checkpoint can pass them.
- Releases ship the library workloads as `threshold.wasm`, `summary.wasm`, `latest.wasm` and
  `route.wasm`, built reproducibly and listed in the signed `SHA256SUMS`, so each can be named
  by its sha256.
- Four workloads that are used as they are, with settings: `threshold` (an alert when a number stays past a limit, and when it is back), `summary` (count, mean, least and most per key and stretch of time), `latest` (the newest record of each key) and `route` (each record to an output named for one field's value).
- A workload that reads `wl.<id>.in`, its own input stream, gets it made with its other streams, by `felixd run` or by admission's projector. No other input is made, so a request reaches no other owner's.
- A workload can take settings: `felixd run --set name=value` puts them in its spec, and a module on the new workload contract 0.5 is given them once per instance, before anything else, so one module serves many workloads. `felixd run` refuses settings the module refuses, with its reason, before it writes anything. They change at an input like a module does, on every node and in every replay: `--upgrade-at N --set name=value`, with no module file needed, `--unset name`, and `--rollback-at` returns to the ones before. `felixd replay --set` runs the recorded inputs under other settings, so `--what-if --set above=85` lists what another limit would have done. Needs record level 12 on every node and in admission's module.

### Changed
- A module on workload contract 0.4 that binds effects is recorded at record level 10 through admission too: the CLI asks for the level in the request, and admission keeps a requested level above what the spec's fields need. Needs admission's module from this build (#382).
- felixd-driver asks for `felix-client` 0.8.0, not 0.8.0-preview.4, like the rest of the workspace.
- `felixd run --upgrade-at` with the module already running now says it runs it "with these settings"; `felixd_agent::submit::rollback_module` is `rolled_back` and returns the settings too.

### Fixed
- An effect whose result is too large for one response record, as a misbehaving service can return, is answered `error` 3 instead, so the workload's effects no longer stop at it (#446).
- felixd-driver keeps an intent open when its probe, or its step, gets no answer from the target, and takes no other step for that resource until a later probe answers, so an action is not taken twice under a new key after a restart (#448).

### Documentation
- The accepted design for the content-addressed chunk store of #77: collecting module chunks no manifest names by marking from live specs, keyed addresses per tenant in a `chunks` cache, archived snapshots naming their chunks there, and runtimes per ABI after that ([docs/design.md](docs/design.md#content-addressed-storage)).

## 0.2.0-preview.3 - 2026-12-24

A preview on Felix 0.8.1, with admission checking what a workload may read and taking
ownership only from recorded decisions, Wasm workloads in sandboxed worker processes, cache
views of a workload's latest outputs, effects through local executor services, and the
`felixd-driver` runtime. Upgrade every node first, then admission's module, as the Security
entries and workloads/admission/README.md say. This build reads records up to level 10:
upgrade every node before a spec uses `view`, or a module on contract 0.4 binds effects.

### Security
- With `--workers on`, two workloads share a worker process only when they have the same
  owner, or are the same workload when they have none, and the same module, effect kinds,
  credential names and inputs. The worker holds no broker token, key or connection to Felix,
  so a module that escapes Wasm finds none of the node's credentials in its process. It runs
  as the agent's user, inside the sandbox below.
  `felixd_workers` reports how many worker processes a node runs (#379).
- On Linux each worker puts itself in a sandbox before it reads anything from the agent:
  `no_new_privs`, a Landlock ruleset that grants no filesystem or network right, and a
  seccomp filter that kills it on any system call outside a short list. `--workers
  required` refuses to start, and refuses any worker, without all three; `on` logs what
  is missing. The agent makes itself undumpable once it runs workers (#379).
- A worker's step answer is refused while it is read once its records would take more
  than one write, and a refused module's list of names is cut to 1,024, in process too, so
  a frame cannot make the agent hold far more than its own size. The step check also
  applies the one-write bound (#402).
- Admission checks what a workload may read. A spec that reads another principal's workload
  stream (`wl.<id>.*`) is rejected as `not_reader` (code 12) unless the policy lists the stream in
  `Policy::shared_inputs`, and with `Policy::listed_inputs_only` every other input must be listed
  too. The agent reads inputs with the node's grant on the whole namespace, so before this any
  requester could have a workload read any stream in it. Specs accepted before the upgrade keep
  running; workloads/admission/README.md says how to find and stop them.
- A node records an accepted spec that reads another workload's streams as its owner's only if
  that workload is recorded as the same owner's, so claiming the id of a workload an operator
  wrote directly does not open its streams. Decisions list those inputs as `owned_inputs`;
  upgrade every node before admission's module.

### Added
- `felixd agent --claims labelled` keeps a node for one tenant: it claims only workloads whose spec lists every `--label` the node has, so a worker labelled `trust=tenant-a` runs that tenant's workloads placed with `--on trust=tenant-a` and nothing else, system workloads included. The scheduler gives it no other workload, and `felixd ps` shows `(labelled)` after its id and says when a workload has no node up that would claim it (ninelives#348).
- `felixd check` and `felixd replay` take `--workers off|on|required` (`FELIXD_WORKERS`),
  and with workers run each module they replay in a sandboxed worker process as an agent
  does, so a module replayed on a machine that holds an operator token cannot reach it. The
  reports are the same in both modes (#379).
- With `--workers on`, a worker that crashes, stops answering or breaks the protocol is
  killed and replaced, after a wait that doubles from 100 ms to 10 s while workers keep
  failing. A call past its deadline (4 × its fuel × `--worker-ns-per-fuel`, 25 ns by
  default, and at least 5 s; 120 s for a compile) counts as a hang. The holder resumes
  the workload in place after a crash or a hang. A step that takes its worker down twice
  in a row is handled as a host trap, three hangs in a row without progress release the
  workload as degraded, and an answer that breaks the protocol stops the workload for an
  operator with the new reason `worker_protocol` (#379).
- With workers on, `felixd_worker_restarts_total{reason}` counts workers lost and replaced,
  by `crash`, `hang` or `protocol`, and `felixd_worker_bytes_total{direction}` the bytes of
  frames `sent` to and `received` from workers (#379).
- `felixd agent --workers on` runs Wasm in a worker process, `felixd worker`, started
  from the agent's own binary with an empty environment, that holds no token, key or
  connection to Felix. The agent checks every answer it sends back.
  The default is `off` (#379).
- `felixd agent --executor-service KIND=SOCKET` performs an effect kind through a local executor service on a Unix socket, fenced on every claim like any target and handed the tenant, an idempotency key and a deadline (`--executor-service-limit-ms`). The new `felixd-service` crate is the service side: it answers only the agent's user and never starts a call past its deadline (#382).
- Workload contract 0.4: an effect request can name its `target`, what the call acts on, and its `key`, what the target deduplicates on, so a request asked for again after `unknown` reaches the target as the same call. They are written as request record kinds 13 and 14 at record level 10; `felixd run` refuses a 0.4 module that binds effects while a node that is up reads below it. An executor service gets both, the key in place of the effect id. felixd still runs 0.3 and 0.2 workloads. The worker protocol is version 2 (#382).
- The node holding admission's lease copies the tenant's revocations from Felix to a new system stream, `sys.revocations`, with the grants and role assignments that reached each principal, for admission to read (#394). `felixd init` creates the stream and gives admission's role `rbac.view` over the tenant. It reads Felix's feed for the tenant, or against a Felix without it the cluster's feed, which needs `node.view:cluster:*`; with neither it logs that revocations are not followed.
- `felixd agent --claims system` keeps a node for the control plane: it claims only admission and
  the scheduler, whatever an assignment says, and says so in its `nodes` entry and its facts. The
  scheduler gives it no other workload, and `felixd ps` shows `(system)` after its id and says when
  a user workload has no node that would claim it. The default, `--claims all`, is as before (#395).
- `felixd-driver` writes a driver's action log, `drv.<host>.<plugin>.actions`: a claim record when a driver opens it, intents and outcomes, and checkpoints, each appended at the tail the driver last wrote, so a driver another has taken over from is refused (ninelives#264).
- `felixd-driver`, a crate for driver processes such as NineLives' VM driver: claims on a resource or a host, fenced by an epoch per key, with renewal, in-doubt and lost states, and raising the counter to a floor a target reports (ninelives#264).
- `felixd-driver` follows desired state: each resource's entry in the new `desired` cache, which `felixd init --grant-driver` creates and lets a plugin's drivers read under their own keys, handed out once per version, a value from compaction read again for its version, and a delete made while the watch was behind still seen (ninelives#264).
- `felixd init --grant-driver <plugin>` creates the driver claim caches and `observed`, and grants role `driver-<plugin>` the plugin's keys in the resource claim caches and the lease templates through which a claim's token writes the host's action log and events, or the resource's observed entry. `felixd_core::grants::driver_host_policies` gives the rules each host's driver principal needs for its own host key (ninelives#264).
- `felixd-driver` reports observed state: a resource's entry in `observed`, written with the resource claim's lease token, and an event on `obs.<host>.<plugin>` for each change, written with the host claim's. A report never moves an entry back to an older desired version or over a later claim's (ninelives#264).
- `felixd-driver` runs a plugin's reconcile loop for each resource: it settles the resource's open intents by probing them, reports what it sees while the claim is held, and takes one step at a time through the action log under the claim's epoch. A host's resources can come from an index entry and change while the loops run; one taken off the index runs until the plugin has stopped it. A plugin's tests can build a claim with `Claim::for_tests` under the `test-util` feature (ninelives#264).
- `felixd run --view NAME` keeps the latest output named `NAME` of each key in cache `views`, under `<id>/<NAME>/<key>`, so a client reads one key instead of the output stream. The holder folds outputs after they land; folding again, or after a change of holder, changes nothing. Needs record level 8. Run `felixd init` again on an existing namespace to create the cache and give nodes write on it.

### Changed
- Felix 0.8.1 in place of 0.8.0-preview.4: felix-client and felix-wire 0.8.1, and the test
  and deploy compose files on the 0.8.1 images (#439, #445).
- A start for a call to an executor service names its kind and deadline (record kind 3 on the response stream, record level 9), once every node that is up reads it, so a claim with lost requests fences only their services (#382).
- The executor fences an executor service before the first request of its kinds, not on every claim, so a service that is down holds only the requests that would reach it. A claim that answers a lost request still fences every service first (#382).
- A new holder settles a call to an executor service that the last holder started and did not answer: once the call's deadline has passed it asks the service, and answers `timeout` when the service never started it, or what came of it when it did, instead of `unknown`. A service's `Target` opts in with `settle`, keeping the keys it started for at least the limit (#382).
- `felixd-core` declares its dependencies as version ranges, not exact pins, so another project can depend on it from git for felixd's record formats and resolve it with its own lock file; felixd's lock file still pins each one. CI builds it that way from a fresh lock file and checks that it pulls in no agent, runtime, async runtime or Felix client.

### Fixed
- `felixd replay --to <time>`, `replay --diff --from <time>` and `felixd at --to <time>` refuse a time before the inputs Felix still holds, instead of ending at the oldest input held and printing a state that could include inputs appended after the time. Past the last committed input, they end after the last input appended before the time, read back from the tail, so an input that commits while they run is not counted (#397).
- `felixd replay --what-if` exits with an error when it compared no input, such as with `--from` past the last recorded decision, instead of reporting every decision as recorded. When `--to` asks for inputs past the last recorded decision, the report says the comparison stopped there, and the JSON has `asked_end`.

### Performance
- A holder writes a snapshot a write's worth at a time as it plans it, and no longer
  encodes every chunk record before the first write, so it holds one copy of the state
  while writing instead of two (#379).

### Documentation
- A proposal for running Wasm workloads in worker processes that hold no credentials (#379):
  one sandboxed worker per owner and admitted grant set on a node, talking to the agent over one Unix socket, while
  the agent keeps every token, lease and the executor
  ([docs/proposals/379-credential-free-workers.md](docs/proposals/379-credential-free-workers.md)).
- `docs/proposals/394-revoked-grants.md`: how a principal revoked in Felix stops its workloads that rely on the revoked grant, through a log of the tenant's revocations that admission reads (#394).
- Fault tests stop a snapshot's holder between two of its writes: a crash, after which the next owner resumes from the snapshot before; a lost lease, after which the old holder writes nothing more; and a record at the tail, after which the manifest is written again for its new offsets (#403).
- A proposal for the two snapshot tiers of #76: an archive stream that keeps every Nth snapshot whole, with its time, under its own retention, `at` and `replay` reading both streams, and runtimes kept per determinism ABI once the chunk store exists ([docs/design.md](docs/design.md#history-without-recomputation)).
- The driver workloads proposal says what a VM driver gets from felixd: a library crate, per-resource claims fenced by an epoch, a host claim for its action log and events, and how observed state is written (NineLives #264).

## 0.2.0-preview.2 - 2026-12-21

A preview on Felix 0.8.0-preview.4, with security fixes: patched wasmtime, serde and
serde_json, workload owners in admission, and bounds on what a module may compile.
Move admission with `--from-start` as the Security entries describe.

### Security
- wasmtime 50.0.5 in place of 50.0.0, as 0.1.1 took on `release/0.1` (#373), which fixes 29 RustSec
  advisories in the host that runs workloads. Among them, a component's instantiation can corrupt
  host memory (RUSTSEC-2026-0633), a guest can crash the host (RUSTSEC-2026-0641,
  RUSTSEC-2026-0691), fuel can be stretched past its limit (RUSTSEC-2026-0638), and Spectre guards
  were missing (RUSTSEC-2026-0639). The build's determinism ABI becomes
  `felixd-1/wasmtime-50.0.5/<instruction set>`, so a workload pinned to a 50.0.0 build's ABI is
  claimed only by an older node until it is moved with `felixd run --abi <new> --upgrade-at <input>`.
- serde 1.0.230 in place of 1.0.229, which was yanked, so felixd builds without its own lockfile.
- serde_json 1.0.157 in place of 1.0.154, which fixes RUSTSEC-2026-0649, -0650 and -0659.
- The lockfile takes pin-project-lite 0.2.19 in place of the yanked 0.2.17.
- Admission records who owns each workload, the requester of its first accepted request, and
  rejects a change or stop from anyone else as `not_owner` (code 11) unless the policy lists them
  in `operators` (#380). Before this any principal allowed to ask could replace or stop any
  workload. The accepted spec names the owner, and a projector skips, for good, a spec that would
  give an owner to a workload an operator wrote directly. Admission now keeps state and declares
  the snapshot layout `felixd.admission.owners/1`; move from the admission of 0.2 with
  `felixd run --id admission --upgrade-at N --from-start` (workloads/admission/README.md).
- A module is counted before it is compiled and refused, as `LoadError::TooMuchCode`, when it
  holds more than 8 MiB of function bodies or 100,000 functions, or one function declares more
  than 10,000 locals or nests blocks more than 10,000 deep (#381). That keeps the worst a module
  can cost the compiler to about 5 seconds and 600 MiB on one core, where wasmtime's own limits
  allow many times that. The bounds are counted, not timed, so every node and every replay
  refuses the same modules, and `felixd run` refuses one before anything is written.
- The engine compiles only the Wasm proposals a workload may use, WebAssembly 2.0 and the
  component model, and turns every other one off explicitly instead of taking wasmtime's
  defaults (#381). A module that uses tail calls, extended constants, multiple memories,
  64-bit memory, typed function references, wide arithmetic, relaxed SIMD, threads,
  exceptions or GC is refused when it is compiled, so `felixd run` refuses it before
  anything is written. Rust workloads built for `wasm32-unknown-unknown` are unaffected.
  The determinism revision stays 1: no module that loads produces other outputs.

### Added
- `felixd run --upgrade-at N --shadow-live K --provisional` writes the upgrade provisionally
  first, runs the live shadow, and confirms the upgrade when every input passes or withdraws it
  when one fails or the inputs do not arrive in time (#102). N can be the first input after the
  window, since no node runs it until the upgrade is settled. A spec another run writes meanwhile
  is never settled over: the run stops and says so.
- A spec may carry `owner`, the principal who owns the workload, at record level 7, and
  `felixd ps` names it (#380). Admission refuses a request that names one, since admission
  records who asked first; recording owners and refusing changes from anyone else come next.
- `felixd run --upgrade-at N --from-start` upgrades to a module that cannot restore the old one's
  state (#380). Each holder that reaches N runs the new module from the initial state over every
  step before N, dropping its outputs, and replays and checks do the same. It is refused when a
  step before N is no longer on Felix, for a workload that binds effects or keeps a bounded number
  of snapshots, and with the shadow flags. The spec needs record level 6, which this build reads.

### Changed
- A holder, a replay or a check that reaches several upgrades at once, with the inputs between
  them passed over, now switches through each module in turn instead of going straight to the
  last, so each new module restores the state of the one it replaces, as `felixd run` checked.

### Documentation
- A proposal for workload owners in admission (#380): the requester of a workload's first
  accepted request owns it, and only the owner or a listed operator may change or stop it.
  It needs admission to keep state and `felixd run --upgrade-at --from-start` to move to it
  ([docs/proposals/380-workload-owners.md](docs/proposals/380-workload-owners.md)).

## 0.2.0-preview.1 - 2026-12-19

A preview on Felix 0.8.0-preview.4. It needs 0.8.0-preview.4 brokers and control plane:
a 0.8 client and a 0.7 broker refuse each other, and preview.4 changed the 0.8 event frame.
The compose files pin the 0.8.0-preview.4 images and felixd builds against `felix-client`
0.8.0-preview.4.

- New since 0.1.0: effect requests answered by an executor on the holding node, module
  upgrades checked against recorded and live inputs, held as provisional and rolled back,
  placement groups and node labels, pinning a workload to a determinism ABI, and
  `felixd replay --what-if`.
- Three brokers and three agents settle 1000 workloads on preview.4: all running in 402.1 s
  and an agent's workloads moved in 17.6 s. When a broker dies, a node whose reads started
  from that broker waits for it to come back: the preview.4 client does not move them to
  another broker. Felix fixes that after preview.4
  ([felix#3959](https://github.com/GetFelix/felix/pull/3959)). The numbers are in
  [docs/design.md](docs/design.md#scale).

### Security
- GitHub Actions pinned to commit SHAs with Dependabot updates, and the TLA+ tools download is HTTPS-only with a pinned checksum (#260).
- felixd presents a client certificate to the brokers (`FELIX_CLIENT_CERT_FILE`,
  `FELIX_CLIENT_KEY_FILE`) and to the control plane (`FELIX_CONTROLPLANE_CLIENT_CERT`,
  `FELIX_CONTROLPLANE_CLIENT_KEY`), and trusts an `https` control plane from `FELIX_CONTROLPLANE_CA`
  (#275). The names are `felixctl`'s. With a broker that binds tokens to certificates, a copied node
  token is useless without the machine's key. The files are read again for each new connection, so a
  renewed certificate is used without a restart, and a broker session made with an older certificate
  is not resumed. A renewal caught between its two files keeps the previous pair.
- `felixd agent --refresh-token-file` (`FELIXD_REFRESH_TOKEN_FILE`) refreshes the node token through
  the control plane before it expires and writes both new tokens back, refresh token first (#276). A
  node no longer needs a script on the machine to keep its 900 s token alive, and a machine can start
  with only a refresh token. New metrics `felixd_token_expiry_seconds` and
  `felixd_token_refreshes_total`.
- `felixd init` no longer grants the node role publish on every stream of the namespace: a node writes a workload's streams only with the lease token of a workload it holds, so it can no longer write another workload's output or `wl.scheduler.out` (#74, #229). This needs brokers that mint lease tokens and a lease TTL of 3000 ms or more; `felixd init --grant-wide-publish` writes the old rule for clusters that are not there yet. A namespace an earlier `init` set up keeps the rule, and `init` warns until the operator removes it.

### Added
- Node labels: `felixd agent --label key=value` labels a node, which adds its instruction set as `arch`, and `felixd run --on key=value` runs a workload only on nodes with every label it lists, by first claim and through the scheduler, which moves a workload off a node that loses a label. Nodes say their labels in their facts and `nodes` entries, and `felixd ps` says when no node that is up has a workload's labels. The spec field needs record level 2 (#100).
The scheduler gives a node only work whose memory caps fit in the memory the node says it may use, together with what it already holds and is assigned. A node that says nothing is limited by `--max-workloads` alone. `felixd ps` names a workload whose memory cap is more than any node that is up may use.
- Workloads can be placed together: `felixd run --group name=a,b` (on every member) puts the group in each member's spec, the scheduler places the whole group with one `group` record or not at all, and a node claims a member only where that record puts it, for at most `--group-bound-ms` (180 s), then by first claim wins with the new placement reason `group-bound`. `felixd ps` lists each group as `waiting`, `together` or `split`, and admission rejects a malformed group. Run groups only once every node has this build (#100).
- Each claim now records who placed it on a new stream, `wl.<id>.placed`: the scheduler's assignment (its offset and the scheduler's epoch) or first claim wins and why. `felixd ps` shows it in a PLACED column while a scheduler runs, and `felixd check` reports a placement record whose epoch names no claim. Admission and `felixd run` create the stream; a workload admitted earlier has none and shows `unknown` (#100).
- `felixd ps` shows `trimmed` in ASSIGN_LAG when the assignment a claim acted on is below the oldest record `wl.scheduler.out` still holds, with a line under the table saying so, instead of an offset difference against a record that can no longer be read. HELD_AT still shows the offset (#100).
- The scheduler evens out load at each tick: it moves up to four running workloads a tick from the nodes fullest for their room to the emptiest, by the `return` record agents already act on, so a node that joins or comes back empty fills up over a few ticks. Group members, the scheduler and workloads it did not assign are never moved. Switch a running cluster with `felixd run --id scheduler --upgrade-at <offset> scheduler.wasm` (#100).
- `felixd run` refuses a spec that lowers fuel per call or maximum memory below what the workload's last 500 inputs need, checked by replaying them under the new limits; `--lower-limits` runs it anyway (#101)
- `felixd replay --skipped` runs each input a workload skipped again on the state just before it and says whether it still fails; with `--module` it checks that a fix runs every one (#101).
- `felixd run --dry-run` makes every check a submit or upgrade makes, prints the spec it would write and writes nothing (#101).
- `felixd run --label KEY=VALUE` puts the operator's own labels on a workload's spec, and `felixd ps --label KEY=VALUE` shows only the workloads that have them. They place nothing, never reach the workload, need no record level, and an upgrade or rollback keeps them unless it names `--label` again (#101).
- `felixd drain` takes several nodes and drains them one machine at a time, halting with exit code 1 once a workload is newly failed, needing an operator or degraded (#101)
- `felixd run --rollback-at N` rolls a workload back from input N to the module it ran before its latest upgrade, read from the `modules` cache, with the usual upgrade checks (#102).
- `felixd run --upgrade-at --shadow-live N` waits for the next N inputs to arrive and run, then runs the new module over them and refuses the upgrade if one fails it (#102)
- `felixd run --upgrade-at --shadow N` runs the new module over the last N recorded inputs before writing the upgrade, refuses it if any input fails the module, and counts the outputs that differ (#102).
- `felixd replay --id scheduler --placements --module policy.wasm` runs a candidate placement policy over the node facts and spec records the scheduler stepped, and lists each workload it would place on another node than the recorded assignments, with how many workloads each node would hold either way. It writes nothing (#103).
- Nodes report how long a takeover takes: `felixd_resume_duration_seconds` times each resume from the claim to the end of the replay, `felixd_replayed_steps_total` counts the steps run again, and `felixd_workload_resume_seconds` keeps each workload's last resume on the node (#18).
- `felixd ps` shows HELD_AT (the holder's claim epoch and the assignment offset that placed it) and ASSIGN_LAG (how far that assignment is behind the one in force) while a scheduler runs, read from the placement record and the scheduler's output (#236). ASSIGN_LAG reads `ahead` when the held assignment is past the one in force and `epoch` across scheduler epochs, and `?` marks a held claim whose placement record could not be read.
- With `keep_snapshots`, a workload's holder now trims the head of `wl.<id>.placed` after each trim of `.out`, below the first placement record from the epoch of the oldest record `.out` keeps (#237). Before, `.placed` grew by a record per claim for as long as the workload ran. The holder's own record and every later one stay, so `felixd ps` and `felixd check` read what they did; a system workload's `.placed`, like its `.out`, keeps everything.
- A node's facts on `sys.facts` now carry `assignments`, the next `wl.scheduler.out` offset it has not read, and `held_at`, the spec record and epoch of the claim on each workload it holds once that claim is on the output stream; its `nodes` entry carries `assignments` too (#246). Both are optional, so older readers and older facts read as before, and reading an assignment does not make a node append a fact. Because `held_at` makes a full fact larger, the most `--max-workloads` a node accepts drops from about 125,000 to about 43,000 with the longest ids.
- With a scheduler running, `felixd ps` shows for each node the newest assignment naming it, how far its latest fact says it has read `wl.scheduler.out`, and whether it is `current`, `lagging` or `not-yet-reported` on that assignment. A node counts as lagging only on a fact appended at least a second after the assignment landed (#246). A workload whose holder's claim names an older spec record than the one in force gets a line saying it runs a stale spec.
- `felixd abi` prints the determinism ABI of the build, and `felixd run --abi` pins a workload to
  one: only nodes whose build implements it claim the workload, the scheduler assigns it only to
  them, and `felixd ps` says when no node that is up does (#62). Upgrade every node and admission
  before pinning.
- `felixd check` and `felixd replay` name on stderr the inputs they ran that ran under another determinism ABI than their build's, from the workload's pin and ABI switches, since they replay those under their own (#62).
- `felixd run --abi B --upgrade-at N` moves a running workload to determinism ABI B at input N. The node of the ABI before runs every input before N, writes the snapshot a node of B resumes from and leaves the workload, so no input is replayed under an ABI that did not first run it (#62).
- CI replays the same inputs through the example workloads on x86_64 and aarch64 and fails unless every output, snapshot and failure matches, including a new `numeric` fixture whose floating point results cover NaNs, infinities and signed zeros (#62).
- A pinned workload's snapshots name the determinism ABI it ran under, and a node of another ABI no longer replays the outputs after such a snapshot under its own ABI: it records that the workload needs an operator (`snapshot of another determinism ABI`, `felixd_needs_operator_total{reason="snapshot_abi"}`), and `felixd run --abi` with the old ABI runs it again. A snapshot with no output after it still restores. Upgrade every node before you pin a workload: a build from before it refuses a pinned workload's snapshot (#62).
- `felixd run --snapshot-every-fuel F` also takes a snapshot once a workload's steps have spent `F` fuel since the last one, bounding the computation a resume replays for workloads whose steps vary widely in cost. Fuel is metered per Wasm instruction, so every node snapshots at the same inputs (#63).
- Admission's decisions now say the record level its module reads, and `felixd run` refuses a spec that needs a higher level before it publishes the request, instead of finding afterwards that admission accepted it without the settings it did not know. Upgrade admission's module to this build to submit specs with node labels (#65).
- A workload that an older build stopped for an operator because it could not read an input runs again on a node of a build that may read it. The record is passed over once, and one written again straight after stays for an operator (#65).
- Each node now says in its `nodes` entry which record level its build reads, and `felixd run` refuses a spec with a group, an ABI pin, effect bindings or skipped inputs while a node that is up reads a lower level, naming the nodes to upgrade first. A node from before levels reads level 0. `felixd ps` names each node that is up below this build's level (#65).
- A spec says the record level it needs in `reads`, which `felixd run` writes. A node whose build reads a lower level leaves the workload to nodes that read it, nodes say their level in their facts, and the scheduler assigns such a workload only to nodes that read it. `felixd ps` says when no node that is up reads a workload's level (#65).
- A node that meets a record of a version or kind its build does not know, on any stream a workload reads, leaves the workload to a node whose build reads more while one is up, rather than failing it or stopping it for an operator. Its facts name the workloads it leaves, the scheduler gives them to other nodes, and `felixd_lease_handoffs_total{reason="newer"}` counts them (#65).
- `felixd run --max-outstanding <n>` bounds the effect requests a workload has outstanding: asked for and not yet answered by a response it has stepped. The runtime counts them in the fold and a snapshot's manifest records the count, so every owner, `felixd check` and `replay` hold the same requests. A request asked for at the bound is held: written as kind 12 on `.out`, never performed, and answered `held` at once, which the workload reads as `backpressure`. `felixd_effects_total` counts it under `outcome="held"`. A build from before the bound refuses held requests, their answers and a manifest with requests outstanding, so upgrade every node first (#71).
- The node that holds a workload whose spec binds effects runs an executor beside its steps, which answers each of the workload's effect requests on its response stream, fenced by a claim under the holder's epoch as the merge log is. It performs one kind, `felixd:time/now@0.1.0`, and answers any other kind `error` 1. A request whose executor was lost before its answer landed is performed again by the next holder's, so for now a kind is at least once; `unknown` comes next (#71). With lease tokens, run `felixd init` again so the node role carries the template for `.resp`.
- Nodes say which effect kinds their executor performs, in their facts and `nodes` entry, and a workload that binds effect kinds with `--effect` runs only on a node that performs every one: a node that lacks a kind never claims it, the scheduler assigns it only where the kinds are performed, and `felixd ps` names a bound kind that no node that is up performs. Upgrade every node, and the scheduler with `--upgrade-at`, before you rely on it: an older node still claims such a workload by first claim (#71).
- With `--metrics-bind`, a node reports the effects its executors answer: `felixd_effects_total{kind,outcome}`, `felixd_effect_duration_seconds{kind}` from a request's start to its response, and per workload `felixd_effect_responses_total` and `felixd_effect_queue_records`, the records on its output stream the executor has not read yet. A kind the node does not serve is counted as `other`, so a spec cannot add series (#71).
- The effect request record, kind 10 on a workload's output stream: one of a step's outputs, holding the effect kind, the credential name and the body, whose header and epoch are the effect's id. `felixd check`, `replay --diff` and reconcile treat it like an output, and a workload reading the stream passes over it. The runtime checks a request against the kinds and credentials its caller binds; nothing binds any yet, so a request still fails the workload, now with the reason that the spec does not bind it (#71).
- A workload whose spec binds effects reads its response stream, `wl.<id>.resp`, merged into its input after its inputs through the merge log, even with one input: a response is a step like any input record, given to the workload as the contract's `response`, and checked and replayed from its merge entry. Binding the first effect, or dropping the last, is refused once the workload has written anything, since it changes how steps are numbered. No executor writes responses yet (#71).
- The executor writes a start on the response stream before it performs an effect request, and the next holder's executor answers a request started and not answered `unknown` instead of performing it again, so every effect is performed at most once (#71).
- A workload that binds effects and keeps a limited number of snapshots now has the head of its response stream, `wl.<id>.resp`, deleted below the answers to requests its output stream no longer holds, so the stream no longer grows without end and an executor's takeover reads only what is kept. Upgrade every node first: an older executor reads `.resp` from offset 0 and cannot take over once its head is deleted.
- A holder writes its workload's streams with a lease token the brokers mint for its claim, when they mint them and leases live at least 10 s (#74). `felixd init` adds the lease templates to the node role; the node keeps its namespace-wide publish for now. New metric `felixd_holds_total{token}`.
- `felixd at <id> --to` takes an RFC 3339 time as well as an input offset, as `felixd replay --to` does, and prints the latest rendered state of an input appended before that time (#76).
- `felixd drain --return` drains a node for an upgrade and has the scheduler send back what it held once it is undrained: the scheduler writes a new `return` record, the node holding each workload releases it once the returning node is ready to claim, and `felixd_lease_handoffs_total` gains the reason `returned`. Group members and the scheduler stay where they are, and a plain drain cancels the return. Upgrade every node and the scheduler module before you use it (#82).
Each node says in its `nodes` entry which machine it runs on, as a hash of the kernel's boot id. An agent warns when another node is up on its machine, and `felixd ps` names nodes up on one machine as one failure domain.
- `felixd run --spread-by <label>` spreads a group's members over the values of a node label, such as `zone`, before it spreads them over machines, where room allows (#82, #100).
- The scheduler spreads a placement group's members over machines (#82). Each node now says in its facts which machine it runs on, and a member is placed on a machine no other member of its group uses while one with room does, so one machine going down takes one member, not the whole group. Where only a machine already in use has room, the member is placed there as before. Nodes from before this say no machine and are placed by load alone.
- `felixd run --effect <kind> --credential <name>` binds the effect kinds a workload may request and the credential names it may give, in its spec's new `effects`. A request outside them fails the workload; every node, `felixd check` and `replay` judge each step under the binding of the spec it ran under. An upgrade that names neither flag keeps the spec's binding. Admission allows only the kinds and credentials its policy lists, none by default, and rejects the rest as `effect_not_allowed` (code 10). `felixd run` through admission now exits with an error when admission accepted a spec other than the one it asked for, as an admission module older than the build does. Upgrade every node and admission before binding effects (#97).
- A step that overflows the Wasm stack, a trap that can depend on the build and the host, is no longer poison at once. The holder writes a host trap record (kind 11) naming the step, releases the lease and backs off for `--degraded-backoff-ms`, so another node usually tries the step once more; a second trap at the same step fails the workload as poison, naming the node that trapped first. `felixd ps` shows `degraded (host trap at step N, retried once)` meanwhile. A build from before kind 11 refuses the record, and fails the workload as poison as it would have anyway (#98).
- `felixd run --skip <step>` runs a workload that failed on a poison input on past it: the input is copied to the workload's dead-letter stream, `wl.<id>.dead`, and the spec records the skip, so every node, `felixd check` and `felixd replay` pass over that step. It refuses a step the workload has already run and a workload that has not failed, and every later spec keeps the skip (#98).
- The executor performs each effect request under a fencing token, the workload and the holder's epoch, and hands it to the request's target. Once its claim on the response stream lands, and before it answers a lost request `unknown` or performs one, it raises every fenced target the node acts on to its epoch, so a holder frozen between its start and its action is refused by the target when it wakes, answered `error` 3. The fenced test target, turned on with the `test-target` fault, serves `felixd:test/actuate@0.1.0`; the `freeze-after-effect-started` fault freezes a holder at that point (NineLives decision 0013, ninelives#260, ninelives#261).
- A node that can't reach Felix reports itself as degraded: `felixd_node_degraded` is 1 on its metrics, and its log says so, once a call to Felix has failed or hung and none has been answered for two thirds of the lease TTL. It marks nothing failed, and it is 0 again at Felix's next answer. `felixd_node_degraded_total` counts the times.
- Nodes say the cores and memory they may use, read when the agent starts and limited by its cgroup, in their facts and `nodes` entries, and `felixd ps` prints them as the CORES and MEMORY columns of its nodes table. The scheduler does not use them yet.
- `felixd run --render` writes a workload's state beside each snapshot, as its `inspect` returns it, and `felixd at <id> [--to N]` prints that state from the snapshot stream alone, without the module, a runtime or a replay (#76). Rendering restores each snapshot into a second instance, so it costs a restore per snapshot. A spec with `render` needs record level 3, which this build reads.
- `felixd replay --what-if` runs a changed module or policy over the recorded inputs and lists every decision it would change (output, rejection or effect request), decoded and lined up with the recorded one, with a tally by output name; `--json` prints it for a script. Recorded effect responses go only to identical requests, so the replay calls nothing and lists the requests history never answered (ninelives#263).
- `felixd replay --from` takes an RFC 3339 time as well as an input, for `--diff`, `--placements` and `--what-if`.
- `felixd run --upgrade-at N --provisional` writes an upgrade that holds input N: no node runs
  it, under either module, until `felixd run --confirm-upgrade` confirms the upgrade or
  `--withdraw-upgrade` drops it, and inputs before N run as usual (#102). Only the last upgrade
  can be provisional, and no other upgrade can be written until it is settled. A spec with a
  provisional upgrade needs record level 5, which this build reads.

### Changed
- The scheduler writes its whole table at ticks taken from `sys.facts` append times: the first fact, then the first fact past each ten-minute boundary of the largest fact time seen. Spec records no longer trigger a table, and a broker clock that steps back does not tick twice. Switch a running cluster with `felixd run --id scheduler --upgrade-at <offset> scheduler.wasm` (#100).
- `felixd run --upgrade-at` keeps the spec's other settings (`--snapshot-every`, `--snapshot-every-ms`, `--keep-snapshots`, `--max-takeovers`, the limits and the group) unless the command names them, and a flag it names replaces only that setting. Before, the upgrade wrote the whole spec, so a setting left off the command went back to its default, such as a cadence of 5 becoming 1000. To unset an optional setting, run the current module again without `--upgrade-at`, which still writes every setting from the command (#220).
- Only admission writes `workloads` now. A failed workload's failure stays where it is recorded, as the last record on its output stream, and its spec keeps saying `running`. `felixd ps` reads the failure from the stream, and every node leaves the workload alone until its spec changes. Nodes of earlier builds still write `failed` into the spec, which every build reads, so a cluster mid-upgrade agrees on what failed. `felixd init` no longer grants nodes a write on `workloads`, and leaves the grant in a namespace that holds it, with a note: remove it once every node runs this build, and never run an older node against a namespace this build set up (#238).
- A host trap is now retried on another node only while every node that is up reads record level 1. While a node from before record levels is up, the workload fails as poison at the first trap and the failure names that node, so an older node never meets a host trap record it cannot read (#65).
- A `felixd:time/now@0.1.0` request whose executor was lost before it answered is now performed again by the next holder's executor and answered `ok`, instead of `unknown`. `now` is safe to perform again, so the executor no longer writes a start for it (#71).
- A holder opens its lease-token streams again with the newest token before a write when the token they were opened with is within 6 s of expiring, so writes after an idle spell, and with short leases, do not fail on an expired token (#74). Holders now ask for lease tokens from a 3 s lease TTL, not 10 s.
- felixd builds on Felix 0.8.0. On a per-shard Raft cluster a new stream's first
  record can land past offset 0, so offsets in `felixd replay --from/--to`,
  `--upgrade-at` and `felixd check` output start wherever Felix put the first record.
- felixd builds on the Felix 0.8.0-preview.4 release (`felix-client` and `felix-wire`
  from crates.io), and the compose stacks default to the 0.8.0-preview.4 broker,
  control plane and felixctl images. A 0.8 client and a 0.7 broker refuse each other,
  and preview.4 changed the 0.8 event frame, so run felixd with 0.8.0-preview.4 brokers.

### Fixed
- `felixd replay --to` passes over inputs skipped with `felixd run --skip`, as nodes and `felixd check` do, instead of failing on the poison input again.
- The scheduler no longer moves a placement group off a node that may still run a member, or be about to claim one (#247). A member counts as running where a node's latest fact holds it (the newer fact wins if two do), and on the node the group's record places it on while that node is silent or blocked, until it takes work again, writes a draining fact while not silent, or is forgotten. Agents now say they are draining in `sys.facts` only once no claim is under way. Before, a node with slow facts, or one blocked while a claim was in flight, kept or landed its member while the rest of the group was placed and claimed elsewhere, running the group split before `--group-bound-ms`. A member on a dead node now waits for the group bound instead of being placed again after 90 s.
- A restarted agent no longer claims a group member or an assigned workload on a scheduler record that a later one, written to `wl.scheduler.out` before the read began, replaces (#248). A read of the scheduler's output now changes the node's view only once it reaches the tail it saw when it started, so a group can no longer run split across a restart before its bound. A node that stops reading while the scheduler is down is #247.
- A node that is alive but cannot land its facts no longer keeps running a group member after the scheduler forgets it and moves the group (#251). While a scheduler is wanted, an agent none of whose facts has landed for ten `--facts-every-ms` releases its group members and claims none until a fact lands and the scheduler answers it. The scheduler no longer counts a gap in which no node's facts land, such as while no scheduler was wanted, toward forgetting a node.
- A node's fact now names every workload it holds. It was cut to `--max-workloads` names, and since a fact that omits a member ends the scheduler's hold on it, a cut could free a member the node was running (#252).
- A node lifted from a drain, or just started, no longer claims a group member on a record the scheduler has replaced or is about to replace (#256, #257). The scheduler may still hold the node's last draining fact and move the group off it, and the node's view may predate such a move, so the group ran split before `--group-bound-ms`. A node now puts a nonce in its facts after it starts and after each lift, the scheduler answers it with a `relisted` record after every other output of that step, and the node claims a member placed on it only once its view holds the answer. With no scheduler, such a member waits for the group bound at most. Upgrade the scheduler module along with the agents: an older scheduler never answers, so group members on a restarted or undrained node wait for the bound.
- Sonar reliability findings (#262): the replay candidate module is read with `tokio::fs`, and the changelog heading split no longer backtracks super-linearly.
- A node with a watch that has fallen behind can no longer make the scheduler forget a group's holders across a scheduler stop (#271). A node holding a group member now appends its facts while the scheduler is stopped too, and its fence clock no longer pauses for a stop, so the only node the scheduler can forget while it runs a member is one whose facts do not land, which has already released it.
- `sys.facts` no longer grows without bound when no scheduler was ever submitted (#274). A node that appends facts with no scheduler, as one holding a group member does, now deletes facts older than two days, about once an hour, with `felixd init --grant-trim`. A scheduler started for the first time reads `sys.facts` from its facts of the last day, or from the oldest Felix still holds, instead of from offset 0, so it no longer needs an operator when the head was deleted; its first merge claim records where it started, and `felixd check` reads from there. A stopped scheduler still keeps every fact since its last snapshot.
- An unoptimized `felixd agent` no longer aborts on a stack overflow when a workload that binds effects trims its output stream. Its runtime threads now have 8 MiB stacks instead of tokio's 2 MiB default.
- A workload that binds effects and keeps a limited number of snapshots no longer loses an effect request its executor has not answered yet: the holder deletes the head of its output stream no further than the executor has answered. Before, a slow executor could find the request deleted, and the workload never got its answer.
- felixd asks a stream's tail with a read past its end, which the read grant allows and which writes nothing, instead of a conditional write that no stream reaches (#74). A viewer running `check` or `replay` no longer needs publish on the streams it reads, and on a Felix before 0.8.0-preview.4 asking the tail of a Raft-replicated stream no longer takes an offset there. A principal that may publish to a stream but not read it, as a submitter on `sys.intake`, still gets the tail from the refused write.
A node drained with `--return` now gets back a workload it claimed just before the mark too. Its facts name what it let go for the drain, so the scheduler no longer misses a workload no earlier fact listed.
- Memory the host cannot give a workload, though its `limits.max_memory_bytes` and its module allow it, no longer looks like a guest trap. The call stops with a host resource error that is retried from the last snapshot and, if it keeps failing, released as degraded for another node, so it can no longer fail the workload as poison. Growth past the limits is still answered `-1`, as before (#98).
- A cache write that sets or deletes a key outright (a module upload, a drain mark, a node's heartbeat) is sent again when the broker says it was not applied or may have been, as when the shard's leader changed before a quorum held it. `felixd run` on a cluster whose brokers had just come up could fail with "this broker does not lead the shard".
- On Felix 0.8, an agent no longer stops a workload after trimming its output or
  snapshot stream. Past a shard's offset-rule marker a Felix trim record takes no
  offset, so the next record lands where the trim did; the agent assumed one past
  it, failed the workload with "ends at N, before the N+1 already written" after an
  output trim, and retried a snapshot write forever after a snapshot trim. The agent
  now expects the next record at the trim's offset, and on a shard before the marker
  the refused write finds no record there and moves on.
- An owner checks its spec after its claim, and plans a trim, from the tail it already holds, which saves a round trip. A Felix before 0.8.0-preview.4 stores a refused conditional write on a Raft shard as a blank, so asking for the tail took an offset and refused the owner's next append.
- The nightly scale run builds on the Felix client from the commit behind the `nightly` tag, which the `:nightly` brokers accept.
A node that drains, stops or fails a workload releases its lease even when a renewal whose answer it never saw moved the lease to a newer version. It used to leave the lease to expire, so the next node waited out the TTL.
- `felixd run`, `felixd drain` and the other commands no longer fail when a Felix shard's leader moves under them. A workloads entry written as the leader moved, whose answer was lost, is read back and written again for up to 20 s, so a write that landed counts as done and one that did not is made. Listing a cache, as `felixd drain`, `felixd ps` and `felixd run` do, waits out a broker still opening the cache's shard for up to 20 s instead of failing with "cannot be subscribed to right now". A submit that another projector beat to the same spec record no longer reports that nothing changed.

### Documentation
- The TLA model covers the placement rules for a workload in no group: an assigned claim follows the record in force in the claimer's view, a first claim records the first reason that held, a node's `assignments` offset never goes down within one run, placement adds no second owner, and a free workload is claimed while a node runs, however the nodes judge the scheduler and the assignee. Each has a twin that turns one mechanism off and fails. New `tla-assignments` CI job (#100).
- Placement rules proposed in `docs/design.md` (per-workload keys, one authority per workload named in a placement record on `wl.<id>.placed`, groups placed as one record and held until they fit or a bound passes, ticks from `sys.facts` append times, status naming spec and assignment, one writer kind per system stream) with a sketch of their TLA model in `docs/formal.md` (#100).
- Scale 1000 result with placement records in `docs/design.md`: 3010 streams created in 388.5 s, all running at 393.4 s.
- The TLA model covers the restart intensity counter: a holder over `max_takeovers` in the window runs nothing (`NoRunPastLimit`), and the needs-operator record it writes is fenced like a failure (`NoStaleFailure`). New `tla-intensity` CI job (#104).
- The TLA model covers degraded releases: a holder that gives up on a stuck run appends a fenced degraded record and releases the lease, and `NoRunPastLimit` holds with them on, since the restart count passes over them and the next claim counts as a takeover. A new twin, `FelixdIntensityDegradedProgress`, shows a count that took the record as progress would run past the limit (#234).
- The TLA model covers placement groups: one `group` record or none, no group running split before the group bound, a split never placed again, no stale-epoch record applied, and replay after a takeover. It found a group can run split when a live holder is judged silent (#247). New `tla-placement` CI job (#239).
- The placement model matches the fixes for #247 and #248: `running()` keeps a group on a silent or blocked node, facts say blocked and draining, and a restarted reader shows nothing until it reaches its tail. `GroupTogether` is now checked in every pass configuration. A forget is folded with the fact that dates it, as in `forget_silent`. It found that a node forgotten while down can restart and claim on a record that still names it while the scheduler moves the group, the time-only release of #251 (#253). With a drain and its lift it also found two undrain splits: a node claiming on its view from before the drain (#256), and a node claiming before the scheduler folds its lift, so the group moves on its draining fact (#257).
- design.md no longer lists cross-ISA replay in CI as not built: the `cross-isa` jobs run it. What is left before the instruction set comes out of the determinism ABI is stack depth (#62).
- A proposal for recording the determinism ABI in each snapshot and moving a workload to a new ABI at a recorded input, like a module upgrade, instead of refusing every snapshot of another ABI (#62). See `docs/proposals/62-snapshot-abi.md`.
- `specs/FelixdActuation.tla` models an effect request that acts on a target outside Felix: a holder's executor fences the target at its epoch once its claim on the response stream lands, before it answers `unknown` or acts, and the target refuses a lower epoch. TLC checks that the target acts at most once and never after the request is answered, and finds a holder frozen after its start acting after the `unknown` answer when either the fence or the epoch on the action is taken away. The `tla-actuation` CI job checks it ([formal.md](docs/formal.md#effect-targets), NineLives decision 0013).
- Status badges in the README.
- A proposal for provisional module upgrades, written before the live shadow and withdrawn if it fails
  ([docs/proposals/102-provisional-upgrades.md](docs/proposals/102-provisional-upgrades.md), #102).

## 0.1.0 - 2026-11-14

The first full release (#231). It uses Felix 0.7.2 and needs a Felix 0.7 broker and control plane. The
compose files pin the 0.7.2 images and felixd builds against `felix-client` 0.7.2 (#227, #228). The code is
0.1.0-preview.2's, on Felix 0.7.2 instead of 0.7.0.

- On Felix 0.7.2 three brokers and three agents settle 1000 workloads: all running in 655 s with
  one claim each, and a dead agent's workloads move in 29 s. On Felix 0.7.0-preview.2, 1000 did
  not settle. A broker failure at that size is still slow. The numbers are in
  [docs/design.md](docs/design.md#scale).

## 0.1.0-preview.2 - 2026-11-09

This release uses Felix 0.7.0 and needs a Felix 0.7 broker and control plane. The compose
files pin the 0.7.0 images and felixd builds against `felix-client` 0.7.0. Upgrade every node
before using `--upgrade-at` (see below).

- Module upgrades at a recorded input (#64). `felixd run --id <id> --upgrade-at <input> <module>`
  makes the new module the workload's from that input on. The spec keeps the module the workload
  began with and lists each upgrade as an input and a module hash, so the lineage rules that
  compare the module are unchanged and a spec without upgrades is written as before. The owner
  hands its state to the new module through a snapshot and a restore in memory at the upgrade's
  input, a node that resumes does the same, and `felixd check` and `felixd replay` switch at the
  same inputs. `felixd run` refuses an input the workload has already run, and a module that does
  not declare it can restore the old one's snapshot layout. It writes an upgrade record to `.snap`
  with `publish_if` at the tail it checked before the spec, and an owner on an older spec writes no
  snapshot once it has seen one, so the old module cannot leave a snapshot past the upgrade.
  A later spec that drops a recorded upgrade is refused. Upgrade every node before using
  `--upgrade-at`: older builds cannot read the upgrade record. Upgrades are an operator action and
  admission rejects requests that name them.
- The state classes table in `docs/design.md` covers every cache and system stream felixd uses (#81), and a test fails when a new name has no row. It now lists the `leases`, `epochs`, `workloads` and `modules` caches and the `sys.intake` stream.
- The scale test measures failover without waiting on its own harness. It scanned every output stream
  in one pass with the whole phase as its budget, so one stuck read made `leaders_moved_secs` and
  `without_output` measure the harness. Now a scan round takes at most 10 s, each read at most 3 s,
  and the leaders are checked every round. The 300 s phase limit still bounds the whole wait.
- A value over Felix's frame limit fails with a clear error (#196). A 20 MiB cache value used to fail
  as `write frame payload: sending stopped by peer` and a reconnect. felixd now measures cache puts
  and publishes before sending and returns `TooLarge`, naming the key or stream, the size and the
  most Felix takes (about 12 MiB for a cache value, which travels as base64). An output append that
  gets it marks the workload failed. Felix is unchanged.
- Agents degrade under load instead of tipping into lease churn (GetFelix/felix#1760). On a slow
  cluster, leases lapsed together, every agent claimed them back at once, and the claims slowed
  renewals further until nothing settled. Now a holder whose renewal is late pauses its writes at
  two thirds of the TTL and carries on if that renewal is applied, instead of dropping the
  workload. A renewal unanswered for a TTL counts as failed. A node makes at most 8 claims at
  once, holds new claims back for up to TTL/3 while its renewals are slow, and waits before
  claiming a workload it lost again (TTL/12 to TTL/6, doubling per loss in a row up to one TTL).
  Lease and epoch rules are unchanged; these only delay claims and writes.
- Nightly scale run against Felix main (GetFelix/felix#1760). `scale-nightly.yml` runs the scale test at 1000
  workloads on the `:nightly` Felix images every night and opens an issue labelled `felix-nightly-scale` when they
  do not all start. `Scale` takes a `felix_image_tag` input and can be called from another workflow.
- Fewer control plane requests per `felixd run` (GetFelix/felix#1760). Since the read back
  after a 409 (#149), each submit sent about nine extra requests to the control plane. A 409
  that says the stream or cache already exists is no longer read back; any other 409 still
  is. The control plane calls also share one connection.
- Operator docs (#24). `docs/operating.md` covers running a cluster: what to start, the
  configuration of every command, the grants each role needs, sizing the lease TTL, what failover
  and replay guarantee, a three-node failover walkthrough, what each `ps` state asks of an
  operator, and how to upgrade a node.
- Scale test (#20). The manually run `Scale` workflow starts three Felix brokers and three agents, creates N
  workloads and reports create time, memory, and how long recovery takes when an agent and then a broker is
  killed (`crates/felixd/tests/scale.rs`, `.github/workflows/scale.yml`; see CONTRIBUTING.md). The numbers
  are in design.md under "Scale": hundreds of workloads work on Felix 0.6.2 and 0.7.0-preview.2, 1000 often do not
  settle on 0.7.0-preview.2 (about 17,000 claims in the 20 minute window, against about 1,100 over the 7 to 8
  minutes 0.6.2 needed to get all running) and first output at 500 took 282 s there against 6.9 s on 0.6.2.
  Creating streams (about 1.5 to 7 a second) and a broker failure are slow
  ([felix#1760](https://github.com/GetFelix/felix/issues/1760),
  [felix#1761](https://github.com/GetFelix/felix/issues/1761),
  [felix#1009](https://github.com/GetFelix/felix/issues/1009)).
- Divergence records (#73). A workload fails as poison when a node replays its
  inputs and gets an output other than the one the stream holds. The node now
  first appends a `divergence` record (output record kind 9: spec record,
  input offset and index, the input of the snapshot the replay started from,
  node id, contract, wasmtime and felixd versions, the sha256 of the output
  the stream holds and of the one the replay produced, detail), fenced by epoch
  like the failure record that follows it, which keeps its class. It is best
  effort, and a deposed node writes neither record. `felixd ps` prints it under
  a failed workload, `felixd replay --diff` names it when it finds the same
  output differing, and `felixd_divergences_total` counts them. Every reader
  passes over it like a claim, and a node that cannot read one that is last on
  the stream does not take the workload. A build from before kind 9 reads it
  as an unknown kind: an old node that claims a failed workload after its spec
  is submitted again fails the new spec, an old `ps`, `check` or `replay`
  reports the stream unreadable, and a downstream workload run by an old node
  needs an operator. Finish a rolling upgrade before submitting a failed
  workload again. There is no switch. This closes #73;
  defining the records in WIT waits for the effect records, and felixd does
  not push OTLP.
- `felixd agent` shuts down cleanly on SIGTERM as well as Ctrl-C (#203). It stops its workloads and deletes
  their leases, so `docker stop` and `systemctl stop` hand work to another node at once instead of after
  the lease TTL. As PID 1 in a container it no longer ignores SIGTERM.
- Degraded workloads (#73). A workload that keeps failing on a transient
  error, such as a stream its node cannot read, used to be retried for ever
  on that node, out of sight. Now `felixd ps` shows it as `degraded` with the
  error, and another node takes it. The holder gives up when attempts have
  failed for `--stuck-after-ms` (default 60000, or the lease TTL if longer;
  the agent refuses a value between 0 and the TTL) with no progress in
  between, meaning no new input stepped and no record appended. It appends a
  `degraded` record (output record kind 8: spec record, error class, node id,
  detail) fenced by epoch, deletes its lease so another
  node can claim it, and leaves the workload alone for
  `--degraded-backoff-ms` (default 120000). The spec stays `running`, so
  nothing has to be done. `felixd_degraded_total{class}` counts releases.
  A build from before kind 8 refuses the record: it fails a workload whose
  last record it is, never claims one whose first record it is, and a
  downstream workload reading the stream needs an operator. During a rolling
  upgrade run the new build with `--stuck-after-ms 0`, which turns the bound
  off, until no old node is left. Counting degraded records across nodes and
  blocking claims is #99.

- Modules over 8 MiB (#21). A module over 8 MiB is stored in the `modules`
  cache as 4 MiB chunks under `<sha256>/<n>` with a JSON manifest under the
  module's own key, chunks first and manifest last. A module of 8 MiB or less,
  which is all a build before this could hold, is stored as before. Readers
  (nodes, `felixd check`, `felixd replay`, admission's projector) read four
  chunks at a time, check each chunk and then the whole against the hash; a
  missing chunk is the `module missing` needs-operator reason and a wrong one
  fails the workload as poison. Admission's default `max_module_bytes` and
  `felixd run`'s limit are now 64 MiB, up from 8 MiB. New
  `felixd_agent::module_store` and `felixd_core::module` items;
  `felixd-testkit` gains `padded`.
- Upgrading for module chunks (#21): upgrade every node before submitting a
  module over 8 MiB, since an older node reads the manifest as a module that
  does not match its hash. An admission module already running keeps the
  8 MiB limit it was built with; to raise it, build the new admission module,
  check it with `felixd replay --id admission --diff --all --module <hash>` and
  run `felixd init` with it.
- Refused stream creates (#149). `felixd run`, `felixd init` and `felixd drain`
  read a stream or cache back after Felix answers 409 (unless it says the
  resource already exists), and now exit with an
  error carrying Felix's reason where they used to succeed and leave the next
  read waiting for a stream that was never created. Felix refuses a stream
  under the name of a deleted one until the cluster has finalized stream
  incarnations; a control plane no broker registers with, like the
  single-broker test stack, never finalizes them. Admission's projector hits the
  same refusal when it creates an accepted workload's streams: it logs Felix's
  reason and retries every second until the name can be reused, instead of
  recording a spec whose streams do not exist.
- Felix 0.7.0-preview.2. felixd builds on `felix-client` 0.7.0-preview.2 and the
  compose files and test stacks default to the 0.7.0-preview.2 images. Nothing
  changes for users. This release is the first with conditional head trims,
  which later changes use to delete history. The client's cluster type is now
  called `Client`.
- Upgrade check from a snapshot (#29). `felixd replay --diff --module` and
  `replay --to ... --module` start the new module from the workload's nearest
  snapshot (before `--from` for a diff, before the end of the range for `--to`)
  when the new module's `felixd.snapshot` custom section says it reads the
  layout the workload's module wrote, and from the initial state when it does
  not, saying which and why on stderr. The section is optional JSON,
  `{"format": "<id>", "reads": ["<id>", ...]}`, additive to contract 0.2
  (docs/contract.md, "Snapshot layouts"); a module without one is readable only
  by itself. A new module that declares the layout and traps or runs out of
  fuel restoring it is reported as "snapshot not readable by the new module",
  not as a divergence. A section that does not parse is an error when it is
  read, and the message points at `--from-start`. New `--from-start` always
  replays from the initial state. `--module` takes a component file as well as
  the hash of one in the `modules` cache. The `--to` form now prints two lines
  on stderr, `started from ...` and `ran N more of the inputs below E`, where
  it printed one. In `felixd_agent::replay`, `replay` and `diff` take
  `from_start`, `Replayed` carries a `Start` in place of `restored` and `Diffed`
  gains `start` (breaking for library users). The `counter` example declares
  its layout and has cargo features that build the variants the tests replay
  against it; `felixd_testkit::workload_with` builds one.
- Broker host names and token rotation (#160, #159). `--brokers` takes
  `host:port` as well as `ip:port`; names are resolved on connect and again
  when no known broker answers. `--token-file` and
  `--controlplane-token-file` are read again each time the token is used, so a
  token rotated in place keeps the agent's leases; a missing or half-written
  file keeps the last token. `felixd_agent::settings::Settings` holds
  `Seed` brokers and `TokenSource` tokens (breaking for library users).
- Grants (#117). `felixd init` writes Felix RBAC policies for three roles
  per namespace, `role:felixd.<namespace>.node`, `.admission` and
  `.submitter`, and writes nothing it finds already there; the operator
  running it needs `rbac.view` and `rbac.policy.manage`. Only admission's
  credential may write `sys.specs` and create workload streams; a submitter
  publishes requests and puts modules; a node holds no control plane rights.
  Breaking: the `sys.*` streams move to the namespace `<namespace>.sys`, so a
  node's grant on every workload stream does not reach them; `felixd run` and
  `felixd init` create it. `felixd init`, which grants nodes publish on
  `<namespace>/*`, refuses while an old `sys.*` stream is in the workload
  namespace, so that check is what protects an upgrade; agents do not check.
  The migration steps are in docs/design.md ("Migrating the system streams"). `init` also
  refuses, writing nothing, when a felixd role holds a rule beyond its
  grants or one principal holds two roles, and needs `rbac.view` over the
  whole tenant. Namespaces ending in `.sys` are refused. New `felixd agent --admission-token-file`
  (`FELIXD_ADMISSION_TOKEN_FILE`), the broker token admission's projector
  writes with. A node reading a spec record past the tail of `sys.specs` no
  longer needs publish there.
- Admission (#114). `felixd init admission.wasm` brings up the admission
  workload, reading the new `sys.intake` stream; it is the one spec still
  written directly. From then on `felixd run` uploads the module, publishes a
  request on `sys.intake` and prints admission's decision with how long it
  took, exiting 1 on a rejection, and needs no control plane token. Admission
  outputs one decision per request on `wl.admission.out`, accepting the spec
  or rejecting it with a reason code (limits, module size, ids, inputs), and
  decides from the request alone, so `felixd replay --id admission --diff
  --all --module <hash>` lists the recorded requests a new policy decides
  otherwise (`--all` is new). The node holding admission's lease records
  each accepted decision on `sys.specs`, naming it, after checking the
  module's hash and length and creating the streams; only nodes with a control
  plane token hold admission. A node then runs a spec record written after
  admission's own only if it names a decision that accepted exactly that
  spec; any other needs an operator with the new reason `spec_unadmitted` and
  never claims. New fault `crash-after-projection-sent=N` for tests.
- Resubmitting a workload a newer build left to an operator (#136). `felixd run`
  from an older build submits a new spec over a needs-operator record whose
  reason it cannot read, which is how the workload is released. Nodes on the
  older build leave the workload alone until a node that can read the record
  takes it. Such a record also raises the highest spec claimed, as one it can
  read does.
- System workloads (`admission`, `scheduler`) are refused through intake;
  `felixd run` writes their specs directly with the control plane token as
  before. A spec record runs only if no record of the workload anywhere on
  `sys.specs` names a later accepting decision, so an old acceptance cannot
  run again, whether it is appended again or `workloads` is pointed back at
  it. An accepted decision whose module does not match gets a skip record
  (`skipped`), and a projector resumes after the newest decision any verified
  record names, so an acceptance one passed over is never recorded later.
- Deleting snapshots and the merge log (part of #19). After the trim record
  lands, the holder trims the workload's `.snap` and merge log with Felix's
  conditional head trim, up to the record's floors, and a holder that resumes
  deletes whatever a crash left. Inputs and `.out` follow below (#150).
  Needs the Felix fleet to have finalized `head_trim`, which is a one-way step
  (back up first), and `stream.trim` on the node's token, which is off by
  default: `felixd init --grant-trim` grants it to the node role. Without
  either, the node logs one warning and the workload runs on without deleting.
  `felixd check` and `felixd replay` read `.snap` from the oldest offset Felix
  holds, and stop with the stream and the oldest offset when they need a merge
  log entry that was deleted. The compose files and the cluster test stack
  finalize `head_trim`.
- `felixd init --grant-trim` (part of #19). Grants the node role `stream.trim`
  on the namespace's streams, so nodes can delete history. Felix grants a
  stream by its exact name or a whole namespace, so a node's credential can
  then trim any stream in it, inputs and other workloads' outputs included,
  and a trim erases history for every reader and cannot be undone. Without the
  flag `init` grants no trim and nothing is deleted. Re-mint node tokens once
  the fleet has finalized `head_trim`, since Felix puts the grant in tokens
  only after that. Running `init` without the flag later keeps the rules;
  remove them with the control plane's RBAC API. The flag also grants the node
  role `stream.trim` on `sys.facts` by exact name (#164), so the scheduler's
  run can delete facts; without it the facts are kept. A namespace that ran
  `init --grant-trim` before this needs it run again and the nodes' tokens
  re-minted, and an older felixd's `init` refuses a namespace that holds the
  new rule.
- Trimming `sys.facts` (#164). The first input that is deleted: a scheduler run
  with `--keep-snapshots` also deletes `sys.facts` below the floor its trim
  record names for that input, the same step that deletes `.snap` and the merge
  log. Only the scheduler reads `sys.facts`, and `felixd run` now refuses a
  system stream as the input of any other workload, as admission already did
  (breaking for a workload submitted without admission: one already running
  with a system stream is not rechecked, and parks as needing an operator once
  the scheduler trims). Every node appends to the stream, so a
  refused tail is asked again at the one Felix reports, up to three more
  times, where `.snap` and the merge log give up. About `keep-snapshots x
  snapshot-every` facts stay, each about 150 bytes plus the ids of the
  workloads its node holds (3 bytes and the id each): about 1 MB for
  `--keep-snapshots 3` at the default when nodes hold 8 workloads.
  `felixd replay` of the scheduler starts from a snapshot and is unaffected. `felixd check` of a scheduler that has
  deleted history says which stream it needed and the oldest offset Felix
  holds, as it does for the merge log. `wl.scheduler.out` is never trimmed
  (#150).
- Deleting inputs and `.out` (the deletion half of #150). With
  `--keep-snapshots` and `felixd init --grant-trim`, a holder now also deletes
  its inputs and its own `.out`, once its trim record has landed. A stream
  other workloads read goes only as far as the lowest floor of all of them:
  every workload in the `workloads` cache that lists it counts, in any state,
  by the input floor in the last trim record on its `.out`. A reader with no
  trim record, a spec that does not decode, or a failed read counts as 0 and
  holds the stream where it is. A workload's `.out` goes below the lower of its
  oldest kept snapshot's output tail and its readers' lowest floor, and only
  once its last trim record carries the first claim's spec; `wl.admission.out`
  and `wl.scheduler.out` are never cut. `.out` is trimmed at the tail the
  holder expects, so a superseded holder is refused; inputs are asked again at
  the tail Felix reports. A node whose token cannot trim these streams logs one
  warning of its own and still deletes `.snap`, the merge log and `sys.facts`.
  No record format changes. Breaking, and the risk of `--grant-trim`: a program
  outside felixd that reads an input or a workload's `.out` is not known to
  this rule and can find its history gone; a conditional publisher to an input
  is refused once per trim; and a workload submitted after the history was
  deleted starts at a record that is gone and is left to an operator
  (reason 9). `felixd replay --diff` of a cut `.out` compares from the input
  after the oldest kept snapshot; `--from-start` stops. A `felixd replay` to an
  offset older than the oldest snapshot it can restore, once the input before it is gone,
  says so and names the oldest offset it can reach, where it said it needed the
  stream from offset 0. Test agents add the new
  `skip-shared-deletion` fault by default. New `felixd_core::readers`.
- Upgrading for deleted outputs and inputs (#150): upgrade every node before
  setting `--keep-snapshots` with the grant on. A node from before trim records
  carried the stream's lineage cannot read a `.out` whose head is cut, and
  leaves the workload to an operator.
- If `felixd init` dies between appending admission's spec record and
  writing `workloads`, run it again: it writes the spec again and nodes pick
  admission up.
- Upgrading for admission: run `init` only once every node runs this build,
  since an older node ignores admission. After `init`, every workload but the
  system ones needs a decision, so resubmit existing workloads through
  intake. Without `init` nothing changes. The
  requester, grants (#117) and quotas are not built; see
  [Submitting work](docs/design.md#submitting-work).
- felixd keeps its Felix and control plane tokens out of what it writes
  (part of #74). They are held in a type whose `Debug` and `Display` print a
  placeholder, and a new integration test runs a workload through a failover
  with every log at trace level, then scans every record, cache entry, metric,
  log line and refused-credential error for the token bytes. Per-lease tokens
  wait on scoped token minting in Felix (GetFelix/felix#1625).
- The requester (#182). Workload contract 0.3 adds `publisher` to `record-in`:
  the principal the broker authenticated an input record's write from, `none`
  when the broker stored none and for another workload's output. felixd runs
  0.3 and 0.2 workloads side by side, chosen by the interfaces a component
  exports; a 0.2 workload is unchanged and never sees the publisher, and
  `wit/workload.wit` moved to `wit/0.2/workload.wit` beside the new
  `wit/0.3/workload.wit`. The agent asks the broker for publishers and passes
  the stored value on every path (live, takeover, resume, merge, `check`,
  `replay`). Admission is built on 0.3 and records the requester in each
  decision (`requester`, left out when none). Breaking: a request whose
  publisher the broker did not record is rejected as `no_requester`, so a
  deployment that brings up the 0.3 admission needs a broker that stores
  publishers, `FELIX_RECORD_PUBLISHERS=true` on a lone broker or the
  `publisher_principal` fleet feature finalized in a cluster (one-way: storage
  format v6, which older brokers refuse), before `felixd init`. A deployment
  that already runs admission keeps its 0.2 module, which records no requester,
  until module upgrades exist: a workload's module cannot change once it has
  written output, and admission's id is fixed. Upgrade every node and the CLI
  before submitting a 0.3 module or running the 0.3 admission: a felixd from
  this release on leaves a module of a newer contract to an operator, and
  earlier builds fail the workload; an older `felixd run` cannot read the new
  reasons. Decision `reason` now tolerates a code a newer build wrote
  (`unknown`). New `Policy::requesters` limits who may ask (`not_permitted`; the
  `admission-requesters` example). `felixd_runtime::Input` and
  `felixd_core::admission::decide` take the publisher. The test stacks turn
  recording on.
- A scheduler that is itself a felixd workload (#60). Submit
  `scheduler.wasm` (in the container image) as `felixd run --id scheduler
  --input sys.specs --input sys.facts`. It reads spec records and node facts
  and writes an assignment, workload to node, to `wl.scheduler.out` each time
  one changes, a progress record for a spec record that changes nothing, and
  its whole table every ten minutes of input time. Its clocks are its inputs'
  append times, so a replay assigns the same way, and it fails over like any
  workload. While it runs, each node appends a fact to the new `sys.facts`
  stream every `--facts-every-ms` (three lease TTLs) and within half a second
  of a change. A node follows assignments only while the scheduler's holder
  renews its lease: it claims what is assigned to it at once, leaves a
  workload to an assignee whose recent `nodes` entry says it can take it for
  at most `--assignment-bound-ms` (15 s), and waits for a scheduler that has
  not read a new spec yet for at most `--assignment-grace-ms` (2 s).
  Anything else is first claim wins at once. Claims still go through the lease and the
  fence. A drained node's workloads move to where the scheduler assigns them,
  and `felixd ps` shows an `ASSIGNED` column. Without the scheduler nothing
  changes. `nodes` entries gain `blocked`, set while a node cannot read its
  drain mark.
- Upgrading: `felixd run` creates `sys.facts`. To use the scheduler, grant
  nodes publish on `sys.facts` and read on `wl.scheduler.out`. An older node
  ignores assignments and claims by first claim wins, which is safe; upgrade
  every node to get the placement. `sys.facts` is trimmed only with
  `--keep-snapshots` on the scheduler (#164, below).
- `felixd agent --metrics-bind <addr>` (or `FELIXD_METRICS_BIND`) serves
  Prometheus metrics at `/metrics` on that address, and `/live`. Off unless
  given. Per node: leases held, claims by result, handoffs, workloads that
  need an operator by reason, failures, snapshots and their time. Per
  workload: held, steps and step latency, input lag per input, output
  records and fenced refusals, merge log appends, restarts and snapshot
  size. Workloads past `--metrics-max-workloads` (100) are reported together
  as `workload="_other"`. The endpoint is plain HTTP with no authentication
  (#18, [docs/metrics.md](docs/metrics.md)).
- `felixd ps` shows each workload's state (running, waiting, needs operator
  with the reason, failed, stopped), holder, epoch, output stream tail and how
  far it is along each input, and each node, all read from records (#17).
- Trim records carry the stream's lineage, and `felixd check` starts from a
  snapshot (#150). A trim record on the output stream now also holds the spec
  record of the stream's first claim, copied from trim to trim, and the highest
  spec record claimed so far. Once a cut head has taken the first claim, the
  agent, `felixd run` and `felixd check` read what the stream was written under
  from the oldest record Felix keeps, and the stale-spec check stops at a trim
  record. Trim records without the new fields still read. `felixd check`
  still replays from the first input; once the head of the output stream is
  deleted it restores the oldest snapshot the last trim record keeps and checks
  what follows it, the merge log from the entry at its step. `--from-snapshot`
  asks for that earlier and `--from-start` refuses it. A snapshot's state is
  taken as given and outputs below its tail are not compared.
- `felixd drain <node>` makes a node release its leases, so other nodes take
  its workloads over without waiting for them to expire, and claim nothing
  until `felixd undrain <node>` (#17). `felixd run` creates the new `drains`
  cache. `--wait` waits until the node holds nothing and says it claims
  nothing, up to `--timeout-secs`.
- Upgrading: a node must be able to read the `drains` cache, or it claims
  nothing. Grant node credentials read on `drains` before upgrading the
  nodes; `felixd ps` then shows a drain mark as `pending` on any node that
  has not said it read it.
- `felixd run --keep-snapshots K` keeps a workload's last K snapshots. After
  each snapshot of its own, the holder appends a trim record to the output
  stream naming the floors below which this workload's resume reads nothing:
  on the snapshot stream, the merge log and each input. It is fenced by the
  lease epoch like an output. A shared input is trimmed only below every
  reader's floor (#150).
- Upgrading: a trim record is a new output record kind (7). A node from an
  earlier build that takes over a workload with one fails it as poison, and
  one whose workload reads that output stream leaves it to an operator. Upgrade
  every node before setting `--keep-snapshots`.
- Reads that walk back from a stream's tail stop at the oldest offset Felix
  holds instead of failing with `CursorTooOld`. With age or size retention on
  an input, a resume that finds its last stepped record gone has no append
  time for it, so the next `snapshot_every_ms` snapshot can fall on a
  different input than before. Outputs are unaffected.
- A record a running workload needs that Felix no longer holds, after
  retention passed it, now leaves the workload to an operator (reason 9,
  history trimmed) instead of retrying. `felixd replay` and `felixd check`
  say which stream and offset were trimmed.

### Added
- The scale workflow takes `cp_down=true` (with `election=on`): it pauses the control plane, kills the broker leading the most shards, restarts it, and resumes the control plane, reporting `cp_down_failover`, `cp_down_after_restart` and `cp_back` (GetFelix/felix#1914).
- `felixd run --max-takeovers N --takeover-window-ms MS` sets a restart intensity in the spec (#99).
  Every holder counts the takeovers in a row with no output between them from the claim records on
  `wl.<id>.out`, so every node agrees on the count. Past the limit the workload is recorded as
  needing an operator, reason 11 `restart intensity exceeded`, fenced by epoch, until a new spec
  record. Unset specs encode and run as before.

### Changed
- The scale workflow uploads each broker's and the control plane's whole log, gzipped, instead of the last 300 lines of each (felix #1914).

### Fixed
- A node reads a workload's output and snapshot streams before it takes a claim permit, so a few streams that are slow to be served after a failover no longer hold up every other claim.

## 0.1.0-preview.1

The first release. Tested against Felix 0.6.2, the version the compose files
pin.

What it does:

- Runs WebAssembly workloads on a node agent, with Felix as the only backend.
- Each workload has one owner at a time through a lease. A new owner fences the
  output stream with a claim record, so a node frozen past its lease writes
  nothing when it wakes, and each output lands once through lost answers,
  partial batches and crashes.
- Spec history, `felixd replay` to rebuild a workload as of any input offset or
  time, and `--diff` to check a replay or a new module against recorded outputs.
- Pipelines, where one workload reads another's output, survive failover at
  every stage.
- Compose files for Docker and Podman.
- Reproducible release binaries for Linux x86_64, Linux aarch64 and macOS
  aarch64, with a signed `SHA256SUMS`.

Not there yet:

- A workload reads one input only (#58).
- No `ps` or `drain` (#17).
- No snapshot or input trimming, so streams grow without bound (#19).
- No metrics (#18).
- Operator docs are still to come (#24).
