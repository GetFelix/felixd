# Driver workloads (proposal)

**Status: proposal.** Nothing here is built or decided. Open questions are
marked as such. It is written for the clowder profile of
[NineLives](https://github.com/GetFelix/ninelives): one cluster spanning
data-center hypervisors, cloud VMs and edge sites, which runs VMs, containers,
virtual networks and block storage from the log. "Clowder" names that
configuration only; an open-source Kubernetes operator from Red Hat already
uses the name.

## Why a second kind of workload

Everything felixd promises rests on determinism. A workload's state is a fold
over its inputs, so a second node can replay it, and the fence on `publish_if`
keeps its output exactly once ([Exactly-once output](design.md#exactly-once-output),
[Resume](design.md#resume)).

Starting a VM, attaching a volume or programming a network port can't be
replayed: running it twice gives a different result from running it once, and
a replay cannot undo it. Effects ([Effects](design.md#effects)) cover a
deterministic workload that *asks* for something to happen. Nothing covers
the process that carries it out: one on a host that owns a QEMU instance, a
containerd task, an OVN port or a Ceph image, and keeps it in the state the
log asks for.

A **driver workload** is that process. Controllers that decide what should
exist (the scheduler, IPAM, policy) stay deterministic Wasm workloads.
Drivers carry out their decisions on one host and report back.

```mermaid
flowchart LR
    ctl["controllers (Wasm): scheduler, IPAM"] -->|desired state| desired[("cache: desired")]
    desired --> drv["driver on host h"]
    drv -->|actions, keyed| world["QEMU/KVM, containerd, OVN, Ceph/LINSTOR"]
    world -->|probe| drv
    drv -->|observed state| observed[("cache + stream: observed")]
    observed --> ctl
```

## What a driver keeps and what it drops

| Guarantee | Wasm workload | Driver workload |
|---|---|---|
| One owner at a time | Lease and epoch fence | Lease and a fencing token (below), checked by the target, not only by Felix |
| Output exactly once | Yes, by fence plus determinism | No. Actions are at least once, made safe by idempotency keys |
| Replay to any past state | Yes | No. The log records what was asked for, what was done and what was seen, so history can be read but not recomputed |
| Failover | Replay from a snapshot | Reconcile: compare desired with observed, act on the difference |
| `felixd check` | Replays and compares | Checks the action log: every action has an outcome or is marked unknown, and no action carries a token below one already used for that resource |

Actions run at least once, so each needs an idempotency key. Every action a
driver takes has a key derived from the log, never from a clock or a random number:

```
action key = (resource id, desired version, step, intent offset)
```

The desired version is the Felix cache version of the desired-state entry the
driver acted on, which is the log offset of the put that wrote it. A committed
offset is the same after a leader change, and the version only grows within a
shard ([Felix protocol](https://github.com/GetFelix/felix/blob/main/docs/protocol.md#cacheputif)).
The driver only uses versions it read from committed state. The version alone
is not unique per action: a VM that crashes is restarted at the same desired
version, and a key from the first start would make the driver think the second
was done. So the key ends with the offset of the intent record the driver
appended for this attempt in its action log (below), written with `publish_if`
so it cannot be duplicated. A retry after a crash reuses the open intent's key;
a new attempt, such as a restart after drift, gets a new intent and a new key.
A replay of the desired entry at the same version leads to the same intents,
not new ones, because the driver reads its action log first.

The key goes wherever the target can keep it: the libvirt domain's UUID and
metadata, an OVN row's `external_ids`, a Ceph image's metadata, a LINSTOR
resource's properties. A driver that retries after a crash finds its own key
already there and treats the step as done. If the cache is deleted and created
again under the same name, versions can repeat; the key needs the incarnation
from felixd#133 until that exists. A key made on one host means nothing to
another host's action log, so a move between hosts is protected by the fencing
token, not by keys.

A target that cannot keep a key, or cannot answer "did this happen?", gets the
`unknown` outcome effects already define, and the controller decides what
`unknown` means.

## Fencing

A lease says who *should* act. On its own it cannot stop a host that was
frozen, partitioned or slow from acting after another host took over, because
lease expiry rests on the clock of the broker that leads the lease shard
([Leases](design.md#leases-and-failure-detection)). For a VM's disk, a late
write from the old holder is corruption. So every claim carries a **fencing
token**, and each target refuses a token lower than the highest it has seen
for that resource.

### Where the token comes from (proposal)

The proposal is the lease's cache version at the claim, taken once and kept
for the whole hold (a renewal moves the version, the token does not). It is a log offset on the lease shard, unique and growing, so a later
claim always has a larger one. felixd's own epoch is the alternative: it is
already a counter per workload, written to `epochs` and the output stream
([Leases](design.md#leases-and-failure-detection)). The version needs no extra
write; the epoch survives the lease cache being recreated. *Open question:
which, or the pair.*

The token must be per resource. A token is only comparable with tokens from
the same counter, so a lease per host cannot fence a VM that moves to another
host: the two hosts' tokens come from different leases. Fencing a VM needs a
lease, or an epoch counter, for that VM (see the lease-per-VM question below).

### Who checks it

| Target | How the token is enforced |
|---|---|
| Ceph RBD | The driver takes the image's exclusive lock with its token in the lock cookie. A new holder with a higher token breaks the lock and blocklists the old client (`ceph osd blocklist`), so the old host's writes fail at the OSDs. |
| LINSTOR / DRBD | The token is stored as a resource property, and only the node holding the highest token is made primary. DRBD's quorum settings refuse writes on a node that has lost quorum. *Open question: whether that is enough without a forced secondary on the old node.* |
| OVN | A logical port's binding (`requested-chassis`) is written with the token in `external_ids`, through a writer that refuses a lower token, so traffic follows the newest holder. |
| Felix itself | The driver's observed-state writes use a lease token, so a node that lost the lease soon cannot write ([Felix auth: lease tokens](https://github.com/GetFelix/felix/blob/main/docs/auth.md#lease-tokens)). |

Each target keeps the highest token per resource, and a driver includes its
token in every mutating call. The check and the update of the highest token
must be one atomic step at the target; a read followed by a write lets two
holders pass. A new holder starts the VM only after every target on the VM
has confirmed the fence. If one cannot be reached, it does not start. A
target that cannot check a token, or cannot do it atomically, is listed per
driver with what goes wrong without it, and a resource on such a target is not
moved on a lapsed lease alone (see the evidence question below).
Whether OVN's southbound database can make the check atomic (OVSDB has a
`wait` operation, but no token compare) is open.

## Losing the lease on a host

A Wasm workload stops at once when its lease is refused, and pauses when it
cannot reach Felix ([Leases](design.md#leases-and-failure-detection)). A VM
cannot be treated like that. Its users do not care that the host lost touch
with a broker.

The proposed rule: **silence never kills a running VM.**

1. **Lease in doubt** (renewals failing, Felix unreachable). The driver stops
   taking new work and stops all control actions: no new VMs, no attaches, no
   port changes. Running VMs and containers keep running, and their disks keep
   working.
2. **Lease lost** (a renewal refused, or a record from a higher token seen).
   The same, plus the driver stops using its token for anything. It does not
   stop or kill the VM.
3. **Fenced.** When a new holder claims the resource, it fences storage and
   network first, with its higher token, and only then starts the VM. The old
   copy's writes now fail at the storage layer and its port is no longer
   bound. Two copies may briefly both be running, but only the new one can
   write. The old host learns it was fenced in either of two ways: it reads
   the lease or epoch once Felix is reachable and sees a higher token, or a
   storage call fails with a blocklist or token error, which needs no Felix.
   Either way it then drains: stops the VM, unmaps the volumes, removes the
   port, appends the outcome to its action log and reports `fenced` in the
   observed entry. Until it hears, the guest sees failed disk writes and may
   hang or crash. That is the price of never killing on silence.

An action already sent to a target when the lease went into doubt can still
land. The token check at the target is what stops it, not the host's own
state.

Network identity is a separate hole. Two copies on the same layer 2 network
can both answer until the port binding moves. Whether that is acceptable per
resource type is open.

Whether a new holder may claim at all is a placement question. For a VM on
shared storage, the scheduler may require more than a lapsed lease before it
moves the VM: a host fact saying the old host is down, or an out-of-band
power-off through the hypervisor or a BMC, as Pacemaker's STONITH does.
*Open question: what counts as enough evidence, and whether it differs per
resource type.*

## Reconciling

A driver is level-triggered. It does not replay history; it compares:

- Desired state: the controllers' cache, one entry per resource, with its
  version.
- Observed state: what the driver finds when it probes the host (libvirt,
  containerd, OVN, Ceph or LINSTOR).
- The action log: a stream per host, `drv.<host>.actions`, where the
  driver appends an intent before each mutating step and an outcome after it.

On start or after a lease change, the driver:

1. Reads its action log from the offset in its last checkpoint and finds
   intents with no outcome. For each, it probes the target by its action key,
   and appends the outcome the target gives, `unknown` included. A probe that
   gets no answer, such as a target out of reach, leaves the intent open, and
   the resource takes no other step until a later probe answers: a new step
   would carry a new key, and the target could not tell it was the same
   action. A step that gets no answer from the target is left open the same
   way, and probed on the next round.
2. Reads the desired entries for the resources it holds, and subscribes to
   changes with a cache watch. A watch resumed from too far back is answered
   with current values, which is what a level-triggered loop wants anyway.
   Where it reads them is in [Where desired state comes from](#where-desired-state-comes-from).
3. Compares each desired entry with what it observes and acts on the
   difference, one keyed step at a time. It never acts on a desired version
   lower than the one in its observed entry for that resource, so a cache
   that is behind cannot move it backwards.
4. Checkpoints the action log offset it has processed, with the same
   `publish_if` fence felixd uses for snapshots, so a stale driver cannot move
   it back.

### When the cache is behind

Felix does not yet define how fresh a cache read is after a leader change
([Leases](design.md#leases-and-failure-detection)), so the desired entry a
driver reads can be older than the latest put. Acting on it is safe for steps
that a later version would simply overwrite, such as a resize: the loop
converges when the cache catches up. It is not safe for steps that can't be
taken back: deleting a disk, detaching a volume, destroying a VM. Before one,
the driver renews its lease conditionally at the version it holds, which
proves it still owns the resource but not that the desired entry is current.
Proving that needs an intent write that applies only while the desired entry is
still at the version the driver read, which is the guarded write in
GetFelix/felix#3611 if it can name any key. Until then, destructive steps
are open, but for one rule: a delete that was read, and not delivered as a
change, is acted on only after a second read a few seconds later finds the
entry still gone, which narrows the window and does not close it. The
version floor also fails if the cache is recreated (felixd#133).

### Where desired state comes from

A controller that is a felixd workload writes its decisions as outputs
under one name, keyed by resource, with an empty payload for a delete, and
names them in its spec's `view` ([Views](design.md#views)). Its holder folds
them into cache `views`, latest per key, under
`<controller>/<view>/<resource>`. A driver granted
`felixd init --grant-driver <plugin>=<controller>[/<view>]` reads its
resources there (`felixd_driver::desired::Place::View`), and that changes
three things against cache `desired`:

- **The version is the output's offset** on the controller's stream, so it
  survives the cache being recreated, and the floor in the observed entry
  holds across it.
- **A deleted key is an entry that says so**, and is acted on at once. No
  entry means the view is behind, was recreated, or the controller has said
  nothing of the resource yet: the driver waits. A cache that comes back
  empty no longer reads as every resource being unwanted.
- **Every entry is checked against its output.** Every node of the
  namespace may write cache `views`; only the controller's holder writes its
  output stream. So the driver takes only the offset from an entry, reads
  the record there, and acts on what the record says. An entry whose offset
  holds no output of the controller's for that resource, or a record the
  stream no longer has, is no entry: the driver waits. A forged entry, a
  forged index, or one naming an offset past the stream's end is never acted
  on, and never moves the version the driver has reached. It costs one read
  of the stream for each change.
- **A delete has a version too**, so a view that is behind and names a
  delete older than what was handed out or acted on is refused before a step
  that can't be taken back, like an older entry.

What this doesn't stop: a node that writes an entry naming an older output
of the controller's for the same resource, which the record bears out. Each
such entry is a decision the controller did make, and a driver never acts
below the version it has reached, but a driver that starts afresh could take
one an output later than its floor overtook.

The controller's output stream must not be trimmed past what its view
names. The fold keeps the stream from its cursor onward, not every record an
entry points at; a driver whose entry's record was trimmed waits until the
controller writes the resource again.

Cache `desired` stays for a controller that is not a workload, with the
second read below.

## Reporting observed state

A driver writes two things:

- An observed entry per resource in the `observed` cache: status, the
  desired version it last acted on (like Kubernetes' `observedGeneration`),
  the token it holds and the host. No host clock goes in it; when something
  was seen is the log's order. Controllers read this as the current picture.
- An event on `obs.<plugin>`, one stream for the plugin's drivers on every
  host, for each change, so controllers that need a recorded, replayable view
  fold the stream instead of reading the cache. A controller's inputs are
  fixed once it has output, so a stream per host could not reach a machine
  that joins later. The driver publishes with its own principal, which the
  broker records as the event's publisher, and the controller drops an event
  whose publisher is not the driver principal of the host the event names: a
  machine can report on itself and on no other. Brokers must record
  publishers for that. One machine could still flood the stream; it is cut
  off by revoking its principal.
  Events of two hosts have no order between them, and a driver that has just
  lost a resource can still publish one. A controller keeps, per resource, the
  event with the highest epoch, and the latest of those.
  This is the same choice the scheduler makes with `sys.facts`
  ([The scheduler's facts](design.md#the-schedulers-facts)).

Because controllers fold observed events as inputs, their decisions stay
replayable even though the drivers are not.

## Felix gaps

felixd files anything Felix does not do with the `felix-gap` label
([Risks](design.md#risks-and-what-this-surfaces-in-felix)). Driver workloads
would need these:

- **Stream and cache incarnations** (#133, open). A fencing token taken from a
  cache version must not repeat if the lease cache is deleted and created
  again under the same name. It would give the token and the action key an
  incarnation to carry; it does not fence anything itself.
- **A write guarded by another key's version.** An observed-state write should
  apply only while the writer's lease is still at the version it holds, and
  an intent write only while the desired entry is unchanged. Lease
  tokens come close, but a token stays valid until it expires. Whether the
  issue's design covers a guard on a second key is open
  ([GetFelix/felix#3611](https://github.com/GetFelix/felix/issues/3611)).
- **Leases that tolerate a WAN.** Edge hosts reach the lease shard over a
  link that drops for minutes. A lease that times out on every hiccup would
  move VMs for nothing. This is the edge-site question, a Felix design of
  its own. It would cut needless moves. It would not make a move safe: that is
  fencing's job ([GetFelix/felix#3610](https://github.com/GetFelix/felix/issues/3610)).

## The driver runtime (proposal, for NineLives #264)

NineLives' first driver runs VMs: one process per host, started by init
under its own user with no capabilities. What it needs from felixd, and how
felixd's design answers each part:

1. **A library, not a workload kind.** A driver is a separate process that
   links a felixd crate, `felixd-driver`, built on the Felix client and
   `felixd-core`, with no Wasm runtime and no agent. felixd does not start or
   supervise it. This settles the first open question below for drivers.
2. **Per-resource claims, fenced by an epoch.** `claim(resource)` claims a
   lease in cache `driver-leases` under the resource's key and takes the next
   epoch for it from `driver-epochs`, as a node takes a workload's
   ([Leases](design.md#leases-and-failure-detection)). The epoch is the
   fencing token: kept for the whole hold, above every earlier claim's, and
   it survives the lease cache being recreated. The claim renews at a third
   of the TTL and reports each change to the caller as held, in doubt (no
   renewal landed for two thirds of the TTL, whether they fail or go
   unanswered) or lost (a refused renewal). A renewal whose answer was lost
   moves the version too, so a refused one is read back first: a lease that
   still names this claim's epoch is still held. `release` deletes it at the
   version held. One lease per VM to start, as NineLives
   prefers. The epoch alone repeats if `driver-epochs` is lost too; carrying
   it on every intent in the action log, as a node carries its epoch on every
   output record, is how a later claim finds the highest one used, once the
   resource's log can be named (open: a resource moves between hosts' logs).
3. **One host claim per plugin, for the host's streams.** A resource's lease
   token cannot write a stream named after the host: Felix's lease
   templates name a stream or cache key after the lease's own key. So the
   driver also claims `<host>.<plugin>` in cache `driver-hosts`, and that
   lease's token writes the host's action log through a template on
   `drv.{driver-hosts}.actions`. Separate caches keep
   a resource key from ever naming a host's stream.
4. **The action log**, `drv.<host>.<plugin>.actions`: a claim record when the
   host claim is taken, then intents and outcomes, each appended with
   `publish_if` at the tail the driver read, so a driver that lost the host
   claim cannot append after the new one. A checkpoint is a record on the
   same stream, under the same condition, so a stale driver cannot move it
   back. It names the offset to read from on start, no later than the oldest
   intent still without an outcome, so none is left behind it.
5. **Desired and observed state.** Desired entries are read with their
   versions, and followed with a cache watch. A change delivered live has its
   version as its offset. A value the watch delivers from what the cache
   holds, at the start or after falling too far behind, may not: compaction
   copies it to a later offset and keeps its version. The driver takes such a
   value as word of a change and reads the key for its version, or one entry
   would look like two and be acted on twice. Observed entries, one per resource in cache `observed`
   under the resource's key, are written with the resource's lease token,
   through a template on that cache's `{driver-leases}` key, so only the
   resource's holder writes them. Events go to the plugin's stream,
   `obs.<plugin>`, with the driver's own principal.

Felix gaps, unchanged from above: deleting a disk waits for a write guarded
by another key's version (GetFelix/felix#3611), and the incarnation in an
action key for felixd#133. Creating, starting, stopping and growing a VM need
neither.

**Names.** A lease key is expanded into a stream name or a cache key, so
every key is a Felix identifier: letters, digits, `-`, `_` and `.`.

- A plugin is named by its stream name, such as `vm-qemu` for
  `ninelives:vm-qemu`: unique in the cluster, checked when it is installed,
  and with no `.`, so a host key `<host>.<plugin>` splits at its last `.`
  whatever the host is called.
- A resource key is the plugin's to shape, and starts with `<plugin>.`, since
  every plugin shares `driver-leases` and `driver-epochs` and ids repeat
  across plugins and kinds. NineLives uses `<plugin>.<kind>.<id>`, such as
  `vm-qemu.vm.vm-7f3c`. A claimer is made for one plugin and refuses a key
  without its prefix.
- The claimer's check stops a mistake, not a driver that was broken into. The
  grants do: a plugin's drivers may write `driver-leases/<plugin>.*` and
  `driver-epochs/<plugin>.*` and no other keys there, and a host's driver
  only its own `<host>.<plugin>` in `driver-hosts` and its epochs. Within one
  plugin a driver can still claim any host's resource once its lease lapses,
  as it must to take one over.

**When a target has seen a higher epoch.** A target refuses an epoch below
the highest it has seen for the resource. If `driver-epochs` is lost, and
the action log that carries the epochs cannot be read, every new claim on
the resource is below it and is refused forever. A target also refuses a
driver that was replaced, so a refusal alone proves nothing: the driver first
renews, which only the current holder can. If it still holds the claim, and the
target named the highest epoch it holds, it may raise the resource's counter to
that floor, a conditional write that only moves it forward, and claim again
above it. Only a principal that may write `driver-epochs` can, which is
every driver of the plugin: raising adds nothing to what that grant already allows. What
it guards against is a wrong or hostile floor from a target, which could use
up the counter: a floor above 2^48 is refused, and the resource waits for an
operator. Claims take epochs one at a
time, so no honest counter gets near it, and a counter raised to it still
has the rest of the range for claims.

What NineLives' shape changes: keys as above; events are per plugin,
`obs.<plugin>`, not per host; and a driver holds a host claim besides its
resource claims.

## Open questions

- Is a driver a felixd workload kind with its own spec, or a separate process
  felixd supervises like a native program
  ([Native programs](design.md#native-programs-and-the-bootstrap-boundary))?
  For NineLives' drivers: neither, a process of its own that links
  `felixd-driver` ([The driver runtime](#the-driver-runtime-proposal-for-ninelives-264)).
- One driver per host per resource type, or one per resource? One lease per VM
  is simple to reason about but means thousands of leases on a large host.
- Which fencing token: the lease version, the epoch, or both? Proposed: the
  epoch, per resource.
- Where the per-resource counter lives if leases are per host.
- Destructive steps on a possibly stale desired entry (above).
- What evidence a scheduler needs before moving a VM off a silent host.
- How a driver adopts resources it did not create, on a hypervisor that
  already runs VMs.
- How long the action log is kept, and what `felixd check` reports once its
  head is trimmed.
