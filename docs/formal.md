# The formal model

`specs/Felixd.tla` models one workload: nodes that claim it through the `leases` cache, take an
epoch from `epochs`, and fold its input into `wl.<id>.out` and `wl.<id>.snap` with
`publish_if`. TLC checks it under each `.cfg` beside it. `scripts/check_tla.sh` runs them all
and holds each to its registered outcome; the `tla` job in CI runs the script, the `tla-trim` job its trimming configurations ([Trimming](#trimming)), and the `tla-intensity` job its restart intensity ones ([Restart intensity](#restart-intensity)).
`specs/FelixdSpecs.tla` models spec history on the same stream, and the `tla-specs` job checks
it ([Spec history](#spec-history)).
`specs/FelixdMerge.tla` models the merge log of a workload with several inputs, and the
`tla-merge` job checks it ([Several inputs](#several-inputs)).
`specs/FelixdAdmission.tla` models admission's projection and the gate a spec record passes
before it runs, and the `tla-admission` job checks it ([Admission](#admission)).
`specs/FelixdPlacement.tla` models placement groups, and the `tla-placement` job checks it
([Placement groups](#placement-groups)).
`specs/FelixdAssignments.tla` models the placement rules for a workload in no group, and the
`tla-assignments` job checks it ([Placement rules](#placement-rules)).
`specs/FelixdActuation.tla` models an effect request that acts on a target outside Felix and the
fence that keeps a stale holder from acting, and the `tla-actuation` job checks it
([Effect targets](#effect-targets)). `specs/FelixdAlarm.tla` models a workload's alarm and the
holders that fire it, and the same job checks it ([Alarms](#alarms)).
`Felixd.tla` and `FelixdMerge.tla` also model trimming and the deletion it allows
([Trimming](#trimming)).

```bash
scripts/check_tla.sh                 # every configuration (needs Java 11+)
scripts/check_tla.sh FelixdNoMarker  # one
TLC_SIMULATE=100000 scripts/check_tla.sh FelixdFull  # random behaviours, not every state
TLA_MODULE=FelixdSpecs scripts/check_tla.sh          # the spec history model
TLA_MODULE=FelixdMerge scripts/check_tla.sh          # the merge log model
TLA_MODULE=FelixdAdmission scripts/check_tla.sh      # the admission model
TLA_MODULE=FelixdPlacement scripts/check_tla.sh      # the placement groups model
TLA_MODULE=FelixdAssignments scripts/check_tla.sh    # the placement rules model
TLA_MODULE=FelixdActuation scripts/check_tla.sh      # the effect target model
TLA_MODULE=FelixdAlarm scripts/check_tla.sh          # the alarm model
```

## What it checks

| Invariant | Says |
|---|---|
| `OutputsExact` | The output records, in stream order, are a prefix of the deterministic outputs of the inputs in order: no duplicate, no gap. |
| `EpochMonotone` | Epochs on `.out` and on `.snap` never decrease (generation-start records excepted). |
| `NoInterleave` | Once an owner has begun, nothing from an earlier epoch lands after that point on `.out`. An owner begins when its claim record lands, or without the marker, when it reads the tail to resume. |
| `NoStaleFailure` | `failed` in the spec follows a failure record on `.out`, that record landed before any later owner began, and only generation-start records land after it (the model has one spec version; a resubmit's run lands after it in the code). The same holds for a needs-operator record, so it is written once and no claim lands after it. Without `FailRecord`: no node writes `failed` while the lease is not its own. |
| `NoPoison` | No node finds the streams impossible to resume from. The model is deterministic, so every such finding would fail a healthy workload. |
| `UniqueEpoch` | No two claims that run, or have records or requests in flight, share an epoch. |
| `SnapshotsSplit` | For each snapshot (X, T), the output records below offset T are of inputs up to X and the rest are of later inputs. |
| `RestoreIntact` | After a trim and the deletion it names, the snapshot a resume restores is still on `.snap`, and so are the inputs from its step on ([Trimming](#trimming)). Only configurations with `MaxTrims` above 0 can break it. |
| `NoRunPastLimit` | No output lands under a claim whose takeovers, counted on the stream up to and including that claim, are past `max_takeovers` ([Restart intensity](#restart-intensity)). Only configurations with `Intensity` can break it. |

Under weak fairness of every node's own steps, of delivery and of expiry, `FelixdLive` checks
`FreeIsClaimed` (a free, running workload is claimed) and `EventuallyDone` (every output is
written, or the workload failed). Both allow for a workload left to an operator: once a
needs-operator record is on `.out`, no node claims it again. Its local faults cover a failing node that crashes between the
failure record and the spec write: the next owner finds the record and writes the spec.

## Configurations

No single configuration turns every mechanism on at full size: with two inputs, three claims, a
crash and a generation-start record together, the state space is too large to check in CI. The passing
configurations split those across smaller models, each checked exhaustively with node symmetry.
Each twin turns one mechanism off, or drops one assumption, and must find the named violation.
Every configuration has two nodes.

Distinct states and times are from TLC 1.7.4 with `-workers 4` on the CI runner (`ubuntu-latest`),
where the whole script takes 21 to 30 minutes, depending on the runner, under the job's 45-minute limit.
The trimming configurations (`FelixdTrim*`) run in their own job, `TLA_MODULE=FelixdTrimming`, so they
do not count toward that limit. Their times below are from a laptop and not yet
measured on the runner. A twin's count varies a little between runs,
since TLC stops at the first violation a worker finds.

| Configuration | Expected | Model | Distinct states | Time |
|---|---|---|---|---|
| `Felixd` | pass | two inputs, two claims, a crash, a clock fault, a snapshot | 6,446,504 | 2 min 48 s |
| `FelixdGen` | pass | one input, two claims, a generation-start record, a clock fault, a snapshot | 9,807,531 | 3 min 46 s |
| `FelixdThree` | pass | one input, three claims, a clock fault, a snapshot | 20,207,128 | 7 min 47 s |
| `FelixdIdle` | pass | an input with no output, then one with two | 2,161,306 | 52 s |
| `FelixdRecreate` | pass | `epochs` recreated once, while every live epoch is on a record | 2,356,734 | 56 s |
| `FelixdFailWindow` | pass | one input, two claims, a clock fault anywhere in the failure path | 395,543 | 10 s |
| `FelixdLive` | pass | no timing faults, local faults; liveness | 318,874 | 47 s |
| `FelixdPartial` | pass | an input with no output, then a batch of two that may land in part, a crash, a clock fault | 9,489,712 | 4 min 5 s |
| `FelixdNoMarker` | `NoInterleave` | the claim record off | about 9,000 | 1 s |
| `FelixdNoFloor` | `EpochMonotone` | the epoch floor off | about 43,000 | 2 s |
| `FelixdNoConfirm` | `NoStaleFailure` | the `Confirmer` and the failure record off | about 2,000 | under 1 s |
| `FelixdNoFailRecord` | `NoStaleFailure` | the failure record off, with a clock fault allowed between an applied confirm and the spec write | about 3,000 | under 1 s |
| `FelixdNoReplayGuard` | `OutputsExact` | the `replaying` guard on snapshots off | about 60,000 | 2 s |
| `FelixdNoReplayGuardSplit` | `SnapshotsSplit` | the same | about 26,000 | 2 s |
| `FelixdRecreateAnytime` | `UniqueEpoch` | `epochs` recreated while an epoch is on no record | about 1,500 | under 1 s |
| `FelixdTailFold` | `NoPoison` | the fold on event offsets off (#67) | 20 | under 1 s |
| `FelixdNoLaterEpochWins` | `EpochMonotone` | reconcile's later-epoch rule off | about 21,000 | 2 s |
| `FelixdPartialNoIndex` | `NoPoison` | the fold skipping whole inputs, not outputs by index | about 700,000 | 14 s |
| `FelixdTrim` | pass | an input with an output, then one with none, two claims, a crash, a clock fault, two snapshots, a trim that keeps the last snapshot | 1,995,590 | about 30 s |
| `FelixdTrimKeepTwo` | pass | the same, with a trim that keeps the last two | 1,687,132 | about 25 s |
| `FelixdTrimTwice` | pass | an output, an idle input and another output, two claims, a crash, three snapshots, two trims that each keep the last snapshot | 7,344,956 | about 1 min 45 s |
| `FelixdTrimNoOwn` | pass | the same as `FelixdTrim`, with the own-snapshot rule off | 1,995,590 | about 30 s |
| `FelixdTrimOldest` | `RestoreIntact` | the input floor from the oldest kept record's step, not the lowest | about 25,000 | under 1 s |
| `FelixdTrimAnyTime` | `RestoreIntact` | a trim allowed at any time, not only right after the ack of the holder's snapshot | about 220,000 | under 5 s |

`FelixdFull` has everything at once, with a second input whose batch of two may land in part. The `TLA nightly` workflow walks three million random
behaviours of it with `TLC_SIMULATE`, which takes about five minutes on an Apple M-series laptop. A
simulation can miss a violation that exhaustive checking would find, so it backs the passing
configurations rather than replacing them.

`FelixdNoMarker` is the fence before #80, and its trace is the gap the claim record closes: a stale
owner's append lands after the new owner has resumed, when the new owner has not written yet. Determinism makes
the content right, so `OutputsExact` still holds there; `NoInterleave` is what a merge log or an
effect stream would need.

`FelixdNoFailRecord` is the failure path before #70, and its trace is the gap PR #68 names: the
confirm and the spec write are two calls, and a suspend or a broker clock jump between them lets
a node fail a workload another node now holds. The failure record closes it (`FailRecord`): it is
appended with `publish_if` at the tail just read, unless the last record there is from a later
epoch, so it lands only before any later owner has begun, and the spec's `failed` follows from
it. With the record, the passing configurations no longer need the `FaultsInFailWindow`
assumption, and `FelixdFailWindow` checks that window on its own. The `Confirmer` is then no
longer needed for `NoStaleFailure` (TLC passes with it off and the record on); the code keeps
it so a node that has lost its lease does not try.

`FelixdRecreateAnytime` pins the one assumption design.md states for epochs.

## How actions map to the code

Paths are from the repository root, as of workload contract 0.2.

| Action | Code |
|---|---|
| `Claim` | `cache_put_if` on absent with the TTL: `crates/agent/src/lease.rs:180-193`; the agent's retry loop: `crates/agent/src/agent.rs:405-500` |
| `TakeEpoch` | the floor, `written_epoch` over the last records of `.out` and `.snap`: `crates/agent/src/agent.rs:698-719`; the counter read and `next_epoch`: `crates/agent/src/lease.rs:212-220`, `crates/core/src/lease.rs:53-55` |
| `PutEpoch` | `put_epoch_if` at the version read: `crates/agent/src/lease.rs:221-226`; a refusal releases the claim: `crates/agent/src/lease.rs:194-198` |
| `PutLease` | the lease rewritten with the epoch at the claim's version: `crates/agent/src/lease.rs:227-248` |
| `Marker`, `MarkerAck`, `MarkerRetry` | `OutputLog::claim` with the tail read with the floor, and `check_found` on the last record and the records past the tail: `crates/agent/src/output.rs:249-379`, `crates/agent/src/agent.rs:464-472`; the record is `encode_claim_under`: `crates/core/src/output.rs:260-270` |
| `Probe` | `OutputLog::claim` once the claim has landed: the tail and `check_found` on the last record: `crates/agent/src/output.rs:256-265` |
| `ReadSnap` | the last snapshot, passing over chunk records, and the superseded check on the last record of any kind: `crates/agent/src/runner.rs:295-304`, `crates/agent/src/snapshots.rs:55-83` |
| `ReadOut` | the last output passing over claims, the superseded check and `resume::fold`: `crates/agent/src/runner.rs:305-323`, `crates/agent/src/runner.rs:618-638`, `crates/core/src/resume.rs:104-137` |
| `Step` | `Steps::step`, with `already_written` and `Written::check`: `crates/agent/src/runner.rs:420-457`, `crates/core/src/resume.rs:70-77`, `crates/agent/src/runner.rs:651-670`. A rejection is the step's one output, at index 0 |
| `OSend`, `OAck` | `OutputLog::append`, with the fence check before each write: `crates/agent/src/output.rs:393-436` |
| `Reconcile` | `skip_written` and `output::reconcile`: `crates/agent/src/output.rs:438-489`, `crates/core/src/output.rs:520-569` |
| `TrimStep` | `Runner::trim` after a snapshot, with `trim::plan`: `crates/agent/src/runner.rs`, `crates/core/src/trim.rs` |
| `DeleteSnaps` | `Steps::delete_trimmed` and `retention::trim_stream`, after the trim record has landed and again when a holder resumes: `crates/agent/src/runner.rs`, `crates/agent/src/retention.rs`, `crates/core/src/trim.rs`. The model does not cover the trim record taking an offset on `.snap`, which the snapshot write then meets as a changed tail, nor a trim at another writer's tail (the code gives up there) |
| `DeleteInputs` | `Steps::delete_shared` and `felixd_core::readers`: the code deletes an input only below the lowest floor of every reader, and `.out` below the lower of its own need and its readers' floors. The model has one workload, which is every reader of its input, so it deletes what the trim record names, once the record has landed. Shared deletion is not modelled ([Not modelled](#not-modelled)) |
| `Continue`, `SnapSend` | the snapshot cadence and the `replaying` guard: `crates/agent/src/runner.rs:459-464`, `crates/core/src/resume.rs:82-85` |
| `SSend`, `SAck`, `SRefused`, `SLost` | `snapshot` and `write_snapshot`: `crates/agent/src/runner.rs:468-577`. `SSend` is the write that holds the manifest; chunk records written before it are inert until a manifest names them, so the model leaves them out |
| `Sup` | `Outcome::Superseded` and the confirm: `crates/agent/src/agent.rs:814-832` |
| `LocalFault` | the `fail-workload` test fault, or any trap only this node hits: `crates/agent/src/agent.rs:765-767` |
| `ConfirmFail` | `mark_failed` up to the confirm: `crates/agent/src/agent.rs:969-1023`; the `Confirmer`: `crates/agent/src/lease.rs:258-271` |
| `FailSend`, `FailAck`, `FailRetry` | `record_failure` and `record_needs_operator` over `append_last`: `crates/agent/src/output.rs:56-197`; the records are `encode_failure` and `encode_needs_operator`: `crates/core/src/output.rs:272-297`. A retry reads the tail again in `append_last`'s loop, or confirms again in `mark_failed`'s or `record_needs_operator`'s once that loop gives up |
| `NeedsOperator` | a problem found before the claim, which the node then claims only to record (`before_claim` and `own`: `crates/agent/src/agent.rs:405-571`), or once the claim is on the stream, when the spec is checked again, a restore runs out of fuel, or the input holds a record kind this build does not read or ends before the inputs already stepped (`Outcome::NeedsOperator`); recorded by `record_needs_operator`: `crates/agent/src/agent.rs:895-960` |
| `Park` | the lease released and the task left waiting for a spec change: `own`, `Ended::NeedsOperator`. A needs-operator record found by `check_found` (`crates/agent/src/output.rs:345`) or before the claim (`recorded_needs_operator`: `crates/agent/src/agent.rs:573`) leads here |
| `Derive` | `write_failed`: `crates/agent/src/agent.rs:1053-1089`; after a record found by `check_found` or `reconcile`, `Outcome::FailedOnStream`: `crates/agent/src/agent.rs:803-813` |
| `WriteFail` | the spec written straight after the confirm, as before #70; only with `FailRecord` off |
| `Renew` | `hold` and `renew` in `crates/agent/src/lease.rs` |
| `LocalDeadline`, `StopLocal` | `Fence::holds`, `Fence::held` and the 2/3 TTL pause in `crates/agent/src/lease.rs`; `stop_after` in `crates/core/src/lease.rs`. `StopLocal` is the renewals ending, which ends the run |
| `ClockFault` | a suspend (the monotonic clock stops) or the `leases` leader's clock jumping: design.md, Leases and failure detection |
| `Expire` | the broker's TTL expiry (Felix `docs/cache-on-log.md`, TTL) |
| `Deliver`, `Timeout` | `publish_if` landing at any later time, and an answer that never comes; the `drop-*` and `lose-*-answer` test faults: `crates/agent/src/faults.rs` |
| `DeliverPrefix` | a `Quorum` leader change that keeps part of a batch and answers with an error (Felix `docs/atomic-commit.md`, What atomic covers); the `append-prefix` test fault: `crates/agent/src/faults.rs` |
| `GenStart` | Felix's generation-start record on a new shard leader |
| `Crash`, `Restart` | an agent killed and started again under the same node id |
| `Recreate` | the `epochs` cache recreated |
| `Stuck` | a run whose retries made no progress for `--stuck-after-ms`: `stuck::retry` gives up and `own` calls `record_degraded`: `crates/agent/src/stuck.rs`, `crates/agent/src/agent.rs`. Only configurations with `MaxDegraded` above 0 take it |
| `DConfirm`, `DSend`, `DAck`, `DRetry` | `record_degraded`: the fence, the spec read and the confirm before each try, then `output_log::record_degraded` over `append_last` with `degraded_found` on the last record, and the lease deleted whether or not the record landed (`Release`): `crates/agent/src/agent.rs`, `crates/agent/src/output.rs`; the record is `encode_degraded`: `crates/core/src/output.rs` |
| `Tick` | the broker's clock moving on, which stamps each record as it lands. Only `Intensity` configurations take it |
| `ReadSnap` (count) | the restart count before the snapshot is read: `intensity::refuse_over_limit` after the claim and the spec recheck, on every attempt: `crates/agent/src/runner.rs:515-521`, `crates/agent/src/intensity.rs`; the walk is `felixd_core::intensity::Takeovers`: `crates/core/src/intensity.rs`. Over the limit the node writes a needs-operator record (`FailSend`) |

### The claim record, as modelled

The model follows `OutputLog::claim` as merged in #80:

- The claim record is written at the `.out` tail read with the epoch floor, not at a fresh tail.
  A fresh tail would let a node frozen between taking its epoch and writing its claim land the
  claim after a later owner's.
- On refusal or a lost answer, the owner reads past its expected tail: a record from a later
  epoch means superseded, its own claim means an earlier attempt landed, and anything else means
  it claims again at the new tail.
- The claim comes before the snapshot is read, and the resume works below the tail after the
  claim.
- A resume after an error does not claim again (`Probe`). It reads the tail and stops if the last
  record of any kind, claims included, is from a later epoch.
- The resume's own superseded check and fold use the last output, passing over claims, and
  `Written::check` passes over claims when comparing skipped outputs.
- A failure record found last before the claim's tail, among the records past it, or at an
  owner's expected tail ends the run, and the owner writes `failed` into the spec (`Derive`).
- `.snap` gets no claim record. A stale owner's snapshot can still land after a takeover; the
  model shows that is safe under determinism (`SnapshotsSplit`, `EpochMonotone`).

The floor read and the counter read are one atomic step in the model (`TakeEpoch`); in the code
they are several reads after the claim has won.

## Abstractions

- **Time** is not a number. A holder's deadline passing is an action. The broker expires a lease
  only once its holder has stopped by its own clock, which is what the 1/3 TTL margin buys, unless a
  `ClockFault` has put them out of step. An applied renewal puts them back in step. Clock rate
  drift and node clock skew are inside that margin: no node compares its clock with another's.
- **Determinism** is assumed: an input's outputs are a fixed function of its offset. Payloads are
  the `(input offset, index)` pair. A rejection is an output, and an output's name and key are part
  of its payload.
- **Snapshot chunks** are not modelled. A snapshot is its manifest record; the chunk records written
  before it are read only through a manifest that names them.
- **Snapshots** are taken whenever an owner chooses, which covers `snapshot_every`,
  `snapshot_every_ms` and `snapshot_every_fuel`.
- **Cache calls** are atomic and answered. Only stream appends are delayed, reordered, or left
  unanswered.

## Spec history

`specs/FelixdSpecs.tla` models which spec each owner runs. Spec records are numbered in
`sys.specs` order, and each has a module and input. A node reads the spec through its own
`workloads` view, which moves only forward and may lag, so a stale node holds an older spec.
Three kinds of record land on `.out`: claims, which carry the spec their owner runs and the
floor, the highest spec claimed so far including its own; needs-operator records, which name
their writer's spec; and outputs. Leases and epochs are reduced to the claim's fence, which
`Felixd.tla` checks: a claim lands only at the tail its owner read, and an owner writes only
while its claim is the last claim or needs-operator record. Any node may begin a claim at any
time, as if the lease had expired.

A node checks the spec before the lease claim (`refuse_stale_or_foreign`) and writes nothing
if it is stale. A spec whose module or input differ from the first claim's is recorded as
needing an operator, as is any other problem found before the claim. Otherwise it claims at the
tail it read, carrying the floor below that tail. A refused claim reads the records past the
tail, raises its floor from their claims and needs-operator records, and claims again. Once the
claim is on, the node checks again and either runs or leaves the claim there and stops. The
check passes over needs-operator records when it finds the first claim, and counts them toward
the floor.

| Invariant | Says |
|---|---|
| `OutputLineage` | Every output was written under the first claim's module and input. |
| `FloorMonotone` | Claim floors never decrease along the stream. |
| `RanMonotone` | The specs of claims whose owner ran them never decrease along the stream. |
| `NoRunBelowFloor` | No owner runs, and no output is written under, a spec below the highest spec claimed or recorded before its claim. |
| `CheckMatchesRun` | `felixd check` (`specs_applied` and `judged_under`) replays each output under the module, input and spec its writer ran, counts every claim that ran, and passes over every claim its owner refused for a reason on the stream at or before it. |

A claim refused only for a record that landed after it, or whose owner stopped before checking
it, is left out of `CheckMatchesRun`: the stream cannot say whether it ran, and such a claim
never governs an output, since the next claim that runs replaces it. It can still decide the
limits `felixd check` replays the inputs after the last output under.

| Configuration | Expected | Model | Distinct states | Time |
|---|---|---|---|---|
| `FelixdSpecs` | pass | two nodes, an edit and then a module change, three claims, a needs-operator record, two inputs | 2,450,721 | 53 s |
| `FelixdSpecsStale` | pass | three nodes, an edit and then an input change, three claims, one input | 7,286,048 | 2 min 50 s |
| `FelixdSpecsNoFloorCarry` | `RanMonotone` | a claim carries only its own spec | about 3,400 | under 3 s |
| `FelixdSpecsNoRetryFloor` | `FloorMonotone` | a refused claim does not raise its floor from the records past the tail | about 1,900 | under 3 s |
| `FelixdSpecsNoNopFloor` | `NoRunBelowFloor` | needs-operator records do not count toward the floor (#127, second defect) | about 1,300 | under 3 s |
| `FelixdSpecsNopFirst` | `OutputLineage` | the first claim is the first record, needs-operator records included (#127, first defect) | about 11,000 | under 3 s |
| `FelixdSpecsNoHistory` | `OutputLineage` | no refusal of a changed module or input | about 4,300 | under 3 s |
| `FelixdSpecsNoPostCheck` | `RanMonotone` | the refusals only before the lease claim | about 2,600 | under 3 s |
| `FelixdSpecsCheckNopFirst` | `CheckMatchesRun` | `felixd check` takes the first record as the first claim | about 1,800 | under 3 s |
| `FelixdSpecsCheckNoNopFloor` | `CheckMatchesRun` | `felixd check` does not raise the floor on needs-operator records | about 1,300 | under 3 s |
| `FelixdSpecsCheckNoRefusal` | `CheckMatchesRun` | `felixd check` counts a claim below the floor before it | about 1,300 | under 3 s |
| `FelixdSpecsCheckNoLineage` | `CheckMatchesRun` | `felixd check` counts a claim with another module or input | about 2,100 | under 3 s |

The twins have two nodes, two claims, a needs-operator record and two inputs. Counts and times
are from the `tla-specs` job on the CI runner. `FelixdSpecsFull` has three nodes, four claims,
a needs-operator record and two inputs; it passed 13.8 million distinct states in six minutes
without finishing, so the `TLA nightly` workflow walks it with `TLC_SIMULATE` instead.

| Action | Code |
|---|---|
| `Learn` | a node's `workloads` read moving forward: `specs::project` and `moves_forward` |
| `Begin` | `refuse_stale_or_foreign` before the lease claim, and the pending problem: `crates/agent/src/agent.rs` |
| `Start`, `ClaimLand` | `OutputLog::claim`: the floor from `specs::claim_floor` and the records past the tail: `crates/agent/src/output.rs`; `encode_claim_under`: `crates/core/src/output.rs` |
| `Recheck` | `refuse_stale_or_foreign` once the claim is on: `crates/agent/src/runner.rs` |
| `Record` | `record_needs_operator`: `crates/agent/src/agent.rs` |
| `Emit` | `OutputLog::append`, fenced by the claim |
| `Stop` | a crash, a lost lease, or a superseded owner |

Not in this model: failures, snapshots, epochs (`Felixd.tla`), inputs with no output, and
`felixd run`'s own history check, which the agent's refusal backs.

## Several inputs

`specs/FelixdMerge.tla` models a workload with several inputs: the merge log, `wl.<id>.merge`,
and the outputs stepped from it on `.out`. An input record is its input and offset, and its
output is a function of it. A step's number is its entry's offset on the merge log, and its
output names it.

A holder takes an epoch above the counter and the last `.out` record, and claims `.out` at the
tail it read with that floor. Only then does it claim the merge log, at a tail it reads then: it
stops if the last record there is from a later epoch, and does not claim again over a record of
its own epoch. It resumes from the last output. It steps the entries from there up to its claim,
which covers entries an earlier holder merged and never stepped, and then merges records from
the inputs in any order, up to `PerWrite` in one append, stepping each batch once it is on the
log. Every append to either stream is `publish_if` at the tail its holder expects, stamped with
its epoch. A refused append, or one whose answer was lost, reads the records past the tail: its
own are taken as written and a later epoch stops it. Anything else, or a lost answer after the
retries, ends the run, and the holder starts again under the same lease without claiming `.out`.

As in `FelixdSpecs.tla`, leases are reduced to the fence: any idle node may begin at any time, as
if the lease had expired, and a stale holder keeps running until a later record stops it.
Requests may land late, after their sender stopped waiting, or not at all, and a batch of
entries may land in part. A holder may crash at any point, including between a merge append and
its steps. The `epochs` cache may be recreated while every epoch a holder or a request in flight
could still write is on `.out`, the assumption design.md states.

| Invariant | Says |
|---|---|
| `MergeExact` | Every record of every input is on the merge log at most once and in its input's order, and each record's `next` follows from the entries up to it. |
| `MergeEpochMonotone` | Epochs on the merge log never decrease, and nothing from an earlier epoch lands after a later holder began there. |
| `EntriesClaimed` | Every entry follows a claim of its own epoch, with no other claim between (`felixd check`'s `MergeUnclaimed`). |
| `OutputsFenced` | The same as `MergeEpochMonotone`, for `.out`. |
| `OneWriter` | One holder writes under each epoch, on both streams. |
| `OutputsFollowMerge` | The outputs on `.out` are a prefix of the outputs of the merge log's entries, in log order: no gap, no duplicate. |
| `StepsFollowMerge` | Each output names the offset of the entry it was stepped from, in increasing order, so a replay of the log steps the same records in the same order. |
| `RestoreIntact` | After a trim and the deletion it names, the snapshot a resume restores still has the merge log from its entry on and the input records after its entry's `next` ([Trimming](#trimming)). |

| Configuration | Expected | Model | Distinct states | Time |
|---|---|---|---|---|
| `FelixdMerge` | pass | two inputs (two records and one), three holders, a crash mid-merge, a lost answer, batches of up to two | 7,212,850 | 5 min 56 s |
| `FelixdMergeLost` | pass | two inputs (two records and one), two holders, two lost answers or timeouts, a batch of two that lands in part | 2,814,975 | 1 min 59 s |
| `FelixdMergeRecreate` | pass | one record on each input, three holders, a crash, `epochs` recreated once | 157,557 | 7 s |
| `FelixdMergeNoSkip` | pass | the same-epoch skip off, a crash and a lost answer | 91,744 | 4 s |
| `FelixdMergeNoClaimExact` | pass | no merge claim, a crash and a lost answer; checks only `MergeExact`, `OneWriter`, `OutputsFollowMerge` and `StepsFollowMerge` | 65,121 | 3 s |
| `FelixdMergeNoClaim` | `EntriesClaimed` | no merge claim: the first entry follows no claim of its epoch | about 80 | under 3 s |
| `FelixdMergeNoClaimFence` | `MergeEpochMonotone` | no merge claim: a stale holder appends after the new holder read the tail | about 250 | under 3 s |
| `FelixdMergeNoClaimCheck` | `MergeEpochMonotone` | the claim does not check the last record: a holder frozen after its `.out` claim claims the merge log after a later holder | about 350 | under 3 s |
| `FelixdMergeNoCatchUp` | `OutputsFollowMerge` | the entries before the claim not stepped: a holder that crashed between its merge append and its steps leaves a gap | about 2,300 | under 3 s |
| `FelixdMergeBeforeOut` | `OneWriter` | the merge log claimed before `.out`, with `epochs` recreated | about 250 | under 3 s |
| `FelixdMergeNoSameBytes` | `StepsFollowMerge` | reconcile takes any record of its own epoch past the tail as the entry it sent | about 240 | under 3 s |
| `FelixdMergeTrim` | pass | one record on each input, the second with no output, two holders, two snapshots, a trim that keeps the last snapshot | 86,958 | under 3 s |
| `FelixdMergeTrimKeepTwo` | pass | the same, with a trim that keeps the last two | 55,420 | under 3 s |
| `FelixdMergeTrimOldest` | `RestoreIntact` | the floors from the oldest kept record's step, not the lowest | about 15,000 | under 3 s |

Every configuration has two nodes. Counts and times are from the `tla-merge` job on the CI
runner, where the whole script takes about eight and a half minutes. `FelixdMergeFull` has two records on each input, four holders, two crashes, two lost
answers, a partial batch and a recreated `epochs`; the `TLA nightly` workflow walks it with
`TLC_SIMULATE`.

`FelixdMergeBeforeOut` is why the merge claim waits for the `.out` claim. The epoch floor reads
`.out`, not the merge log, so a holder that claims the merge log and crashes before its `.out`
claim leaves an epoch the floor does not see. Once `epochs` is recreated, the next holder takes
the same epoch, finds that claim last, takes it as its own, and writes under it too. Claiming
`.out` first keeps the merge log's highest epoch at or below `.out`'s.

`FelixdMergeNoSkip` passes: claiming again over a claim of the holder's own epoch only adds a
record, so the skip is not a guard.

The merge claim does not keep the log or the outputs exact: `FelixdMergeNoClaimExact` passes
without it, because a stale holder's entry that lands after the new holder read the tail makes
the new holder's next append fail as `Diverged`, and it reads the log again. What the claim buys
is that this never happens: from the claim on, an earlier holder's append is refused, so a
holder past its claim never retries for that reason, and `felixd check` can require every entry
to follow its own epoch's claim (`MergeUnclaimed`, `EntriesClaimed`). The two `NoClaim` twins
show those two effects.

A holder steps the entries it sent at the offsets it believes they landed at, not what it reads
back, so `StepsFollowMerge` checks reconcile. `FelixdMergeNoSameBytes` is a holder whose append
timed out and that ended the run, merged another record at the same tail, and found the old
append there first: comparing epochs alone, it steps the new record at the old one's offset.

| Action | Code |
|---|---|
| `Begin` | the lease claim, the epoch floor and the `.out` tail: `crates/agent/src/agent.rs`, `crates/agent/src/lease.rs` |
| `OClaim`, `OClaimAns` | `OutputLog::claim`: `crates/agent/src/output.rs` |
| `MRead`, `MClaim`, `MClaimAns` | `MergeLog::claim`: `crates/agent/src/merge.rs`; the record is `merge::encode_claim`: `crates/core/src/merge.rs` |
| `Probe` | a run that ended in an error starting again under the same lease: `crates/agent/src/agent.rs` |
| `Resume` | the last output, `resume::fold` and the catch-up loop in `merged`: `crates/agent/src/runner.rs` |
| `Merge`, `MAns` | `merged`, `merge_and_step` and `MergeLog::append` with `merge::reconcile`: `crates/agent/src/runner.rs`, `crates/agent/src/merge.rs`, `crates/core/src/merge.rs` |
| `OSend`, `OAns` | `Steps::step` and `OutputLog::append`: `crates/agent/src/runner.rs`, `crates/agent/src/output.rs` |
| `QuietStep` | a step whose input produces no output |
| `SnapTake`, `SnapGiveUp`, `SnapLand` | `snapshot` and `write_snapshot`: `crates/agent/src/runner.rs` |
| `TrimStep` | `Runner::trim`, with `trim::plan`: `crates/agent/src/runner.rs`, `crates/core/src/trim.rs` |
| `DeleteMerge` | `Steps::delete_trimmed` and `retention::trim_stream`: `crates/agent/src/runner.rs`, `crates/agent/src/retention.rs`. The model does not cover the trim record taking a merge log offset, which the next merge append meets as a changed tail, nor a trim at another writer's tail |
| `DeleteInputs` | `Steps::delete_shared`, with one workload standing for all readers of its inputs, as in `Felixd.tla` ([Not modelled](#not-modelled)) |
| `Deliver`, `LoseAnswer`, `Timeout`, `DeliverPrefix` | `publish_if` landing late or not at all, and the `drop-*`, `lose-*-answer` and `append-prefix` test faults: `crates/agent/src/faults.rs` |
| `Crash` | an agent killed, or `crash-after-merge` |
| `Recreate` | the `epochs` cache recreated |

Not in this model: failure and needs-operator records, generation-start records, snapshot chunks,
and the gap read-back, which the model covers by letting a holder merge any input's next record.
Snapshots, and entries with no output (`Quiet`), appear only in the trimming configurations.

## Admission

`specs/FelixdAdmission.tla` models admission (#114): the decisions on `wl.admission.out`, the
projector that copies the accepted ones to `sys.specs`, and the gate a node passes a spec record
through before it runs it. Admission's decisions are outputs of an ordinary workload, so their
exactly-once and fencing are `Felixd.tla`'s; here a decision lands in one step.

The rule it checks. Once `felixd init`'s marker exists, a spec record for a workload runs only
if the decision it names is on `wl.admission.out`, accepted that workload and exactly that spec,
and no verified record of the workload in the part of `sys.specs` the node read names a later
decision. A record is verified when its decision is all of those things. A request for a
reserved id (`admission`, `scheduler`) is rejected. The projector copies each accepted decision
with a conditional append at the tail it read, or appends a skip record for one whose module is
missing, and takes its progress from the latest decision any verified record names, so it keeps
nothing of its own across a restart or a failover.

The model starts after `felixd init`, with a record written before admission still on
`sys.specs` and `workloads` pointing at it. The marker is read fresh. An adversary can append
any spec record (any spec, no decision, any decision including one past the tail, or a copy of
an older record) and point `workloads` at any record. Projectors crash, and a stale one keeps
running beside a new one. Nodes crash, and read a prefix of `sys.specs` that only grows; a node
that read less after a restart is refused by the claim floor, which `FelixdSpecs.tla` checks.

| Invariant | Says |
|---|---|
| `OnlyAdmittedRuns` | After a check, a node runs the record `workloads` pointed at if it names the latest decision any verified record of the workload names in what the node read, and that decision is not a stop; otherwise it runs nothing. |
| `NoRollback` | A node never acts on a decision older than one it acted on, so a stop or a newer version is never undone. |
| `SkippedStaysSkipped` | No projector records a decision a projector passed over. |
| `ProjectedAtMostOnce` | Projectors record each decision at most once, in decision order. |
| `ReservedNeverViaIntake` | No request for a reserved id is accepted. |
| `LiveRuns` | With no adversary, every accepted request whose module is there is eventually acted on by a node, which runs it or something later (`FelixdAdmissionLive`). |

| Configuration | Expected | Model | Distinct states | Time |
|---|---|---|---|---|
| `FelixdAdmission` | pass | two projectors that crash and race, two decisions that may be rejected or stops, a forged record, two repoints | 6,827,780 | 1 min 26 s |
| `FelixdAdmissionSkip` | pass | missing modules uploaded late, a request for a reserved id, three decisions, two projectors that crash and race, a repoint | 4,277,794 | 55 s |
| `FelixdAdmissionForge` | pass | two forged records over three specs, a repoint, one projector, two decisions | 5,346,950 | 1 min 1 s |
| `FelixdAdmissionLive` | pass | `LiveRuns` with no adversary: two projectors, a crash, three decisions | 323,964 | 1 min 51 s |
| `FelixdAdmissionBeforeAt` | `OnlyAdmittedRuns` | the gate reads only the records before the one it checks, and is on only if admission's record is among them: the record written before admission runs | about 20 | under 3 s |
| `FelixdAdmissionForgedCount` | `OnlyAdmittedRuns` | every record naming a decision counts, verified or not: a forged record past the tail blocks the latest admitted record | about 650 | under 3 s |
| `FelixdAdmissionOldRecord` | `NoRollback` | a record is superseded by a later record, not a later decision: a record of an older decision that lands after a newer one runs after it | about 95,000 | under 3 s |
| `FelixdAdmissionRetrySkipped` | `SkippedStaysSkipped` | no skip records, and a projector walks the decisions from the first: a new projector records a decision an earlier one passed over, once its module is uploaded | about 150 | under 3 s |
| `FelixdAdmissionReservedIntake` | `ReservedNeverViaIntake` | admission accepts a reserved id | about 20 | under 3 s |
| `FelixdAdmissionNoCondWrite` | `ProjectedAtMostOnce` | projections are plain appends: two projectors record the same decision | about 70 | under 3 s |
| `FelixdAdmissionFoldMemo` | `NoRollback` | a node keeps its verdict on a record it read: a forged record naming a decision past the tail stays unverified after that decision lands, so after running it the node runs an older record | about 75,000 | under 3 s |

Every configuration has one node: nodes do not interact here, and each invariant is about one
node's checks. Counts and times are from the `tla-admission` job on the CI runner, where the whole script takes about six minutes.

`OnlyAdmittedRuns` restates the rule over the records and decisions the node read, so in the
passing configurations it checks that the gate is the rule and nothing else; what makes it hold
is the twins. The other invariants are about the projector and about time, which the rule alone
does not say.

The rule lets a copy of an accepted decision through wherever it lands, including one the
projector passed over: whoever can write `sys.specs` can record a decision whose module was
missing. It runs only if the module has since been uploaded under its hash, since nodes load
modules by hash.

| Action | Code |
|---|---|
| `Decide`, `DecideReserved` | `admission::decide`: `crates/core/src/admission.rs` |
| `Upload` | a module put in `modules` after its request was decided |
| `Start` | `Projector::start`: `crates/agent/src/admission.rs` |
| `Step` | `Projector::catch_up` and `record`, with `module_matches` |
| `Point` | `specs::project`, which only moves `workloads` forward: `crates/agent/src/specs.rs` |
| `CrashProjector`, `CrashNode` | a crash, a lost lease, or the `crash-after-projection-sent` fault |
| `Forge`, `Repoint` | a principal that can write `sys.specs` and `workloads` |
| `Check` | `check_admitted`, `Gate::fold` and `Gate::newest`: `crates/agent/src/admission.rs` |

Not in this model: the scheduler and other system workloads, which the gate lets through by id
alone; forged skip records, which only make the projector pass over decisions, a delay rather
than a safety problem; a writer of `wl.admission.out` other than admission (#74); trimmed
decisions; and the module check, reduced to whether the module is there.

## Trimming

`felixd run --keep-snapshots K` makes a holder record a trim on `.out` after each snapshot of its
own: the floors below which this workload's resume reads nothing ([design.md](design.md#retention)).
The holder then deletes `.snap` and the merge log up to those floors, and its inputs and `.out`
as far as every reader allows. The models delete the inputs the record names as if the workload
were their only reader, which checks that its own floors are right; the rule across readers is
not modelled.

Both `Felixd.tla` and `FelixdMerge.tla` add three things:

- **`TrimStep`** is the step after an acked snapshot. The kept snapshots are the last `Keep` on
  `.snap`. The holder appends a trim record at the `.out` tail it expects, like an output, so a
  holder a later one has superseded cannot land one. A trim that is not planned, or is refused, is
  skipped, and floors never go back. The code reads `.snap`, plans and then appends; the model does
  all three in one step. A snapshot that lands between the read and the append leaves the same
  streams as one landing just after the step, which the model covers.
- **`Delete*`** drops what the last trim record names, only after that record has landed. The
  `.snap` records and the inputs go in separate steps, so a crash between them leaves less
  deleted than recorded.
- **`RestoreIntact`** is checked in every state: the newest snapshot, the one a resume restores,
  and the inputs it reads (from its step on; in `FelixdMerge`, the merge log from its entry on
  and each input after the `next` its entry carries) have not been deleted.

The floor is the lowest step among the kept snapshots, not the oldest one's, because the newest
snapshot can have a lower step than an older kept one. A snapshot's step is the last input
stepped, not the last output. If a holder's last inputs produce no output, a later holder that
replays up to the last output may snapshot below the step of the first holder's snapshot, which
lands late. So the configurations have an input with no output after the last one that has one
(`Quiet` in `FelixdMerge`). `FelixdTrimOldest` and `FelixdMergeTrimOldest` take the oldest
record's step instead, and TLC finds a resume that needs inputs already deleted.

Two things the models showed about the code's rules:

- **The own-snapshot rule is a second guard.** `FelixdTrimNoOwn` turns it off and passes, with
  the same states as `FelixdTrim`. A later holder's snapshot can land only after its claim is on
  `.out`, and that claim makes the earlier holder's trim append fail, so a holder never trims
  with another holder's snapshot newest. The rule stays as defence in depth, and `trim::plan`
  keeps its test.
- **The trim has to follow the holder's own ack.** With a trim allowed at any later time, TLC
  finds a holder whose snapshot write timed out and then landed. The holder had given up, resumed
  and replayed, and wrote a second snapshot at a lower step, which landed after a trim set from
  the first. The code trims right after the ack of a snapshot it wrote, so the model does too;
  `FelixdTrimAnyTime` allows a trim at any time and TLC finds this.
- **A second trim.** `FelixdTrim` ends after one trim, because the first snapshot's floors equal
  the empty ones and are skipped. `FelixdTrimTwice` has a third input so a second trim raises the
  floors the first set, and holds `RestoreIntact` across both, with a crash between.

Not modelled: snapshot chunks (a snapshot is its manifest), the `.snap` offsets in `FelixdMerge`
(`Felixd.tla` checks them), and the head trim of `.out` ([Not modelled](#not-modelled)).

## Restart intensity

With `Intensity` on, a spec carries `restart_intensity` (`max_takeovers` in a `window`), and every
record on `.out` carries the broker's append time. A holder walks `.out` back from its claim
the way `felixd_core::intensity::Takeovers` does. It passes over failure, needs-operator and
degraded records. It sets the window's start from the newest claim, and counts claims of distinct epochs
until a record older than that, an output or a trim. A run of n claims is n - 1 takeovers.
Past `max_takeovers` it records needs-operator, fenced like any failure, and runs nothing.

The count is made after the claim has landed and on every attempt, so a holder that crashes
before it records its verdict leaves its claim for the next holder to count. The two knobs
`CountAfterClaim` and `NopFenced` turn that off, and the twins below show what each does.

`FelixdIntensityBeforeClaim` counts the tail the holder read before it sent its marker, plus its
own claim. TLC finds the race this allows: n1 reads the empty tail, sends its marker and crashes,
and the marker lands, leaving one claim. n2 reads the empty tail too, and its marker is lost.
On retry the marker lands past n1's claim, but n2 counts only the tail it read before, so it sees
its own claim alone, no takeover, and runs. The stream before its claim held two claims, one
takeover, over the limit of none, so it writes an output past the limit.

Configurations have `LocalFaults` off, so the only needs-operator records come from the counter.

| Configuration | Expected | Model | Distinct states | Time |
|---|---|---|---|---|
| `FelixdIntensity` | pass | one input, three claims, one takeover allowed in a window of 1 tick, a clock of 2 ticks, a crash, a clock fault | 21,116,027 | 3 min 51 s |
| `FelixdIntensityZero` | pass | the same with no takeover allowed, a clock of 1 tick, and one degraded release | 22,167,542 | 7 min 36 s (`-workers 4`) |
| `FelixdIntensityNoFence` | `NoStaleFailure` | the needs-operator record a plain append, not fenced at the tail | about 2,300,000 | 16 s |
| `FelixdIntensityBeforeClaim` | `NoRunPastLimit` | the count made on the tail read before the marker, plus the holder's own claim | about 195,000 at the violation | a few seconds |
| `FelixdIntensityDegradedProgress` | `NoRunPastLimit` | `FelixdIntensityZero` with a degraded record taken as progress, not passed over | about 1,240,000 at the violation | 2 min 30 s (`-workers 4`) |

Distinct states and times are from TLC 1.7.4 with `-workers 8` on a build box; the `tla-intensity` job has not set CI times yet.

Two reachability checks, run once and not in CI, show the invariant is not vacuous: a needs-operator
record on `.out` is reachable, and so is a claim outside the window, after an over claim, that runs.
`NoRunPastLimit` is not "no output after any over claim": a later claim outside the window counts afresh.
Abstractions: `now` is a counter the broker advances by one tick at any time up to `MaxTime`,
and `Window` is in those ticks. Wall-clock rates are not modelled; the window only needs the
order of records and which are within it. `NoRunPastLimit` checks against the model's own `Over`,
so it shows that holders reach the verdict for their claim's prefix, not that the window rules
are right. A record time of 0 means "no append time" in the code (`crates/agent/src/intensity.rs`)
and is not modelled, and record times that go backwards (a broker failover) are not either.
Neither affects safety, because every node computes the same verdict from the same stream.

Degraded records are modelled (GetFelix/felixd#234). With `MaxDegraded` above 0 a holder that is
running may give up (`Stuck`): it confirms its lease, appends a degraded record at the tail it
read, fenced like the needs-operator record, and releases the lease whether or not the record
landed. The spec stays running, so any node may claim again. The walk passes over a degraded
record like the other notes, so the claim after it is a takeover, and `NoRunPastLimit` holds with
them on. `FelixdIntensityDegradedProgress` turns that off with `DegradedNote`: a holder that reads
a degraded record as progress counts only its own claim after a stuck release, so with no takeover
allowed it runs where the rule says it is over the limit. `NoRunPastLimit` keeps the rule's notes,
degraded records included, whatever `DegradedNote` says.

Only `FelixdIntensityZero` and the twin take a degraded release. `FelixdIntensity` with one goes
past 30 million distinct states with millions still queued after eight minutes on four workers,
more than the `tla-intensity` job's 30 minutes allow, so it keeps `MaxDegraded` at 0.

## Pipelines

A pipeline needs no new model. `Felixd.tla` takes the input as a fixed sequence of records, each
read when an owner gets to it, so an input that arrives late looks like an owner that is slow. Every
invariant is about one workload's `.out` and `.snap` given that input. A downstream's input is an upstream's `.out`. Felix never rewrites a
record on it, and the upstream's fence makes its outputs land once and in order, which is what
`OutputsExact` and `EpochMonotone` check for the upstream. Which records a downstream steps is a
function of each record alone (`crates/agent/src/input.rs`), so a claim, even one that lands
between the halves of a batch, is an offset the downstream skips, like an offset that holds no
record. A two-stage model would be two copies of this one with the first's output fed to the
second, and would check nothing the one-stage model does not. `tests/pipeline.rs` tests the
composition.

## Placement groups

`specs/FelixdPlacement.tla` models placement groups (#100): the scheduler places a group with one
`group` record on `wl.scheduler.out` or not at all, and an agent holds a free member for that record
until the group bound, then claims it first claim wins with reason `group-bound`. The
`tla-placement` job checks it, and the `TLA nightly` workflow walks `FelixdPlacementFull`.

```bash
TLA_MODULE=FelixdPlacement scripts/check_tla.sh
```

One group of `K` members and `N` nodes. The scheduler is the fold of its input log (spec records
and node facts) by `Scheduler::step` and `place_groups` (`crates/core/src/schedule.rs`). Its
holder can crash, or be paused past its lease while it still has an output to append; the next
holder claims `wl.scheduler.out` at the next epoch and replays from any snapshot it took. A node
judged silent by `sys.facts` time is a `lapse` input, which a later fact from the node undoes, and
a node forgotten after `FORGET_INTERVALS` of silence is dropped by another node's fact, in the
same fold, as `forget_silent` runs only when a fact is folded; only a node that is down is forgotten.
`running()` counts a member where a known node's newest fact holds it, silent or not, and where
the record in force places it on a known node that is silent or blocked: such a node may land a
claim no fact shows. A taker, or a draining node that is not silent, releases that hold. Facts
carry `blocked` and `draining` as `Standing::fact` writes them. Blocked is the drain mark read in
`follow_drain` failing; the claim path reads the mark itself, so blocked stops no claim, and the
model picks it per fact. Draining is said only with no claim under way and a won claim is named
before its guard drops, so with a claim as one step a draining fact lists every lease the node
holds. A drained node claims nothing and releases its leases. `felixd undrain` lifts the mark
(`drain::lift`), and `wait_for_chance` goes on with the view of `wl.scheduler.out` it has, which
can be from before the drain. A fact carries the broker's timestamp, which can tie (a broker
without timestamps gives every record 0) or step back; `running()` takes the strictly newer fact
and a tie goes to the lowest node id. The model picks each fact's timestamp from `Stamps`, or
gives facts strictly increasing ones when `Stamps` is empty.
Agents follow `turn` (`crates/core/src/placement.rs`) as `wait_for_chance` and `assigned` call it
(`crates/agent/src/agent.rs`), reading the scheduler's output through `Followed::fold` and
`group_placement` (`crates/agent/src/assignments.rs`). `read_new` folds a record at a time but
shows the view only once it reaches the tail it saw when the read began, a target it keeps across
failed reads. The group bound is counted in a node's own
steps, from when it first saw the member free with the group complete, or free at all while it is
not. As in `wait_for_chance`, a node starts its clocks over only when its lease watch shows the
member held with time left, which a watch may skip by going from free to free; an agent restart
also starts them over.

The invariants are stated over what can be observed (`wl.scheduler.out`, the input log, the leases
and which nodes are up), not over the guards that are meant to keep them true, with one exception:
`GroupTogether` also reads `early`, a ghost set at claim time from the claimer's own clock. It is
only as good as the model of that clock. A clock that never reached the bound, or one that always
did, would make `GroupTogether` hold by construction or say nothing.

| Invariant | Says |
|---|---|
| `GroupWhole` | Every `group` record names every member, or none (a withdrawal). |
| `GroupTogether` | Before the bound a group never runs split: one whole `group` record places every member that runs on an up node and was claimed before its claimer's bound, on the node that runs it. |
| `SplitNeverKept` | A record that replaces a whole record never places a member on the node the facts it answers show running it off the record it replaces. |
| `ReplaySame` | Once a holder has caught up with what was written, from whichever snapshot it replayed, the record in force on `wl.scheduler.out` is its own placement. |
| `StaleNeverApplied` | No agent claims a member on a `group` record whose epoch is lower than a claim of `wl.scheduler.out` before it. |

| Configuration | Expected | Model | Distinct states | Time |
|---|---|---|---|---|
| `FelixdPlacement` | pass (named only) | two nodes of room two, a group of two, a takeover with replay, a node crash | over 67,000,000 | over 30 min |
| `FelixdPlacementCrashN1E1Unplaced` | pass | `FelixdPlacement` where node 1 crashes in epoch 1, before the first group record, or no node crashes | 29,944,984 | 14 min 13 s |
| `FelixdPlacementCrashN1E1Placed` | pass | `FelixdPlacement` where node 1 crashes in epoch 1, after the first group record, or no node crashes | 27,671,984 | 9 min 12 s |
| `FelixdPlacementCrashN1E2Unplaced` | pass | `FelixdPlacement` where node 1 crashes in epoch 2, before the first group record, or no node crashes | 11,237,612 | 5 min 25 s |
| `FelixdPlacementCrashN1E2Placed` | pass | `FelixdPlacement` where node 1 crashes in epoch 2, after the first group record, or no node crashes | 25,655,664 | 12 min 32 s |
| `FelixdPlacementCrashN2E1Unplaced` | pass | `FelixdPlacement` where node 2 crashes in epoch 1, before the first group record, or no node crashes | 29,944,984 | 8 min 41 s |
| `FelixdPlacementCrashN2E1Placed` | pass | `FelixdPlacement` where node 2 crashes in epoch 1, after the first group record, or no node crashes | 27,671,984 | 8 min 36 s |
| `FelixdPlacementCrashN2E2Unplaced` | pass | `FelixdPlacement` where node 2 crashes in epoch 2, before the first group record, or no node crashes | 11,237,612 | 5 min 18 s |
| `FelixdPlacementCrashN2E2Placed` | pass | `FelixdPlacement` where node 2 crashes in epoch 2, after the first group record, or no node crashes | 25,655,664 | 12 min 19 s |
| `FelixdPlacementLease` | pass | `FelixdPlacement` with a lease lost by a live holder instead of the node crash | 26,473,728 | 9 min 07 s |
| `FelixdPlacementCrashLease` | pass | a node crash, the dead node forgotten, and a lease lost by a live holder, no takeover | 21,504,874 | 6 min 05 s |
| `FelixdPlacementSilentHolder` | pass | live nodes judged silent, blocked facts, a drain (#247) | 27,051,680 | 10 min 20 s |
| `FelixdPlacementRestartLag` | pass | a node crashes, is forgotten, the group moves and the node restarts (#248) | 5,135,336 | 1 min 54 s |
| `FelixdPlacementUndrain` | pass | a drain and its lift with room for six facts (the two admitted ones, the draining fact, the fact that lifts it, a claim after the fold and the fact that relists the node), the undrained node waiting until the scheduler has folded a fact of it that is not draining and its view holds every record written up to that fold; timestamps strictly increasing | 51,343,136 | 28 min 15 s |
| `FelixdPlacementUndrainN1Unplaced` | pass | `FelixdPlacementUndrain` where node 1 is drained before the first group record, or no node drains | 18,355,696 | 10 min 34 s |
| `FelixdPlacementUndrainN1Placed` | pass | `FelixdPlacementUndrain` where node 1 is drained after the first group record, or no node drains | 19,962,832 | 10 min 42 s |
| `FelixdPlacementUndrainN2Unplaced` | pass | `FelixdPlacementUndrain` where node 2 is drained before the first group record, or no node drains | 18,355,696 | 7 min 11 s |
| `FelixdPlacementUndrainN2Placed` | pass | `FelixdPlacementUndrain` where node 2 is drained after the first group record, or no node drains | 19,962,832 | 8 min 8 s |
| `FelixdPlacementStampsN1Unplaced` | pass | `FelixdPlacementCrashLease` with timestamps that tie or step back, where node 1 crashes before the first group record, or no node crashes | 32,200,960 | 11 min 06 s |
| `FelixdPlacementStampsN1Placed` | pass | `FelixdPlacementCrashLease` with timestamps that tie or step back, where node 1 crashes after the first group record, or no node crashes | 31,351,946 | 12 min 56 s |
| `FelixdPlacementStampsN2Unplaced` | pass | `FelixdPlacementCrashLease` with timestamps that tie or step back, where node 2 crashes before the first group record, or no node crashes | 32,200,960 | 12 min 41 s |
| `FelixdPlacementStampsN2Placed` | pass | `FelixdPlacementCrashLease` with timestamps that tie or step back, where node 2 crashes after the first group record, or no node crashes | 31,351,946 | 11 min 12 s |
| `FelixdPlacementFull` | pass (nightly, random behaviours) | three nodes of room one, live nodes judged silent, blocked facts, a drain, dead nodes forgotten, two takeovers, a bound of two steps | random behaviours, not exhaustive | nightly |
| `FelixdPlacementNoRecordHold` | `GroupTogether` | `FelixdPlacementSilentHolder` with `running()` counting only facts | about 9,500,000 | 2 min 32 s |
| `FelixdPlacementNoTailGate` | `GroupTogether` | `FelixdPlacementRestartLag` with a reader that shows each record as it folds it | about 1,200,000 | 19 s |
| `FelixdPlacementForgetRestart` | `GroupTogether` (#251) | `FelixdPlacementRestartLag` where a forgotten node may restart while the record in force still names it | about 1,800,000 | 30 s |
| `FelixdPlacementUndrainStale` | `GroupTogether` (#256) | `FelixdPlacementUndrain` where the undrained node claims on its view from before the drain | about 16,700,000 | 5 min 22 s |
| `FelixdPlacementUndrainRelist` | `GroupTogether` (#257) | `FelixdPlacementUndrain` where the undrained node claims before its lift is folded | about 10,100,000 | 3 min 06 s |
| `FelixdPlacementNoBarrier` | `GroupTogether` | the agent claims a member without looking for its record | about 16 | under 3 s |
| `FelixdPlacementNoSplitGuard` | `SplitNeverKept` | the split check in `place_groups` off | about 85,000 | under 3 s |
| `FelixdPlacementPerMember` | `GroupWhole` | a group written one record per member | about 180 | under 3 s |
| `FelixdPlacementNoFence` | `StaleNeverApplied` | a deposed holder's append not fenced, and an agent claims on it | about 31,000 | under 3 s |
| `FelixdPlacementLiveTakers` | `ReplaySame` | takers read from which nodes are up when the scheduler steps, not from recorded facts | about 3,000 | under 3 s |

The pass configurations start with the whole group admitted. The `tla-placement` job checks each
pass configuration in its own leg, and the twins in another. `FelixdPlacement` does not finish in
one leg, so the job checks it as the eight `FelixdPlacementCrashN*E*` configurations instead.
`FelixdPlacementCrashLease` with timestamps does not finish in one leg either, so the four
`FelixdPlacementStampsN*` configurations split it the same way, by node and by before or after the
first `group` record. It has one scheduler epoch, so the epoch constant needs no split. A run with no
crash is in all four and a run with one crash in exactly one, so together they check every state the
unsplit run reaches. `FelixdPlacementUndrain` (51,343,136 states, 28 min 15 s, run 44098661076) is too long for one leg, so the job checks it as the four
`FelixdPlacementUndrainN*` configurations, split by the drained node (`DrainNodes`) and by whether the drain comes before or after the
first `group` record (`DrainPlaced`). A run drains at most one node, so it is in exactly one part and together they check every state
of the unsplit run. The unsplit config stays as the reference and is not in the matrix. `FelixdPlacementUndrainStale` and
`FelixdPlacementUndrainRelist` stay unsplit and differ from it in one constant each (`UndrainRace`, `RelistRace`); they stop at their
first violation. All of them set no
timestamps (`Stamps = {}`), to fit six facts in the time limit; the stamps legs cover ties. A run
of `FelixdPlacement` has at most one node crash, and each split allows it on one node, in one
scheduler epoch, and only before or only after the first `group` record is on
`wl.scheduler.out`. Every run with no crash is in all eight. A state of `FelixdPlacement` is
reached by a run with no crash or with one crash, which falls in exactly one split, so together
they check every state `FelixdPlacement` reaches. The split constants only gate `NodeCrash`. `GroupTogether` is checked in every
pass configuration and the nightly walk.

`FelixdPlacementNoSplitGuard` does not break `GroupTogether`: the record it writes keeps every
member where the facts show it running, so the members claimed after it agree with one record.
What it breaks is that a split made past the bound becomes the placement.

`FelixdPlacementNoRecordHold` shows why `running()` holds the record's members on a silent or
blocked node (#247): the node claims under the record after its last fact, it is judged silent or
says it is blocked, the group moves, and the rest is claimed on the new node before the bound.
`FelixdPlacementNoTailGate` shows why the reader waits for its tail (#248): a restarted node shows
the old record before the one that moved the group, and claims under it.

A known gap (#251): forgetting is the one release of a hold that rests on time. A node down for
`FORGET_INTERVALS` restarts, reads `wl.scheduler.out` to its tail and claims a member under the
record in force, before its first fact lands, while the scheduler forgets it and moves the group.
`turn` claims on a group record that places a member here without asking whether the scheduler
still knows this node. The record still names the node when the restart reads before the forget is
folded, or when the fold that forgets it has no taker to move the group to, so the group moves
only on a later fact. `FelixdPlacementForgetRestart` pins it. The pass configurations do not
restart a node while a forget of it is pending and a group record may name it (one on
`wl.scheduler.out`, a deposed holder's, or one the scheduler can write while the node is still a
taker to it), nor once it is forgotten while the last group record names it.

A second known gap (#256): an undrained node claims on a record from before its drain. A node
holding the group drains and releases it, the scheduler moves the group, the new node claims one
member, and the drain is lifted before the undrained node's view folds the new record: it claims
the other member under the old one. `FelixdPlacementUndrainStale` pins it. Reading `wl.scheduler.out` afresh at the lift is not
enough on its own: the scheduler can fold the draining fact and move the group after that read.
In the pass configurations the undrained node's view holds every record the scheduler wrote up to
its fold of the node's first fact that is not draining.

A third (#257): an undrained node claims before the scheduler folds its lift. A node holding the
group drains, releases it and says it is draining; the drain is lifted before the scheduler folds
that fact, and the node, reading the record still in force, claims one member. The scheduler then
folds the draining fact, finds no hold on the node (a draining node that is not silent releases
it) and moves the group to another node, which claims the other member. Reading
`wl.scheduler.out` afresh does not help: the record was current when the node claimed.
`FelixdPlacementUndrainRelist` pins it; in the pass configurations a node that has said it is
draining claims nothing until the scheduler has folded a later fact of it that is not. A fix that
publishes the offset the scheduler has folded must also have the node read `wl.scheduler.out` past
that fold before it claims, or it meets #256 again.
Forgetting a live node whose facts fail is not modeled (#250 design call 1).

What the model leaves out: ungrouped workloads and the `assign`, grace and bound paths of `turn`;
`table` records, which hold the same group placements as the records before them; the skip past a
trimmed range in `read_new` (`crates/agent/src/assignments.rs`), which for one group leaves the
record in force at an earlier offset until a later record or the table is folded, the same as an
agent whose view lags, which the model has; a member's spec
stopping, so a group never becomes incomplete again and is never withdrawn; two groups under one
name; the claim delay, which only orders claims; and the epoch fence and exactly-once of
`wl.scheduler.out`, which `Felixd.tla` checks.

For the scheduler, "running" is what its facts say plus the record's members on a node that is
silent or blocked, until that node takes work again, says it is draining while not silent, or is
forgotten. design.md's "no assignment moves a running member" holds in that sense.

The other promises in the placement rules (one authority per claim, status offsets, liveness when
agents disagree about the scheduler) are `FelixdAssignments.tla`'s ([Placement
rules](#placement-rules)).

## Placement rules

`specs/FelixdAssignments.tla` models the placement rules for a workload in no group (#100): a node
follows the scheduler's assignments on `wl.scheduler.out` while it judges the scheduler healthy,
falls back to first claim for the reasons in design.md's order, and names one authority on each
claim in its placement record. The `tla-assignments` job checks it, the safety configurations in
one leg and the liveness ones in another.

```bash
TLA_MODULE=FelixdAssignments scripts/check_tla.sh
```

One workload and two nodes. The scheduler side is free: whoever holds the scheduler's lease
appends any `assign` (to a node or to none), `table` or progress record at its own epoch, an
assignment only once it has read the workload's spec record, and a takeover bumps the epoch. A
deposed holder's records are fenced, which `Felixd.tla` checks, so only the current holder writes.
A node's `Read` is one round of `read_new` (`crates/agent/src/assignments.rs`): it aims at the tail
it read, folds every record up to it through `Followed::fold`, from the latest table on after a
start, and only then shows the view and the offset its facts report, so a round is one step. Its
decision is `Scheduled::turn` (`crates/core/src/placement.rs`) for a workload in no group, with
the grace and the bound counted in the node's own steps since it first saw the workload free. A
claim is the decision and the conditional lease write in one step: the code decides again when its
view or the lease changes during the claim delay, and an assigned claim has no delay. In the safety
configurations each node judges the scheduler's health and the assignee's `nodes` entry afresh at
each claim, any way at all, so every disagreement between nodes is explored. In the liveness ones
each node keeps one judgement for good, the hardest case for the bound: a judgement that changes
cannot hold a claim off longer, since the grace and the bound count the node's steps whatever it
judges, and past the bound every judgement claims. A node crashes, may never restart, and starts
its view and its counters over when it does; a holder releases the workload, and a lease nobody
renews expires.

The invariants restate the rules from `wl.scheduler.out` alone, not from the agent's fold: the
record in force for the workload is the latest `assign` or `table` record below the offset the
claimer had read, whatever offset its view started at. The placement record is a ghost kept for
one state, with the claimer's judgements, its counter and the offset it had read, so each record
is checked once without adding states.

| Invariant | Says |
|---|---|
| `OneAuthority` | An `assigned` placement's `assignment` is the record in force in the claimer's view, that record names the claimer and was written at the `scheduler_epoch` the placement gives, and the claimer judged the scheduler healthy. |
| `FirstClaimTrue` | A `first-claim` placement's reason held in what the claimer had read and judged, its counter included, and no reason earlier in the order did. |
| `StatusMonotone` | Within one incarnation of a node, the `assignments` offset on its facts never decreases, and is never past the tail of `wl.scheduler.out`. |
| `OneOwner` | At most one node holds the workload, whatever the assignments say: placement adds no way to own it. |

Under weak fairness of every node's reads, steps and claims and of expiry, `FelixdAssignmentsLive`
checks `FreeIsClaimed`: while a node runs, a free workload is claimed, whatever the assignments
say and however the nodes judge the scheduler and the assignee.

| Configuration | Expected | Model | Distinct states | Time |
|---|---|---|---|---|
| `FelixdAssignments` | pass | two nodes judging afresh at each claim, two records on `wl.scheduler.out`, a scheduler takeover, two claims, a node crash | 11,273,241 | 3 min 31 s |
| `FelixdAssignmentsLive` | pass | two nodes each keeping one judgement, two records, one claim, a node crash that may never restart, no facts | 3,320,364 | 8 min 59 s |
| `FelixdAssignmentsFirstInView` | `OneAuthority` | a node keeps the first `assign` record in its view rather than the latest | about 1,200 | under 3 s |
| `FelixdAssignmentsKeepUnassigned` | `OneAuthority` | a node passes over an `assign` record with no node | about 2,100 | under 3 s |
| `FelixdAssignmentsWrongReason` | `FirstClaimTrue` | a node past the bound records `bound` without checking the reasons before it | about 4,300 | under 3 s |
| `FelixdAssignmentsResetRead` | `StatusMonotone` | a failed read sends the view back to the latest table within one incarnation | about 16,000 | under 3 s |
| `FelixdAssignmentsSkipLease` | `OneOwner` | an assigned node writes the lease without the conditional write | about 4,000 | under 3 s |
| `FelixdAssignmentsNoBound` | `FreeIsClaimed` | first claim closed while the view holds an assignment: assigned to a node that crashes and stays down | about 920,000 | 1 min 04 s |

Three records on `wl.scheduler.out` do not finish in a CI leg (still growing after ten minutes on four
workers). Two already give a reassignment, an unassignment, a table, and an
assignment on either side of a takeover, which is what each twin needs. `FelixdAssignmentsNoBound` checks only `FreeIsClaimed`, as TLC does not name the
temporal property it finds violated; `scripts/check_tla.sh` expects such a configuration to
`lose` it.

What the model leaves out: groups and the `group-bound` reason, which
[Placement groups](#placement-groups) models; the scheduler workload itself, which is always
placed by first claim with reason `scheduler`; the claim delay and `max_workloads`, which only
order claims; a lease lost by a live holder, which `Felixd.tla` covers; a trimmed range in
`read_new`, which for one workload is a view that lags; `felixd check`'s reading of
`wl.<id>.placed` beside `.out`, and a crash between the claim and its placement record, which
leaves the claim `unknown` and decides no output; and the tick rule, a scheduler input that only
changes which records it writes, and the scheduler's replay, which [Placement
groups](#placement-groups) checks as `ReplaySame`.

## Effect targets

`specs/FelixdActuation.tla` models one effect request whose kind acts on a target outside Felix,
and the executors of the holders that may perform it (design.md, Effects; NineLives decision
0013). A holder's executor claims `wl.<id>.resp`, fences the target at its epoch, answers
`unknown` a request started and not answered, and otherwise appends a start, acts on the target
and appends the response, `ok` or `fenced`. Every append is a `publish_if` that lands only while
no record from a later epoch is on the stream; one that does not land stops the executor. The
target keeps the highest epoch it has seen for the workload, refuses an action at a lower one and
raises its own on a fence or an action at a higher one, each as one step. As elsewhere, leases
are reduced to their epochs: any node may become the holder at any time, and a frozen holder is
one that takes no steps for a while.

| Invariant | Says |
|---|---|
| `AtMostOnce` | The target acts on the request at most once. |
| `NoActAfterAnswer` | Once the request is answered, `unknown` included, the target never acts on it. |
| `AnsweredOnce` | The request is answered at most once. |
| `OkMeansActed` | An `ok` answer means the target acted. |

| Configuration | Knobs | Outcome |
|---|---|---|
| `FelixdActuation` | four holders, both knobs on | passes, 6,872 distinct states |
| `FelixdActuationNoFence` | no fence at the claim (`FenceAtClaim`) | `NoActAfterAnswer`: a holder frozen after its start acts after the next holder answered `unknown` |
| `FelixdActuationNoToken` | no epoch on the action (`PassToken`) | `NoActAfterAnswer`: the fenced target cannot tell the stale holder's action apart |

Not modelled: a target that acts and fails before it records the action (the executor answers
`unknown`), lost answers from the target, kinds safe to perform again (they get no start, and
`now` acts on nothing), and the request record itself, which `Felixd.tla` checks as an output.

## Alarms

`specs/FelixdAlarm.tla` models a workload's alarm (#456) and the holders that fire it. The
workload steps its merge log in order; an input sets the alarm at the step's own position,
replaces it or clears it, so the alarm in force is a fold over the merge log. A holder restores
the last snapshot, steps the merge log again, and once it has resumed tells its executor the
alarm in force. The executor appends a firing that names the request that set the alarm once it
is due, unless the response stream answers it already, and a holder appends firings to the merge
log as it does every response. A step that reads a firing of an alarm that is not the one in
force passes over it. Appends land only while no record from a later epoch is on the stream, as
elsewhere.

| Invariant | Says |
|---|---|
| `ReadsOnlyInForce` | The workload reads a firing only of the alarm in force. |
| `ReadsOnce` | The workload reads at most one firing of each alarm. |
| `FiresOnce` | Each alarm fires at most once on the response stream. |
| `NeverEarly` | No alarm fires before its time. |

| Configuration | Knobs | Outcome |
|---|---|---|
| `FelixdAlarm` | two holders, an alarm replaced by one due earlier | passes, 429,053 distinct states |
| `FelixdAlarmCleared` | two holders, an alarm cleared and set again | passes, 486,261 distinct states |
| `FelixdAlarmNoPassOver` | every firing is stepped (`PassOver`) | `ReadsOnlyInForce`: a firing that crossed the step replacing its alarm reaches the workload |
| `FelixdAlarmNoCheck` | the executor does not look at `.resp` (`CheckResp`) | `FiresOnce`: a holder that restores a snapshot from before an earlier firing was stepped fires it again |

Not modelled: clocks that differ between nodes (an alarm is due by the holder's clock or by the
newest append time it has read, so a clock behind fires late and one ahead fires early by as much),
`.out`, which the executor never reads an alarm from, and the snapshot manifest, which carries the
fold as it is here.

## Not modelled

- Lost answers to cache calls, and the renewal read-back (`renew` in `crates/agent/src/lease.rs`).
- A paused holder resuming. A holder past its deadline pauses its writes, and resumes only when a
  renewal at the held version is applied, which means the lease never lapsed and no other node
  can have claimed. That run is the model's run with no `LocalDeadline`, the holder taking no
  steps for a while, so it adds no behaviour.
- The claim limits and the backoff after a lost lease, which only delay claims.
- Cache reads after a cache leader change (Felix leaves them undefined), and `Leader` caches that
  lose acknowledged writes on failover.
- Spec versions: every failure record is taken to be for the spec that runs. The code passes
  over a failure record from an older spec version, which only a resubmit makes.
- The later epoch a holder that finds epochs went backwards puts on its failure record: in the
  model a holder never finds a later epoch while it still holds the lease, so that record is never
  written. The epoch floor reads it like any other record, so later claims stay above it.
- Stale cache reads of the spec version. The code reads again when it sees a version below the
  record's.
- Spec edits and spec records in `Felixd.tla`. `FelixdSpecs.tla` models them
  ([Spec history](#spec-history)).
- Several inputs and the merge log in `Felixd.tla`. `FelixdMerge.tla` models them
  ([Several inputs](#several-inputs)).
- Admission in `Felixd.tla` and `FelixdSpecs.tla`, which take spec records as given.
  `FelixdAdmission.tla` models it ([Admission](#admission)).
- `felixd check` beyond which spec each input ran under.
- Drain as an action of its own. A drained holder stops and then deletes its lease, which the model
  already covers as `Crash` followed at once by `Expire`, with the holder's requests still in flight.
  Claiming nothing while drained is placement, which the model leaves out. [Placement
  groups](#placement-groups) models a drain and its lift.
- Placement, `max_workloads`, the claim delay and the scheduler's assignments: any idle node may
  claim at any time. Assignments (#60) only narrow which node tries first and when, and every
  claim still goes through `Claim`, `TakeEpoch` and the marker, so they remove behaviours and add
  none, and the safety invariants carry over. For `FreeIsClaimed`, a node waits on an assignment
  only for at most `--assignment-bound-ms` from when it first saw the workload free, whatever the
  assignment does meanwhile, then claims as before, so a free workload is still claimed. The
  scheduler itself is a workload with two inputs, which `Felixd.tla` and `FelixdMerge.tla` already
  cover. [Placement groups](#placement-groups) models groups, and [Placement
  rules](#placement-rules) the rules for a workload in no group.
- The retry limit in `OutputLog::append`.
- Nondeterministic workloads, and the instance-history effects of design review finding 1.

- The head trim of `.out`, with the first claim's spec record carried in the trim record so the
  spec lineage survives it. Both are built, but `FelixdSpecs.tla` numbers its offsets from the
  start of the stream, so modelling a cut head means rewriting its first-claim and check
  functions on a base offset. It is covered by unit and integration tests
  (`crates/agent/src/specs/tests.rs`, `crates/felixd/tests/retention.rs`).
- Deleting a stream shared with other readers: an input, or a workload's `.out`, which goes only
  below the lowest floor of every reader. The models check one workload's floors, and treat that
  workload as the only reader. Whether the lowest floor across readers is right is covered by
  `felixd_core::readers` unit tests and `crates/felixd/tests/retention.rs`, not by TLC.

A degraded record is a fenced append that every reader passes over. It stops no node and
raises no floor. `Felixd.tla` models it, with the release after it, for the restart count
([Restart intensity](#restart-intensity)); the other models leave it out, since to them the release
is a holder stopping and deleting its lease, which they cover as `Crash` followed at once by
`Expire`.
