# Proposal: one alarm per workload (#456)

Status: built, steps 1 to 3 (fold, manifest, trim, executor timer, takeover,
metric, live alarms in node facts, and `felixd ps` / `felixd ps --json`). It
needs no change of the workload contract. Where the build differs from the text
below, "As built" at the end says how.

## The problem

A workload can ask what time it is and can't ask to be woken. A retry after a
delay, an expiry, a schedule and a check that somebody went silent all need
it.

An effect request answered later would do it, if requests didn't hold on to
history. The holder trims `wl.<id>.out` no further than its oldest unanswered
request, because a new holder reads the unanswered ones back from there. One
timer set for next month would keep a month of output. It would also take a
place under `max_outstanding` the whole time.

## Proposal

1. **A kind, `felixd:time/alarm@0.1.0`, that is asked for like any other.**
   The body is the time to be woken, in microseconds since the Unix epoch as 8
   bytes big endian, or nothing to clear the alarm. It takes no credential,
   target or key. The spec binds it as it binds `felixd:time/now`, so a spec
   still says everything its workload can do, and admission needs nothing new.

2. **A workload has one alarm.** Asking again replaces it, and clearing leaves
   none. What was replaced or cleared is never answered. Within one step the
   last one counts. A guest that wants many timers keeps a list and sets the
   alarm to the earliest, which the SDK does for everybody (#458).

3. **Firing is the answer.** When the alarm is due the holder's executor
   writes a response to the request that set it: `ok` with the time it fired,
   in the form `now` answers. The step reads it as it reads every answer, so
   `check` and `replay` see the same firing at the same place and need no
   clock.

4. **An answer that comes too late is passed over.** A firing and a new alarm
   can cross: the holder writes the firing while a step that replaces the
   alarm is on its way. So the alarm in force is part of the fold. At a
   response to an alarm request that is no longer the one in force, there is
   no step, as there is none at a claim. It is decided from the records alone,
   so every holder and every replay passes over the same ones. A guest never
   sees a firing it has replaced.

5. **The alarm is in the snapshot's manifest.** The request's id and its time
   go beside the count of outstanding requests. A restore knows the alarm
   without reading old output, so:

   - an alarm doesn't count as an unanswered request for the trim of `.out`,
     once a snapshot past it exists;
   - it doesn't count under `max_outstanding`.

   The manifest's tail has one optional field already and can't tell a second
   one apart from it, so a manifest with an alarm is a kind of its own on
   `.snap`. One without an alarm is written as today.

6. **Whose clock.** The holder's, helped by the log. The alarm is due when
   either the holder's clock or the newest append time the holder has read on
   the workload's streams has reached it. A holder whose clock is behind still
   fires when records from after the due time arrive. The time in the answer
   is the later of the two, so it is never before the time that was asked for.
   A clock that runs ahead fires early by as much as it is ahead, and the
   answer carries that clock's time. Nothing in felixd depends on a node's
   clock today, since leases rest on the broker's, so `docs/operating.md` has
   to say that nodes with alarms need one that is kept right.

7. **When nobody holds the workload.** An alarm that comes due during a
   failover, a stop or an outage fires when the next holder has resumed. It
   fires late, and once. A time already past fires at once.

8. **How it fires once.** The answer is a fenced append like every other: a
   stale holder's is refused. A holder that takes over reads the alarm from
   the fold and looks for its answer on the response stream, which it reads
   through anyway. If there is none, it sets its own timer. The executor
   doesn't look for the request on `.out`, where it may be gone. No start is
   written, since waking a workload twice is prevented by the append and there
   is nothing outside to act on.

9. **Upgrades.** The alarm carries over to the new module, as outstanding
   requests do. A rollback to a module that doesn't expect it hands it a
   response it didn't ask for, which is true of every request today. An
   upgrade that no longer binds the kind clears the alarm at its input.

10. **Seeing it.** The holder's facts have the alarm's time, `felixd ps` shows
    it as a time and how far off it is. Fired alarms count in
    a metric with how late they were.

## What it costs

- One record level, for a spec that binds the kind: an older build would
  take the alarm for an ordinary request and answer that nobody performs it.
- A workload with an alarm has a merge log, as every workload with an effect
  has. A workload that had no effects can't gain an alarm on streams that
  already have history, which is today's rule for the first effect.
- A timer per held workload with an alarm. At a thousand workloads that is
  nothing.
- The model in `specs/` gets the alarm: set, replace, fire, take over,
  restore. The crossing in 4 and the trim in 5 are what it has to show.

## Alternatives

- **An alarm as its own output and its own input in the contract.** It reads
  well in the interface and changes the contract, for something that already
  has the form of a request and an answer.
- **Many timers in the host.** Each needs a place in the manifest and an
  order among those due at once. The guest has a state and an order already.
- **Drop the answer at the merge instead of at the step.** The holder merges
  records before it steps the ones ahead of them, so at that point it doesn't
  know yet whether the alarm was replaced.
- **A clock workload that publishes ticks.** Every timer would be as coarse as
  the tick, and an idle cluster would write all day.

## Order of work

1. The fold, the manifest and the trim in felixd-core, with the model.
2. The executor's timer and the takeover.
3. Facts, `ps`, the metric, and an example that notices when a sensor goes
   silent.

Tests that say it is done: an alarm an hour ahead doesn't keep `.out` from
being trimmed; the holder is killed before, at and after the due time and the
workload reads one firing; an alarm replaced while its firing is being
written reaches the guest once, for the new time; `check` and `replay` pass
with the clock set to another year.

## As built

- The firing is its own outcome on `.resp`, `fired` (6) with the time, which
  the step reads as `ok` with the time. A step can then tell a firing from any
  other answer without knowing the request's kind, and pass over one whose
  request is not the one that set the alarm in force, by the request's header
  alone: the epoch on `.out` is the writer's, which a later holder resuming
  from a snapshot does not know.
- The alarm in force is folded by the agent, beside the count of outstanding
  requests, so a worker process needs no new frame: the agent checks a
  worker's outputs as it does today and folds the alarm from them.
- The executor never answers an alarm request from `.out`; it counts as
  answered once read, so `.out` is trimmed past it whether or not a snapshot
  past it exists. A holder resuming finds the alarm by stepping its inputs
  again from the snapshot, not by reading `.out`.
- A request for an alarm with a body other than 0 or 8 bytes, or naming a
  credential, target or key, breaks the contract.
- The record level is 16.
- The alarm is kept only while the workload may ask for it, by its effects or
  by a name it was given: one rule in the agent's instance, applied at a
  restore, at a spec change `check` or `replay` applies, and at an upgrade's
  new instance, so a holder and `check` agree. `reads_needed` counts a name
  bound to the alarm's kind too.
- The executor sleeps a minute at most before it looks at the wall clock
  again, so a clock step or a suspended machine makes an alarm late by that
  much, not by the whole wait.
- A skipped firing doesn't end the alarm: the step never reads it, so the
  alarm stays in force, and once `.resp` no longer holds the firing a later
  holder fires it again.
- `specs/FelixdAlarm.tla` checks the crossing and the takeover; the trim
  needs no model, since `.out` plays no part.
