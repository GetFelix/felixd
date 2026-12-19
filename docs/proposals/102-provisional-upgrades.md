# Proposal: provisional module upgrades (#102)

Status: built. 1 to 3 and 5 below in #378 (`--provisional`, the holder's
wait, the lineage rule, `--confirm-upgrade` and `--withdraw-upgrade`), and 4,
the live shadow writing its upgrade provisional first, after it. `felixd run
--upgrade-at N --shadow-live K` (#365) was already built; this is the part of
#102 the design listed as open, "a switch that is provisional on the shadow,
written first and withdrawn on a failure".

## The problem

`--shadow-live K` waits for the next K inputs to arrive and run, runs the new
module over them, and writes the upgrade only if none fails. The upgrade's
input N has to be past that window, and the spec is written after it. A
workload that steps fast reaches N while the shadow runs, and `felixd run`
then refuses the spec, since input N has already run under the old module.
The operator has to guess an N far enough ahead, which leaves inputs between
the window and N that no shadow covered, or try again.

Writing the upgrade first closes that gap, but today a recorded upgrade is
history: `conflicts_with_history` and `upgrade_conflict` refuse any spec that
drops or changes one, and a holder switches modules at N as soon as it gets
there.

## Proposal

An upgrade can be recorded as provisional. A provisional upgrade at N is a
promise not to step N under either module until the operator says which:

1. **The record.** `Upgrade` gains `provisional: bool`, written only when
   true. A spec with a provisional upgrade needs a new record level (5), so a
   node whose build reads less leaves the workload instead of switching at N
   without knowing it may not.
2. **The holder.** A holder whose next input is N, under a provisional
   upgrade at N, does not step it. It keeps its lease, takes no snapshot it
   would not take anyway, and writes nothing to the workload's streams. Its
   facts and `felixd ps` say it waits on a provisional upgrade at N. Inputs
   below N run as before, under the old module. Waiting changes no output and
   no step number, so replay, `check` and every later owner see the same
   history whether or not anyone waited.
3. **Confirming or withdrawing.** A spec may change the last upgrade from
   provisional to confirmed, or drop it, while it is provisional. The lineage
   rules allow exactly those two changes, and only for an upgrade still
   marked provisional in the spec being replaced. Every other rule on
   recorded upgrades stays. No input at or past N has run (2 makes sure), so
   neither change rewrites history.
4. **The command.** `felixd run --upgrade-at N --shadow-live K --provisional`
   writes the spec with the upgrade provisional at once, where N may be the
   first input after the window. It then runs the shadow as `--shadow-live`
   does, and writes the confirming spec when every input passes, or the
   withdrawing spec when one fails or the window is not recorded in time. The
   lineage check is made against the spec it wrote, so a spec someone else
   wrote meanwhile makes it stop and say so rather than overwrite it.
5. **A command that never finishes.** If `felixd run` dies between the two
   writes, the workload waits at N for good. `felixd run --confirm-upgrade`
   and `--withdraw-upgrade` write the second spec by hand, and `ps` shows the
   workload as waiting on an operator so nobody misses it.

## What it costs

- A wait is unbounded by design. A timer that withdrew the upgrade on its own
  would decide history from a clock. The cost is an operator who forgets, so
  `ps` and the node's facts name it, and metrics count workloads waiting on a
  provisional upgrade.
- Inputs at or past N queue up while the shadow runs. With N right after the
  window, that is the time the shadow takes to run K inputs, and the backlog
  runs once the upgrade is confirmed or withdrawn.
- One more record level. Nodes at level 4 leave a workload whose spec has a
  provisional upgrade, as they leave any spec that needs more than they read.

## Alternatives

- **Write the upgrade after the shadow (today).** No new record, but N has to
  be guessed past the window, and a fast workload makes the command refuse.
- **Write the upgrade first and roll back on failure.** `--rollback-at` can
  undo a bad upgrade forward from a later input, but by then the new module
  has written outputs. A provisional upgrade lets nothing past N run until
  the shadow has passed.
- **Make the holder run the shadow.** The holder would compare both modules
  on live inputs itself. That puts the decision in the node instead of the
  operator's command and needs both modules loaded on every holder; the
  command already has the replay machinery.

## Tests it would need

- Core: the lineage rules accept confirming and withdrawing a provisional
  upgrade and refuse the same changes to a confirmed one.
- Agent: a holder stops before N and resumes under the new module once
  confirmed, or under the old one once withdrawn; a takeover while waiting
  waits too.
- Cluster: the command with a passing and a failing shadow, and a node at
  level 4 leaving the workload.
