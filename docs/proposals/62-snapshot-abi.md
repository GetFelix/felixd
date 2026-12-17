# Proposal: the determinism ABI in snapshots, and moving a workload to a new ABI (#62)

Status: the header, the refusal and the switch are built (option 3 below,
with placement as docs/design.md describes: a node of either ABI may take
the workload, and one whose ABI is not in force where it resumes leaves
it). The pin itself is built
([#315](https://github.com/GetFelix/felixd/pull/315)): a spec's `abi` names the
determinism ABI a workload runs under, and only nodes whose build implements it
take the workload. What is left of the design's line "recorded in the spec, in
each snapshot header and in `nodes`" is the snapshot header, and what a node
does with a snapshot taken under another ABI.

## The problem

A snapshot's state is bytes and restores the same anywhere. What can differ
across ABIs is what happens after the restore: the inputs a node replays from
the snapshot to the output tail were first run under the ABI that wrote those
outputs. Replaying them under another ABI can trip fuel, memory or stack at a
different input or compute a different NaN, and the replay check then fails
the workload as a divergence (poison). So the question is never "may this
snapshot be restored" alone, but "under which ABI do the inputs after it run".

Today a repin (`felixd run --abi B` on a workload pinned to A) moves the
workload at once: the next holder, on a B node, restores the latest snapshot,
taken under A, and replays the inputs after it under B.

## Options

1. **Refuse any snapshot of another ABI.** Simple to state and to build. But
   after a repin every snapshot on the stream is A's, so a B node has nothing
   it may restore and must replay from the first input. That is the
   replay-from-start risk: once retention (#63) has trimmed the early inputs,
   which it will for any long-lived workload, the replay cannot start at all
   and the workload waits on an operator; where the inputs are still there, it
   replays the whole history under B and fails as a divergence at the first
   input B runs differently. A revision bump in a release would strand every
   workload pinned to the old revision the same way.
2. **Restore another ABI's snapshot only when nothing was recorded after it.**
   Sound, since there is nothing to diverge from, but it depends on timing: a
   live workload almost always has outputs past its latest snapshot, so the
   repin works only on an idle one.
3. **Switch ABI at a recorded input, like a module upgrade.** The repin names
   the input the new ABI starts at: `felixd run --abi B --upgrade-at N`, or an
   `abi` entry in the spec's `upgrades` list. Inputs below N run under A and
   inputs from N under B. The holder under A takes a snapshot of the state
   after input N-1 and writes it to the snapshot stream (unlike a module
   upgrade, which switches in memory, a different node has to pick it up),
   and the upgrade record already holds back any A snapshot past N. A node
   restores a snapshot whose ABI is its own, or the one boundary snapshot
   (input N-1, under the ABI before the switch) when the spec switches to its
   ABI at N. Nothing is replayed under an ABI that did not first run it.

## Pick: option 3

It is the only one that moves a live workload without replaying history under
a new ABI, and it reuses what `--upgrade-at` already guarantees (an upgrade
record before the spec, no snapshot past the switch, outputs past the switch
replayed and checked). A module upgrade and an ABI switch at the same input
are one boundary.

Option 1's refusal stays as the rule for every snapshot that is neither of
the node's ABI nor the boundary: such a node leaves the workload to an
operator with a message naming both ABIs, rather than replaying.

## The header

A version 3 manifest gains an optional trailer after the chunk list:
`outstanding (8) | abi_len (1) | abi`. A manifest with no ABI is written as
today, so builds before this change still read every unpinned workload's
snapshots. Only a pinned workload's manifests carry the ABI, and only a node
whose build implements the pin runs that workload. A build with the pin but
not this change would reject the trailer, so, as with `--upgrade-at`, every
node must run this build before anyone pins a workload. A manifest without an ABI
reads as "unknown" and restores as today. A whole (version 1 or 2) snapshot
has no ABI.

## Open questions

- **Placement during the switch.** Between the spec and the boundary snapshot,
  only A nodes can run the workload; after it, only B nodes. The scheduler and
  `NodeInfo::takes` would follow the ABI in force at the workload's progress,
  which they cannot see today without reading the snapshot stream. One answer:
  the agent of an A holder that wrote the boundary snapshot releases the lease
  with a reason, and nodes take the pin to be B once that release is on the
  log.
- **An A holder that dies before writing the boundary snapshot.** Another A
  node resumes and writes it, so A nodes keep taking the workload until it
  exists. If none is left, the workload waits on an operator.
- **Replay and check across a switch** need A's runtime for the inputs below N.
  Until runtimes are kept per ABI (design.md, History without recomputation), `felixd replay` and
  `felixd check` say that the range below the switch ran under another
  ABI and is replayed under this one, rather than claim an exact replay
  (built).
- **Pinning by default** (every new spec pinned to the ABI of the node that
  admitted it) would put every workload under these rules, so it should wait
  until the switch is built.
