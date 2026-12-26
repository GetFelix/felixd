# Proposal: a node whose kinds change while it runs (#382)

Status: accepted, 2026-12-25. Built: see "As built". It extends the executor
services of [design.md](../design.md#effects).

## The problem

A node says which effect kinds its executor performs, and a workload that binds a
kind runs only where every kind is performed. The kinds are fixed when the agent
starts, from `--executor-service KIND=SOCKET`.

That is enough for a kind that stands for a service, such as web calls. It isn't
for one that stands for a thing on the machine. NineLives runs a small workload
beside each VM that answers calls, and only the machine that runs the VM can pass
a question to it. VMs start, stop and move while the agent runs.

## Proposal

1. **A service for a family of kinds.** `--executor-services-of PREFIX=SOCKET`,
   such as `ninelives:app/vm-=/run/ninelives/guest.sock`. The prefix is of the
   kind as written, holds the `/`, and is no prefix of another one or of a kind
   given with `--executor-service`. The operator says which service may perform
   what. The service only says which of those it performs now.

2. **The service says its list.** The service protocol gets one call, `Kinds`. The
   service answers with the kinds it performs, in order, and keeps the connection
   open. It sends the whole list again when it changes. At most 256 kinds. A kind
   outside the prefix, or a list out of order or too long, is a broken service:
   the agent logs it and treats the list as empty.

3. **The node says so.** `serves` in its facts and its `nodes` entry is the fixed
   kinds and the lists. A change is written at once, and then at most once a
   second. No record changes its shape, so this needs no record level. Placement
   needs nothing new: the scheduler already takes a workload off a node that stops
   performing one of its kinds, and assigns it to one that performs them.

4. **A kind that goes away lets its workload go.** Under first claim, and when the
   scheduler hasn't said anything yet, the node does it by itself: it stops the
   workload at a step's end and releases the lease, as in a drain. If no node
   performs the kind, nobody holds the workload. Its input waits on its streams,
   and `felixd ps` names the kind, as today.

5. **A request of a family is never answered "no such kind".** Today a request
   whose kind the node doesn't perform is answered `error` 1, and every replay
   keeps that answer. In a family it would only mean that a VM had just moved. The
   executor leaves such a request unanswered and the workload is let go. The next
   holder, on a node that performs the kind, performs it.

6. **A service that goes away gets ten seconds.** If the connection breaks, the
   node keeps the last list for ten seconds while the agent connects again, so a
   service that restarts moves nothing. During that time the executor stops and
   starts again, as it does today for a service it can't reach. After that the
   list is empty.

7. **Settling a lost call.** A new holder settles the calls that a lost one
   started, with the service on its own node. For these kinds that is often
   another node's service, which never saw the call. The rule in `felixd-service`
   covers it: `NeverStarted` may be said only from keys that every node's service
   shares, and the default is "can't tell", which is answered `unknown`. A service
   of a family that keeps what it did only on its own node answers so for every
   key it doesn't remember.

8. **Admission can allow a family.** The policy's list of effect kinds takes a
   prefix, written with a final `*`. Whether this requester may bind this one of
   them is for the rules of the platform above: NineLives allows a VM's kind to a
   workload of the VM's own owner.

## What it costs

- Up to 256 more names in a node's facts, about 20 KiB with long names, each time
  the facts are written.
- A workload that moves with its VM is down for as long as a drain and a claim
  take, after the VM is back.
- One more call in the service protocol. An older service refuses it, and the
  agent says at start that it can't be used for a family.

## Alternatives

- **A label that follows the thing.** Labels are fixed at start as well, and the
  workload's spec would have to change at every move.
- **Every node performs the family and passes the request on** to the machine that
  has the VM. It needs a port on each machine, and a request would cross the
  network outside the log.
- **A service calls the agent when its list changes.** The agent would listen, and
  would have to tell its services apart. One direction of connecting is enough.

## Order of work

1. `Kinds` in `felixd_core::service` and `felixd-service`.
2. The agent: the flag, the list, `serves`, and letting a workload go.
3. The prefix in admission's policy.

Tests that say it is done: a kind appears and its workload starts; it moves to
another node and the workload follows, with no request answered twice or answered
`error` 1; the service restarts and nothing moves; a service names a kind outside
its prefix and gets none.

## As built

All three steps. Where it differs from the text above:

- **Facts** are written when they change, on the facts writer's next pass; the
  node's `nodes` entry is written within a second of a change.
- **Letting go** is the claim check that already leaves a workload whose kind a
  node doesn't perform: a change reads every workload again, so the task of
  one whose kind went is stopped and its lease released at once.
- **A service without a family** answers `Kinds` with an error, as one built
  before it refuses the call; both are taken as no kinds.
- **Names** (#454): a policy's `asks` takes a family's kind by the same `*`,
  so a name can be bound to a kind of the family.

Tests: the protocol and a family's service in `felixd-service`; a broken list;
a policy's `*`; on a broker, a kind appears on one node and its workload runs
there, then moves to another and the workload follows, each request answered
once and none `error` 1. A broker test that restarts the service is not built:
the 10 s keep is in the follower's logic only.
