--------------------------- MODULE FelixdActuation ---------------------------
(***************************************************************************)
(* One effect request that acts on a target outside Felix, and the        *)
(* executors of the holders that may perform it (docs/design.md, Effects; *)
(* NineLives decision 0013).                                               *)
(*                                                                         *)
(* A holder's executor claims the response stream `wl.<id>.resp`, fences  *)
(* the target at its epoch, answers `unknown` a request started and not   *)
(* answered, and otherwise appends a start, acts on the target and       *)
(* appends the response. Every append is a `publish_if` at the tail its   *)
(* holder expects, so it lands only while no record from a later epoch is *)
(* on the stream; one that does not land stops the executor.              *)
(*                                                                         *)
(* The target is outside Felix. It keeps the highest epoch it has seen    *)
(* for the workload, refuses an action at a lower one, and raises its own *)
(* on a fence or an action at a higher one, each as one step. An action   *)
(* it refuses is answered `fenced` (`error` 3).                           *)
(*                                                                         *)
(* Leases are reduced to their epochs, which Felixd.tla checks: any node   *)
(* may become the holder at any time, as if the lease had expired, and a  *)
(* stale holder keeps running until the stream or the target stops it. A  *)
(* frozen holder is one that takes no steps for a while.                  *)
(*                                                                         *)
(* Knobs, each turned off in a twin that TLC finds a violation in         *)
(* (crates/agent/src/executor.rs, executor/fencing.rs):                    *)
(*   FenceAtClaim  a holder fences the target once its claim lands and    *)
(*                 before it answers or acts.                              *)
(*   PassToken     an action carries the holder's epoch, and the target   *)
(*                 checks it.                                              *)
(***************************************************************************)
EXTENDS Naturals, Sequences, FiniteSets, TLC

CONSTANTS
    Nodes,
    MaxEpoch,      \* holders the model starts, each on a node of its own
    FenceAtClaim,
    PassToken

VARIABLES
    epoch,     \* the last epoch granted
    mine,      \* mine[n]: the epoch node n runs under, 0 for none
    pc,        \* pc[n]: where node n's executor is
    resp,      \* the response stream: records [kind, e]
    tfence,    \* the target's epoch for the workload
    acts,      \* the epochs the target acted at, in order
    late       \* actions the target took after the request was answered

vars == <<epoch, mine, pc, resp, tfence, acts, late>>

Kinds == {"claim", "start", "ok", "unknown", "fenced"}
Answers == {"ok", "unknown", "fenced"}
Phases == {"none", "claiming", "fencing", "lost", "serving", "acting",
           "answering", "done", "stopped"}

\* A record of `kind` is on the stream.
Has(kind) == \E i \in 1..Len(resp) : resp[i].kind = kind
Answered == \E i \in 1..Len(resp) : resp[i].kind \in Answers
Started == Has("start")

\* The stream holds no record from an epoch after node n's, so its
\* `publish_if` at the tail it read lands.
Lands(n) == \A i \in 1..Len(resp) : resp[i].e <= mine[n]

\* Node n appends a record of `kind`, and its executor goes to `next`, or
\* finds a later epoch and stops.
Write(n, kind, next) ==
    IF Lands(n)
    THEN /\ resp' = Append(resp, [kind |-> kind, e |-> mine[n]])
         /\ pc' = [pc EXCEPT ![n] = next]
    ELSE /\ UNCHANGED resp
         /\ pc' = [pc EXCEPT ![n] = "stopped"]

Init ==
    /\ epoch = 0
    /\ mine = [n \in Nodes |-> 0]
    /\ pc = [n \in Nodes |-> "none"]
    /\ resp = <<>>
    /\ tfence = 0
    /\ acts = <<>>
    /\ late = 0

\* Node n takes the lease at the next epoch. Whoever held it before is now
\* stale and does not know it.
Begin(n) ==
    /\ epoch < MaxEpoch
    /\ pc[n] = "none"
    /\ epoch' = epoch + 1
    /\ mine' = [mine EXCEPT ![n] = epoch + 1]
    /\ pc' = [pc EXCEPT ![n] = "claiming"]
    /\ UNCHANGED <<resp, tfence, acts, late>>

Claim(n) ==
    /\ pc[n] = "claiming"
    /\ Write(n, "claim", IF FenceAtClaim THEN "fencing" ELSE "lost")
    /\ UNCHANGED <<epoch, mine, tfence, acts, late>>

\* Raises the target to n's epoch, or finds it past it: a later holder
\* exists, and the executor stops.
Fence(n) ==
    /\ pc[n] = "fencing"
    /\ IF tfence > mine[n]
       THEN /\ pc' = [pc EXCEPT ![n] = "stopped"]
            /\ UNCHANGED tfence
       ELSE /\ tfence' = mine[n]
            /\ pc' = [pc EXCEPT ![n] = "lost"]
    /\ UNCHANGED <<epoch, mine, resp, acts, late>>

\* A request started and not answered is answered `unknown`.
Lost(n) ==
    /\ pc[n] = "lost"
    /\ IF Started /\ ~Answered
       THEN Write(n, "unknown", "serving")
       ELSE /\ pc' = [pc EXCEPT ![n] = "serving"]
            /\ UNCHANGED resp
    /\ UNCHANGED <<epoch, mine, tfence, acts, late>>

\* A request with no start and no answer is started.
Start(n) ==
    /\ pc[n] = "serving"
    /\ IF ~Started /\ ~Answered
       THEN Write(n, "start", "acting")
       ELSE /\ pc' = [pc EXCEPT ![n] = "done"]
            /\ UNCHANGED resp
    /\ UNCHANGED <<epoch, mine, tfence, acts, late>>

\* The target acts, or refuses an epoch below its own.
Act(n) ==
    /\ pc[n] = "acting"
    /\ IF PassToken /\ mine[n] < tfence
       THEN /\ UNCHANGED <<tfence, acts, late>>
            /\ pc' = [pc EXCEPT ![n] = "answering"]
       ELSE /\ tfence' = IF PassToken THEN mine[n] ELSE tfence
            /\ acts' = Append(acts, mine[n])
            /\ late' = IF Answered THEN late + 1 ELSE late
            /\ pc' = [pc EXCEPT ![n] = "answering"]
    /\ UNCHANGED <<epoch, mine, resp>>

\* The response: `ok` if the target acted at n's epoch, `fenced` if it
\* refused it.
Respond(n) ==
    /\ pc[n] = "answering"
    /\ LET acted == \E i \in 1..Len(acts) : acts[i] = mine[n]
       IN Write(n, IF acted THEN "ok" ELSE "fenced", "done")
    /\ UNCHANGED <<epoch, mine, tfence, acts, late>>

Next ==
    \E n \in Nodes :
        \/ Begin(n)
        \/ Claim(n)
        \/ Fence(n)
        \/ Lost(n)
        \/ Start(n)
        \/ Act(n)
        \/ Respond(n)

Spec == Init /\ [][Next]_vars

TypeOK ==
    /\ epoch \in 0..MaxEpoch
    /\ mine \in [Nodes -> 0..MaxEpoch]
    /\ pc \in [Nodes -> Phases]
    /\ \A i \in 1..Len(resp) : resp[i].kind \in Kinds /\ resp[i].e \in 1..MaxEpoch
    /\ tfence \in 0..MaxEpoch
    /\ late \in Nat

\* The target acts on the request at most once.
AtMostOnce == Len(acts) <= 1

\* Once the request is answered, `unknown` included, the target never acts
\* on it: an answer is a promise that nothing acts later.
NoActAfterAnswer == late = 0

\* The request is answered at most once.
AnsweredOnce ==
    Cardinality({i \in 1..Len(resp) : resp[i].kind \in Answers}) <= 1

\* An `ok` answer means the target acted.
OkMeansActed ==
    Has("ok") => Len(acts) >= 1

Symmetry == Permutations(Nodes)
=============================================================================
