----------------------------- MODULE FelixdAlarm -----------------------------
(***************************************************************************)
(* A workload's alarm (#456, docs/proposals/alarm.md) and the holders     *)
(* that fire it.                                                           *)
(*                                                                         *)
(* The workload steps the entries of its merge log in order. An input may *)
(* set the alarm, at the step's own position, replace it or clear it; the *)
(* alarm in force is a fold over the merge log, so every holder, `check`  *)
(* and a replay agree on it. A holder's executor learns the alarm in      *)
(* force once its holder has resumed, and once it is due appends a firing *)
(* to the response stream that names the request that set it, unless the *)
(* stream answers it already. A holder appends the firing to the merge log *)
(* like any response. A step that reads a firing of an alarm that is not  *)
(* the one in force is passed over; one that reads the one in force ends  *)
(* it.                                                                     *)
(*                                                                         *)
(* Leases are reduced to their epochs: any node may become the holder at  *)
(* any time and restore from the last snapshot, and a stale holder runs   *)
(* on until a stream refuses its append. Every append is a `publish_if`   *)
(* at the tail its holder read, so it lands only while no record from a   *)
(* later epoch is on that stream.                                         *)
(*                                                                         *)
(* Knobs, each turned off in a twin that TLC finds a violation in         *)
(* (crates/core/src/alarm.rs, crates/agent/src/executor.rs):               *)
(*   PassOver   a step passes over a firing of an alarm not in force.     *)
(*   CheckResp  an executor fires only an alarm the response stream does  *)
(*              not answer already.                                       *)
(***************************************************************************)
EXTENDS Naturals, Sequences, FiniteSets, TLC

CONSTANTS
    Nodes,
    MaxEpoch,  \* holders the model starts, each on a node of its own
    MaxTime,   \* the clock runs from 0 to MaxTime
    Cmds,      \* the inputs, in order: [op |-> "set", due |-> t], "clear" or "none"
    PassOver,
    CheckResp

None == [req |-> 0, due |-> 0]

VARIABLES
    epoch,    \* the last epoch granted
    mine,     \* mine[n]: the epoch node n runs under, 0 for none
    pc,       \* pc[n]: "none", "claiming", "running" or "stopped"
    merge,    \* the merge log: [src |-> "in" or "resp", k |-> index, e |-> epoch]
    resp,     \* the response stream: [kind |-> "claim" or "fired", req, e, at]
    pos,      \* pos[n]: the merge entries holder n has stepped
    upto,     \* upto[n]: the merge log's length when n claimed: resumed past it
    told,     \* told[n]: the alarm n's executor knows of
    snap,     \* the merge position of the last snapshot
    now       \* the clock

vars == <<epoch, mine, pc, merge, resp, pos, upto, told, snap, now>>

Phases == {"none", "claiming", "running", "stopped"}

\* The alarm in force after `entry`, the merge entry at position `p`, from
\* `alarm`, and whether the step read a firing.
After(alarm, entry, p) ==
    IF entry.src = "in"
    THEN LET c == Cmds[entry.k] IN
         CASE c.op = "set" -> [req |-> p, due |-> c.due]
           [] c.op = "clear" -> None
           [] OTHER -> alarm
    ELSE IF PassOver /\ resp[entry.k].req # alarm.req
         THEN alarm
         ELSE None

\* Whether the step at merge position `p` is a firing the workload reads.
Reads(alarm, entry) ==
    /\ entry.src = "resp"
    /\ (~PassOver \/ resp[entry.k].req = alarm.req)

\* The alarm in force after the first `p` merge entries.
RECURSIVE FoldTo(_)
FoldTo(p) == IF p = 0 THEN None ELSE After(FoldTo(p - 1), merge[p], p)

\* The firings the workload reads, by merge position: the request each
\* answers and the alarm in force when it was read.
RECURSIVE ReadTo(_)
ReadTo(p) ==
    IF p = 0 THEN <<>>
    ELSE IF Reads(FoldTo(p - 1), merge[p])
         THEN Append(ReadTo(p - 1),
                     [req |-> resp[merge[p].k].req, inForce |-> FoldTo(p - 1).req])
         ELSE ReadTo(p - 1)

Read == ReadTo(Len(merge))

\* The stream `s` holds no record from an epoch after node n's.
Lands(n, s) == \A i \in 1..Len(s) : s[i].e <= mine[n]

\* The inputs and firings already in the merge log.
InputsMerged == Cardinality({i \in 1..Len(merge) : merge[i].src = "in"})
Merged(k) == \E i \in 1..Len(merge) : merge[i].src = "resp" /\ merge[i].k = k

\* A firing on the response stream answers the request at `req`.
Answers(req) == \E i \in 1..Len(resp) : resp[i].kind = "fired" /\ resp[i].req = req

Init ==
    /\ epoch = 0
    /\ mine = [n \in Nodes |-> 0]
    /\ pc = [n \in Nodes |-> "none"]
    /\ merge = <<>>
    /\ resp = <<>>
    /\ pos = [n \in Nodes |-> 0]
    /\ upto = [n \in Nodes |-> 0]
    /\ told = [n \in Nodes |-> None]
    /\ snap = 0
    /\ now = 0

\* Node n takes the lease at the next epoch and restores the last snapshot.
\* Whoever held it before is now stale and does not know it.
Begin(n) ==
    /\ epoch < MaxEpoch
    /\ pc[n] = "none"
    /\ epoch' = epoch + 1
    /\ mine' = [mine EXCEPT ![n] = epoch + 1]
    /\ pc' = [pc EXCEPT ![n] = "claiming"]
    /\ pos' = [pos EXCEPT ![n] = snap]
    /\ UNCHANGED <<merge, resp, upto, told, snap, now>>

\* The executor claims the response stream, and the holder notes how far
\* it has to step again before it has resumed.
Claim(n) ==
    /\ pc[n] = "claiming"
    /\ IF Lands(n, resp) /\ Lands(n, merge)
       THEN /\ resp' = Append(resp, [kind |-> "claim", req |-> 0, e |-> mine[n], at |-> now])
            /\ pc' = [pc EXCEPT ![n] = "running"]
            /\ upto' = [upto EXCEPT ![n] = Len(merge)]
       ELSE /\ pc' = [pc EXCEPT ![n] = "stopped"]
            /\ UNCHANGED <<resp, upto>>
    /\ UNCHANGED <<epoch, mine, merge, pos, told, snap, now>>

Resumed(n) == pos[n] >= upto[n]

\* Holder n steps the next merge entry, appending one first when it has
\* stepped them all: the next input, or a firing not merged yet.
Step(n) ==
    /\ pc[n] = "running"
    /\ IF pos[n] < Len(merge)
       THEN /\ pos' = [pos EXCEPT ![n] = pos[n] + 1]
            /\ UNCHANGED <<merge, pc>>
       ELSE \E entry \in
                {[src |-> "in", k |-> InputsMerged + 1, e |-> mine[n]] :
                    x \in IF InputsMerged < Len(Cmds) THEN {1} ELSE {}}
                \cup
                {[src |-> "resp", k |-> k, e |-> mine[n]] :
                    k \in {k \in 1..Len(resp) : resp[k].kind = "fired" /\ ~Merged(k)}} :
            IF Lands(n, merge)
            THEN /\ merge' = Append(merge, entry)
                 /\ pos' = [pos EXCEPT ![n] = pos[n] + 1]
                 /\ UNCHANGED pc
            ELSE /\ pc' = [pc EXCEPT ![n] = "stopped"]
                 /\ UNCHANGED <<merge, pos>>
    /\ UNCHANGED <<epoch, mine, resp, upto, told, snap, now>>

\* Once resumed, the holder tells its executor the alarm in force.
Tell(n) ==
    /\ pc[n] = "running"
    /\ Resumed(n)
    /\ told[n] # FoldTo(pos[n])
    /\ told' = [told EXCEPT ![n] = FoldTo(pos[n])]
    /\ UNCHANGED <<epoch, mine, pc, merge, resp, pos, upto, snap, now>>

\* The executor fires the alarm it knows of once it is due.
Fire(n) ==
    /\ pc[n] = "running"
    /\ told[n].req # 0
    /\ told[n].due <= now
    /\ CheckResp => ~Answers(told[n].req)
    /\ IF Lands(n, resp)
       THEN /\ resp' = Append(resp, [kind |-> "fired", req |-> told[n].req,
                                     e |-> mine[n], at |-> now])
            /\ told' = [told EXCEPT ![n] = None]
            /\ UNCHANGED pc
       ELSE /\ pc' = [pc EXCEPT ![n] = "stopped"]
            /\ UNCHANGED <<resp, told>>
    /\ UNCHANGED <<epoch, mine, merge, pos, upto, snap, now>>

\* The current holder snapshots what it has stepped.
Snapshot(n) ==
    /\ pc[n] = "running"
    /\ mine[n] = epoch
    /\ Resumed(n)
    /\ snap' = pos[n]
    /\ UNCHANGED <<epoch, mine, pc, merge, resp, pos, upto, told, now>>

Tick ==
    /\ now < MaxTime
    /\ now' = now + 1
    /\ UNCHANGED <<epoch, mine, pc, merge, resp, pos, upto, told, snap>>

Next ==
    \/ Tick
    \/ \E n \in Nodes :
        \/ Begin(n)
        \/ Claim(n)
        \/ Step(n)
        \/ Tell(n)
        \/ Fire(n)
        \/ Snapshot(n)

Spec == Init /\ [][Next]_vars

TypeOK ==
    /\ epoch \in 0..MaxEpoch
    /\ mine \in [Nodes -> 0..MaxEpoch]
    /\ pc \in [Nodes -> Phases]
    /\ \A n \in Nodes : pos[n] \in 0..Len(merge)
    /\ snap \in 0..Len(merge)
    /\ now \in 0..MaxTime

\* The workload reads a firing only of the alarm in force.
ReadsOnlyInForce == \A i \in 1..Len(Read) : Read[i].req = Read[i].inForce

\* The workload reads at most one firing of each alarm.
ReadsOnce ==
    \A i, j \in 1..Len(Read) : Read[i].req = Read[j].req => i = j

\* Each alarm fires at most once on the response stream.
FiresOnce ==
    \A i, j \in 1..Len(resp) :
        /\ resp[i].kind = "fired"
        /\ resp[j].kind = "fired"
        /\ resp[i].req = resp[j].req
        => i = j

\* No alarm fires before its time.
NeverEarly ==
    \A i \in 1..Len(resp) :
        resp[i].kind = "fired" => resp[i].at >= Cmds[merge[resp[i].req].k].due

Symmetry == Permutations(Nodes)

\* Inputs for the configurations: an alarm set, replaced by one due
\* earlier, then one that changes nothing, then cleared and set again.
Replaced == <<[op |-> "set", due |-> 2], [op |-> "set", due |-> 1],
              [op |-> "none", due |-> 0]>>
Cleared == <<[op |-> "set", due |-> 1], [op |-> "clear", due |-> 0],
             [op |-> "set", due |-> 1]>>
=============================================================================
