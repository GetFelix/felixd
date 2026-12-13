------------------------- MODULE FelixdAssignments -------------------------
(***************************************************************************)
(* The placement rules for an ungrouped workload (#100): a node follows    *)
(* the scheduler's assignments on `wl.scheduler.out` while it judges the   *)
(* scheduler healthy, falls back to first claim for the reasons            *)
(* design.md lists, in their order, and names one authority on each claim  *)
(* in the placement record on `wl.<id>.placed`.                            *)
(*                                                                         *)
(* The agent side follows the code. `Read` is one round of `read_new`      *)
(* (`crates/agent/src/assignments.rs`): it aims at the tail it read, folds *)
(* every record up to it, from the latest table on after a start, and only *)
(* then publishes the view and the offset a fact reports, so a round is    *)
(* one step. `Turn` is `Scheduled::turn` (`crates/core/src/placement.rs`)  *)
(* for a workload in no group: the checks in the code's order, with the    *)
(* grace and the bound counted in the node's own steps since it first saw  *)
(* the workload free. Each node judges the scheduler's health and the      *)
(* assignee's `nodes` entry for itself, afresh at each claim, so every     *)
(* disagreement between nodes is explored. The liveness configurations     *)
(* instead fix each node's judgement for good, which is the hardest case   *)
(* for the bound: a node that keeps reading the assignee as able. A        *)
(* judgement that changes cannot hold a claim off longer, since the grace  *)
(* and the bound count the node's steps whatever it judges, and past the   *)
(* bound every judgement claims.                                           *)
(*                                                                         *)
(* The scheduler side is free: whoever holds its lease writes any assign,  *)
(* unassign, table or progress record at its own epoch, and a takeover     *)
(* bumps the epoch. A deposed holder's records are fenced, which           *)
(* Felixd.tla checks, so here only the current holder writes. Groups are   *)
(* FelixdPlacement.tla's; the scheduler workload itself, always placed by  *)
(* first claim, is left out.                                               *)
(*                                                                         *)
(* The invariants restate the rules from the records alone, not from the   *)
(* agent's fold: the record in force for the workload is the latest assign *)
(* or table record below the offset the claimer had read, whatever offset  *)
(* its view started at.                                                    *)
(*                                                                         *)
(* Knobs, each turned off in a twin that TLC finds a violation in:         *)
(*   FoldLatest         a later assign record replaces the one in the      *)
(*                      view.                                              *)
(*   FoldUnassign       an assign record with no node removes the          *)
(*                      workload from the view.                            *)
(*   ReasonOrder        the first-claim reasons are checked in order.      *)
(*   KeepReadTo         a failed read keeps the view and the offset the    *)
(*                      node has read up to.                               *)
(*   LeaseCAS           an assigned node claims through the conditional    *)
(*                      lease write like any other.                        *)
(*   FirstWhileAssigned first claim stays open while the view holds an     *)
(*                      assignment, after the bound or for another reason. *)
(***************************************************************************)
EXTENDS Integers, Sequences, FiniteSets, TLC

CONSTANTS
    Nodes,
    None,              \* no node, and no fold entry
    MaxRecords,        \* records on `wl.scheduler.out`
    MaxSchedEpochs,    \* scheduler holders, the first included
    MaxClaims,         \* claims of the workload's lease
    MaxCrashes,        \* node crashes
    Grace,             \* `--assignment-grace-ms`, in node steps
    Bound,             \* `--assignment-bound-ms`, in node steps
    FoldLatest,
    FoldUnassign,
    ReasonOrder,
    KeepReadTo,
    LeaseCAS,
    FirstWhileAssigned,
    Judged,            \* each node keeps one judgement for good, not one per claim
    Facts              \* nodes write facts (off where only claiming is checked)

ASSUME Grace <= Bound

Judgements == {"coming", "unavailable", "unreadable"}

VARIABLES
    out,       \* `wl.scheduler.out`: [kind, node, e, specs]
    sepoch,    \* the scheduler holder's epoch
    stepped,   \* the scheduler has read the workload's spec record
    up,        \* the node runs
    inc,       \* the node's incarnation
    crashes,
    vnext,     \* the node's view holds out[1..vnext[n]]; -1 before its first read
    fold,      \* the view's assignment: None or [node, at, e]
    vspecs,    \* the view holds a record written after the spec record was read
    healthy,   \* the node judges the scheduler healthy (Judged)
    judge,     \* what the node reads of the assignee's `nodes` entry (Judged)
    waited,    \* the node's steps since it first saw the workload free
    fact,      \* the node's last fact: [inc, a, prev]
    holder,    \* the workload's lease holder, or None
    claims,    \* claims so far
    holds,     \* the node thinks it holds the lease
    placed     \* the placement record the last step appended, with what the
               \* claimer decided on, or None. Kept for one state only, so the
               \* invariants check each record without the record adding states.

vars == <<out, sepoch, stepped, up, inc, crashes, vnext, fold, vspecs,
          healthy, judge, waited, fact, holder, claims, holds, placed>>

Max(a, b) == IF a > b THEN a ELSE b

(***************************************************************************)
(* The agent's fold, as `Followed::fold`.                                  *)
(***************************************************************************)
FoldOne(f, i) ==
    LET r == out[i] IN
    CASE r.kind = "assign" /\ r.node # None ->
            IF FoldLatest \/ f = None
            THEN [node |-> r.node, at |-> i, e |-> r.e]
            ELSE f
      [] r.kind = "assign" -> IF FoldUnassign THEN None ELSE f
      [] r.kind = "table" ->
            IF r.node # None THEN [node |-> r.node, at |-> i, e |-> r.e] ELSE None
      [] OTHER -> f

RECURSIVE FoldFrom(_, _, _)
FoldFrom(f, i, j) == IF i > j THEN f ELSE FoldFrom(FoldOne(f, i), i + 1, j)

\* Where a read after a start begins: the latest table below the tail.
StartAt(tail) ==
    LET tables == {i \in 1..tail : out[i].kind = "table"}
    IN IF tables = {} THEN 1 ELSE CHOOSE i \in tables : \A k \in tables : k <= i

\* The offset a fact reports: the next one the node has not read.
ReadTo(n) == Max(vnext[n], 0)

(***************************************************************************)
(* The agent's decision, as `Scheduled::turn` for an ungrouped workload.   *)
(***************************************************************************)
First(r) == [act |-> "claim", kind |-> "first", reason |-> r, at |-> 0, e |-> 0]
Assigned(f) == [act |-> "claim", kind |-> "assigned", reason |-> "", at |-> f.at, e |-> f.e]
Defer == [act |-> "defer", kind |-> "", reason |-> "", at |-> 0, e |-> 0]

Turn(n, h, j) ==
    LET f == fold[n] IN
    IF ~ReasonOrder /\ waited[n] >= Bound THEN First("bound")
    ELSE IF ~h THEN First("no-scheduler")
    ELSE IF f # None /\ f.node = n THEN Assigned(f)
    ELSE IF f # None /\ j = "unreadable" THEN First("unreadable")
    ELSE IF f = None /\ vspecs[n] THEN First("unassigned")
    ELSE IF f # None /\ j = "unavailable" THEN First("assignee-unavailable")
    ELSE IF f = None /\ waited[n] < Grace THEN Defer
    ELSE IF f = None THEN First("grace")
    ELSE IF waited[n] < Bound THEN Defer
    ELSE First("bound")

Init ==
    /\ out = <<>>
    /\ sepoch = 1
    /\ stepped = FALSE
    /\ up = [n \in Nodes |-> TRUE]
    /\ inc = [n \in Nodes |-> 0]
    /\ crashes = 0
    /\ vnext = [n \in Nodes |-> -1]
    /\ fold = [n \in Nodes |-> None]
    /\ vspecs = [n \in Nodes |-> FALSE]
    /\ IF Judged
       THEN healthy \in [Nodes -> BOOLEAN] /\ judge \in [Nodes -> Judgements]
       ELSE healthy = [n \in Nodes |-> TRUE] /\ judge = [n \in Nodes |-> "coming"]
    /\ waited = [n \in Nodes |-> 0]
    /\ fact = [n \in Nodes |-> [inc |-> -1, a |-> 0, prev |-> 0]]
    /\ holder = None
    /\ claims = 0
    /\ holds = [n \in Nodes |-> FALSE]
    /\ placed = None

agentVars == <<up, inc, crashes, vnext, fold, vspecs, healthy, judge, waited, fact>>
leaseVars == <<holder, claims, holds>>
schedVars == <<out, sepoch, stepped>>

(***************************************************************************)
(* The scheduler.                                                          *)
(***************************************************************************)
SchedStep ==
    /\ ~stepped
    /\ stepped' = TRUE
    /\ UNCHANGED <<out, sepoch, agentVars, leaseVars>>

Write(kind, node) ==
    /\ Len(out) < MaxRecords
    /\ out' = Append(out, [kind |-> kind, node |-> node, e |-> sepoch, specs |-> stepped])
    /\ UNCHANGED <<sepoch, stepped, agentVars, leaseVars>>

\* An assign or unassign needs the spec record read; a table names the
\* workload only once it is; progress only moves the scheduler's offset.
SchedWrite ==
    \E m \in Nodes \cup {None} :
        \/ stepped /\ Write("assign", m)
        \/ (stepped \/ m = None) /\ Write("table", m)
        \/ m = None /\ Write("progress", None)

SchedTakeover ==
    /\ sepoch < MaxSchedEpochs
    /\ sepoch' = sepoch + 1
    /\ UNCHANGED <<out, stepped, agentVars, leaseVars>>

(***************************************************************************)
(* The nodes.                                                              *)
(***************************************************************************)
Read(n) ==
    /\ up[n]
    /\ vnext[n] < Len(out)
    /\ LET start == vnext[n] < 0
           from == IF start THEN StartAt(Len(out)) ELSE vnext[n] + 1
           f == IF start THEN None ELSE fold[n]
           s == IF start THEN FALSE ELSE vspecs[n]
       IN /\ fold' = [fold EXCEPT ![n] = FoldFrom(f, from, Len(out))]
          /\ vspecs' = [vspecs EXCEPT ![n] = s \/ \E i \in from..Len(out) : out[i].specs]
          /\ vnext' = [vnext EXCEPT ![n] = Len(out)]
    /\ UNCHANGED <<schedVars, up, inc, crashes, healthy, judge, waited, fact, leaseVars>>

\* The twin's failed read: the view starts over from the latest table, as
\* after a start, within one incarnation.
ReadFail(n) ==
    /\ ~KeepReadTo
    /\ up[n]
    /\ vnext[n] >= 0
    /\ vnext' = [vnext EXCEPT ![n] = -1]
    /\ fold' = [fold EXCEPT ![n] = None]
    /\ vspecs' = [vspecs EXCEPT ![n] = FALSE]
    /\ UNCHANGED <<schedVars, up, inc, crashes, healthy, judge, waited, fact, leaseVars>>

\* A step of the node while it sees the workload free.
Tick(n) ==
    /\ up[n]
    /\ holder = None
    /\ ~holds[n]
    /\ waited[n] < Bound
    /\ waited' = [waited EXCEPT ![n] = @ + 1]
    /\ UNCHANGED <<schedVars, up, inc, crashes, vnext, fold, vspecs, healthy, judge, fact, leaseVars>>

Fact(n) ==
    /\ Facts
    /\ up[n]
    /\ ~(fact[n].inc = inc[n] /\ fact[n].a = ReadTo(n))
    /\ fact' = [fact EXCEPT ![n] =
                  [inc |-> inc[n],
                   a |-> ReadTo(n),
                   prev |-> IF fact[n].inc = inc[n] THEN fact[n].a ELSE 0]]
    /\ UNCHANGED <<schedVars, up, inc, crashes, vnext, fold, vspecs, healthy, judge, waited, leaseVars>>

\* With Judged off, the node judges the scheduler and the assignee afresh for
\* this claim: any judgement, so the same views are checked with far fewer
\* states.
Claim(n) ==
    \E h \in BOOLEAN, j \in Judgements :
    LET t == Turn(n, h, j) IN
    /\ Judged => h = healthy[n] /\ j = judge[n]
    /\ up[n]
    /\ ~holds[n]
    /\ claims < MaxClaims
    /\ t.act = "claim"
    /\ FirstWhileAssigned \/ t.kind = "assigned" \/ fold[n] = None
    /\ \/ holder = None
       \/ ~LeaseCAS /\ t.kind = "assigned"
    /\ holder' = n
    /\ holds' = [holds EXCEPT ![n] = TRUE]
    /\ claims' = claims + 1
    /\ waited' = [m \in Nodes |-> 0]
    /\ placed' = [n |-> n, kind |-> t.kind, reason |-> t.reason, at |-> t.at,
                  se |-> t.e, h |-> h, j |-> j,
                  w |-> waited[n], v |-> ReadTo(n)]
    /\ UNCHANGED <<schedVars, up, inc, crashes, vnext, fold, vspecs, healthy, judge, fact>>

\* The holder stops the workload and deletes its lease. The last claim is
\* kept, so a free workload always has a claim left.
Release(n) ==
    /\ holds[n]
    /\ holder = n
    /\ claims < MaxClaims
    /\ holder' = None
    /\ holds' = [holds EXCEPT ![n] = FALSE]
    /\ UNCHANGED <<schedVars, agentVars, claims>>

Crash(n) ==
    /\ up[n]
    /\ crashes < MaxCrashes
    /\ ~holds[n] \/ claims < MaxClaims
    /\ up' = [up EXCEPT ![n] = FALSE]
    /\ holds' = [holds EXCEPT ![n] = FALSE]
    /\ crashes' = crashes + 1
    /\ UNCHANGED <<schedVars, inc, vnext, fold, vspecs, healthy, judge, waited, fact, holder, claims>>

Restart(n) ==
    /\ ~up[n]
    /\ up' = [up EXCEPT ![n] = TRUE]
    /\ inc' = [inc EXCEPT ![n] = @ + 1]
    /\ vnext' = [vnext EXCEPT ![n] = -1]
    /\ fold' = [fold EXCEPT ![n] = None]
    /\ vspecs' = [vspecs EXCEPT ![n] = FALSE]
    /\ waited' = [waited EXCEPT ![n] = 0]
    /\ UNCHANGED <<schedVars, crashes, healthy, judge, fact, leaseVars>>

\* A lease nobody renews expires.
Expire ==
    /\ holder # None
    /\ ~holds[holder]
    /\ holder' = None
    /\ UNCHANGED <<schedVars, agentVars, claims, holds>>

\* Every step but a claim drops the placement record the step before it
\* appended.
Step(A) == A /\ placed' = None

Next ==
    \/ Step(SchedStep \/ SchedWrite \/ SchedTakeover)
    \/ \E n \in Nodes :
        \/ Claim(n)
        \/ Step(Read(n) \/ ReadFail(n) \/ Tick(n) \/ Fact(n))
        \/ Step(Release(n) \/ Crash(n) \/ Restart(n))
    \/ Step(Expire)

\* A node that runs reads, counts its steps and claims; a lease nobody
\* renews expires. The scheduler and restarts are not fair: a crashed node
\* may stay down.
Fairness ==
    /\ \A n \in Nodes :
        /\ WF_vars(Step(Read(n)))
        /\ WF_vars(Step(Tick(n)))
        /\ WF_vars(Claim(n))
    /\ WF_vars(Step(Expire))

Spec == Init /\ [][Next]_vars
LiveSpec == Spec /\ Fairness

Symmetry == Permutations(Nodes)

(***************************************************************************)
(* The rules, restated from the records.                                   *)
(***************************************************************************)
\* The offset of the record in force for the workload among out[1..v]: the
\* latest assign or table record, or 0.
InForce(v) ==
    LET is == {i \in 1..v : out[i].kind \in {"assign", "table"}}
    IN IF is = {} THEN 0 ELSE CHOOSE i \in is : \A k \in is : k <= i

\* The scheduler had read the spec record when it wrote one of out[1..v].
Decided(v) == \E i \in 1..v : out[i].specs

Reasons == <<"no-scheduler", "unreadable", "unassigned",
             "assignee-unavailable", "grace", "bound">>

\* Whether reason r held for the placement record p, from what the claimer
\* had read and judged when it claimed.
Holds(p, r) ==
    LET i == InForce(p.v)
        nobody == i = 0 \/ out[i].node = None
        elsewhere == ~nobody /\ out[i].node # p.n
    IN CASE r = "no-scheduler" -> ~p.h
         [] r = "unreadable" -> p.h /\ elsewhere /\ p.j = "unreadable"
         [] r = "unassigned" -> p.h /\ nobody /\ Decided(p.v)
         [] r = "assignee-unavailable" -> p.h /\ elsewhere /\ p.j = "unavailable"
         [] r = "grace" -> p.h /\ nobody /\ ~Decided(p.v) /\ p.w >= Grace
         [] r = "bound" -> p.h /\ elsewhere /\ p.j = "coming" /\ p.w >= Bound
         [] OTHER -> FALSE

\* An assigned claim follows the record in force in the claimer's view,
\* which names the claimer, at the scheduler epoch the placement record
\* gives, and the claimer judged the scheduler healthy.
OneAuthority ==
    placed # None /\ placed.kind = "assigned" =>
        /\ placed.h
        /\ placed.at > 0
        /\ InForce(placed.v) = placed.at
        /\ out[placed.at].node = placed.n
        /\ out[placed.at].e = placed.se

\* A first claim's reason held when the node claimed, and no reason before
\* it in the order did.
FirstClaimTrue ==
    placed # None /\ placed.kind = "first" =>
        \E k \in 1..Len(Reasons) :
            /\ Reasons[k] = placed.reason
            /\ Holds(placed, Reasons[k])
            /\ \A l \in 1..(k - 1) : ~Holds(placed, Reasons[l])

\* Within one incarnation the `assignments` offset on a node's facts never
\* goes down, and never past the tail of `wl.scheduler.out`.
StatusMonotone ==
    \A n \in Nodes : fact[n].prev <= fact[n].a /\ fact[n].a <= Len(out)

\* Placement adds no way to own a workload: at most one node holds it.
OneOwner == \A a, b \in Nodes : holds[a] /\ holds[b] => a = b

\* A free workload is claimed while some node runs, whatever the
\* assignments say and however the nodes judge the scheduler and the
\* assignee.
FreeIsClaimed ==
    \A n \in Nodes : (holder = None /\ up[n]) ~> (holder # None \/ ~up[n])

=============================================================================
