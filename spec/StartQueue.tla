----------------------------- MODULE StartQueue -----------------------------
(***************************************************************************)
(* A model of how the main loop reads pendingStart without losing entries  *)
(* (loop.ts queryPending and the cursor updates at the end of run, and     *)
(* lib.ts enqueueHandler).                                                 *)
(*                                                                         *)
(* The loop never rescans from the start of the table. It keeps two        *)
(* cursors and only reads at or past them:                                 *)
(*   incoming  into the `segment` index (when an entry becomes due)        *)
(*   sweep     into the `scanTs` index (when a near-term scheduled entry   *)
(*             committed)                                                  *)
(* The property is that every entry in the table stays readable by one of  *)
(* the two scans, whatever order enqueues and loop iterations commit in.   *)
(*                                                                         *)
(* All times are on one integer scale. `now` is the wall clock. A commit   *)
(* timestamp is at least `now` and larger than every earlier one.          *)
(***************************************************************************)
EXTENDS Naturals, FiniteSets, Sequences, TLC

CONSTANTS
  Ids,          \* entry ids, at most this many enqueues per behavior
  MaxTime,      \* bound on the clock and on timestamps
  Horizon,      \* the 5 minute window: later starts get no scanTs
  DocBatch,     \* SWEEP_DOC_BATCH
  MaxLimit,     \* the most free slots a getBatch can see
  LoopInserts,  \* run re-queues work (retry, cancel) without a scanTs
  ClockSkew,    \* run may read a clock one tick behind its getBatch
  ScanLoopInserts, \* run records scanTs on the entries it inserts
  SlowCommit    \* an enqueue may commit Horizon or more after reading the clock

VARIABLES
  now,        \* wall clock
  lastTs,     \* latest commit timestamp
  entries,    \* pendingStart rows: [id, seg, scan], scan = 0 for no scanTs
  inflight,   \* scheduled enqueues that picked runAt but have not committed
  used,       \* ids already enqueued
  incoming, sweep,   \* segmentCursors
  batch       \* what getBatch returned to run

vars == <<now, lastTs, entries, inflight, used, incoming, sweep, batch>>

Max(a, b) == IF a > b THEN a ELSE b
Min(a, b) == IF a < b THEN a ELSE b
Idle == [pc |-> "idle", snap |-> 0, qnow |-> 0, starts |-> <<>>,
         sweepStarts |-> <<>>, sweepStop |-> 0]

Init ==
  /\ now = 1 /\ lastTs = 0 /\ entries = {} /\ inflight = {} /\ used = {}
  /\ incoming = 0 /\ sweep = 0 /\ batch = Idle

Tick == now < MaxTime /\ now' = now + 1
        /\ UNCHANGED <<lastTs, entries, inflight, used, incoming, sweep, batch>>

CommitTs == Max(now, lastTs + 1)

\* enqueue with runAt <= now: the entry is keyed by its own commit timestamp.
EnqueueNow(id) ==
  /\ id \notin used
  /\ used' = used \cup {id} /\ lastTs' = CommitTs
  /\ entries' = entries \cup {[id |-> id, seg |-> CommitTs, scan |-> 0]}
  /\ UNCHANGED <<now, inflight, incoming, sweep, batch>>

\* enqueue with runAt > now reads the clock and picks its key...
EnqueueLaterStart(id, runAt) ==
  /\ id \notin used /\ runAt > now /\ runAt <= MaxTime
  /\ used' = used \cup {id}
  /\ inflight' = inflight \cup {[id |-> id, seg |-> runAt, exec |-> now,
                                 near |-> runAt <= now + Horizon]}
  /\ UNCHANGED <<now, lastTs, entries, incoming, sweep, batch>>

\* ...and commits later. A near-term entry records its commit as scanTs.
EnqueueLaterCommit(e) ==
  /\ e \in inflight
  /\ SlowCommit \/ CommitTs < e.exec + Horizon
  /\ inflight' = inflight \ {e} /\ lastTs' = CommitTs
  /\ entries' = entries \cup {[id |-> e.id, seg |-> e.seg,
                               scan |-> IF e.near THEN CommitTs ELSE 0]}
  /\ UNCHANGED <<now, used, incoming, sweep, batch>>

(***************************************************************************)
(* Index order: (key, id). Sorted(S, k) lists S in that order.             *)
(***************************************************************************)
RECURSIVE SortBySeg(_)
SortBySeg(S) ==
  IF S = {} THEN <<>>
  ELSE LET m == CHOOSE x \in S : \A y \in S :
                  x.seg < y.seg \/ (x.seg = y.seg /\ x.id <= y.id)
       IN <<m>> \o SortBySeg(S \ {m})

RECURSIVE SortByScan(_)
SortByScan(S) ==
  IF S = {} THEN <<>>
  ELSE LET m == CHOOSE x \in S : \A y \in S :
                  \/ x.scan < y.scan
                  \/ x.scan = y.scan /\ x.seg < y.seg
                  \/ x.scan = y.scan /\ x.seg = y.seg /\ x.id <= y.id
       IN <<m>> \o SortByScan(S \ {m})

(***************************************************************************)
(* The sweep in queryPending. `a` accumulates [taken, stop, docs, halted]. *)
(***************************************************************************)
\* take(doc): "full" if there is no free slot, else push it and count it.
RECURSIVE Boundary(_, _, _)
Boundary(docs, limit, a) ==
  IF docs = <<>> \/ a.halted THEN a
  ELSE IF Len(a.taken) >= limit THEN [a EXCEPT !.halted = TRUE]
  ELSE Boundary(Tail(docs), limit,
         [a EXCEPT !.taken = Append(@, Head(docs)), !.docs = @ + 1,
                   !.halted = a.docs + 1 >= DocBatch])

RECURSIVE Advance(_, _, _)
Advance(docs, limit, a) ==
  IF docs = <<>> \/ a.halted THEN a
  ELSE
    LET d == Head(docs) IN
    IF d.seg < incoming
    THEN IF Len(a.taken) >= limit THEN [a EXCEPT !.halted = TRUE]
         ELSE IF a.docs + 1 >= DocBatch
         THEN [a EXCEPT !.taken = Append(@, d), !.docs = @ + 1,
                        !.halted = TRUE]
         ELSE Advance(Tail(docs), limit,
                [a EXCEPT !.taken = Append(@, d), !.docs = @ + 1,
                          !.stop = d.scan])
    ELSE Advance(Tail(docs), limit,
           [a EXCEPT !.stop = d.scan, !.docs = @ + 1,
                     !.halted = a.docs + 1 >= DocBatch])

Prefix(seq, n) == SubSeq(seq, 1, Min(n, Len(seq)))

\* loop.ts getBatch. A query sees every commit so far.
LoopQuery(limit) ==
  /\ batch.pc = "idle"
  /\ LET a0 == [taken |-> <<>>, stop |-> 0, docs |-> 0, halted |-> FALSE]
         atCursor == {e \in entries : e.scan # 0 /\ e.scan = sweep
                                      /\ e.seg < incoming}
         a1 == Boundary(SortByScan(atCursor), limit, a0)
         past == {e \in entries : e.scan > sweep}
         a2 == IF a1.halted THEN a1
               ELSE Advance(SortByScan(past), limit, a1)
         ready == {e \in entries : e.seg >= incoming /\ e.seg <= now}
         readyLimit == IF limit > Len(a2.taken)
                       THEN limit - Len(a2.taken) ELSE 0
     IN batch' = [pc |-> "batch", snap |-> lastTs, qnow |-> now,
                  starts |-> Prefix(SortBySeg(ready), readyLimit),
                  sweepStarts |-> a2.taken, sweepStop |-> a2.stop]
  /\ UNCHANGED <<now, lastTs, entries, inflight, used, incoming, sweep>>

Range(seq) == {seq[i] : i \in 1..Len(seq)}

\* loop.ts run: every selected entry is handled (deleted), cursors advance,
\* and the mutation may insert an entry of its own keyed by the clock.
LoopRun ==
  /\ batch.pc = "batch"
  /\ LET handled == Range(batch.starts) \cup Range(batch.sweepStarts)
         last == batch.starts[Len(batch.starts)]
         inc == IF batch.starts = <<>> THEN incoming
                ELSE Max(incoming, Min(last.seg, batch.snap))
         clock == IF ClockSkew /\ now > 1 THEN {now - 1, now} ELSE {now}
     IN /\ incoming' = inc
        /\ sweep' = Max(sweep, batch.sweepStop)
        /\ \/ /\ entries' = entries \ handled
              /\ UNCHANGED used
           \/ /\ LoopInserts
              /\ \E id \in Ids \ used, c \in clock, delay \in {0, 1} :
                   /\ used' = used \cup {id}
                   /\ entries' = (entries \ handled)
                        \cup {[id |-> id, seg |-> c + delay,
                               scan |-> IF ScanLoopInserts THEN CommitTs
                                        ELSE 0]}
  /\ lastTs' = CommitTs
  /\ batch' = Idle
  /\ UNCHANGED <<now, inflight>>

Next ==
  \/ Tick
  \/ \E id \in Ids : EnqueueNow(id)
  \/ \E id \in Ids, runAt \in 1..MaxTime : EnqueueLaterStart(id, runAt)
  \/ \E e \in inflight : EnqueueLaterCommit(e)
  \/ \E limit \in 0..MaxLimit : LoopQuery(limit)
  \/ LoopRun

Spec == Init /\ [][Next]_vars

TimeBound == lastTs <= MaxTime

(***************************************************************************)
(* Q1. Every entry can still be read: by the segment scan (at or past      *)
(* incoming), or by the sweep (past its cursor, or at it and behind        *)
(* incoming, which is what the boundary read covers).                      *)
(***************************************************************************)
Reachable(e) ==
  \/ e.seg >= incoming
  \/ e.scan # 0 /\ (e.scan > sweep \/ (e.scan = sweep /\ e.seg < incoming))

NoEntryLost == \A e \in entries : Reachable(e)

\* Q2. The cursors never pass what the loop has read.
CursorsBehindCommits == incoming <= lastTs /\ sweep <= lastTs
=============================================================================
