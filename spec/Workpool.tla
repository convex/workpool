------------------------------ MODULE Workpool ------------------------------
(***************************************************************************)
(* A model of the Workpool component's protocol (src/component).           *)
(*                                                                         *)
(* Each Convex mutation is one atomic step here, because Convex mutations  *)
(* are serializable transactions. The steps are named after the function   *)
(* they model. The main loop is two steps: LoopQuery (loop.ts getBatch,    *)
(* a snapshot read) and LoopRun (loop.ts run, a mutation that acts on the  *)
(* batch the query returned). Other transactions can commit between them.  *)
(*                                                                         *)
(* Time is not modeled. A pendingStart entry is always due, and "old       *)
(* enough for recovery" is always true. Both only add behaviors.           *)
(*                                                                         *)
(* FenceRecovery switches between the protocol as released in 0.5.1        *)
(* (FALSE) and the corrected protocol (TRUE).                              *)
(***************************************************************************)
EXTENDS Naturals, FiniteSets, Sequences, TLC

CONSTANTS
  NumWork,        \* work items are 1..NumWork
  Actions,        \* the work items that are actions; the rest are mutations
  MaxPar,         \* maxParallelism
  MaxAttempts,    \* retryBehavior.maxAttempts, the same for every item
  MaxFaults,      \* how many platform failures one behavior may contain
  MaxSid,         \* bound on scheduled functions, to keep the model finite
  AllowCancel,    \* whether clients call cancel
  AllowOperator,  \* whether an operator calls deadLetter.retry / discard
  FenceRecovery   \* recover checks the attempt the running entry started with

Work == 1..NumWork

VARIABLES
  work,       \* the work table, plus "new" for ids not enqueued yet
  pStart,     \* pendingStart: work ids waiting to start
  pComp,      \* pendingCompletion rows: [w, retry, kind]
  pCancel,    \* pendingCancelation: work ids
  running,    \* internalState.running: [w, sid, att]
  sched,      \* _scheduled_functions, indexed by id: [type, w, att, res, st]
  recoverQ,   \* scheduled recovery.recover jobs not yet run: [w, sid, att]
  loop,       \* the batch getBatch handed to run
  dead,       \* deadLetter rows: [w, att, cid]
  \* Ghost variables: not in the implementation, used to state properties.
  oc,         \* how many times each item's onComplete was called
  runs,       \* how many times each item's function started
  commits,    \* how many times each mutation's writes committed
  cancelReq,  \* whether a client ever canceled the item
  discarded,  \* whether an operator discarded the item
  faults      \* platform failures so far

vars == <<work, pStart, pComp, pCancel, running, sched, recoverQ, loop, dead,
          oc, runs, commits, cancelReq, discarded, faults>>

Min(a, b) == IF a < b THEN a ELSE b
Live(wk, w) == wk[w].st = "live"
IdleLoop == [pc |-> "idle", comps |-> {}, cancels |-> {}, starts |-> {},
             recovery |-> FALSE]

Init ==
  /\ work = [w \in Work |-> [st |-> "new", attempts |-> 0, canceled |-> FALSE,
                             cid |-> 0, rerun |-> FALSE]]
  /\ pStart = {} /\ pComp = {} /\ pCancel = {} /\ running = {}
  /\ sched = <<>> /\ recoverQ = {} /\ dead = {}
  /\ loop = IdleLoop
  /\ oc = [w \in Work |-> 0] /\ runs = [w \in Work |-> 0]
  /\ commits = [w \in Work |-> 0]
  /\ cancelReq = [w \in Work |-> FALSE] /\ discarded = [w \in Work |-> FALSE]
  /\ faults = 0

(***************************************************************************)
(* complete.ts completeHandler for one job. Returns the tables it writes.  *)
(* The attempt number is the fencing token: a job for any attempt other    *)
(* than the work's current one does nothing.                               *)
(***************************************************************************)
DoComplete(wk, pc, o, w, att, res) ==
  IF ~Live(wk, w) \/ wk[w].attempts # att
  THEN [work |-> wk, pComp |-> pc, oc |-> o]
  ELSE
    LET a == att + 1
        wk1 == [wk EXCEPT ![w].attempts = a, ![w].cid = 0, ![w].rerun = FALSE]
        retry == res = "failed" /\ a < MaxAttempts
    IN IF \E c \in pc : c.w = w
       THEN [work |-> wk1, pComp |-> pc, oc |-> o]
       ELSE IF retry
       THEN [work |-> wk1,
             pComp |-> pc \cup {[w |-> w, retry |-> TRUE, kind |-> res]},
             oc |-> o]
       ELSE [work |-> [wk1 EXCEPT ![w].st = "gone"],
             pComp |-> pc \cup {[w |-> w, retry |-> FALSE, kind |-> res]},
             oc |-> [o EXCEPT ![w] = @ + 1]]

ApplyComplete(w, att, res) ==
  LET r == DoComplete(work, pComp, oc, w, att, res)
  IN work' = r.work /\ pComp' = r.pComp /\ oc' = r.oc

Fn(type, w, att, res) ==
  [type |-> type, w |-> w, att |-> att, res |-> res, st |-> "pending"]

(***************************************************************************)
(* Clients: lib.ts enqueue and cancel.                                     *)
(***************************************************************************)
Enqueue(w) ==
  /\ work[w].st = "new"
  /\ work' = [work EXCEPT ![w].st = "live"]
  /\ pStart' = pStart \cup {w}
  /\ UNCHANGED <<pComp, pCancel, running, sched, recoverQ, loop, dead, oc,
                 runs, commits, cancelReq, discarded, faults>>

Cancel(w) ==
  /\ AllowCancel
  /\ Live(work, w) /\ w \notin pCancel /\ ~cancelReq[w]
  /\ pCancel' = pCancel \cup {w}
  /\ cancelReq' = [cancelReq EXCEPT ![w] = TRUE]
  /\ UNCHANGED <<work, pStart, pComp, running, sched, recoverQ, loop, dead,
                 oc, runs, commits, discarded, faults>>

(***************************************************************************)
(* loop.ts getBatch: a snapshot of the queues, with as many starts as      *)
(* there are free slots once the batch's completions are handled.          *)
(***************************************************************************)
LoopQuery(rec) ==
  /\ loop.pc = "idle"
  /\ rec => running # {}
  /\ \E C \in SUBSET pComp :
       /\ Cardinality(C) = Min(Cardinality(pComp), MaxPar)
       /\ LET doneW == {c.w : c \in C}
              remaining == Cardinality({r \in running : r.w \notin doneW})
              limit == IF MaxPar > remaining THEN MaxPar - remaining ELSE 0
              cand == pStart \ doneW
          IN \E S \in SUBSET cand :
               /\ Cardinality(S) = Min(limit, Cardinality(cand))
               /\ (C # {} \/ pCancel # {} \/ S # {} \/ rec)
               /\ loop' = [pc |-> "batch", comps |-> C, cancels |-> pCancel,
                           starts |-> S, recovery |-> rec]
  /\ UNCHANGED <<work, pStart, pComp, pCancel, running, sched, recoverQ, dead,
                 oc, runs, commits, cancelReq, discarded, faults>>

(***************************************************************************)
(* loop.ts handleStart, one work id at a time in id order. `s` carries the *)
(* tables as left by the earlier handlers in the same mutation.            *)
(***************************************************************************)
RECURSIVE HandleStart(_, _)
HandleStart(w, s) ==
  IF w > NumWork THEN s
  ELSE IF w \notin s.starts \/ w \notin s.pStart THEN HandleStart(w + 1, s)
  ELSE
    LET s1 == [s EXCEPT !.pStart = @ \ {w}] IN
    IF (\E r \in s.running : r.w = w) \/ ~Live(s.work, w)
    THEN HandleStart(w + 1, s1)
    ELSE
      LET sid == Len(s.sched) + 1
          att == s.work[w].attempts
          isCanceled == s.work[w].canceled \/ w \in s.pCancel
          fn == IF isCanceled THEN Fn("complete", w, att, "canceled")
                ELSE Fn(IF w \in Actions THEN "action" ELSE "mutation",
                        w, att, "none")
          wk == IF isCanceled
                THEN [s.work EXCEPT ![w].canceled = TRUE, ![w].cid = sid,
                                    ![w].rerun = FALSE]
                ELSE s.work
      IN HandleStart(w + 1,
           [s1 EXCEPT !.work = wk, !.sched = Append(@, fn),
                      !.running = @ \cup {[w |-> w, sid |-> sid, att |-> att]}])

(***************************************************************************)
(* loop.ts run: handleCompletions, handleCancelation, handleRecovery and   *)
(* handleStart, in that order, in one transaction.                         *)
(***************************************************************************)
LoopRun ==
  /\ loop.pc = "batch"
  /\ loop.comps \subseteq pComp
  /\ LET comps == loop.comps
         doneW == {c.w : c \in comps}
         PcOf(w) == CHOOSE c \in comps : c.w = w
         \* handleCompletions: a retry completion puts the work back in
         \* pendingStart, even when the work holds no slot (a dead letter
         \* retried by an operator).
         retryW == {w \in doneW : PcOf(w).retry /\ Live(work, w)}
         \* rescheduleJob returning false sends the work to queueCanceled.
         blocked(w) == w \in pCancel \/ work[w].canceled \/ w \in pStart
         work1 == [w \in Work |->
                     IF w \in retryW /\ blocked(w)
                     THEN [work[w] EXCEPT !.canceled = TRUE] ELSE work[w]]
         pStart1 == pStart \cup retryW
         running1 == {r \in running : r.w \notin doneW}
         pComp1 == pComp \ comps
         \* handleCancelation
         pCancel1 == pCancel \ loop.cancels
         work2 == [w \in Work |->
                     IF w \in loop.cancels /\ Live(work1, w)
                     THEN [work1[w] EXCEPT !.canceled = TRUE] ELSE work1[w]]
         \* handleRecovery
         recW == IF loop.recovery THEN running1 ELSE {}
         missing == {r \in recW : /\ ~Live(work2, r.w)
                                  /\ ~\E c \in pComp1 : c.w = r.w}
         jobs == {[w |-> r.w, sid |-> r.sid,
                   att |-> IF FenceRecovery THEN r.att
                           ELSE work2[r.w].attempts] :
                  r \in {x \in recW : Live(work2, x.w)}}
         s == HandleStart(1, [work |-> work2, pStart |-> pStart1,
                              running |-> running1 \ missing, sched |-> sched,
                              starts |-> loop.starts, pCancel |-> pCancel1])
     IN /\ work' = s.work /\ pStart' = s.pStart /\ running' = s.running
        /\ sched' = s.sched /\ pComp' = pComp1 /\ pCancel' = pCancel1
        /\ recoverQ' = recoverQ \cup jobs
  /\ loop' = IdleLoop
  /\ UNCHANGED <<dead, oc, runs, commits, cancelReq, discarded, faults>>

\* deadLetter.retry deleted a pendingCompletion the batch names, so run
\* throws on the delete and batch-worker queries again.
LoopAbort ==
  /\ loop.pc = "batch" /\ ~(loop.comps \subseteq pComp)
  /\ loop' = IdleLoop
  /\ UNCHANGED <<work, pStart, pComp, pCancel, running, sched, recoverQ, dead,
                 oc, runs, commits, cancelReq, discarded, faults>>

(***************************************************************************)
(* worker.ts runBatch for one action. The user's function is not atomic:   *)
(* it is in flight between ActStart and ActFinish.                         *)
(***************************************************************************)
IsFn(s, type, st) ==
  s \in 1..Len(sched) /\ sched[s].type = type /\ sched[s].st = st
SetSt(s, st) == sched' = [sched EXCEPT ![s].st = st]
Fault == faults < MaxFaults /\ faults' = faults + 1

ActStart(s) ==
  /\ IsFn(s, "action", "pending")
  /\ SetSt(s, "running")
  /\ runs' = [runs EXCEPT ![sched[s].w] = @ + 1]
  /\ UNCHANGED <<work, pStart, pComp, pCancel, running, recoverQ, loop, dead,
                 oc, commits, cancelReq, discarded, faults>>

ActFinish(s) ==
  /\ IsFn(s, "action", "running")
  /\ \E res \in {"success", "failed"} :
       sched' = [sched EXCEPT ![s].st = "ran", ![s].res = res]
  /\ UNCHANGED <<work, pStart, pComp, pCancel, running, recoverQ, loop, dead,
                 oc, runs, commits, cancelReq, discarded, faults>>

\* completeInline's ctx.runMutation(complete) commits. The action has not
\* returned yet: in a batch, other items are still running.
ActInlineComplete(s) ==
  /\ IsFn(s, "action", "ran")
  /\ ApplyComplete(sched[s].w, sched[s].att, sched[s].res)
  /\ SetSt(s, "returning")
  /\ UNCHANGED <<pStart, pCancel, running, recoverQ, loop, dead, runs,
                 commits, cancelReq, discarded, faults>>

ActReturn(s) ==
  /\ IsFn(s, "action", "returning")
  /\ SetSt(s, "success")
  /\ UNCHANGED <<work, pStart, pComp, pCancel, running, recoverQ, loop, dead,
                 oc, runs, commits, cancelReq, discarded, faults>>

\* Fault: the inline complete throws without committing.
ActInlineFail(s) ==
  /\ IsFn(s, "action", "ran") /\ Fault
  /\ SetSt(s, "needSched")
  /\ UNCHANGED <<work, pStart, pComp, pCancel, running, recoverQ, loop, dead,
                 oc, runs, commits, cancelReq, discarded>>

\* Fault: the inline complete commits, but the action sees an error.
ActInlineLost(s) ==
  /\ IsFn(s, "action", "ran") /\ Fault
  /\ ApplyComplete(sched[s].w, sched[s].att, sched[s].res)
  /\ SetSt(s, "needSched")
  /\ UNCHANGED <<pStart, pCancel, running, recoverQ, loop, dead, runs,
                 commits, cancelReq, discarded>>

\* worker.ts scheduleCompletion.
ActScheduleCompletion(s) ==
  /\ IsFn(s, "action", "needSched")
  /\ LET w == sched[s].w
         cid == Len(sched) + 1
     IN /\ sched' = Append([sched EXCEPT ![s].st = "success"],
                           Fn("complete", w, sched[s].att, sched[s].res))
        /\ work' = IF Live(work, w) /\ work[w].attempts = sched[s].att
                   THEN [work EXCEPT ![w].cid = cid, ![w].rerun = FALSE]
                   ELSE work
  /\ UNCHANGED <<pStart, pComp, pCancel, running, recoverQ, loop, dead, oc,
                 runs, commits, cancelReq, discarded, faults>>

\* Fault: the action dies (timeout, restart) at any point before returning.
ActCrash(s) ==
  /\ s \in 1..Len(sched) /\ sched[s].type = "action"
  /\ sched[s].st \in {"pending", "running", "ran", "returning", "needSched"}
  /\ Fault
  /\ SetSt(s, "failed")
  /\ UNCHANGED <<work, pStart, pComp, pCancel, running, recoverQ, loop, dead,
                 oc, runs, commits, cancelReq, discarded>>

(***************************************************************************)
(* worker.ts runMutationWrapper: the user's mutation, scheduling its       *)
(* complete, and recording completionId are one transaction.               *)
(***************************************************************************)
MutRun(s) ==
  /\ IsFn(s, "mutation", "pending")
  /\ LET w == sched[s].w
         cid == Len(sched) + 1
     IN \E res \in {"success", "failed"} :
          /\ sched' = Append([sched EXCEPT ![s].st = "success"],
                             Fn("complete", w, sched[s].att, res))
          /\ work' = IF Live(work, w) /\ work[w].attempts = sched[s].att
                     THEN [work EXCEPT ![w].cid = cid, ![w].rerun = FALSE]
                     ELSE work
          /\ runs' = [runs EXCEPT ![w] = @ + 1]
          /\ commits' = IF res = "success"
                        THEN [commits EXCEPT ![w] = @ + 1] ELSE commits
  /\ UNCHANGED <<pStart, pComp, pCancel, running, recoverQ, loop, dead, oc,
                 cancelReq, discarded, faults>>

\* Fault: the wrapper fails as a whole and rolls back.
MutFail(s) ==
  /\ IsFn(s, "mutation", "pending") /\ Fault
  /\ SetSt(s, "failed")
  /\ UNCHANGED <<work, pStart, pComp, pCancel, running, recoverQ, loop, dead,
                 oc, runs, commits, cancelReq, discarded>>

(***************************************************************************)
(* A scheduled complete.ts complete.                                       *)
(***************************************************************************)
CompRun(s) ==
  /\ IsFn(s, "complete", "pending")
  /\ ApplyComplete(sched[s].w, sched[s].att, sched[s].res)
  /\ SetSt(s, "success")
  /\ UNCHANGED <<pStart, pCancel, running, recoverQ, loop, dead, runs,
                 commits, cancelReq, discarded, faults>>

\* Fault: complete fails for good, e.g. it hits a transaction limit (#276).
CompFail(s) ==
  /\ IsFn(s, "complete", "pending") /\ Fault
  /\ SetSt(s, "failed")
  /\ UNCHANGED <<work, pStart, pComp, pCancel, running, recoverQ, loop, dead,
                 oc, runs, commits, cancelReq, discarded>>

(***************************************************************************)
(* recovery.ts recoveryHandler for one job.                                *)
(***************************************************************************)
Recover(j) ==
  /\ j \in recoverQ
  /\ recoverQ' = recoverQ \ {j}
  /\ LET w == j.w
         cid == work[w].cid
     IN IF \/ \E c \in pComp : c.w = w
           \/ ~Live(work, w)
           \/ work[w].attempts # j.att
        THEN UNCHANGED <<work, pComp, sched, dead, oc>>
        ELSE IF cid # 0
        THEN \* recoverCompletion
          IF sched[cid].st = "pending"
          THEN UNCHANGED <<work, pComp, sched, dead, oc>>
          ELSE IF sched[cid].st = "failed" /\ ~work[w].rerun
          THEN /\ sched' = Append(sched, Fn("complete", w, work[w].attempts,
                                            sched[cid].res))
               /\ work' = [work EXCEPT ![w].cid = Len(sched) + 1,
                                       ![w].rerun = TRUE]
               /\ UNCHANGED <<pComp, dead, oc>>
          ELSE IF \E d \in dead : d.w = w /\ d.att = work[w].attempts
          THEN UNCHANGED <<work, pComp, sched, dead, oc>>
          ELSE /\ dead' = dead \cup {[w |-> w, att |-> work[w].attempts,
                                      cid |-> cid]}
               /\ pComp' = pComp \cup {[w |-> w, retry |-> FALSE,
                                        kind |-> "failed"]}
               /\ UNCHANGED <<work, sched, oc>>
        ELSE IF sched[j.sid].st = "failed"
        THEN ApplyComplete(w, j.att, "failed") /\ UNCHANGED <<sched, dead>>
        ELSE UNCHANGED <<work, pComp, sched, dead, oc>>
  /\ UNCHANGED <<pStart, pCancel, running, loop, runs, commits, cancelReq,
                 discarded, faults>>

(***************************************************************************)
(* An operator working the dead-letter queue (deadLetter.ts).              *)
(***************************************************************************)
Current(d) == Live(work, d.w) /\ work[d.w].attempts = d.att

DeadRetry(d) ==
  /\ AllowOperator /\ d \in dead
  /\ dead' = dead \ {d}
  /\ IF ~Current(d) THEN UNCHANGED <<work, pComp, oc>>
     ELSE
       LET marker == {c \in pComp : c.w = d.w}
           r == DoComplete(work, pComp \ marker, oc, d.w, d.att,
                           sched[d.cid].res)
       IN /\ work' = r.work /\ oc' = r.oc
          /\ pComp' = IF marker = {}
                      THEN {c \in r.pComp : c.w # d.w \/ c.retry}
                      ELSE r.pComp
  /\ UNCHANGED <<pStart, pCancel, running, sched, recoverQ, loop, runs,
                 commits, cancelReq, discarded, faults>>

DeadDiscard(d) ==
  /\ AllowOperator /\ d \in dead
  /\ dead' = dead \ {d}
  /\ IF Current(d)
     THEN /\ work' = [work EXCEPT ![d.w].st = "gone"]
          /\ discarded' = [discarded EXCEPT ![d.w] = TRUE]
     ELSE UNCHANGED <<work, discarded>>
  /\ UNCHANGED <<pStart, pComp, pCancel, running, sched, recoverQ, loop, oc,
                 runs, commits, cancelReq, faults>>

Sids == 1..MaxSid
RecJobs == [w : Work, sid : Sids, att : 0..MaxAttempts]
DeadRows == [w : Work, att : 0..MaxAttempts, cid : Sids]

Next ==
  \/ \E w \in Work : Enqueue(w) \/ Cancel(w)
  \/ \E rec \in BOOLEAN : LoopQuery(rec)
  \/ LoopRun \/ LoopAbort
  \/ \E s \in Sids :
       \/ ActStart(s) \/ ActFinish(s) \/ ActInlineComplete(s) \/ ActReturn(s)
       \/ ActInlineFail(s) \/ ActInlineLost(s) \/ ActScheduleCompletion(s)
       \/ ActCrash(s) \/ MutRun(s) \/ MutFail(s) \/ CompRun(s) \/ CompFail(s)
  \/ \E j \in recoverQ : Recover(j)
  \/ \E d \in dead : DeadRetry(d) \/ DeadDiscard(d)

(***************************************************************************)
(* Fairness: the scheduler eventually runs every scheduled function, the   *)
(* loop keeps iterating while there is work, and a recovery pass keeps     *)
(* coming around while anything is running. Clients, operators and faults  *)
(* are not fair: they may stop at any time.                                *)
(***************************************************************************)
Fairness ==
  /\ WF_vars(\E rec \in BOOLEAN : LoopQuery(rec))
  /\ SF_vars(LoopQuery(TRUE))
  /\ WF_vars(LoopRun) /\ WF_vars(LoopAbort)
  /\ \A s \in Sids :
       /\ WF_vars(ActStart(s)) /\ WF_vars(ActFinish(s))
       /\ WF_vars(ActInlineComplete(s)) /\ WF_vars(ActReturn(s))
       /\ WF_vars(ActScheduleCompletion(s))
       /\ WF_vars(MutRun(s)) /\ WF_vars(CompRun(s))
  /\ \A j \in RecJobs : WF_vars(Recover(j))

Spec == Init /\ [][Next]_vars /\ Fairness

SidBound == Len(sched) <= MaxSid

(***************************************************************************)
(* Safety properties.                                                      *)
(***************************************************************************)
Executing == {s \in 1..Len(sched) :
                sched[s].type = "action" /\ sched[s].st = "running"}

\* P1. No more than maxParallelism functions run at once.
ParallelismBound == Cardinality(Executing) <= MaxPar

\* P2. One work item never has two attempts running at once.
OneAttemptAtATime ==
  \A s1, s2 \in Executing : sched[s1].w = sched[s2].w => s1 = s2

\* P3. A function that is running holds a slot.
ExecutingHoldsSlot ==
  \A s \in Executing : \E r \in running : r.w = sched[s].w /\ r.sid = s

\* P4. onComplete is called at most once per work item.
OnCompleteAtMostOnce == \A w \in Work : oc[w] <= 1

\* P5. Work that is gone had its onComplete called, unless discarded.
GoneMeansCompleted ==
  \A w \in Work : work[w].st = "gone" /\ ~discarded[w] => oc[w] = 1

\* P6. A mutation's writes commit at most once.
MutationAtMostOnce == \A w \in Work : commits[w] <= 1

\* P7. A function starts at most maxAttempts times.
AttemptBound == \A w \in Work : runs[w] <= MaxAttempts

\* P8. Work is canceled only if a client canceled it.
NoSpuriousCancel == \A w \in Work : work[w].canceled => cancelReq[w]

\* P9. At most one pendingCompletion per work item (.unique() relies on it).
UniquePendingCompletion ==
  \A c1, c2 \in pComp : c1.w = c2.w => c1 = c2

\* P10. Work is in at most one of: waiting to start, holding a slot.
StartXorRunning ==
  \A w \in Work : ~(w \in pStart /\ \E r \in running : r.w = w)

\* P11. A recover job judges an attempt by the function that ran it.
RecoverJudgesOwnAttempt ==
  \A j \in recoverQ : sched[j.sid].type = "complete"
                      \/ sched[j.sid].att = j.att

(***************************************************************************)
(* Liveness properties, under Fairness.                                    *)
(***************************************************************************)
Terminal(w) ==
  \/ work[w].st = "gone"
  \/ \E d \in dead : d.w = w /\ d.att = work[w].attempts

\* L1. Every enqueued work item finishes or reaches the dead-letter queue.
EventuallyTerminal == \A w \in Work : Live(work, w) ~> Terminal(w)

\* L2. No slot is held forever.
SlotsEventuallyFree == <>[](running = {})
=============================================================================
