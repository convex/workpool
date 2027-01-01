# Workpool: formal definition and model

A job fails its first attempt. `complete` records the failure and queues a
retry. A `recover` mutation, scheduled a moment earlier to check on that job,
then runs late, sees that the scheduled function for the first attempt failed,
and records a failure for the second attempt, which is still running. In 0.5.1
the job ends up canceled although no client canceled it.

TLC, the TLA+ model checker, found that sequence in `Workpool.tla` in under a
second. This directory holds the definition of a correct Workpool, two models of
the protocol, and the configurations that check them.

## Definition

A Workpool accepts work items. Each item names a function (an action or a
mutation), a retry limit `maxAttempts`, and an `onComplete` mutation. The pool
runs at most `maxParallelism` functions at once. An item is _terminal_ when its
`work` row is deleted or it has a row in the dead-letter queue.

The pool is correct if every behavior has these properties. The names are the
ones used in `Workpool.tla`.

|     | Property                  | Statement                                                                                         |
| --- | ------------------------- | ------------------------------------------------------------------------------------------------- |
| P1  | `ParallelismBound`        | At most `maxParallelism` functions are running.                                                   |
| P2  | `OneAttemptAtATime`       | An item never has two attempts running.                                                           |
| P3  | `ExecutingHoldsSlot`      | A running function has an entry in `internalState.running`.                                       |
| P4  | `OnCompleteAtMostOnce`    | `onComplete` is called at most once per item.                                                     |
| P5  | `GoneMeansCompleted`      | If an item's `work` row is deleted, its `onComplete` was called, unless an operator discarded it. |
| P6  | `MutationAtMostOnce`      | A mutation's writes commit at most once.                                                          |
| P7  | `AttemptBound`            | A function starts at most `maxAttempts` times.                                                    |
| P8  | `NoSpuriousCancel`        | `work.canceled` is set only if a client called `cancel`.                                          |
| P9  | `UniquePendingCompletion` | An item has at most one `pendingCompletion` row.                                                  |
| P10 | `StartXorRunning`         | An item is never both in `pendingStart` and in `running`.                                         |
| P11 | `RecoverJudgesOwnAttempt` | A `recover` job names the attempt that its scheduled function ran.                                |
| L1  | `EventuallyTerminal`      | Every enqueued item becomes terminal.                                                             |
| L2  | `SlotsEventuallyFree`     | No entry stays in `running` forever.                                                              |
| Q1  | `NoEntryLost`             | Every `pendingStart` row can still be read by the loop (`StartQueue.tla`).                        |

L1 and L2 assume fairness: the scheduler runs every scheduled function, the loop
keeps iterating while there is work, and a recovery pass keeps coming while
anything is running. Clients, operators and faults may stop at any time.

## The models

`Workpool.tla` models the tables and each mutation as one atomic step, since
Convex mutations are serializable. The loop is two steps, `LoopQuery`
(`getBatch`) and `LoopRun` (`run`), and any other transaction may commit between
them. Actions are several steps, since a function is in flight between its start
and its `complete`. Faults are steps too: an action dies, a mutation wrapper
fails, a scheduled `complete` fails for good, an inline `complete` throws, or
commits and loses its reply. `MaxFaults` bounds how many faults one behavior
has. The constant `FenceRecovery` selects the 0.5.1 protocol (`FALSE`) or the
corrected one (`TRUE`).

`StartQueue.tla` models the two cursors the loop uses to read `pendingStart`
without rescanning deleted rows, with a clock and commit timestamps.

## Results

| Config                    | Model                                                 | Result                                              |
| ------------------------- | ----------------------------------------------------- | --------------------------------------------------- |
| `released.cfg`            | 0.5.1, 1 action, 1 fault                              | P8 fails in 15 steps. P1, P2, P3 fail the same way. |
| `fixed-one.cfg`           | fixed, 1 action, 2 faults, cancel, operator           | P1-P11 hold, 300,656 states                         |
| `fixed-one-mutation.cfg`  | fixed, 1 mutation, 2 faults, cancel, operator         | P1-P11 hold, 15,992 states                          |
| `fixed-two.cfg`           | fixed, 1 action + 1 mutation, 1 slot, 1 fault, cancel | P1-P11 hold, 2,449,317 states                       |
| `fixed-two-parallel.cfg`  | fixed, 2 actions, 2 slots, 1 fault, cancel            | P1-P11 hold, 69,622,876 states (35 minutes)         |
| `fixed-live.cfg`          | fixed, 1 action, 2 faults, cancel                     | P1-P11, L1, L2 hold                                 |
| `fixed-live-mutation.cfg` | fixed, 1 mutation, 2 faults, cancel                   | P1-P11, L1, L2 hold                                 |
| `queue.cfg`               | cursors, 3 entries                                    | Q1 holds, 11,229,368 states                         |
| `queue-skew.cfg`          | cursors, clock may step back                          | Q1 fails in 9 steps                                 |
| `queue-skew-hardened.cfg` | same, with `scan-loop-inserts.patch`                  | Q1 holds, 20,345,018 states                         |

### The recovery bug

`handleRecovery` in `loop.ts` builds each `recover` job from a `running` entry
and reads the attempt number from the `work` row at that moment. If `complete`
has already recorded the entry's attempt and bumped `work.attempts`, the job
pairs the old scheduled function with the new attempt. `recover` later finds
that function failed and fails the new attempt.

The fix stores the attempt in the `running` entry when the function is
scheduled, and `handleRecovery` uses it. `src/component/recoveryFence.test.ts`
replays TLC's counterexample against the real handlers.

### The clock assumption

`insertPendingStart` in `loop.ts` keys a re-queued entry from `Date.now()`. Q1
holds for those entries only if `run` reads a clock at least as late as the
`getBatch` before it did. If the clock steps back between the two, the entry
lands behind `segmentCursors.incoming` and never starts.
`scan-loop-inserts.patch` gives those entries a `scanTs`, and Q1 then holds
without the assumption. The cost is one more loop iteration per retry, to move
the sweep cursor past the entry. The patch is not applied.

Q1 also assumes an enqueue commits within five minutes of reading the clock.

## From the model to the code

TLC checks the model. `src/component/conformance.test.ts` checks the real
TypeScript against the same properties, in two ways. Both run the real mutations
under convex-test, one committed transaction per step, with the same faults as
the model, and check P1-P11 after every step.

The explorer takes every interleaving of a small configuration, breadth first,
and skips states it has already seen. It is TLC's search, run on the code. On
0.5.1 it reports the recovery bug in 4 seconds, with the shortest path to it (8
steps). `WORKPOOL_MAX_STATES` caps how many states it visits; the default keeps
the test short.

On the fixed code it finishes two configurations with no violation: one mutation
with 2 attempts and 1 fault (330 states, 82 seconds), and one action with 2
attempts and 1 fault (1,605 states, 10 minutes). One action with 3 attempts ran
out of memory before finishing, because every replay builds a new convex-test
instance.

The random walks cover larger configurations (two or three items, two slots,
cancel, an operator) that the explorer can't finish. On 0.5.1 they find the bug
at `WORKPOOL_SEED=154`. On the fixed code 800 walks pass.

Both check L1 and L2 by stopping faults and letting everything run.

Neither is a proof that the TypeScript matches the TLA+. The explorer is
exhaustive only for the configurations it finishes, and convex-test stands in
for the Convex backend.

## Not modeled

- `runBatch` running several actions under one scheduled function, and
  `complete` splitting a large batch. The conformance test does run shared
  `runBatch` functions.
- Time in `Workpool.tla`: backoff, `runAt`, and the five minute age before
  recovery looks at a job. Every entry is always due.
- `@convex-dev/batch-worker`. The model assumes it runs one loop at a time and
  keeps it running.
- A scheduled function whose row the scheduler has deleted, `cancelAll`, changes
  to `maxParallelism`, and migrations from older versions.
- A function canceled from the dashboard while in progress. Convex lets the
  action keep running, so P1 can't hold then.

## Running

Install Java and download `tla2tools.jar` from
https://github.com/tlaplus/tlaplus/releases, then:

```sh
TLA_JAR=/path/to/tla2tools.jar spec/trace.sh released.cfg
SPEC=StartQueue TLA_JAR=/path/to/tla2tools.jar spec/trace.sh queue.cfg
WORKPOOL_WALKS=800 WORKPOOL_MAX_STATES=100000 npx vitest run src/component/conformance.test.ts
```

`trace.sh` prints the verdict and the steps of any counterexample. `run.sh`
prints TLC's full output, with every state.
