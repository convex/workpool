import type { WithoutSystemFields } from "convex/server";
import { type Infer, v } from "convex/values";
import {
  type BatchResult,
  defineBatchWorkerValidators,
} from "@convex-dev/batch-worker";
import { internal } from "./_generated/api.js";
import { kickMainLoop } from "./kick.js";
import type { Doc, Id } from "./_generated/dataModel.js";
import {
  internalMutation,
  internalQuery,
  type MutationCtx,
  type QueryCtx,
} from "./_generated/server.js";
import type { CompleteJob } from "./complete.js";
import {
  createLogger,
  DEFAULT_LOG_LEVEL,
  type Logger,
  type LogLevel,
} from "./logging.js";
import {
  type Config,
  DEFAULT_MAX_PARALLELISM,
  fromTimestamp,
  fromSegment,
  maxBigint,
  MINUTE,
  MIN_TIMESTAMP,
  SECOND,
  toTimestamp,
  vResult,
} from "./shared.js";
import { generateReport, recordCompleted, recordStarted } from "./stats.js";
import {
  findPendingStart,
  memberIds,
  removeFromPendingStart,
} from "./pendingStart.js";

const CANCELLATION_BATCH_SIZE = 64; // the only queue that can get unbounded.
export const RECOVERY_BATCH_SIZE = 32;
const START_BATCH_SIZE = 32;
// Bound per-iteration work to keep loop latency low.
const MAIN_BATCH_SIZE = 64;
export const RECOVERY_THRESHOLD_MS = 5 * MINUTE; // attempt to recover jobs this old.
export const RECOVERY_PERIOD_NS = toTimestamp(MINUTE); // how often to check.
// Keep an idle loop warm briefly to avoid status churn under light traffic.
export const STATUS_COOLDOWN = 2 * SECOND;
// At full capacity, keep batch-worker's status stable longer so enqueue pings
// generally observe `running` and no-op instead of racing an idle transition.
export const SATURATED_STATUS_COOLDOWN = 10 * SECOND;
export const COOLDOWN_CHECK_INTERVAL = 200;

export const INITIAL_STATE: WithoutSystemFields<Doc<"internalState">> = {
  segmentCursors: {
    incoming: 0n,
    completion: 0n,
    cancelation: 0n,
    sweep: 0n,
  },
  lastRecovery: 0n,
  report: {
    completed: 0,
    succeeded: 0,
    failed: 0,
    retries: 0,
    canceled: 0,
    lastReportTs: 0,
  },
  running: [],
};

// batch-worker owns loop scheduling, generation checks, and liveness recovery.

const vCompletion = v.object({
  pendingId: v.id("pendingCompletion"),
  workId: v.id("work"),
  runResult: vResult,
  retry: v.boolean(),
  segment: v.int64(),
});
type Completion = Infer<typeof vCompletion>;

const vCancelation = v.object({
  pendingId: v.id("pendingCancelation"),
  workId: v.id("work"),
  segment: v.int64(),
});
type Cancelation = Infer<typeof vCancelation>;

const vStart = v.object({
  pendingId: v.id("pendingStart"),
  workId: v.id("work"),
  segment: v.int64(),
});
type Start = Infer<typeof vStart>;

// The query sees the previous worker mutation's writes, but other transactions
// may commit between getBatch and run. Revalidate candidates in the mutation.
const batchFields = {
  snapshotTs: v.int64(),
  upgrade: v.optional(v.object({ starts: v.array(vStart), done: v.boolean() })),
  // Whether this iteration should run the periodic work-recovery scan.
  recovery: v.boolean(),
  completions: v.array(vCompletion),
  cancelations: v.array(vCancelation),
  starts: v.array(vStart),
  // Due entries behind the incoming cursor, and the last inspected scanTs.
  sweepStarts: v.array(vStart),
  sweepStop: v.optional(v.int64()),
};
type Batch = Infer<ReturnType<typeof v.object<typeof batchFields>>>;
const batchValidators = defineBatchWorkerValidators({ batch: batchFields });

/** Return a batch or idle hints. batch-worker confirms idle with a tracked read. */
export const getBatch = internalQuery({
  args: batchValidators.vQueryArgs,
  returns: batchValidators.vQueryReturns,
  handler: async (ctx): Promise<BatchResult<Batch>> => {
    const snapshotTs = ctx.meta.getSnapshotTs();
    const globals = await getGlobals(ctx);
    const state = await ctx.db.query("internalState").order("desc").first();
    if (state?.segmentCursors.sweep === undefined) {
      const docs = await ctx.db
        .query("pendingStart")
        .withIndex("segment", (q) => q.lt("segment", MIN_TIMESTAMP))
        .take(MAIN_BATCH_SIZE);
      if (state || docs.length > 0)
        return {
          kind: "work",
          batch: {
            snapshotTs,
            recovery: false,
            completions: [],
            cancelations: [],
            starts: [],
            sweepStarts: [],
            upgrade: {
              starts: docs.flatMap((doc) =>
                doc.workId === undefined
                  ? []
                  : [
                      {
                        pendingId: doc._id,
                        workId: doc.workId,
                        segment: doc.segment as bigint,
                      },
                    ],
              ),
              done: docs.length < MAIN_BATCH_SIZE,
            },
          },
        };
    }
    const running = state?.running ?? INITIAL_STATE.running;
    const cursors = state?.segmentCursors ?? INITIAL_STATE.segmentCursors;
    const lastRecovery = state?.lastRecovery ?? INITIAL_STATE.lastRecovery;
    const nowTs = toTimestamp(Date.now());

    // Periodically recover stuck workers; pending queues use their own cursors.
    const isRecoveryIter =
      running.length > 0 && nowTs - lastRecovery >= RECOVERY_PERIOD_NS;

    const { starts, sweepStarts, sweepStop, cancelations, completions } =
      await queryPending(ctx, {
        completionCursor: cursors.completion,
        cancelationCursor: cursors.cancelation,
        incomingCursor: cursors.incoming,
        sweepCursor: cursors.sweep ?? 0n,
        maxParallelism: globals.maxParallelism,
        running,
      });

    // The sweep counts as work when it found entries to start or moved past
    // new documents; re-verifying the live documents at its inclusive
    // boundary is not progress and must not keep the loop awake.
    const hasWork =
      completions.length > 0 ||
      cancelations.length > 0 ||
      starts.length > 0 ||
      sweepStarts.length > 0 ||
      (sweepStop !== undefined && sweepStop > (cursors.sweep ?? 0n)) ||
      isRecoveryIter;

    if (hasWork) {
      const batch: Batch = {
        snapshotTs,
        recovery: isRecoveryIter,
        completions: completions.map((c) => ({
          pendingId: c._id,
          workId: c.workId,
          runResult: c.runResult,
          retry: c.retry,
          segment: c.segment as bigint,
        })),
        cancelations: cancelations.map((c) => ({
          pendingId: c._id,
          workId: c.workId,
          segment: c.segment as bigint,
        })),
        starts,
        sweepStarts,
        sweepStop,
      };
      return { kind: "work" as const, batch };
    }

    // Wake for the next scheduled start or recovery scan. Enqueues and
    // completions can wake us sooner, including when all slots are occupied.
    const futureStart = await ctx.db
      .query("pendingStart")
      .withIndex("segment", (q) => q.gt("segment", toTimestamp(Date.now())))
      .first();
    const waits: number[] = [];
    if (futureStart) {
      waits.push(fromTimestamp(futureStart.segment as bigint) - Date.now());
    }
    if (running.length > 0) {
      const nextRecovery = lastRecovery + RECOVERY_PERIOD_NS;
      waits.push(fromTimestamp(nextRecovery) - Date.now());
    }
    const timeoutMs =
      waits.length > 0 ? Math.max(0, Math.min(...waits)) : undefined;
    return {
      kind: "idle" as const,
      cooldownMs:
        running.length >= globals.maxParallelism
          ? SATURATED_STATUS_COOLDOWN
          : STATUS_COOLDOWN,
      pollIntervalMs: COOLDOWN_CHECK_INTERVAL,
      ...(timeoutMs !== undefined ? { timeoutMs } : {}),
    };
  },
});

/** Process a batch and persist its cursors. Returning null keeps draining. */
export const run = internalMutation({
  args: batchValidators.vMutationArgs,
  returns: v.null(),
  handler: async (ctx, batch) => {
    const state = await getOrCreateState(ctx);
    if (batch.upgrade) {
      // Preserve legacy times; cursors reset after the upgrade finishes.
      for (const start of batch.upgrade.starts) {
        const pending = await ctx.db.get("pendingStart", start.pendingId);
        if (!pending || pending.workId !== start.workId) continue;
        const work = await ctx.db.get("work", start.workId);
        if (!work) {
          await ctx.db.delete("pendingStart", pending._id);
          continue;
        }
        await ctx.db.patch("work", work._id, {
          pendingStartId: start.pendingId,
        });
        await ctx.db.patch("pendingStart", start.pendingId, {
          segment: toTimestamp(fromSegment(start.segment)),
        });
      }
      await ctx.db.patch("internalState", state._id, {
        segmentCursors: batch.upgrade.done
          ? { ...INITIAL_STATE.segmentCursors }
          : { ...state.segmentCursors, sweep: undefined },
      });
      return null;
    }
    const globals = await getGlobals(ctx);
    const console = createLogger(globals.logLevel);
    const nowTs = toTimestamp(Date.now());

    const compLabel = `[main] pendingCompletion(${batch.completions.length})`;
    console.time(compLabel);
    await handleCompletions(ctx, state, batch.completions, console);
    console.timeEnd(compLabel);

    const cancLabel = `[main] pendingCancelation(${batch.cancelations.length})`;
    console.time(cancLabel);
    await handleCancelation(ctx, batch.cancelations, console);
    console.timeEnd(cancLabel);

    if (state.running.length === 0) {
      // If there's nothing active, reset lastRecovery.
      state.lastRecovery = nowTs;
    } else if (batch.recovery) {
      // Otherwise schedule recovery for any old jobs.
      const recoveryLabel = `[main] recovery(${state.running.length})`;
      console.time(recoveryLabel);
      await handleRecovery(ctx, state, console);
      console.timeEnd(recoveryLabel);
      state.lastRecovery = nowTs;
    }

    // Sweep entries precede the cursor; the segment scan is already ordered.
    batch.sweepStarts.sort((a, b) =>
      a.segment < b.segment ? -1 : a.segment > b.segment ? 1 : 0,
    );
    const pending = [...batch.sweepStarts, ...batch.starts];
    const startLabel = `[main] pendingStart(${pending.length})`;
    console.time(startLabel);
    await handleStart(ctx, state, pending, console, globals);
    console.timeEnd(startLabel);

    if (Date.now() - state.report.lastReportTs >= MINUTE) {
      // If minute rollover since last report, log report.
      // Try to avoid clock skew by shifting by a minute.
      let lastReportTs = state.report.lastReportTs + MINUTE;
      if (Date.now() > lastReportTs + MINUTE / 2) {
        // It's been a while, let's start fresh.
        lastReportTs = Date.now();
      }
      const reportLabel = "[main] report";
      console.time(reportLabel);
      await generateReport(ctx, console, state, globals);
      console.timeEnd(reportLabel);
      state.report = {
        completed: 0,
        succeeded: 0,
        failed: 0,
        retries: 0,
        canceled: 0,
        lastReportTs,
      };
    }

    // Advance cursors to skip tombstones on next scan, but only for the
    // queues we actually drained this iteration. The batches came back in
    // commit order, so the last entry is the furthest we read.
    if (batch.completions.length > 0) {
      state.segmentCursors.completion = batch.completions.at(-1)!.segment;
    }
    if (batch.cancelations.length > 0) {
      state.segmentCursors.cancelation = batch.cancelations.at(-1)!.segment;
    }
    // Bound the cursor by the query snapshot so racing commits remain ahead.
    // The inclusive read revisits any members left in the last document.
    const lastStart = batch.starts.at(-1);
    if (lastStart) {
      state.segmentCursors.incoming = maxBigint(
        state.segmentCursors.incoming,
        lastStart.segment < batch.snapshotTs
          ? lastStart.segment
          : batch.snapshotTs,
      );
    }
    // Entries left at the boundary stamp are revisited by an inclusive read.
    if (batch.sweepStop !== undefined) {
      state.segmentCursors.sweep = maxBigint(
        state.segmentCursors.sweep ?? 0n,
        batch.sweepStop,
      );
    }
    await ctx.db.replace("internalState", state._id, state);
    return null;
  },
});

// Bound sweep reads per iteration.
const SWEEP_DOC_BATCH = 256;

/** Read the three pending tables the loop processes. */
async function queryPending(
  ctx: QueryCtx,
  {
    completionCursor,
    cancelationCursor,
    incomingCursor,
    sweepCursor,
    maxParallelism,
    running,
  }: {
    completionCursor: bigint;
    cancelationCursor: bigint;
    incomingCursor: bigint;
    sweepCursor: bigint;
    maxParallelism: number;
    running: Doc<"internalState">["running"];
  },
) {
  const completions = await ctx.db
    .query("pendingCompletion")
    .withIndex("segment", (q) => q.gte("segment", completionCursor))
    .take(Math.min(maxParallelism, MAIN_BATCH_SIZE));
  const cancelations = await ctx.db
    .query("pendingCancelation")
    .withIndex("segment", (q) => q.gte("segment", cancelationCursor))
    .take(CANCELLATION_BATCH_SIZE);
  // Only completions for running jobs free slots, even if duplicated.
  const completed = new Set(completions.map((c) => c.workId));
  const remainingRunning = running.filter(
    (r) => !completed.has(r.workId),
  ).length;
  // Bound per-iteration writes. This is a capacity estimate: maxParallelism may
  // change before run, allowing temporary excess parallelism.
  const startLimit = Math.min(
    MAIN_BATCH_SIZE,
    Math.max(0, maxParallelism - remainingRunning),
  );
  // Exclude starts whose work is completing in this batch. Starts for work
  // being canceled are selected as usual: handleStart completes them as
  // canceled, holding the slot for that completion.
  const excluded = completed;

  // Rescue scheduled entries that committed behind the incoming cursor.
  // The scanTs index orders enqueues by commit time, then by segment.
  const sweepStarts: Start[] = [];
  let sweepStop: bigint | undefined;
  {
    let docs = 0;
    const take = (doc: Doc<"pendingStart">): "more" | "stop" => {
      const segment = doc.segment as bigint;
      const ids = memberIds(doc).filter((id) => !excluded.has(id));
      // Behind the cursor, so due: the cursor never passes the eligibility bound.
      // Take what fits in the start slots. A partially-taken document keeps
      // the cursor at bay — its started entries patch out and the next pass
      // re-finds the rest.
      const room = startLimit - sweepStarts.length;
      if (room <= 0) return "stop";
      const taken = ids.slice(0, room);
      for (const workId of taken) {
        sweepStarts.push({ pendingId: doc._id, workId, segment });
      }
      if (taken.length < ids.length) return "stop";
      return ++docs >= SWEEP_DOC_BATCH ? "stop" : "more";
    };

    // At sweepCursor, revisit only entries behind incomingCursor.
    // The index skips entries the normal segment scan can still reach.
    let boundaryDone = true;
    for await (const doc of ctx.db
      .query("pendingStart")
      .withIndex("scanTs", (q) =>
        q.eq("scanTs", sweepCursor).lt("segment", incomingCursor),
      )) {
      if (take(doc) === "stop") {
        boundaryDone = false;
        break;
      }
    }

    // Advance through newer scanTs values. The next iteration resumes at
    // sweepStop using the restricted query above.
    if (boundaryDone) {
      for await (const doc of ctx.db
        .query("pendingStart")
        .withIndex("scanTs", (q) => q.gt("scanTs", sweepCursor))) {
        const scanTs = doc.scanTs as bigint;
        const behind = (doc.segment as bigint) < incomingCursor;
        // The normal segment scan handles entries at or above incomingCursor.
        if (behind && take(doc) === "stop") break;
        sweepStop = scanTs;
        if (!behind && ++docs >= SWEEP_DOC_BATCH) break;
      }
    }
  }

  // Entries the sweep starts take slots first; only fetch ready work for the
  // slots left over. Everything eligible, oldest first. Documents are read
  // whole, but a partially-taken document is safe: the cursor stops at its
  // `segment`, and the inclusive re-read picks up the entries left behind.
  const readyLimit = Math.max(0, startLimit - sweepStarts.length);
  const starts: Start[] = [];
  if (readyLimit > 0) {
    const stream = ctx.db
      .query("pendingStart")
      .withIndex("segment", (q) =>
        q
          .gte("segment", incomingCursor)
          .lte("segment", toTimestamp(Date.now())),
      );
    scan: for await (const doc of stream) {
      const segment = doc.segment as bigint;
      for (const workId of memberIds(doc)) {
        if (excluded.has(workId)) continue;
        if (starts.length >= readyLimit) break scan;
        starts.push({ pendingId: doc._id, workId, segment });
      }
    }
  }
  return { completions, cancelations, starts, sweepStarts, sweepStop };
}

/**
 * Handles the completion of pending completions.
 * This only processes work that succeeded or failed, not canceled.
 */
async function handleCompletions(
  ctx: MutationCtx,
  state: Doc<"internalState">,
  completed: Completion[],
  console: Logger,
) {
  const completedWork = new Set<Id<"work">>();
  // Canceled work's completions free a slot, but aren't completed work.
  const canceledWork = new Set<Id<"work">>();
  await Promise.all(
    completed.map(async (c) => {
      await ctx.db.delete("pendingCompletion", c.pendingId);
      if (completedWork.has(c.workId)) return;
      completedWork.add(c.workId);

      const running = state.running.find((r) => r.workId === c.workId);
      if (!running && c.retry) {
        // A dead letter retried by hand holds no slot, but still needs its
        // retry scheduled.
        console.warn(`[main] retrying ${c.workId}, which isn't in "running"`);
      } else if (!running) {
        // Canceled work completed by an older version isn't tracked.
        if (c.runResult.kind !== "canceled") {
          console.error(
            `[main] completing ${c.workId} but it's not in "running"`,
          );
        }
        return;
      }
      if (c.runResult.kind === "canceled") {
        canceledWork.add(c.workId);
        return;
      }
      if (c.retry) {
        // Only check for work if it's going to be retried.
        const work = await ctx.db.get("work", c.workId);
        if (!work) {
          console.warn(`[main] ${c.workId} is gone, but trying to complete`);
          return;
        }
        if (await rescheduleJob(ctx, work, console)) {
          state.report.retries++;
          recordCompleted(console, work, "retrying", undefined);
        } else {
          // We don't retry if it's been canceled in the mean time.
          await queueCanceled(ctx, work);
        }
      } else {
        if (c.runResult.kind === "success") {
          state.report.succeeded++;
        } else if (c.runResult.kind === "failed") {
          state.report.failed++;
        }
      }
    }),
  );
  // We do this after so the stats above know if it was in progress.
  const before = state.running.length;
  state.running = state.running.filter((r) => !completedWork.has(r.workId));
  const numCompleted = before - state.running.length - canceledWork.size;
  state.report.completed += numCompleted;
  console.debug(`[main] completed ${numCompleted} work`);
}

/**
 * Handles cancelation.
 */
async function handleCancelation(
  ctx: MutationCtx,
  canceled: Cancelation[],
  console: Logger,
) {
  if (canceled.length) {
    console.debug(`[main] attempting to cancel ${canceled.length}`);
  }
  const canceledWork = new Set<Id<"work">>();
  const removals = new Map<
    Id<"pendingStart">,
    { doc: Doc<"pendingStart">; workIds: Id<"work">[] }
  >();
  await Promise.all(
    canceled.map(async ({ pendingId, workId }) => {
      await ctx.db.delete("pendingCancelation", pendingId);
      if (canceledWork.has(workId)) {
        console.error(`[main] ${workId} already canceled`);
        return;
      }
      canceledWork.add(workId);
      const work = await ctx.db.get("work", workId);
      if (!work) {
        console.warn(`[main] ${workId} is gone, but trying to cancel`);
        return;
      }
      // Prevent retries even if the work is already running.
      if (!work.canceled) {
        await ctx.db.patch("work", workId, { canceled: true });
      }
      // Work that hasn't started is completed as canceled when it would have
      // started, so its completion holds a slot. Don't wait for a later runAt.
      const pendingStart = await findPendingStart(ctx, work);
      if (
        pendingStart &&
        (pendingStart.segment as bigint) > toTimestamp(Date.now())
      ) {
        const group = removals.get(pendingStart._id);
        if (group) group.workIds.push(workId);
        else
          removals.set(pendingStart._id, {
            doc: pendingStart,
            workIds: [workId],
          });
        await insertPendingStart(ctx, work, Date.now());
      }
    }),
  );
  // One patch per document prevents concurrent removals from overwriting each other.
  await Promise.all(
    [...removals.values()].map(({ doc, workIds }) =>
      removeFromPendingStart(ctx, doc, workIds),
    ),
  );
}

/**
 * Canceled work that isn't running is completed by handleStart, so its
 * completion takes a slot like any other job. Queue it to start now.
 */
async function queueCanceled(ctx: MutationCtx, work: Doc<"work">) {
  if (!work.canceled) {
    await ctx.db.patch("work", work._id, { canceled: true });
  }
  if (!(await findPendingStart(ctx, work))) {
    await insertPendingStart(ctx, work, Date.now());
  }
}

/**
 * Schedule `complete` for canceled work and hold a slot for each job until
 * its completion is handled, recording the completion for recovery.
 */
async function scheduleCanceledCompletion(
  ctx: MutationCtx,
  state: Doc<"internalState">,
  jobs: CompleteJob[],
) {
  const scheduledId = await ctx.scheduler.runAfter(
    0,
    internal.complete.complete,
    { jobs },
  );
  const started = Date.now();
  for (const job of jobs) {
    await ctx.db.patch("work", job.workId, {
      completionId: scheduledId,
      completionRerun: undefined,
    });
    state.running.push({ workId: job.workId, scheduledId, started });
  }
}

async function handleRecovery(
  ctx: MutationCtx,
  state: Doc<"internalState">,
  console: Logger,
) {
  const missing = new Set<Id<"work">>();
  const oldEnoughToConsider = Date.now() - RECOVERY_THRESHOLD_MS;
  const jobs = (
    await Promise.all(
      state.running.map(async (r) => {
        if (r.started >= oldEnoughToConsider) {
          return null;
        }
        const work = await ctx.db.get("work", r.workId);
        if (!work) {
          const pendingCompletion = await ctx.db
            .query("pendingCompletion")
            .withIndex("workId", (q) => q.eq("workId", r.workId))
            .first();
          if (!pendingCompletion) {
            missing.add(r.workId);
            console.error(
              `[main] ${r.workId} already gone (skipping recovery)`,
            );
          } else {
            console.debug(
              `[main] ${r.workId} already gone but has pendingCompletion`,
            );
          }
          return null;
        }
        return { ...r, attempt: work.attempts };
      }),
    )
  ).flatMap((r) => (r ? [r] : []));
  state.running = state.running.filter((r) => !missing.has(r.workId));
  for (let i = 0; i < jobs.length; i += RECOVERY_BATCH_SIZE) {
    const batch = jobs.slice(i, i + RECOVERY_BATCH_SIZE);
    await ctx.scheduler.runAfter(0, internal.recovery.recover, { jobs: batch });
  }
}

/**
 * Starts pending work. Entries are removed from their queue documents as
 * they're handled — started, found gone, or found canceled — one patch (or
 * delete, when empty) per document.
 */
async function handleStart(
  ctx: MutationCtx,
  state: Doc<"internalState">,
  pending: Start[],
  console: Logger,
  { logLevel }: Config,
) {
  console.debug(`[main] scheduling ${pending.length} pending work`);
  const byDoc = new Map<Id<"pendingStart">, Start[]>();
  for (const entry of pending) {
    const entries = byDoc.get(entry.pendingId);
    if (entries) entries.push(entry);
    else byDoc.set(entry.pendingId, [entry]);
  }
  // Point reads issued together cost one round trip rather than one per
  // entry; a batch of them awaited one at a time dominates the iteration.
  const [docs, candidates] = await Promise.all([
    Promise.all(
      [...byDoc.keys()].map(
        async (docId) =>
          [docId, await ctx.db.get("pendingStart", docId)] as const,
      ),
    ).then((pairs) => new Map(pairs)),
    Promise.all(
      pending.map(async ({ workId }) => {
        const [work, pendingCancelation] = await Promise.all([
          ctx.db.get("work", workId),
          ctx.db
            .query("pendingCancelation")
            .withIndex("workId", (q) => q.eq("workId", workId))
            .first(),
        ]);
        return [workId, { work, pendingCancelation }] as const;
      }),
    ).then((pairs) => new Map(pairs)),
  ]);
  const starts: { work: Doc<"work">; lagMs: number }[] = [];
  const canceled: CompleteJob[] = [];
  for (const [docId, entries] of byDoc) {
    // Guard against a document a concurrent cancelation emptied.
    const doc = docs.get(docId);
    if (!doc) continue;
    const members = memberIds(doc);
    const removed: Id<"work">[] = [];
    for (const { workId, segment } of entries) {
      // A concurrent cancelation may have removed just this entry.
      if (!members.includes(workId)) continue;
      // Whatever happens below, the entry leaves the queue: nothing rescans
      // behind the cursor, so it must not be left unreadable.
      removed.push(workId);
      if (state.running.some((r) => r.workId === workId)) {
        console.error(`[main] ${workId} already running (skipping start)`);
        continue;
      }
      const { work, pendingCancelation } = candidates.get(workId)!;
      if (!work) {
        console.error(`Trying to start, but work not found: ${workId}`);
        continue;
      }
      if (work.canceled || pendingCancelation) {
        if (!work.canceled) {
          await ctx.db.patch("work", workId, { canceled: true });
        }
        console.debug(`[main] ${workId} was canceled (not starting)`);
        state.report.canceled++;
        canceled.push({
          workId,
          runResult: { kind: "canceled" },
          attempt: work.attempts,
        });
        continue;
      }
      if (work.pendingStartId === undefined) {
        await ctx.db.patch("work", workId, { pendingStartId: docId });
      }
      starts.push({
        work,
        lagMs: Date.now() - fromTimestamp(segment),
      });
    }
    await removeFromPendingStart(ctx, doc, removed);
  }

  if (canceled.length) {
    await scheduleCanceledCompletion(ctx, state, canceled);
  }
  state.running.push(...(await beginWorkBatch(ctx, starts, console, logLevel)));
}

async function beginWorkBatch(
  ctx: MutationCtx,
  starts: Array<{
    work: Doc<"work">;
    lagMs: number;
  }>,
  console: Logger,
  logLevel: LogLevel,
): Promise<
  Array<{
    workId: Id<"work">;
    scheduledId: Id<"_scheduled_functions">;
    started: number;
  }>
> {
  const running: Array<{
    workId: Id<"work">;
    scheduledId: Id<"_scheduled_functions">;
    started: number;
  }> = [];
  const actionOrQuery = starts.filter(
    ({ work }) => work.fnType === "action" || work.fnType === "query",
  );
  for (let i = 0; i < actionOrQuery.length; i += START_BATCH_SIZE) {
    const batch = actionOrQuery.slice(i, i + START_BATCH_SIZE);
    const scheduledId = await ctx.scheduler.runAfter(
      0,
      internal.worker.runBatch,
      {
        logLevel,
        items: batch.map(({ work }) => ({
          workId: work._id,
          fnHandle: work.fnHandle,
          fnArgs: work.fnArgs,
          payloadId: work.payloadId,
          attempt: work.attempts,
          fnType: work.fnType as "action" | "query",
        })),
      },
    );
    const started = Date.now();
    for (const { work, lagMs } of batch) {
      recordStarted(console, work, lagMs, scheduledId);
      running.push({ workId: work._id, scheduledId, started });
    }
  }

  const mutationStarts = starts.filter(
    ({ work }) => work.fnType === "mutation",
  );
  for (const { work, lagMs } of mutationStarts) {
    const scheduledId = await ctx.scheduler.runAfter(
      0,
      internal.worker.runMutationWrapper,
      {
        workId: work._id,
        fnHandle: work.fnHandle,
        fnArgs: work.fnArgs,
        payloadId: work.payloadId,
        logLevel,
        attempt: work.attempts,
        fnType: "mutation",
      },
    );
    recordStarted(console, work, lagMs, scheduledId);
    running.push({
      workId: work._id,
      scheduledId,
      started: Date.now(),
    });
  }

  const unexpected = starts.find(
    ({ work }) =>
      work.fnType !== "action" &&
      work.fnType !== "query" &&
      work.fnType !== "mutation",
  );
  if (unexpected) {
    throw new Error(`Unexpected fnType ${unexpected.work.fnType}`);
  }
  return running;
}

/**
 * Reschedules a job for retry.
 * If it's been canceled in the mean time, don't retry.
 * @returns true if the job was rescheduled, false if it was not.
 */
async function rescheduleJob(
  ctx: MutationCtx,
  work: Doc<"work">,
  console: Logger,
): Promise<boolean> {
  const pendingCancelation = await ctx.db
    .query("pendingCancelation")
    .withIndex("workId", (q) => q.eq("workId", work._id))
    .unique();
  if (pendingCancelation) {
    // If there's an un-processed cancelation request, don't retry.
    console.warn(`[main] ${work._id} in pendingCancelation so not retrying`);
    return false;
  }
  if (work.canceled) {
    return false;
  }
  if (!work.retryBehavior) {
    console.warn(`[main] ${work._id} has no retryBehavior so not retrying`);
    return false;
  }
  if (await findPendingStart(ctx, work)) {
    // Not sure why this would ever happen, but ensure uniqueness explicitly.
    console.error(`[main] ${work._id} already in pendingStart so not retrying`);
    return false;
  }
  const backoffMs =
    work.retryBehavior.initialBackoffMs *
    Math.pow(work.retryBehavior.base, work.attempts - 1);
  await insertPendingStart(ctx, work, Date.now() + withJitter(backoffMs));
  return true;
}

/** Queue work to start at `runAt`, from the main loop. */
async function insertPendingStart(
  ctx: MutationCtx,
  work: Doc<"work">,
  runAt: number,
) {
  // Date.now() is at least this mutation's snapshot, so these entries cannot
  // land behind the incoming cursor, which is bounded by the query's snapshot.
  const pendingStartId = await ctx.db.insert("pendingStart", {
    workIds: [work._id],
    segment: toTimestamp(runAt),
  });
  await ctx.db.patch("work", work._id, { pendingStartId });
}

export function withJitter(delay: number) {
  return delay * (0.5 + Math.random());
}

async function getGlobals(ctx: QueryCtx) {
  const globals = await ctx.db.query("globals").unique();
  if (!globals) {
    return {
      maxParallelism: DEFAULT_MAX_PARALLELISM,
      logLevel: DEFAULT_LOG_LEVEL,
    };
  }
  return globals;
}

async function getOrCreateState(ctx: MutationCtx) {
  const state = await ctx.db.query("internalState").order("desc").first();
  if (state) return state;
  const globals = await getGlobals(ctx);
  const console = createLogger(globals.logLevel);
  console.debug("Creating initial internalState for main loop");
  return (await ctx.db.get(
    "internalState",
    await ctx.db.insert("internalState", INITIAL_STATE),
  ))!;
}

// eslint-disable-next-line @typescript-eslint/no-unused-vars
const console = "THIS IS A REMINDER TO USE createLogger";

/**
 * @deprecated Forwarder for in-flight scheduled `internal.loop.main` calls from
 * before the batch-worker migration. The real worker mutation is `run`.
 */
export const main = internalMutation({
  args: { generation: v.optional(v.int64()), segment: v.optional(v.int64()) },
  handler: async (ctx) => {
    await kickMainLoop(ctx, "kick");
  },
});

/**
 * @deprecated Forwarder for in-flight scheduled `internal.loop.updateRunStatus`
 * calls from before the batch-worker migration.
 */
export const updateRunStatus = internalMutation({
  args: { generation: v.optional(v.int64()), segment: v.optional(v.int64()) },
  handler: async (ctx) => {
    await kickMainLoop(ctx, "kick");
  },
});
