import type { FunctionHandle } from "convex/server";
import { getConvexSize, type Infer, v } from "convex/values";
import type { Id } from "./_generated/dataModel.js";
import { internal } from "./_generated/api.js";
import { internalMutation, type MutationCtx } from "./_generated/server.js";
import { kickMainLoop } from "./kick.js";
import { createLogger } from "./logging.js";
import {
  countedAttempts,
  type OnCompleteArgs,
  type RunResult,
  vResult,
} from "./shared.js";
import { recordCompleted } from "./stats.js";
import { assert } from "convex-helpers";

export type CompleteJob = Infer<typeof vCompleteJob>;

export const vCompleteJob = v.object({
  runResult: vResult,
  workId: v.id("work"),
  attempt: v.number(),
  nonRetryable: v.optional(v.boolean()),
  // The job threw RescheduleError: run it again without using an attempt.
  reschedule: v.optional(v.object({ delayMs: v.number() })),
  // TODO: need to be careful about removing this field later
  runOnCompleteInline: v.optional(v.boolean()),
});

const completeArgs = v.object({
  jobs: v.array(vCompleteJob),
});
export async function completeHandler(
  ctx: MutationCtx,
  args: Infer<typeof completeArgs>,
) {
  const globals = await ctx.db.query("globals").unique();
  const console = createLogger(globals?.logLevel);
  if (args.jobs.length === 0) {
    console.warn("Trying to complete 0 jobs");
    return;
  }
  const pendingCompletions: {
    runResult: RunResult;
    workId: Id<"work">;
    retry: boolean;
    rescheduleDelayMs?: number;
  }[] = [];
  const jobAndWorks = (
    await Promise.all(
      args.jobs.map(async (job) => {
        const work = await ctx.db.get("work", job.workId);
        if (!work) {
          console.warn(
            `[complete] ${job.workId} is done, but its work is gone`,
          );
          return null;
        }
        if (work.attempts !== job.attempt) {
          console.warn(`[complete] ${job.workId} mismatched attempt number`);
          return null;
        }
        return { job, work };
      }),
    )
  ).filter((a) => a !== null);
  if (jobAndWorks.length === 0) {
    return;
  }
  const MAX_BATCH_SIZE = 2_000_000; // combined job / work / payload size

  // Create batches based on size
  const batches: (typeof jobAndWorks)[] = [];
  let currentBatch: typeof jobAndWorks = [];
  let currentBatchSize = 0;

  for (const item of jobAndWorks) {
    const itemSize =
      getConvexSize(item.job) +
      getConvexSize(item.work) +
      (item.work.payloadSize ?? 0);

    // If adding this item would exceed the limit, start a new batch
    if (
      currentBatch.length > 0 &&
      currentBatchSize + itemSize > MAX_BATCH_SIZE
    ) {
      batches.push(currentBatch);
      currentBatch = [];
      currentBatchSize = 0;
    }

    currentBatch.push(item);
    currentBatchSize += itemSize;
  }

  // Add the last batch if it has items
  if (currentBatch.length > 0) {
    batches.push(currentBatch);
  }

  // Schedule all batches after the first one
  for (let i = 1; i < batches.length; i++) {
    const completionId = await ctx.scheduler.runAfter(
      0,
      internal.complete.complete,
      { jobs: batches[i]!.map(({ job }) => job) },
    );
    // Point recovery at the completion that now holds these jobs.
    for (const { work } of batches[i]!) {
      await ctx.db.patch("work", work._id, { completionId });
    }
  }

  const ourBatch = batches[0];
  assert(ourBatch);

  await Promise.all(
    ourBatch.map(async ({ work, job }) => {
      // attempts always increments: it's how we ignore duplicate completions.
      work.attempts++;
      if (job.reschedule) {
        work.skippedAttempts = (work.skippedAttempts ?? 0) + 1;
      }
      // The next attempt records its own completion.
      await ctx.db.patch("work", work._id, {
        attempts: work.attempts,
        skippedAttempts: work.skippedAttempts,
        completionId: undefined,
        completionRerun: undefined,
      });
      const pendingCompletion = await ctx.db
        .query("pendingCompletion")
        .withIndex("workId", (q) => q.eq("workId", job.workId))
        .unique();
      if (pendingCompletion) {
        console.warn(`[complete] ${job.workId} already in pendingCompletion`);
        return;
      }
      const maxAttempts = work.retryBehavior?.maxAttempts;
      const retry =
        !!job.reschedule ||
        (job.runResult.kind === "failed" &&
          !job.nonRetryable &&
          !!maxAttempts &&
          countedAttempts(work) < maxAttempts);
      if (!retry) {
        let scheduledId = undefined;
        if (
          work.onComplete &&
          !work.onComplete.excludeKinds?.includes(job.runResult.kind)
        ) {
          try {
            // Retrieve large context if stored separately
            let context = work.onComplete.context;
            if (context === undefined && work.payloadId) {
              const payload = await ctx.db.get("payload", work.payloadId);
              if (payload) {
                context = payload.context;
              }
            }

            const handle = work.onComplete.fnHandle as FunctionHandle<
              "mutation",
              OnCompleteArgs,
              void
            >;
            const onCompleteArgs = {
              workId: work._id,
              context,
              result: job.runResult,
            };
            if (job.runOnCompleteInline) {
              try {
                await ctx.runMutation(handle, onCompleteArgs);
              } catch (e) {
                console.error(
                  `[complete] caught error while running onComplete inline for ${job.workId}, scheduling instead: ${e}`,
                );
                scheduledId = await ctx.scheduler.runAfter(
                  0,
                  handle,
                  onCompleteArgs,
                );
              }
            } else {
              scheduledId = await ctx.scheduler.runAfter(
                0,
                handle,
                onCompleteArgs,
              );
              console.debug(
                `[complete] onComplete for ${job.workId} scheduled`,
              );
            }
          } catch (e) {
            console.error(
              `[complete] error running onComplete for ${job.workId}`,
              e,
            );
            // TODO: store failures in a table for later debugging
          }
        }
        recordCompleted(console, work, job.runResult.kind, scheduledId);

        // Clean up any large data that was stored separately. Deleting a
        // nonexistent doc throws; this cleanup must not fail the completion.
        if (work.payloadId) {
          try {
            await ctx.db.delete("payload", work.payloadId);
          } catch (e) {
            console.warn(
              `[complete] couldn't delete payload for ${job.workId}: ${e}`,
            );
          }
        }

        // This is the terminating state for work.
        await ctx.db.delete("work", job.workId);
      }
      // Canceled work's completion holds a slot too, which this releases.
      pendingCompletions.push({
        runResult: stripResult(job.runResult),
        workId: job.workId,
        retry,
        ...(job.reschedule
          ? { rescheduleDelayMs: job.reschedule.delayMs }
          : {}),
      });
    }),
  );
  if (pendingCompletions.length > 0) {
    await kickMainLoop(
      ctx,
      pendingCompletions.some((completion) => completion.retry)
        ? "retry"
        : "complete",
    );
    await Promise.all(
      pendingCompletions.map((completion) =>
        ctx.db.insert("pendingCompletion", {
          ...completion,
          segment: ctx.db.vars.commitTs,
        }),
      ),
    );
  }
}

function stripResult(result: RunResult): RunResult {
  if (result.kind === "success") {
    return { kind: "success", returnValue: null };
  }
  return result;
}

export const complete = internalMutation({
  args: completeArgs,
  handler: completeHandler,
});
