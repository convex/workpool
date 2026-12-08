import type { FunctionHandle } from "convex/server";
import { getConvexSize, type Infer, v } from "convex/values";
import type { Id } from "./_generated/dataModel.js";
import { internal } from "./_generated/api.js";
import { internalMutation, type MutationCtx } from "./_generated/server.js";
import { kickMainLoop } from "./kick.js";
import { createLogger } from "./logging.js";
import { type OnCompleteArgs, type RunResult, vResult } from "./shared.js";
import { recordCompleted } from "./stats.js";
import { assert } from "convex-helpers";
import { completionTransactionLimits } from "./limits.js";

export type CompleteJob = Infer<typeof vCompleteJob>;

export const vCompleteJob = v.object({
  runResult: vResult,
  workId: v.id("work"),
  attempt: v.number(),
  nonRetryable: v.optional(v.boolean()),
  // TODO: need to be careful about removing this field later
  runOnCompleteInline: v.optional(v.boolean()),
});

const completeArgs = v.object({
  jobs: v.array(vCompleteJob),
});
export async function completeHandler(
  ctx: MutationCtx,
  args: Infer<typeof completeArgs>,
  { transactionalSuccess = false }: { transactionalSuccess?: boolean } = {},
) {
  if (transactionalSuccess) {
    assert(args.jobs.length === 1 && args.jobs[0].runResult.kind === "success");
  }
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
      work.attempts++;
      // The next attempt records its own completion.
      await ctx.db.patch("work", work._id, {
        attempts: work.attempts,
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
        job.runResult.kind === "failed" &&
        !job.nonRetryable &&
        !!maxAttempts &&
        work.attempts < maxAttempts;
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
            if (transactionalSuccess) {
              await ctx.runMutation(handle, onCompleteArgs, {
                transactionLimits: await completionTransactionLimits(ctx),
              });
            } else if (job.runOnCompleteInline) {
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
            if (transactionalSuccess) throw e;
            console.error(
              `[complete] error running onComplete for ${job.workId}`,
              e,
            );
            // TODO: store failures in a table for later debugging
          }
        }
        recordCompleted(console, work, job.runResult.kind, scheduledId);

        // Clean up separately stored data. Ordinary completion tolerates a
        // missing payload; transactional success must roll back on errors.
        if (work.payloadId) {
          try {
            await ctx.db.delete("payload", work.payloadId);
          } catch (e) {
            if (transactionalSuccess) throw e;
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
