/**
 * Responsible for all the functions around doing the work.
 * Should not touch any of loop's tables other than writing to `pendingCompletion`.
 * It is not responsible for handling retries.
 */
import type { FunctionHandle } from "convex/server";
import { v } from "convex/values";
import { internal } from "./_generated/api.js";
import type { Id } from "./_generated/dataModel.js";
import {
  internalAction,
  internalMutation,
  internalQuery,
  type ActionCtx,
} from "./_generated/server.js";
import { failedResult, isNonRetryableError } from "./errors.js";
import { createLogger, type Logger, logLevel } from "./logging.js";
import type { RunResult } from "./shared.js";
import { completeHandler, type CompleteJob, vCompleteJob } from "./complete.js";
import { completionTransactionLimits } from "./limits.js";
import { assert } from "convex-helpers";

const commonRunArgs = {
  workId: v.id("work"),
  fnHandle: v.string(),
  fnArgs: v.optional(v.record(v.string(), v.any())),
  payloadId: v.optional(v.id("payload")),
  attempt: v.number(),
};

const actionOrQueryRunArgs = {
  ...commonRunArgs,
  fnType: v.union(v.literal("action"), v.literal("query")),
};

export const runMutationWrapper = internalMutation({
  args: {
    workId: v.id("work"),
    fnHandle: v.string(),
    payloadId: v.optional(v.id("payload")),
    fnArgs: v.optional(v.record(v.string(), v.any())),
    fnType: v.union(v.literal("query"), v.literal("mutation")),
    completeTransactionally: v.optional(v.boolean()),
    logLevel,
    attempt: v.number(),
  },
  handler: async (ctx, { workId, attempt, ...args }) => {
    const console = createLogger(args.logLevel);

    if (args.completeTransactionally) {
      assert(
        args.fnType === "mutation",
        "Only mutations can complete transactionally",
      );
      const work = await ctx.db.get("work", workId);
      if (!work || work.attempts !== attempt) return;
    }

    let fnArgs = args.fnArgs;
    if (!fnArgs) {
      assert(args.payloadId);
      const payload = await ctx.db.get("payload", args.payloadId);
      assert(payload?.args);
      fnArgs = payload.args;
    }

    let job: CompleteJob;
    try {
      const returnValue = await (args.fnType === "query"
        ? ctx.runQuery(args.fnHandle as FunctionHandle<"query">, fnArgs)
        : ctx.runMutation(
            args.fnHandle as FunctionHandle<"mutation">,
            fnArgs,
            args.completeTransactionally
              ? { transactionLimits: await completionTransactionLimits(ctx) }
              : undefined,
          ));
      job = { workId, runResult: { kind: "success", returnValue }, attempt };
    } catch (e: unknown) {
      console.error(e);
      job = {
        workId,
        runResult: failedResult(e),
        attempt,
        nonRetryable: isNonRetryableError(e),
      };
    }

    if (args.completeTransactionally && job.runResult.kind === "success") {
      // A callback or bookkeeping error must roll back the work as well.
      await completeHandler(
        ctx,
        { jobs: [job] },
        { transactionalSuccess: true },
      );
      return;
    }

    // Scheduling failures must escape the wrapper so its writes roll back.
    const completionId = await ctx.scheduler.runAfter(
      0,
      internal.complete.complete,
      { jobs: [job] },
    );
    const work = await ctx.db.get("work", workId);
    if (work?.attempts === attempt) {
      await ctx.db.patch("work", workId, {
        completionId,
        completionRerun: undefined,
      });
    }
  },
});

/** Legacy entrypoint, keeping around for graceful upgrade for scheduled functions in flight */
export const runActionWrapper = internalAction({
  args: {
    ...commonRunArgs,
    logLevel,
  },
  handler: async (ctx, { workId, attempt, ...args }) => {
    const console = createLogger(args.logLevel);

    const status = await runOne(ctx, console, {
      ...args,
      fnType: "action",
    });
    await completeInline(ctx, console, {
      workId,
      attempt,
      ...status,
    });
  },
});

export const runBatch = internalAction({
  args: {
    items: v.array(v.object(actionOrQueryRunArgs)),
    logLevel,
  },
  handler: async (ctx, { items, logLevel }) => {
    const console = createLogger(logLevel);
    await Promise.all(
      items.map(async (item) => {
        const status = await runOne(ctx, console, item);
        await completeInline(ctx, console, {
          workId: item.workId,
          attempt: item.attempt,
          ...status,
        });
      }),
    );
  },
});

/**
 * Complete a single action/query. Runs the completion — including the
 * onComplete callback — inline in its own transaction (called directly from
 * this action). If that call throws for any reason, including an OCC, it
 * calls `scheduleCompletion`, which schedules `complete` with
 * runOnCompleteInline: false and records it on the work as completionId.
 * That run saves the completion and schedules onComplete as its own function,
 * so on this path the two commit separately. This is safe even for a job
 * whose function already ran: `complete` marks the work done exactly once,
 * guarded by the attempt number.
 */
// Exported only for worker.test.ts.
export async function completeInline(
  ctx: ActionCtx,
  console: Logger,
  job: CompleteJob,
) {
  try {
    await ctx.runMutation(internal.complete.complete, { jobs: [job] });
  } catch (e) {
    console.error(
      `[runBatch] completing ${job.workId} inline failed, falling back to scheduled onComplete: ${e}`,
    );
    // runOnCompleteInline is off for the fallback. If the inline onComplete
    // broke `complete` in a way its try/catch in complete.ts can't catch
    // (timeout, OOM, transaction limits), running it inline again would fail
    // the same way. With it off, `complete` records the completion and
    // schedules onComplete as its own function.
    await ctx.runMutation(internal.worker.scheduleCompletion, {
      job: { ...job, runOnCompleteInline: false },
    });
  }
}

/**
 * Schedules `complete` for an action/query whose inline completion failed,
 * and records it on the work as completionId in the same transaction, the
 * way `runMutationWrapper` does. `runBatch` itself ends in "success" here, so
 * without completionId `recover` in recovery.ts never looks at this job: if
 * the scheduled `complete` failed too, the job held its running slot forever.
 * With it, `recoverCompletion` waits on that `complete` and dead-letters the
 * work if it fails. Skips the patch when `complete` already ran for this
 * attempt (it bumps work.attempts), e.g. when the inline call committed but
 * its result didn't reach the action.
 */
export const scheduleCompletion = internalMutation({
  args: { job: vCompleteJob },
  handler: async (ctx, { job }) => {
    const completionId = await ctx.scheduler.runAfter(
      0,
      internal.complete.complete,
      { jobs: [job] },
    );
    const work = await ctx.db.get("work", job.workId);
    if (work?.attempts === job.attempt) {
      // A fresh completion gets its own rerun, as in `runMutationWrapper`.
      await ctx.db.patch("work", job.workId, {
        completionId,
        completionRerun: undefined,
      });
    }
  },
});

async function runOne(
  ctx: ActionCtx,
  console: Logger,
  args: {
    fnHandle: string;
    fnArgs?: Record<string, unknown>;
    payloadId?: Id<"payload">;
    fnType: "action" | "query";
  },
) {
  // Run the query directly from the action (its own snapshot — no completion
  // transaction to conflict with, and usage attributes to the query itself),
  // or the action. A transient failure of this wrapping action re-runs the
  // whole thing, which is safe for a query (side-effect free) because
  // `complete` still marks the work done exactly once.
  try {
    // Fetch args from payload if stored separately. Inside the try so a
    // missing/corrupt payload fails this item rather than the whole batch.
    let fnArgs = args.fnArgs;
    if (fnArgs === undefined) {
      assert(args.payloadId);
      fnArgs = await ctx.runQuery(internal.worker.getWorkArgs, {
        payloadId: args.payloadId,
      });
    }
    const returnValue =
      args.fnType === "action"
        ? await ctx.runAction(args.fnHandle as FunctionHandle<"action">, fnArgs)
        : await ctx.runQuery(args.fnHandle as FunctionHandle<"query">, fnArgs);
    const runResult: RunResult = { kind: "success", returnValue };
    return { runResult, runOnCompleteInline: true };
  } catch (e: unknown) {
    console.error(e);
    // We let the main loop handle the retries.
    return {
      runResult: failedResult(e),
      nonRetryable: isNonRetryableError(e),
    };
  }
}

// Helper mutation for actions to fetch work args
export const getWorkArgs = internalQuery({
  args: {
    payloadId: v.id("payload"),
  },
  returns: v.record(v.string(), v.any()),
  handler: async (ctx, args) => {
    const payload = await ctx.db.get("payload", args.payloadId);
    assert(payload);
    assert(payload.args);
    return payload.args;
  },
});

// eslint-disable-next-line @typescript-eslint/no-unused-vars
const console = "THIS IS A REMINDER TO USE createLogger";
