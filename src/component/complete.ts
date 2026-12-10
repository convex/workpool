import type { FunctionHandle } from "convex/server";
import { getConvexSize, type Infer, v, type Value } from "convex/values";
import type { Doc, Id } from "./_generated/dataModel.js";
import { internal } from "./_generated/api.js";
import { internalMutation, type MutationCtx } from "./_generated/server.js";
import { kickMainLoop } from "./kick.js";
import { createLogger, type Logger } from "./logging.js";
import { type OnCompleteArgs, type RunResult, vResult } from "./shared.js";
import { recordCompleted } from "./stats.js";
import { assert } from "convex-helpers";
import {
  deleteFile,
  deletePayload,
  type FileBudget,
  fileReadBudget,
  fileSizes,
  readFileIfExists,
  spillReturnValue,
} from "./payload.js";

export type CompleteJob = Infer<typeof vCompleteJob>;

export const vCompleteJob = v.object({
  runResult: vResult,
  workId: v.id("work"),
  attempt: v.number(),
  nonRetryable: v.optional(v.boolean()),
  // TODO: need to be careful about removing this field later
  runOnCompleteInline: v.optional(v.boolean()),
  // A success value too large to pass inline, in file storage. The job
  // owns the file: it's delivered to onComplete or deleted.
  returnValueFileId: v.optional(v.id("_storage")),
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
  }[] = [];
  const jobAndWorks = (
    await Promise.all(
      args.jobs.map(async (job) => {
        const work = await ctx.db.get("work", job.workId);
        if (!work) {
          console.warn(
            `[complete] ${job.workId} is done, but its work is gone`,
          );
          await discardReturnValue(ctx, job);
          return null;
        }
        if (work.attempts !== job.attempt) {
          console.warn(`[complete] ${job.workId} mismatched attempt number`);
          await discardReturnValue(ctx, job);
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

  // Shared by the inline callbacks below, which may read files.
  let readBudget: Promise<FileBudget> | undefined;
  const getReadBudget = () => (readBudget ??= fileReadBudget(ctx));

  await Promise.all(
    ourBatch.map(async ({ work, job }) => {
      work.attempts++;
      // The next attempt records its own completion.
      await ctx.db.patch("work", work._id, {
        attempts: work.attempts,
        completionId: undefined,
        returnValueFileId: undefined,
        completionRerun: undefined,
      });
      const pendingCompletion = await ctx.db
        .query("pendingCompletion")
        .withIndex("workId", (q) => q.eq("workId", job.workId))
        .unique();
      if (pendingCompletion) {
        console.warn(`[complete] ${job.workId} already in pendingCompletion`);
        await discardReturnValue(ctx, job);
        return;
      }
      const maxAttempts = work.retryBehavior?.maxAttempts;
      const retry =
        job.runResult.kind === "failed" &&
        !job.nonRetryable &&
        !!maxAttempts &&
        work.attempts < maxAttempts;
      if (!retry) {
        let delivery: Delivery = {};
        if (
          work.onComplete &&
          !work.onComplete.excludeKinds?.includes(job.runResult.kind)
        ) {
          try {
            delivery = await deliverOnComplete(
              ctx,
              console,
              work,
              work.onComplete,
              job,
              getReadBudget,
            );
          } catch (e) {
            console.error(
              `[complete] error running onComplete for ${job.workId}`,
              e,
            );
            // TODO: store failures in a table for later debugging
          }
        }
        recordCompleted(
          console,
          work,
          job.runResult.kind,
          delivery.scheduledId,
        );

        // Clean up any large data that was stored separately, except files
        // handed to a scheduled onComplete.
        await deletePayload(ctx, console, work, {
          keepContextFile: delivery.keptContextFile,
        });
        if (!delivery.keptReturnValueFile) {
          await discardReturnValue(ctx, job);
        }

        // This is the terminating state for work.
        await ctx.db.delete("work", job.workId);
      } else {
        // Only success values are stored in files, but don't leak one.
        await discardReturnValue(ctx, job);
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

async function discardReturnValue(ctx: MutationCtx, job: CompleteJob) {
  if (job.returnValueFileId) await deleteFile(ctx, job.returnValueFileId);
}

/** How onComplete was dispatched, and which files a scheduled one took over. */
type Delivery = {
  scheduledId?: Id<"_scheduled_functions">;
  keptContextFile?: boolean;
  keptReturnValueFile?: boolean;
};

/** onComplete's args, with the context or return value possibly in files. */
type OnCompleteSource = {
  workId: Id<"work">;
  context?: Value;
  contextFileId?: Id<"_storage">;
  result: RunResult;
  returnValueFileId?: Id<"_storage">;
};

async function deliverOnComplete(
  ctx: MutationCtx,
  console: Logger,
  work: Doc<"work">,
  onComplete: NonNullable<Doc<"work">["onComplete"]>,
  job: CompleteJob,
  getReadBudget: () => Promise<FileBudget>,
): Promise<Delivery> {
  // Retrieve large context if stored separately. A context file is only read
  // if the callback runs in this transaction.
  let context: Value | undefined = onComplete.context;
  if (context === undefined && work.payloadId && !work.contextFileId) {
    const payload = await ctx.db.get("payload", work.payloadId);
    if (payload) {
      context = payload.context;
    }
  }
  const handle = onComplete.fnHandle as FunctionHandle<
    "mutation",
    OnCompleteArgs,
    void
  >;
  const source: OnCompleteSource = {
    workId: work._id,
    context,
    contextFileId: work.contextFileId,
    result: job.runResult,
    returnValueFileId: job.returnValueFileId,
  };
  if (job.runOnCompleteInline) {
    let onCompleteArgs: OnCompleteArgs | null = null;
    try {
      onCompleteArgs = await readOnCompleteArgs(
        ctx,
        console,
        source,
        getReadBudget,
      );
    } catch (e) {
      console.warn(
        `[complete] couldn't read onComplete args for ${job.workId}, scheduling instead: ${e}`,
      );
    }
    if (onCompleteArgs) {
      try {
        await ctx.runMutation(handle, onCompleteArgs);
        return {};
      } catch (e) {
        console.error(
          `[complete] caught error while running onComplete inline for ${job.workId}, scheduling instead: ${e}`,
        );
      }
    }
  }
  const delivery = await scheduleOnComplete(ctx, console, handle, source);
  console.debug(`[complete] onComplete for ${job.workId} scheduled`);
  return delivery;
}

/**
 * Reads onComplete's args, including any files. Returns null if the files
 * don't fit in what's left of this transaction's file read budget.
 */
async function readOnCompleteArgs(
  ctx: MutationCtx,
  console: Logger,
  source: OnCompleteSource,
  getReadBudget: () => Promise<FileBudget>,
): Promise<OnCompleteArgs | null> {
  const fileIds = [source.contextFileId, source.returnValueFileId].filter(
    (id) => id !== undefined,
  );
  if (fileIds.length > 0) {
    const [sizes, budget] = await Promise.all([
      fileSizes(ctx, fileIds),
      getReadBudget(),
    ]);
    const bytes = sizes.reduce<number>((sum, size) => sum + (size ?? 0), 0);
    if (!budget.reserve(fileIds.length, bytes)) return null;
  }
  let context = source.context;
  if (source.contextFileId) {
    const stored = await readFileIfExists(ctx, source.contextFileId);
    if (stored) {
      context = stored.value;
    } else {
      console.error(
        `[complete] onComplete context for ${source.workId} is missing`,
      );
    }
  }
  let result = source.result;
  if (source.returnValueFileId) {
    const stored = await readFileIfExists(ctx, source.returnValueFileId);
    if (stored) {
      result = { kind: "success", returnValue: stored.value };
    } else {
      const error = `Return value file ${source.returnValueFileId} is missing`;
      console.error(`[complete] ${source.workId}: ${error}`);
      result = { kind: "failed", error };
    }
  }
  return { workId: source.workId, context, result };
}

/**
 * Schedules onComplete. When its context or return value is in a file, or the
 * return value is too large for scheduled function arguments, it schedules
 * runOnComplete instead, which takes over the files.
 */
async function scheduleOnComplete(
  ctx: MutationCtx,
  console: Logger,
  handle: FunctionHandle<"mutation", OnCompleteArgs, void>,
  source: OnCompleteSource,
): Promise<Delivery> {
  const { workId, context, contextFileId } = source;
  let { result, returnValueFileId } = source;
  let spilledFileId: Id<"_storage"> | undefined;
  if (!returnValueFileId && result.kind === "success") {
    spilledFileId = await spillReturnValue(
      ctx,
      console,
      result.returnValue as Value,
    );
    if (spilledFileId) {
      returnValueFileId = spilledFileId;
      result = { kind: "success", returnValue: null };
    }
  }
  try {
    if (!contextFileId && !returnValueFileId) {
      return {
        scheduledId: await ctx.scheduler.runAfter(0, handle, {
          workId,
          context,
          result,
        }),
      };
    }
    const scheduledId = await ctx.scheduler.runAfter(
      0,
      internal.complete.runOnComplete,
      {
        fnHandle: handle,
        workId,
        result,
        ...(contextFileId ? { contextFileId } : { context }),
        ...(returnValueFileId ? { returnValueFileId } : {}),
      },
    );
    return {
      scheduledId,
      keptContextFile: contextFileId !== undefined,
      keptReturnValueFile: source.returnValueFileId !== undefined,
    };
  } catch (e) {
    if (spilledFileId) await deleteFile(ctx, spilledFileId);
    throw e;
  }
}

export const complete = internalMutation({
  args: completeArgs,
  handler: completeHandler,
});

/**
 * Runs an onComplete whose context or return value is in file storage, so
 * neither is written into a scheduled function's arguments. It owns the files
 * and deletes them whether or not the callback succeeds.
 */
export const runOnComplete = internalMutation({
  args: {
    fnHandle: v.string(),
    workId: v.id("work"),
    context: v.optional(v.any()),
    contextFileId: v.optional(v.id("_storage")),
    result: vResult,
    returnValueFileId: v.optional(v.id("_storage")),
  },
  returns: v.null(),
  handler: async (ctx, { fnHandle, ...source }) => {
    const globals = await ctx.db.query("globals").unique();
    const console = createLogger(globals?.logLevel);
    try {
      const onCompleteArgs = await readOnCompleteArgs(
        ctx,
        console,
        source,
        () => fileReadBudget(ctx),
      );
      if (onCompleteArgs) {
        await ctx.runMutation(
          fnHandle as FunctionHandle<"mutation", OnCompleteArgs, void>,
          onCompleteArgs,
        );
      } else {
        console.error(
          `[complete] onComplete args for ${source.workId} are too large to read in one transaction, not running it`,
        );
      }
    } catch (e) {
      // Rethrowing would roll back deleting the files below.
      console.error(
        `[complete] error running onComplete for ${source.workId}`,
        e,
      );
    }
    for (const fileId of [source.contextFileId, source.returnValueFileId]) {
      if (fileId) await deleteFile(ctx, fileId);
    }
    return null;
  },
});
