/**
 * Work whose completion failed waits here, with its slot freed and its
 * onComplete not run. Recovery puts it here instead of retrying it. Run these
 * from the dashboard: retry runs the completion again from the result the
 * scheduler stored, and discard deletes the work without running onComplete.
 */
import { getConvexSize, v } from "convex/values";
import { internalMutation, internalQuery } from "./_generated/server.js";
import type { MutationCtx } from "./_generated/server.js";
import type { Doc, Id } from "./_generated/dataModel.js";
import { type CompleteJob, completeHandler } from "./complete.js";
import { deleteFile, deletePayload } from "./payload.js";
import { createLogger } from "./logging.js";
import { RECOVERY_READ_BUDGET } from "./recovery.js";

/**
 * A page of dead-lettered work, oldest first. Pass `continueCursor` back as
 * `cursor` for the next page. Checking that a result is still available
 * reads the stored completion, which can be large, so once a page has read
 * RECOVERY_READ_BUDGET bytes the rest of it reports `resultAvailable` as
 * undefined.
 */
export const list = internalQuery({
  args: {
    cursor: v.optional(v.union(v.string(), v.null())),
    limit: v.optional(v.number()),
  },
  returns: v.object({
    page: v.array(
      v.object({
        id: v.id("deadLetter"),
        workId: v.id("work"),
        fnName: v.optional(v.string()),
        attempt: v.number(),
        error: v.string(),
        deadLetteredAt: v.number(),
        resultAvailable: v.optional(v.boolean()),
      }),
    ),
    continueCursor: v.string(),
    isDone: v.boolean(),
  }),
  handler: async (ctx, { cursor, limit }) => {
    const { page, continueCursor, isDone } = await ctx.db
      .query("deadLetter")
      .paginate({ cursor: cursor ?? null, numItems: limit ?? 100 });
    let bytes = 0;
    const result = [];
    for (const letter of page) {
      const work = await ctx.db.get("work", letter.workId);
      let resultAvailable: boolean | undefined = false;
      if (bytes >= RECOVERY_READ_BUDGET) {
        resultAvailable = undefined;
      } else if (letter.completionId) {
        const completion = await ctx.db.system.get(
          "_scheduled_functions",
          letter.completionId,
        );
        bytes += completion ? getConvexSize(completion) : 0;
        resultAvailable = !!completion && !!findJob(completion, letter);
      }
      result.push({
        id: letter._id,
        workId: letter.workId,
        fnName: work?.fnName,
        attempt: letter.attempt,
        error: letter.error,
        deadLetteredAt: letter._creationTime,
        resultAvailable,
      });
    }
    return { page: result, continueCursor, isDone };
  },
});

/**
 * Runs the work's completion again, in this transaction: if it fails, the
 * dead letter stays. Its onComplete runs, or the work is retried if its
 * result calls for it. Throws if the scheduler no longer has the result.
 */
export const retry = internalMutation({
  args: { id: v.id("deadLetter") },
  returns: v.null(),
  handler: async (ctx, { id }) => {
    const letter = await ctx.db.get("deadLetter", id);
    if (!letter) {
      throw new Error(`Dead letter ${id} not found`);
    }
    const work = await currentWork(ctx, letter);
    await ctx.db.delete("deadLetter", id);
    if (!work) return null;
    const completion = letter.completionId
      ? await ctx.db.system.get("_scheduled_functions", letter.completionId)
      : null;
    const job = completion && findJob(completion, letter);
    if (!job) {
      throw new Error(
        `The result for work ${work._id} is no longer available; discard it instead`,
      );
    }
    // Recovery's pendingCompletion frees the slot. If the main loop hasn't
    // handled it yet, this completion's pendingCompletion takes its place, so
    // the slot is still freed and completeHandler doesn't skip the job.
    const marker = await pendingCompletionFor(ctx, work._id);
    if (marker) {
      await ctx.db.delete("pendingCompletion", marker._id);
    }
    await completeHandler(ctx, { jobs: [job] });
    // Otherwise the work holds no slot, so the main loop only needs to hear
    // about a retry.
    const pendingCompletion = await pendingCompletionFor(ctx, work._id);
    if (!marker && pendingCompletion && !pendingCompletion.retry) {
      await ctx.db.delete("pendingCompletion", pendingCompletion._id);
    }
    return null;
  },
});

/** Deletes the work without running its onComplete. */
export const discard = internalMutation({
  args: { id: v.id("deadLetter") },
  returns: v.null(),
  handler: async (ctx, { id }) => {
    const letter = await ctx.db.get("deadLetter", id);
    if (!letter) return null;
    await ctx.db.delete("deadLetter", id);
    const work = await currentWork(ctx, letter);
    if (!work) return null;
    const globals = await ctx.db.query("globals").unique();
    await deletePayload(ctx, createLogger(globals?.logLevel), work);
    // Older prototype rows may only have the file ID in scheduled args.
    // New rows retain ownership even after that record expires.
    let returnValueFileId = work.returnValueFileId;
    if (!returnValueFileId && letter.completionId) {
      const completion = await ctx.db.system.get(
        "_scheduled_functions",
        letter.completionId,
      );
      returnValueFileId =
        (completion && findJob(completion, letter)?.returnValueFileId) ||
        undefined;
    }
    if (returnValueFileId) await deleteFile(ctx, returnValueFileId);
    await ctx.db.delete("work", work._id);
    return null;
  },
});

function pendingCompletionFor(ctx: MutationCtx, workId: Id<"work">) {
  return ctx.db
    .query("pendingCompletion")
    .withIndex("workId", (q) => q.eq("workId", workId))
    .unique();
}

/** The dead-lettered work, unless it has since moved on. */
async function currentWork(ctx: MutationCtx, letter: Doc<"deadLetter">) {
  const work = await ctx.db.get("work", letter.workId);
  return work?.attempts === letter.attempt ? work : null;
}

function findJob(
  completion: { args: unknown[] },
  letter: Doc<"deadLetter">,
): CompleteJob | undefined {
  const args = completion.args[0] as { jobs?: CompleteJob[] } | undefined;
  return args?.jobs?.find(
    (j) => j.workId === letter.workId && j.attempt === letter.attempt,
  );
}
