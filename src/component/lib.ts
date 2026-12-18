import { type ObjectType, v, getConvexSize } from "convex/values";
import type { WithoutSystemFields } from "convex/server";
import { api } from "./_generated/api.js";
import { type Doc, type Id } from "./_generated/dataModel.js";
import {
  mutation,
  type MutationCtx,
  query,
  type QueryCtx,
} from "./_generated/server.js";
import { kickMainLoop } from "./kick.js";
import {
  createLogger,
  type Logger,
  type LogLevel,
  logLevel,
} from "./logging.js";
import {
  boundScheduledTime,
  vConfig,
  fnType,
  vOnCompleteFnContext,
  retryBehavior,
  status as statusValidator,
  MINUTE,
  toTimestamp,
} from "./shared.js";
import { recordEnqueued } from "./stats.js";
import { getOrUpdateGlobals } from "./config.js";
import { findPendingStart } from "./pendingStart.js";

const INLINE_METADATA_THRESHOLD = 8_000; // 8KB threshold
const MAX_DOC_SIZE = 1_000_000; // Some buffer for 1MiB actual limit
const PAYLOAD_DOC_OVERHEAD = 78; // Size of { args: null, context: null }

const itemArgs = {
  fnHandle: v.string(),
  fnName: v.string(),
  fnArgs: v.any(),
  fnType,
  runAt: v.number(),
  // TODO: annotation?
  onComplete: v.optional(vOnCompleteFnContext),
  retryBehavior: v.optional(retryBehavior),
};
const enqueueArgs = {
  ...itemArgs,
  config: vConfig.partial(),
};
export const enqueue = mutation({
  args: enqueueArgs,
  returns: v.id("work"),
  handler: async (ctx, { config, ...itemArgs }) => {
    const globals = await getOrUpdateGlobals(ctx, config);
    const console = createLogger(globals.logLevel);
    await kickMainLoop(ctx, "enqueue");
    return await enqueueHandler(ctx, console, itemArgs);
  },
});
/** Exported for tests, so they enqueue exactly what the public API writes. */
export async function enqueueHandler(
  ctx: MutationCtx,
  console: Logger,
  item: ObjectType<typeof itemArgs>,
) {
  const created = await createWork(ctx, console, item);
  await insertPendingStarts(ctx, [created]);
  return created.workId;
}

/** Create the work document (and any payload), but not its queue entry. */
async function createWork(
  ctx: MutationCtx,
  console: Logger,
  { runAt, ...workArgs }: ObjectType<typeof itemArgs>,
) {
  runAt = boundScheduledTime(runAt, console);

  const fnArgsSize = getConvexSize(workArgs.fnArgs);
  if (fnArgsSize > MAX_DOC_SIZE) {
    throw new Error(
      `Function arguments for function ${workArgs.fnName} too large: ${fnArgsSize} bytes (max: ${MAX_DOC_SIZE} bytes)`,
    );
  }

  let contextSize = 0;
  const context = workArgs.onComplete?.context;
  if (context !== undefined) {
    contextSize = getConvexSize(context);
    if (contextSize > MAX_DOC_SIZE) {
      throw new Error(
        `OnComplete context for function ${workArgs.fnName} too large: ${contextSize} bytes (max: ${MAX_DOC_SIZE} bytes)`,
      );
    }
  }

  const workItem: WithoutSystemFields<Doc<"work">> = {
    ...workArgs,
    attempts: 0,
  };

  if (fnArgsSize >= INLINE_METADATA_THRESHOLD) {
    // Args are large, store separately
    const payloadDoc: { args: Record<string, any>; context?: unknown } = {
      args: workArgs.fnArgs,
    };
    workItem.payloadSize = fnArgsSize + PAYLOAD_DOC_OVERHEAD;
    delete workItem.fnArgs;
    if (contextSize >= INLINE_METADATA_THRESHOLD) {
      // Context is also too big to inline
      payloadDoc.context = context;
      workItem.payloadSize += contextSize;
      delete workItem.onComplete!.context;
    }
    workItem.payloadId = await ctx.db.insert("payload", payloadDoc);
  } else if (fnArgsSize + contextSize >= INLINE_METADATA_THRESHOLD) {
    // Args are small enough, but combined with context it's too big.
    // Store just context in this case.
    workItem.payloadId = await ctx.db.insert("payload", { context });
    delete workItem.onComplete!.context;
    workItem.payloadSize = contextSize + PAYLOAD_DOC_OVERHEAD;
  }

  // Store the work item
  const workId = await ctx.db.insert("work", workItem);
  recordEnqueued(console, { workId, fnName: workArgs.fnName, runAt });
  return { workId, runAt };
}

// Bound document size while packing batch enqueues.
const MAX_PACKED = 256;

/**
 * Pack work sharing an ordering key. Immediate work uses the commit timestamp;
 * scheduled work uses its start time, which is ahead of the snapshot.
 * Near-term starts also carry scanTs so the sweep can find enqueues that commit
 * behind the cursor.
 */
async function insertPendingStarts(
  ctx: MutationCtx,
  entries: { workId: Id<"work">; runAt: number }[],
) {
  const now = Date.now();
  const groups = new Map<bigint | "now", Id<"work">[]>();
  for (const { workId, runAt } of entries) {
    const key = runAt > now ? toTimestamp(runAt) : "now";
    const group = groups.get(key);
    if (group) group.push(workId);
    else groups.set(key, [workId]);
  }
  // Beyond this, a start time provably can't commit behind the loop's cursor
  // (no commit takes five minutes), so the sweep needn't watch it.
  const scanCutoff = toTimestamp(now + 5 * MINUTE);
  await Promise.all(
    [...groups].map(async ([key, workIds]) => {
      // Append to this transaction's existing document for the key, if any.
      const existing =
        key === "now"
          ? await ctx.db
              .query("pendingStart")
              .withIndex("segment", (q) =>
                q.eq("segment", ctx.db.vars.commitTs),
              )
              .order("desc")
              .first()
          : await ctx.db
              .query("pendingStart")
              .withIndex("scanTs", (q) =>
                q.eq("scanTs", ctx.db.vars.commitTs).eq("segment", key),
              )
              .order("desc")
              .first();
      const writes: Promise<unknown>[] = [];
      let remaining = workIds;
      if (existing) {
        const members = existing.workIds ?? [];
        const filling = remaining.slice(0, MAX_PACKED - members.length);
        if (filling.length > 0) {
          writes.push(
            ctx.db.patch("pendingStart", existing._id, {
              workIds: [...members, ...filling],
            }),
            ...filling.map((workId) =>
              ctx.db.patch("work", workId, { pendingStartId: existing._id }),
            ),
          );
          remaining = remaining.slice(filling.length);
        }
      }
      for (let i = 0; i < remaining.length; i += MAX_PACKED) {
        const chunk = remaining.slice(i, i + MAX_PACKED);
        writes.push(
          ctx.db
            .insert("pendingStart", {
              workIds: chunk,
              segment: key === "now" ? ctx.db.vars.commitTs : key,
              ...(key !== "now" && key <= scanCutoff
                ? { scanTs: ctx.db.vars.commitTs }
                : {}),
            })
            .then((pendingStartId) =>
              Promise.all(
                chunk.map((workId) =>
                  ctx.db.patch("work", workId, { pendingStartId }),
                ),
              ),
            ),
        );
      }
      await Promise.all(writes);
    }),
  );
}

export const enqueueBatch = mutation({
  args: {
    items: v.array(v.object(itemArgs)),
    config: vConfig.partial(),
  },
  returns: v.array(v.id("work")),
  handler: async (ctx, { config, items }) => {
    const globals = await getOrUpdateGlobals(ctx, config);
    const console = createLogger(globals.logLevel);
    await kickMainLoop(ctx, "enqueue");
    const created = await Promise.all(
      items.map((item) => createWork(ctx, console, item)),
    );
    await insertPendingStarts(ctx, created);
    return created.map((c) => c.workId);
  },
});

export const cancel = mutation({
  args: {
    id: v.id("work"),
    logLevel: v.optional(logLevel),
  },
  handler: async (ctx, { id, logLevel }) => {
    const globals = await getOrUpdateGlobals(ctx, { logLevel });
    const shouldCancel = await shouldCancelWorkItem(ctx, id, globals.logLevel);
    if (shouldCancel) {
      await kickMainLoop(ctx, "cancel");
      await ctx.db.insert("pendingCancelation", {
        workId: id,
        segment: ctx.db.vars.commitTs,
      });
    }
  },
});

const PAGE_SIZE = 64;
export const cancelAll = mutation({
  args: {
    logLevel: v.optional(logLevel),
    before: v.optional(v.number()),
    limit: v.optional(v.number()),
  },
  handler: async (ctx, { logLevel, before, limit }) => {
    const beforeTime = before ?? Date.now();
    const pageSize = limit ?? PAGE_SIZE;
    const pageOfWork = await ctx.db
      .query("work")
      .withIndex("by_creation_time", (q) => q.lte("_creationTime", beforeTime))
      .order("desc")
      .take(pageSize);
    const globals = await getOrUpdateGlobals(ctx, { logLevel });
    const shouldCancel = await Promise.all(
      pageOfWork.map(async ({ _id }) =>
        shouldCancelWorkItem(ctx, _id, globals.logLevel),
      ),
    );
    if (shouldCancel.some((c) => c)) {
      await kickMainLoop(ctx, "cancel");
    }
    await Promise.all(
      pageOfWork.map(({ _id }, index) => {
        if (shouldCancel[index]) {
          return ctx.db.insert("pendingCancelation", {
            workId: _id,
            segment: ctx.db.vars.commitTs,
          });
        }
      }),
    );
    if (pageOfWork.length === pageSize) {
      await ctx.scheduler.runAfter(0, api.lib.cancelAll, {
        logLevel,
        before: pageOfWork[pageOfWork.length - 1]._creationTime,
        limit: pageSize,
      });
    }
  },
});

export const status = query({
  args: { id: v.id("work") },
  returns: statusValidator,
  handler: statusHandler,
});
async function statusHandler(ctx: QueryCtx, { id }: { id: Id<"work"> }) {
  const work = await ctx.db.get("work", id);
  if (!work) {
    return { state: "finished" } as const;
  }
  const deadLetter = await ctx.db
    .query("deadLetter")
    .withIndex("workId", (q) => q.eq("workId", id).eq("attempt", work.attempts))
    .first();
  if (deadLetter) {
    // It no longer holds a slot or runs, and stays until it's retried or
    // discarded by hand (see deadLetter.ts).
    return { state: "finished" } as const;
  }
  if (work.pendingStartId === undefined) {
    // During migration, legacy work without a queue pointer reports pending,
    // even if already running. This temporary approximation lasts until the
    // work is upgraded, retried, or finished.
    return { state: "pending", previousAttempts: work.attempts } as const;
  }
  if (await findPendingStart(ctx, work)) {
    return { state: "pending", previousAttempts: work.attempts } as const;
  }
  const pendingCompletion = await ctx.db
    .query("pendingCompletion")
    .withIndex("workId", (q) => q.eq("workId", id))
    .unique();
  if (pendingCompletion?.retry) {
    return { state: "pending", previousAttempts: work.attempts } as const;
  }
  // Assume it's in progress. It could be pending cancelation
  return { state: "running", previousAttempts: work.attempts } as const;
}

export const statusBatch = query({
  args: { ids: v.array(v.id("work")) },
  returns: v.array(statusValidator),
  handler: async (ctx, { ids }) => {
    return await Promise.all(
      ids.map(async (id) => await statusHandler(ctx, { id })),
    );
  },
});

async function shouldCancelWorkItem(
  ctx: MutationCtx,
  workId: Id<"work">,
  logLevel: LogLevel,
) {
  const console = createLogger(logLevel);
  // No-op if the work doesn't exist or has completed.
  const work = await ctx.db.get("work", workId);
  if (!work) {
    console.warn(`[cancel] work ${workId} doesn't exist`);
    return false;
  }
  const pendingCancelation = await ctx.db
    .query("pendingCancelation")
    .withIndex("workId", (q) => q.eq("workId", workId))
    .unique();
  if (pendingCancelation) {
    console.warn(`[cancel] work ${workId} has already been canceled`);
    return false;
  }
  return true;
}

// eslint-disable-next-line @typescript-eslint/no-unused-vars
const console = "THIS IS A REMINDER TO USE createLogger";
