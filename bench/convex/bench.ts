/**
 * End-to-end latency of jobs with large args or return values, one job at a
 * time: the driver action enqueues a job, waits for its onComplete, and
 * records
 *
 *   enqueue: the enqueue mutation's round trip from the driver
 *   start:   enqueue returned -> the job's function started
 *   finish:  the job's function started -> its onComplete ran
 *
 * Bytes read and written come from `npx convex logs --jsonl --success`
 * (see analyze.py).
 */
import { getConvexSize, v } from "convex/values";
import { vOnCompleteArgs, Workpool } from "@convex-dev/workpool";
import { components, internal } from "./_generated/api";
import type { Id } from "./_generated/dataModel";
import {
  action,
  internalAction,
  internalMutation,
  internalQuery,
} from "./_generated/server";

const pool = new Workpool(components.pool, { maxParallelism: 10 });

const vKind = v.union(v.literal("action"), v.literal("mutation"));
const jobArgs = { payload: v.array(v.string()), returnSize: v.number() };

const ALPHABET = new TextEncoder().encode(
  "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/",
);
/** Random base64 characters, so nothing downstream can compress them. */
function randomString(n: number) {
  const bytes = new Uint8Array(n);
  for (let i = 0; i < n; i += 65536) {
    crypto.getRandomValues(bytes.subarray(i, Math.min(n, i + 65536)));
  }
  for (let i = 0; i < n; i++) bytes[i] = ALPHABET[bytes[i] & 63];
  return new TextDecoder().decode(bytes);
}

/** Incompressible strings sized so `wrap(strings)` is exactly `size` bytes. */
function payloadFor(size: number, wrap: (payload: string[]) => unknown) {
  // Each ASCII string element adds its length + 2.
  const base = getConvexSize(wrap([""]) as never);
  const chunk = Math.max(1024, Math.ceil(size / 4000));
  const full = Math.max(0, Math.floor((size - base) / (chunk + 2)));
  const payload: string[] = [];
  for (let i = 0; i < full; i++) payload.push(randomString(chunk));
  const rest = size - base - full * (chunk + 2);
  if (rest < 0) throw new Error(`can't make ${size} bytes`);
  payload.push(randomString(rest));
  const made = getConvexSize(wrap(payload) as never);
  if (made !== size) throw new Error(`made ${made}, not ${size}`);
  return payload;
}

function returnValue(returnSize: number, startedAt: number) {
  if (returnSize === 0) return { startedAt, payload: [] };
  const payload = payloadFor(returnSize, (p) => ({ startedAt, payload: p }));
  return { startedAt, payload };
}

export const workAction = internalAction({
  args: jobArgs,
  handler: async (_ctx, { returnSize }) => returnValue(returnSize, Date.now()),
});

export const workMutation = internalMutation({
  args: jobArgs,
  handler: async (_ctx, { returnSize }) => returnValue(returnSize, Date.now()),
});

export const onComplete = internalMutation({
  args: vOnCompleteArgs(v.object({ jobId: v.id("jobs") })),
  handler: async (ctx, { context, result }) => {
    const completed = Date.now();
    if (result.kind === "success") {
      const value = result.returnValue as { startedAt: number };
      await ctx.db.patch(context.jobId, {
        started: value.startedAt,
        completed,
        returnSize: getConvexSize(result.returnValue),
      });
    } else {
      await ctx.db.patch(context.jobId, {
        completed,
        error: result.kind === "failed" ? result.error : "canceled",
      });
    }
  },
});

export const enqueue = internalMutation({
  args: {
    run: v.string(),
    kind: vKind,
    size: v.number(),
    ...jobArgs,
  },
  handler: async (ctx, { run, kind, size, payload, returnSize }) => {
    const jobId = await ctx.db.insert("jobs", { run, kind, size });
    const options = {
      onComplete: internal.bench.onComplete,
      context: { jobId },
    };
    const fnArgs = { payload, returnSize };
    const workId =
      kind === "action"
        ? await pool.enqueueAction(
            ctx,
            internal.bench.workAction,
            fnArgs,
            options,
          )
        : await pool.enqueueMutation(
            ctx,
            internal.bench.workMutation,
            fnArgs,
            options,
          );
    await ctx.db.patch(jobId, { workId });
    return jobId;
  },
});

export const getJob = internalQuery({
  args: { jobId: v.id("jobs") },
  handler: (ctx, { jobId }) => ctx.db.get(jobId),
});

export const recordEnqueue = internalMutation({
  args: { jobId: v.id("jobs"), t0: v.number(), t1: v.number() },
  handler: (ctx, { jobId, t0, t1 }) => ctx.db.patch(jobId, { t0, t1 }),
});

/** Runs `iterations` jobs one at a time, after one warm-up job. */
export const run = action({
  args: {
    run: v.string(),
    kind: vKind,
    size: v.number(),
    returnSize: v.optional(v.number()),
    iterations: v.number(),
  },
  handler: async (ctx, args) => {
    const returnSize = args.returnSize ?? 0;
    // `size` is the job's whole args object.
    const payload = payloadFor(args.size, (p) => ({
      payload: p,
      returnSize,
    }));
    const startedAt = Date.now();
    const samples = [];
    const errors: string[] = [];
    for (let i = 0; i <= args.iterations && errors.length < 2; i++) {
      const t0 = Date.now();
      let jobId: Id<"jobs">;
      try {
        jobId = await ctx.runMutation(internal.bench.enqueue, {
          run: args.run,
          kind: args.kind,
          size: args.size,
          payload,
          returnSize,
        });
      } catch (e) {
        errors.push(`enqueue: ${String(e).slice(0, 400)}`);
        continue;
      }
      const t1 = Date.now();
      await ctx.runMutation(internal.bench.recordEnqueue, { jobId, t0, t1 });
      let job = null;
      for (let tries = 0; tries < 2400; tries++) {
        job = await ctx.runQuery(internal.bench.getJob, { jobId });
        if (job?.completed) break;
        await new Promise((r) => setTimeout(r, 25));
      }
      if (!job?.completed || job.started === undefined) {
        errors.push(`job: ${job?.error ?? "didn't complete in 60s"}`);
        continue;
      }
      if (i === 0) continue; // warm-up
      samples.push({
        enqueueMs: t1 - t0,
        startMs: job.started - t1,
        finishMs: job.completed - job.started,
        returnSize: job.returnSize,
      });
    }
    return {
      run: args.run,
      kind: args.kind,
      size: args.size,
      returnSize,
      startedAt,
      endedAt: Date.now(),
      samples,
      errors,
    };
  },
});
