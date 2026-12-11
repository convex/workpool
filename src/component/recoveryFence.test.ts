/**
 * Replays the counterexample TLC finds for spec/Workpool.tla with
 * FenceRecovery = FALSE (spec/released.cfg), against the real handlers.
 *
 * `handleRecovery` in loop.ts builds a `recover` job from a running entry.
 * If the entry's attempt completed with a retry after `getBatch` read the
 * queues, the job must still name the attempt the entry started, so `recover`
 * drops it instead of failing the next attempt.
 */
import type {
  DocumentByName,
  GenericDatabaseReader,
  GenericDataModel,
  SystemDataModel,
} from "convex/server";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { api, internal } from "./_generated/api.js";
import type { Id } from "./_generated/dataModel.js";
import { RECOVERY_THRESHOLD_MS } from "./loop.js";
import { recoveryHandler } from "./recovery.js";
import { setupTest } from "./setup.test.js";
import { SECOND, WORKER_NAME } from "./shared.js";

type Scheduled = DocumentByName<SystemDataModel, "_scheduled_functions">;

describe("recover job built while its attempt completes", () => {
  let t: ReturnType<typeof setupTest>;

  beforeEach(async () => {
    vi.useFakeTimers();
    t = setupTest();
    await t.run(async (ctx) => {
      await ctx.db.insert("globals", { logLevel: "ERROR", maxParallelism: 1 });
    });
  });

  afterEach(() => {
    vi.useRealTimers();
  });

  async function runLoop() {
    const result = await t.query(internal.loop.getBatch, { name: WORKER_NAME });
    if (result.kind === "work") {
      await t.mutation(internal.loop.run, result.batch);
    }
  }

  it("does not fail or cancel the retry", async () => {
    // Attempt 0 of an action starts under scheduled function `firstRun`, and
    // runs for longer than RECOVERY_THRESHOLD_MS.
    const workId = await t.mutation(api.lib.enqueue, {
      fnHandle: "test_handle",
      fnName: "test_fn",
      fnArgs: {},
      fnType: "action",
      runAt: Date.now(),
      retryBehavior: { maxAttempts: 5, initialBackoffMs: 100, base: 2 },
      config: {},
    });
    vi.advanceTimersByTime(SECOND);
    await runLoop();
    const firstRun = await t.run(async (ctx) => {
      const state = await ctx.db.query("internalState").unique();
      expect(state!.running.map((r) => r.workId)).toEqual([workId]);
      return state!.running[0].scheduledId;
    });
    vi.advanceTimersByTime(RECOVERY_THRESHOLD_MS + 10 * SECOND);

    // `getBatch` reads the queues: a recovery pass with no completions yet.
    const batch = await t.query(internal.loop.getBatch, { name: WORKER_NAME });
    if (batch.kind !== "work") throw new Error("expected a recovery batch");
    expect(batch.batch.recovery).toBe(true);
    expect(batch.batch.completions).toEqual([]);

    // The attempt fails and `complete` commits before `run` does. In a
    // `runBatch` of several actions, this item is done while others run on.
    await t.mutation(internal.complete.complete, {
      jobs: [
        {
          workId,
          runResult: { kind: "failed", error: "attempt 0 failed" },
          attempt: 0,
        },
      ],
    });

    // `run` schedules `recover` for the entry. Read the job it built.
    await t.mutation(internal.loop.run, batch.batch);
    const recoverJobs = await t.run(async (ctx) => {
      const scheduled = await ctx.db.system
        .query("_scheduled_functions")
        .collect();
      const recover = scheduled.find((f) => f.name.endsWith("recover"));
      return (recover!.args[0] as Parameters<typeof recoveryHandler>[1]).jobs;
    });
    expect(recoverJobs).toHaveLength(1);
    expect(recoverJobs[0].scheduledId).toBe(firstRun);

    // The next loop iteration handles the completion and queues the retry.
    vi.advanceTimersByTime(10);
    await runLoop();
    const queued = await t.run(async (ctx) => ({
      work: await ctx.db.get("work", workId),
      pendingStart: await ctx.db.query("pendingStart").collect(),
    }));
    expect(queued.work!.attempts).toBe(1);
    expect(queued.pendingStart).toHaveLength(1);

    // `runBatch` then dies (a timeout while another item was still running),
    // and only now does the scheduler get to `recover`.
    await t.run(async (ctx) => {
      ctx.db.system.get = withScheduledState(ctx.db, firstRun, {
        kind: "failed",
        error: "Function execution timed out",
      });
      await recoveryHandler(ctx, { jobs: recoverJobs });
    });
    await runLoop();

    const after = await t.run(async (ctx) => ctx.db.get("work", workId));
    // Attempt 1 has not run, so nothing may record a result for it.
    expect(after!.attempts).toBe(1);
    // No client canceled this work.
    expect(after!.canceled ?? false).toBe(false);
  });
});

/** `ctx.db.system.get`, reporting `state` for the scheduled function `id`. */
function withScheduledState(
  db: GenericDatabaseReader<GenericDataModel>,
  id: Id<"_scheduled_functions">,
  state: Scheduled["state"],
) {
  const get = db.system.get;
  return (async (tableOrId: string, maybeId?: string) => {
    const doc = await (get as (...args: unknown[]) => Promise<unknown>)(
      ...(maybeId === undefined ? [tableOrId] : [tableOrId, maybeId]),
    );
    return (maybeId ?? tableOrId) === id && doc
      ? { ...(doc as Scheduled), state }
      : doc;
  }) as typeof db.system.get;
}
