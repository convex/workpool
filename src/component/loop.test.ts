import type { WithoutSystemFields } from "convex/server";
import {
  afterEach,
  assert,
  beforeEach,
  describe,
  expect,
  it,
  vi,
} from "vitest";
import { api, components, internal } from "./_generated/api.js";
import type { Doc, Id } from "./_generated/dataModel.js";
import {
  RECOVERY_PERIOD_NS,
  SATURATED_STATUS_COOLDOWN,
  STATUS_COOLDOWN,
} from "./loop.js";
import { enqueueHandler } from "./lib.js";
import { createLogger } from "./logging.js";
import { setupTest } from "./setup.test.js";
import {
  DEFAULT_MAX_PARALLELISM,
  fromSegment,
  fromTimestamp,
  boundDelay,
  MAX_DELAY_MS,
  toSegment,
  toTimestamp,
  WORKER_NAME,
  YEAR,
} from "./shared.js";

const SECOND = 1000;
const MINUTE = 60 * SECOND;

/**
 * Drive getBatch and run in separate transactions, allowing snapshot changes. Observe
 * public status, queue contents, and running jobs; simulate completions through
 * the production completion handler. batch-worker tests cover loop liveness.
 * Move time with setSystemTime so scheduled dummy workers never execute.
 */
describe("loop", () => {
  let t: ReturnType<typeof setupTest>;

  beforeEach(async () => {
    vi.useFakeTimers();
    t = setupTest();
    await t.run(async (ctx) => {
      await ctx.db.insert("globals", {
        logLevel: "WARN",
        maxParallelism: DEFAULT_MAX_PARALLELISM,
      });
    });
  });
  afterEach(() => {
    vi.useRealTimers();
  });

  // ── helpers ──────────────────────────────────────────────────────────

  /** Seed an empty internalState singleton. */
  async function initialize(opts: { maxParallelism?: number } = {}) {
    if (opts.maxParallelism !== undefined) {
      await t.run(async (ctx) => {
        const g = await ctx.db.query("globals").unique();
        assert(g);
        await ctx.db.patch("globals", g._id, {
          maxParallelism: opts.maxParallelism!,
        });
      });
    }
    await t.run(async (ctx) => {
      await ctx.db.insert("internalState", {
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
          lastReportTs: Date.now(),
        },
        running: [],
      });
    });
  }

  /**
   * Enqueue work through the real `enqueueHandler`, so what the tests write
   * can't drift from what the public API writes. `runAt` holds the work until
   * then; the default runs it as soon as the loop sees it. `segment` instead
   * writes a raw entry pinned to that ordering value, e.g. to give several
   * entries the same one the way a single batch enqueue does.
   */
  async function enqueueWork(
    overrides: Partial<WithoutSystemFields<Doc<"work">>> = {},
    { runAt, segment }: { runAt?: number; segment?: bigint } = {},
  ): Promise<Id<"work">> {
    return t.run(async (ctx) => {
      const workId = await enqueueHandler(ctx, createLogger("WARN"), {
        fnType: "action",
        fnHandle: "test_handle",
        fnName: "test_handle",
        fnArgs: {},
        runAt: runAt ?? Date.now(),
        ...overrides,
      });
      if (segment !== undefined) {
        // Pin the ordering value, e.g. to simulate a shared commit stamp.
        const work = (await ctx.db.get("work", workId))!;
        await ctx.db.patch("pendingStart", work.pendingStartId!, { segment });
      }
      return workId;
    });
  }

  /** Run the query and mutation at potentially different snapshots. */
  async function runLoop() {
    const result = await t.query(internal.loop.getBatch, {
      name: WORKER_NAME,
    });
    if (result.kind === "work") {
      await t.mutation(internal.loop.run, result.batch);
    }
    return result;
  }

  /** Pretend a worker finished a job by inserting pendingCompletion. */
  async function simulateCompletion(
    workId: Id<"work">,
    result:
      | { kind: "success"; returnValue: unknown }
      | { kind: "failed"; error: string }
      | { kind: "canceled" },
    attempt = 0,
  ) {
    await t.mutation(internal.complete.complete, {
      jobs: [{ workId, runResult: result, attempt }],
    });
  }

  /** Snapshot of everything an outside observer might check. */
  async function observe() {
    return t.run(async (ctx) => {
      const state = await ctx.db.query("internalState").unique();
      const pendingStart = await ctx.db.query("pendingStart").collect();
      const pendingCompletion = await ctx.db
        .query("pendingCompletion")
        .collect();
      const pendingCancelation = await ctx.db
        .query("pendingCancelation")
        .collect();
      return {
        running: state?.running ?? [],
        segmentCursors: state?.segmentCursors,
        lastRecovery: state?.lastRecovery ?? 0n,
        pendingStart,
        pendingCompletion,
        pendingCancelation,
      };
    });
  }

  async function statusOf(workId: Id<"work">) {
    return t.query(api.lib.status, { id: workId });
  }

  async function getWorkBatch() {
    const result = await t.query(internal.loop.getBatch, {
      name: WORKER_NAME,
    });
    assert(result.kind === "work");
    return result.batch;
  }

  describe("writes between the query and mutation", () => {
    it("bounds the incoming cursor by the query snapshot", async () => {
      await initialize();
      const runAt = Date.now() + SECOND;
      const workId = await enqueueWork({}, { runAt });
      await runLoop(); // Verify the enqueue's scanTs before the work is due.
      vi.setSystemTime(runAt);
      const batch = await getWorkBatch();
      expect(batch.starts.map((s) => s.workId)).toEqual([workId]);
      expect(batch.snapshotTs).toBeLessThan(toTimestamp(runAt));

      // A commit after the query advances the mutation's snapshot past runAt.
      vi.setSystemTime(runAt + 1);
      const laterId = await enqueueWork();
      expect(
        await t.query(async (ctx) => ctx.meta.getSnapshotTs()),
      ).toBeGreaterThan(toTimestamp(runAt));
      await t.mutation(internal.loop.run, batch);

      expect((await observe()).segmentCursors!.incoming).toBe(batch.snapshotTs);
      await runLoop();
      expect((await observe()).running.map((r) => r.workId)).toEqual([
        workId,
        laterId,
      ]);
    });

    it("does not retry or cancel work deleted after its events were selected", async () => {
      await initialize();
      const retryId = await enqueueWork({
        retryBehavior: { maxAttempts: 3, initialBackoffMs: 100, base: 2 },
      });
      await runLoop();
      await simulateCompletion(retryId, { kind: "failed", error: "boom" });
      const canceledId = await enqueueWork();
      await t.mutation(api.lib.cancel, { id: canceledId });
      const batch = await getWorkBatch();
      expect(batch.completions).toHaveLength(1);
      expect(batch.cancelations).toHaveLength(1);

      await t.run(async (ctx) => {
        await ctx.db.delete("work", retryId);
        await ctx.db.delete("work", canceledId);
      });
      await t.mutation(internal.loop.run, batch);

      const o = await observe();
      expect(o.pendingCompletion).toHaveLength(0);
      expect(o.pendingCancelation).toHaveLength(0);
      // The canceled work's start was selected too, and dropped once its work
      // was found missing.
      expect(o.pendingStart).toHaveLength(0);
      // Consume the events and retire the completed attempt, without retrying
      // missing work or scheduling a cancellation callback for it.
      expect(o.running).toHaveLength(0);
      const report = await t.query(
        async (ctx) => (await ctx.db.query("internalState").unique())!.report,
      );
      expect(report.completed).toBe(1);
      expect(report.retries).toBe(0);
      expect(report.canceled).toBe(0);
    });

    it("tolerates cleanup deleting a selected start", async () => {
      await initialize();
      await enqueueWork();
      const batch = await getWorkBatch();
      await t.mutation(internal.danger.clearPending, {
        before: Date.now() + MINUTE,
      });
      await t.mutation(internal.loop.run, batch);
      const o = await observe();
      expect(o.pendingStart).toHaveLength(0);
      expect(o.running).toHaveLength(0);
    });

    it("does not start work that finished after the query", async () => {
      await initialize();
      const workId = await enqueueWork();
      const batch = await getWorkBatch();
      await simulateCompletion(workId, { kind: "success", returnValue: null });
      await t.mutation(internal.loop.run, batch);
      const o = await observe();
      expect(o.pendingStart).toHaveLength(0);
      expect(o.running).toHaveLength(0);
      expect(await statusOf(workId)).toMatchObject({ state: "finished" });
    });

    it("honors a cancellation inserted after the query selected a start", async () => {
      await initialize();
      const workId = await enqueueWork();
      const batch = await getWorkBatch();
      expect(batch.cancelations).toHaveLength(0);
      await t.mutation(api.lib.cancel, { id: workId });
      await t.mutation(internal.loop.run, batch);

      const o = await observe();
      expect(o.pendingStart).toHaveLength(0);
      // Its canceled completion holds the slot the start would have used.
      expect(o.running.map((r) => r.workId)).toEqual([workId]);
      expect(await t.query((ctx) => ctx.db.get("work", workId))).toMatchObject({
        canceled: true,
      });
      await runLoop(); // Consuming the request must not complete it twice.
      expect(
        await t.query(
          async (ctx) =>
            (await ctx.db.query("internalState").unique())!.report.canceled,
        ),
      ).toBe(1);
    });

    it("does not retry work canceled after the query selected its completion", async () => {
      await initialize();
      const workId = await enqueueWork({
        retryBehavior: { maxAttempts: 3, initialBackoffMs: 0, base: 2 },
      });
      await runLoop();
      await simulateCompletion(workId, { kind: "failed", error: "boom" });
      const batch = await getWorkBatch();
      await t.mutation(api.lib.cancel, { id: workId });
      await t.mutation(internal.loop.run, batch);
      let o = await observe();
      // Not retried: queued to be completed as canceled, holding a slot.
      expect(o.pendingStart.map((p) => p.workId)).toEqual([workId]);
      expect(o.running).toHaveLength(0);
      await runLoop();
      o = await observe();
      expect(o.pendingStart).toHaveLength(0);
      expect(o.running.map((r) => r.workId)).toEqual([workId]);
      expect(await t.query((ctx) => ctx.db.get("work", workId))).toMatchObject({
        attempts: 1,
      });
    });
  });

  // ────────────────────────────────────────────────────────────────────
  // Forward progress: work moves through the pipeline
  // ────────────────────────────────────────────────────────────────────

  describe("forward progress", () => {
    it("starts a pending work item when the loop runs", async () => {
      await initialize();
      const workId = await enqueueWork();

      await runLoop();

      const o = await observe();
      expect(o.pendingStart).toHaveLength(0);
      expect(o.running.map((r) => r.workId)).toEqual([workId]);
      expect(await statusOf(workId)).toMatchObject({ state: "running" });
    });

    it("records the queue entry on older work when starting it", async () => {
      await initialize();
      const workId = await enqueueWork();
      const [pending] = (await observe()).pendingStart;

      await runLoop();

      const work = await t.run((ctx) => ctx.db.get("work", workId));
      expect(work?.pendingStartId).toBe(pending._id);
    });

    it("removes work from running once a successful completion is processed", async () => {
      await initialize();
      const workId = await enqueueWork();
      await runLoop();

      await simulateCompletion(
        workId,
        { kind: "success", returnValue: null },
        0,
      );
      await runLoop();

      const o = await observe();
      expect(o.running).toHaveLength(0);
      expect(o.pendingCompletion).toHaveLength(0);
      // Work doc deleted → status reports "finished".
      expect(await statusOf(workId)).toMatchObject({ state: "finished" });
    });

    it("treats a final failure (no retry policy) as terminal", async () => {
      await initialize();
      const workId = await enqueueWork();
      await runLoop();

      await simulateCompletion(workId, { kind: "failed", error: "boom" }, 0);
      await runLoop();

      const o = await observe();
      expect(o.running).toHaveLength(0);
      expect(await statusOf(workId)).toMatchObject({ state: "finished" });
    });

    it("processes multiple work items concurrently within capacity", async () => {
      await initialize({ maxParallelism: 5 });
      const ids = [];
      for (let i = 0; i < 3; i++) ids.push(await enqueueWork());

      await runLoop();

      const o = await observe();
      expect(o.running).toHaveLength(3);
      expect(new Set(o.running.map((r) => r.workId))).toEqual(new Set(ids));
    });

    it("starts action and query work through one batch action wrapper", async () => {
      await initialize({ maxParallelism: 5 });
      const actionId = await enqueueWork({ fnType: "action" });
      const queryId = await enqueueWork({ fnType: "query" });
      const mutationId = await enqueueWork({ fnType: "mutation" });

      await runLoop();

      const o = await observe();
      const actionRunning = o.running.find((r) => r.workId === actionId);
      const queryRunning = o.running.find((r) => r.workId === queryId);
      const mutationRunning = o.running.find((r) => r.workId === mutationId);
      assert(actionRunning);
      assert(queryRunning);
      assert(mutationRunning);
      expect(actionRunning.scheduledId).toBe(queryRunning.scheduledId);
      expect(mutationRunning.scheduledId).not.toBe(actionRunning.scheduledId);
    });

    it("chunks action and query starts into batches of 32", async () => {
      await initialize({ maxParallelism: 64 });
      for (let i = 0; i < 33; i++) {
        await enqueueWork({ fnType: i % 2 === 0 ? "action" : "query" });
      }

      await runLoop();

      const o = await observe();
      expect(o.running).toHaveLength(33);
      const countsByScheduledId = new Map<string, number>();
      for (const { scheduledId } of o.running) {
        countsByScheduledId.set(
          scheduledId,
          (countsByScheduledId.get(scheduledId) ?? 0) + 1,
        );
      }
      expect([...countsByScheduledId.values()].sort((a, b) => a - b)).toEqual([
        1, 32,
      ]);
    });
  });

  // ────────────────────────────────────────────────────────────────────
  // Capacity: maxParallelism is respected
  // ────────────────────────────────────────────────────────────────────

  describe("capacity", () => {
    it.each(["duplicate", "non-running"] as const)(
      "does not reserve a start slot for a %s completion",
      async (extraCompletion) => {
        await initialize({ maxParallelism: 2 });
        const finished = await enqueueWork();
        const stillRunning = await enqueueWork();
        await runLoop();
        await simulateCompletion(finished, {
          kind: "success",
          returnValue: null,
        });
        await t.run(async (ctx) => {
          const workId =
            extraCompletion === "duplicate"
              ? finished
              : await ctx.db.insert("work", {
                  fnType: "action",
                  fnHandle: "test_handle",
                  fnName: "test_handle",
                  fnArgs: {},
                  attempts: 0,
                });
          await ctx.db.insert("pendingCompletion", {
            workId,
            runResult: { kind: "success", returnValue: null },
            retry: false,
            segment: ctx.db.vars.commitTs,
          });
        });
        const next = await enqueueWork();
        const overflow = await enqueueWork();

        const result = await runLoop();
        assert(result.kind === "work");
        expect(result.batch.completions).toHaveLength(2);
        expect([
          ...result.batch.sweepStarts,
          ...result.batch.starts,
        ]).toHaveLength(1);
        expect((await observe()).running.map((r) => r.workId)).toEqual([
          stillRunning,
          next,
        ]);
        expect(await statusOf(overflow)).toMatchObject({ state: "pending" });

        await simulateCompletion(stillRunning, {
          kind: "success",
          returnValue: null,
        });
        await runLoop();
        expect((await observe()).running.map((r) => r.workId)).toEqual([
          next,
          overflow,
        ]);
      },
    );

    it("never starts more than maxParallelism in one iteration", async () => {
      await initialize({ maxParallelism: 3 });
      for (let i = 0; i < 7; i++) await enqueueWork();

      await runLoop();

      const o = await observe();
      expect(o.running).toHaveLength(3);
      expect(o.pendingStart).toHaveLength(7 - 3);
    });

    it("picks up overflow on subsequent iterations as slots free", async () => {
      await initialize({ maxParallelism: 2 });
      const ids = [];
      for (let i = 0; i < 4; i++) ids.push(await enqueueWork());

      await runLoop();
      let o = await observe();
      expect(o.running).toHaveLength(2);
      expect(o.pendingStart).toHaveLength(2);

      // Complete one running job; another should take its place.
      const finished = o.running[0].workId;
      await simulateCompletion(
        finished,
        { kind: "success", returnValue: null },
        0,
      );
      await runLoop();

      o = await observe();
      expect(o.running).toHaveLength(2);
      expect(o.pendingStart).toHaveLength(1);
      // The completed one is gone.
      expect(o.running.map((r) => r.workId)).not.toContain(finished);
    });

    it("doesn't drop work that shares a commit timestamp with the cursor", async () => {
      // A batch enqueue commits every row at the same commit timestamp, so the
      // cursor lands in the middle of a group whenever capacity cuts one short.
      await initialize({ maxParallelism: 2 });
      const sharedTimestamp = toTimestamp(Date.now());
      const ids = [];
      for (let i = 0; i < 4; i++) {
        ids.push(await enqueueWork({}, { segment: sharedTimestamp }));
      }

      const started: Id<"work">[] = [];
      for (let i = 0; i < 4; i++) {
        await runLoop();
        const o = await observe();
        expect(o.segmentCursors!.incoming).toBe(sharedTimestamp);
        for (const r of o.running) {
          if (!started.includes(r.workId)) started.push(r.workId);
        }
        for (const r of o.running) {
          await simulateCompletion(
            r.workId,
            { kind: "success", returnValue: null },
            0,
          );
        }
      }
      await runLoop();

      // All four ran even though the cursor sat on their shared timestamp.
      expect(new Set(started)).toEqual(new Set(ids));
      expect((await observe()).pendingStart).toHaveLength(0);
    });
  });

  // ────────────────────────────────────────────────────────────────────
  // Entries written before commit-timestamp ordering
  // ────────────────────────────────────────────────────────────────────

  describe("upgrade from segment ordering", () => {
    /** A pendingStart as an older version wrote it: a 100ms bucket, no runAt. */
    async function enqueueLegacyWork(runAt: number): Promise<Id<"work">> {
      return t.run(async (ctx) => {
        const workId = await ctx.db.insert("work", {
          fnType: "action",
          fnHandle: "test_handle",
          fnName: "test_handle",
          fnArgs: {},
          attempts: 0,
        });
        await ctx.db.insert("pendingStart", {
          workId,
          // max(toSegment(runAt), now), as `enqueue` used to compute it.
          segment: toSegment(Math.max(runAt, Date.now())),
        });
        const state = await ctx.db.query("internalState").unique();
        if (state) {
          await ctx.db.patch("internalState", state._id, {
            segmentCursors: { ...state.segmentCursors, sweep: undefined },
          });
        }
        return workId;
      });
    }

    it("tolerates cleanup deleting a selected legacy start", async () => {
      await initialize();
      await enqueueLegacyWork(Date.now());
      const batch = await getWorkBatch();
      expect(batch.upgrade?.starts).toHaveLength(1);
      await t.mutation(internal.danger.clearPending, {
        before: Date.now() + MINUTE,
      });
      await t.mutation(internal.loop.run, batch);
      const o = await observe();
      expect(o.pendingStart).toHaveLength(0);
      expect(o.segmentCursors!.sweep).toBe(0n);
    });

    it("removes a legacy start if its work finished after the query", async () => {
      await initialize();
      const workId = await enqueueLegacyWork(Date.now());
      const batch = await getWorkBatch();
      await simulateCompletion(workId, {
        kind: "success",
        returnValue: null,
      });
      await t.mutation(internal.loop.run, batch);
      expect((await observe()).pendingStart).toHaveLength(0);
      expect(await statusOf(workId)).toMatchObject({ state: "finished" });
    });

    it("recovers legacy entries below all three persisted cursors", async () => {
      await initialize();
      const completedId = await enqueueWork();
      await runLoop();
      await simulateCompletion(completedId, {
        kind: "success",
        returnValue: null,
      });
      const readyId = await enqueueLegacyWork(Date.now());
      const canceledId = await enqueueLegacyWork(Date.now());
      const runAt = Date.now() + 100 * SECOND;
      const futureId = await enqueueLegacyWork(runAt);
      await t.run(async (ctx) => {
        const state = (await ctx.db.query("internalState").unique())!;
        const cursor = toSegment(runAt + SECOND);
        await ctx.db.patch("internalState", state._id, {
          segmentCursors: {
            incoming: cursor,
            completion: cursor,
            cancelation: cursor,
          },
        });
        const completion = (await ctx.db.query("pendingCompletion").unique())!;
        await ctx.db.patch("pendingCompletion", completion._id, {
          segment: toSegment(Date.now()),
        });
        await ctx.db.insert("pendingCancelation", {
          workId: canceledId,
          segment: toSegment(Date.now()),
        });
      });

      await runLoop();
      await runLoop();
      const o = await observe();
      // The canceled entry holds a slot for its canceled completion.
      expect(o.running.map((r) => r.workId).sort()).toEqual(
        [readyId, canceledId].sort(),
      );
      expect(o.pendingCompletion).toHaveLength(0);
      expect(o.pendingCancelation).toHaveLength(0);
      expect(o.pendingStart).toHaveLength(1);
      expect(o.pendingStart[0].workId).toBe(futureId);
      expect(o.pendingStart[0].segment).toBe(
        toTimestamp(fromSegment(toSegment(runAt))),
      );
      expect(o.segmentCursors!.sweep).toBeDefined();
    });

    it.each([true, false])(
      "upgrades multiple batches while paused (existing state: %s)",
      async (existingState) => {
        await initialize({ maxParallelism: 0 });
        await t.run(async (ctx) => {
          const state = (await ctx.db.query("internalState").unique())!;
          if (existingState) {
            await ctx.db.patch("internalState", state._id, {
              segmentCursors: {
                incoming: toSegment(Date.now()),
                completion: 0n,
                cancelation: 0n,
              },
            });
          } else {
            await ctx.db.delete("internalState", state._id);
          }
        });
        const ids: Id<"work">[] = [];
        for (let i = 0; i < 70; i++)
          ids.push(await enqueueLegacyWork(Date.now() + 60_000));
        await runLoop();
        expect((await observe()).segmentCursors!.sweep).toBeUndefined();
        await runLoop();
        const o = await observe();
        expect(o.segmentCursors!.sweep).toBe(0n);
        expect(o.pendingStart).toHaveLength(70);
        expect(o.running).toHaveLength(0);
        await t.run(async (ctx) => {
          for (const id of ids) {
            const work = (await ctx.db.get("work", id))!;
            expect(work.pendingStartId).toBeDefined();
            expect(
              await ctx.db.get("pendingStart", work.pendingStartId!),
            ).not.toBeNull();
          }
        });
        expect((await runLoop()).kind).toBe("idle");
      },
    );

    it("preserves the time ordering of overdue legacy work", async () => {
      await initialize({ maxParallelism: 1 });
      const now = Date.now();
      const newer = await enqueueLegacyWork(now + 2 * SECOND);
      const older = await enqueueLegacyWork(now + SECOND);
      vi.setSystemTime(now + 3 * SECOND);
      // Advance the snapshot past both scheduled times.
      await t.run(async () => null);

      await runLoop(); // upgrade
      await runLoop();

      let o = await observe();
      expect(o.running.map((r) => r.workId)).toEqual([older]);
      expect(o.pendingStart).toHaveLength(1);
      expect(o.pendingStart[0].segment).toBe(
        toTimestamp(fromSegment(toSegment(now + 2 * SECOND))),
      );

      await simulateCompletion(older, { kind: "success", returnValue: null });
      await runLoop();
      o = await observe();
      expect(o.running.map((r) => r.workId)).toEqual([newer]);
      expect(o.pendingStart).toHaveLength(0);
    });

    it("starts work that was already due", async () => {
      await initialize();
      const workId = await enqueueLegacyWork(Date.now());

      await runLoop(); // upgrade
      await runLoop();

      const o = await observe();
      expect(o.pendingStart).toHaveLength(0);
      expect(o.running.map((r) => r.workId)).toEqual([workId]);
      expect(await statusOf(workId)).toMatchObject({ state: "running" });
    });

    it("keeps holding work scheduled for later, rather than starting it early", async () => {
      await initialize();
      const runAt = Date.now() + 100 * SECOND;
      const workId = await enqueueLegacyWork(runAt);
      // The old format only recorded the time to a 100ms bucket.
      const startsAt = fromSegment(toSegment(runAt));

      await runLoop();

      // Not started — and rewritten as a real timestamp, so the next scan
      // leaves it alone until it's due.
      let o = await observe();
      expect(o.running).toHaveLength(0);
      expect(o.pendingStart[0].segment).toBe(toTimestamp(startsAt));

      await runLoop();
      const idle = await runLoop();
      assert(idle.kind === "idle");
      expect(idle.timeoutMs).toBe(
        startsAt - (await t.query(async () => Date.now())),
      );

      vi.setSystemTime(startsAt);
      await runLoop();
      o = await observe();
      expect(o.pendingStart).toHaveLength(0);
      expect(o.running.map((r) => r.workId)).toEqual([workId]);
    });

    it("caps a legacy start past the timestamp range", async () => {
      await initialize();
      // A retry an earlier version queued with an unbounded backoff.
      const workId = await enqueueLegacyWork(Date.now() + 1_000 * YEAR);
      const laterId = await enqueueLegacyWork(Date.now());

      await runLoop(); // upgrade
      await runLoop();

      const o = await observe();
      expect(o.running.map((r) => r.workId)).toEqual([laterId]);
      expect(o.pendingStart.map((p) => p.workId)).toEqual([workId]);
      const delayMs =
        fromTimestamp(o.pendingStart[0].segment as bigint) - Date.now();
      expect(delayMs).toBeGreaterThan(MAX_DELAY_MS - SECOND);
      expect(delayMs).toBeLessThan(MAX_DELAY_MS + SECOND);
    });

    it("reports work that predates the pendingStartId pointer as pending", async () => {
      await initialize();
      const workId = await enqueueLegacyWork(Date.now() + 100 * SECOND);
      expect(await statusOf(workId)).toMatchObject({ state: "pending" });
    });

    it("drops the entry of canceled work that predates the pendingStartId pointer", async () => {
      await initialize();
      const runAt = Date.now() + 100 * SECOND;
      const workId = await enqueueLegacyWork(runAt);
      await runLoop(); // re-keys it to its start time
      await runLoop();

      await t.mutation(api.lib.cancel, { id: workId });
      await runLoop(); // moves its start to now
      let o = await observe();
      expect(o.pendingStart.map((p) => p.workId)).toEqual([workId]);
      expect(fromTimestamp(o.pendingStart[0].segment as bigint)).toBeLessThan(
        runAt,
      );
      await runLoop();
      o = await observe();
      expect(o.pendingStart).toHaveLength(0);
      // Completed as canceled, holding a slot until that completion lands.
      expect(o.running.map((r) => r.workId)).toEqual([workId]);
    });
  });

  describe("capacity", () => {
    it("does not start new work when running.length already exceeds maxParallelism", async () => {
      // Edge case: maxParallelism was lowered while jobs were running.
      await initialize({ maxParallelism: 2 });
      // Pre-populate state.running with 4 entries.
      const runningIds: {
        workId: Id<"work">;
        scheduledId: Id<"_scheduled_functions">;
      }[] = [];
      for (let i = 0; i < 4; i++) {
        const workId = await t.run(async (ctx) => {
          return ctx.db.insert("work", {
            fnType: "action",
            fnHandle: "h",
            fnName: "h",
            fnArgs: {},
            attempts: 0,
          });
        });
        const scheduledId = await t.run(async (ctx) => {
          return ctx.scheduler.runAfter(0, internal.worker.runActionWrapper, {
            workId,
            fnHandle: "h",
            fnArgs: {},
            logLevel: "WARN",
            attempt: 0,
          });
        });
        runningIds.push({ workId, scheduledId });
      }
      await t.run(async (ctx) => {
        const s = await ctx.db.query("internalState").unique();
        assert(s);
        await ctx.db.patch("internalState", s._id, {
          running: runningIds.map((r) => ({
            ...r,
            started: Date.now(),
          })),
        });
      });
      // New pending work arrives while we're already over capacity.
      await enqueueWork();

      await runLoop();

      const o = await observe();
      // No new starts — already over capacity.
      expect(o.running).toHaveLength(4);
      expect(o.pendingStart).toHaveLength(1);
    });
  });

  // ────────────────────────────────────────────────────────────────────
  // Retry: failed work is retried per the retry policy
  // ────────────────────────────────────────────────────────────────────

  describe("retry", () => {
    it("re-enqueues a failed job that has a retry policy with attempts left", async () => {
      await initialize();
      const workId = await enqueueWork({
        retryBehavior: {
          maxAttempts: 3,
          initialBackoffMs: 100,
          base: 2,
        },
      });
      await runLoop();

      // Worker reports failure on first attempt.
      await simulateCompletion(workId, { kind: "failed", error: "boom" }, 0);
      await runLoop();

      // Work doc still exists; pendingStart was re-inserted with backoff segment.
      const o = await observe();
      expect(o.pendingStart).toHaveLength(1);
      expect(o.pendingStart[0].workId).toBe(workId);
      const work = await t.run((ctx) => ctx.db.get("work", workId));
      expect(work?.pendingStartId).toBe(o.pendingStart[0]._id);
      expect(await statusOf(workId)).toMatchObject({
        state: "pending",
        previousAttempts: 1,
      });
    });

    it("starts the retry once its backoff elapses, and advances past it", async () => {
      await initialize();
      const workId = await enqueueWork({
        retryBehavior: { maxAttempts: 3, initialBackoffMs: 100, base: 2 },
      });
      await runLoop();
      await simulateCompletion(workId, { kind: "failed", error: "boom" }, 0);
      await runLoop();
      await runLoop(); // the sweep verifies the retry's entry, once

      // Still held back by the backoff: nothing to start yet.
      expect((await runLoop()).kind).toBe("idle");
      expect((await observe()).pendingStart).toHaveLength(1);

      // Once the backoff elapses it starts from the not-yet-due lane, and the
      // lane's cursor moves past it so its tombstone isn't rescanned.
      vi.setSystemTime(Date.now() + SECOND);
      await runLoop();
      const o = await observe();
      expect(o.pendingStart).toHaveLength(0);
      expect(o.running.map((r) => r.workId)).toEqual([workId]);
      expect(o.segmentCursors?.incoming).toBeGreaterThan(0n);
    });

    it("does NOT re-enqueue a failed job that was canceled before retry processed", async () => {
      await initialize();
      const workId = await enqueueWork({
        retryBehavior: {
          maxAttempts: 3,
          initialBackoffMs: 100,
          base: 2,
        },
      });
      await runLoop();

      // Worker reports failure (would normally retry).
      await simulateCompletion(workId, { kind: "failed", error: "boom" }, 0);
      // Cancel arrives before main can process the retry.
      await t.mutation(api.lib.cancel, { id: workId });

      await runLoop();

      const o = await observe();
      // Loop's direct effect: no retry was queued, work is marked canceled.
      // It's queued to start now, where it's completed as canceled.
      expect(o.pendingStart.map((p) => p.workId)).toEqual([workId]);
      expect(o.running).toHaveLength(0);
      const work = await t.run(async (ctx) => ctx.db.get("work", workId));
      expect(work?.canceled).toBe(true);
      expect(work?.attempts).toBe(1);
    });

    // The backoff after failed attempt n (from 0) is MINUTE * 2^n, +/-50%:
    // ~16 years at 23, past the scheduler's 5-year limit, and ~1,000 years at
    // 29, past what a timestamp can hold.
    const longSchedule = { maxAttempts: 40, initialBackoffMs: MINUTE, base: 2 };
    it.each([
      {
        name: "past the scheduler's limit",
        attempts: 23,
        initialBackoffMs: MINUTE,
      },
      {
        name: "past the timestamp range",
        attempts: 29,
        initialBackoffMs: MINUTE,
      },
      { name: "that's infinite", attempts: 0, initialBackoffMs: Infinity },
    ])(
      "caps a backoff $name and keeps starting other work",
      async ({ attempts, initialBackoffMs }) => {
        await initialize();
        const workId = await enqueueWork({
          retryBehavior: { ...longSchedule, initialBackoffMs },
        });
        await runLoop();
        await t.run((ctx) => ctx.db.patch("work", workId, { attempts }));
        await simulateCompletion(
          workId,
          { kind: "failed", error: "boom" },
          attempts,
        );
        const laterId = await enqueueWork();

        await runLoop();

        const o = await observe();
        expect(o.running.map((r) => r.workId)).toEqual([laterId]);
        const retry = o.pendingStart.find((p) => p.workId === workId);
        assert(retry);
        const delayMs = fromTimestamp(retry.segment as bigint) - Date.now();
        expect(delayMs).toBeGreaterThan(MAX_DELAY_MS - SECOND);
        expect(delayMs).toBeLessThan(MAX_DELAY_MS + SECOND);
        expect(await statusOf(workId)).toEqual({
          state: "pending",
          previousAttempts: attempts + 1,
        });
      },
    );

    it.each([
      { name: "NaN", initialBackoffMs: NaN },
      { name: "negative", initialBackoffMs: -MINUTE },
    ])(
      "retries right away when the backoff is $name",
      async ({ initialBackoffMs }) => {
        await initialize();
        const workId = await enqueueWork({
          retryBehavior: { maxAttempts: 3, initialBackoffMs, base: 2 },
        });
        await runLoop();
        await simulateCompletion(workId, { kind: "failed", error: "boom" }, 0);

        await runLoop(); // queues the retry
        await runLoop();

        const o = await observe();
        expect(o.pendingStart).toHaveLength(0);
        expect(o.running.map((r) => r.workId)).toEqual([workId]);
      },
    );
  });

  describe("reschedule", () => {
    /** Complete a job the way the worker does after RescheduleError. */
    async function simulateReschedule(
      workId: Id<"work">,
      delayMs: number,
      attempt = 0,
    ) {
      await t.mutation(internal.complete.complete, {
        jobs: [
          {
            workId,
            runResult: { kind: "failed", error: "Rescheduled" },
            attempt,
            reschedule: { delayMs },
          },
        ],
      });
    }

    async function onlyStartSegment() {
      const { pendingStart } = await observe();
      expect(pendingStart).toHaveLength(1);
      return pendingStart[0].segment as bigint;
    }

    it("caps a huge delay so the loop keeps running and the job can be canceled", async () => {
      await initialize();
      const workId = await enqueueWork();
      await runLoop();
      // complete's validator takes any number, bypassing the
      // RescheduleError constructor's clamp, so this exercises
      // rescheduleJob's own clamp.
      await simulateReschedule(workId, Number.MAX_SAFE_INTEGER);
      await runLoop();

      const segment = await onlyStartSegment();
      expect(fromTimestamp(segment)).toBeLessThanOrEqual(
        // toTimestamp's rounding can land a millisecond past the cap.
        Date.now() + MAX_DELAY_MS + SECOND,
      );
      // Later work still starts: the loop isn't stuck on the bad insert.
      const other = await enqueueWork();
      await runLoop();
      expect((await observe()).running.map((r) => r.workId)).toEqual([other]);

      // Canceling pulls the far-future start forward, so it's canceled now.
      await t.mutation(api.lib.cancel, { id: workId });
      await runLoop();
      await runLoop();
      expect(
        (await observe()).pendingStart.filter((p) => p.workId === workId),
      ).toHaveLength(0);
    });

    it("still runs a job whose delay was capped once the cap elapses", async () => {
      await initialize();
      const workId = await enqueueWork();
      await runLoop();
      await simulateReschedule(workId, Number.MAX_SAFE_INTEGER);
      await runLoop();
      await runLoop(); // the sweep verifies the entry, once
      expect((await runLoop()).kind).toBe("idle");

      vi.setSystemTime(Date.now() + MAX_DELAY_MS + SECOND);
      await runLoop();
      expect((await observe()).running.map((r) => r.workId)).toEqual([workId]);
    });

    it("caps a long retry backoff too", async () => {
      await initialize();
      // Backoff for attempt 35 at one-minute doubling is 60_000 * 2^34, ~1e15 ms, past
      // int64 segment range once turned into a timestamp.
      const workId = await enqueueWork({
        retryBehavior: { maxAttempts: 40, initialBackoffMs: MINUTE, base: 2 },
      });
      await t.run((ctx) => ctx.db.patch("work", workId, { attempts: 34 }));
      await runLoop();
      await simulateCompletion(workId, { kind: "failed", error: "boom" }, 34);
      await runLoop();
      expect(fromTimestamp(await onlyStartSegment())).toBeLessThanOrEqual(
        // toTimestamp's rounding can land a millisecond past the cap.
        Date.now() + MAX_DELAY_MS + SECOND,
      );
    });

    it("counts continueWith steps apart from reschedules and retries", async () => {
      await initialize();
      const workId = await enqueueWork({
        retryBehavior: { maxAttempts: 3, initialBackoffMs: 100, base: 2 },
      });
      await runLoop();
      await t.mutation(internal.complete.complete, {
        jobs: [
          {
            workId,
            runResult: { kind: "success", returnValue: null },
            attempt: 0,
            continueWith: { args: { page: 2 }, delayMs: 0 },
          },
        ],
      });
      await runLoop();

      const state = await t.run((ctx) =>
        ctx.db.query("internalState").unique(),
      );
      expect(state?.report).toMatchObject({ continued: 1, retries: 0 });
      // Written only once nonzero, so 0.5.0 can still read the document.
      expect(state?.report).not.toHaveProperty("rescheduled");
      const work = await t.run((ctx) => ctx.db.get("work", workId));
      expect(work?.fnArgs).toEqual({ page: 2 });
      expect(await statusOf(workId)).toEqual({
        state: "pending",
        previousAttempts: 0,
      });
    });

    it("retries at once when a zero retry backoff comes out NaN", async () => {
      await initialize();
      // 0 * Math.pow(2, 1100) is 0 * Infinity, which is NaN; BigInt(NaN) in
      // toTimestamp would throw inside the loop on every run. boundDelay
      // maps it to 0, the wait that initialBackoffMs: 0 asks for.
      const workId = await enqueueWork({
        retryBehavior: { maxAttempts: 2000, initialBackoffMs: 0, base: 2 },
      });
      await t.run((ctx) => ctx.db.patch("work", workId, { attempts: 1100 }));
      await runLoop();
      await simulateCompletion(workId, { kind: "failed", error: "boom" }, 1100);
      await runLoop();
      expect(fromTimestamp(await onlyStartSegment())).toBeLessThanOrEqual(
        Date.now() + SECOND,
      );
    });

    it("boundDelay maps NaN and negatives to 0", () => {
      expect(boundDelay(NaN)).toBe(0);
      expect(boundDelay(-Number.MAX_VALUE)).toBe(0);
      expect(boundDelay(Infinity)).toBe(MAX_DELAY_MS);
      expect(boundDelay(1234)).toBe(1234);
    });

    it("counts reschedules apart from retries and leaves previousAttempts alone", async () => {
      await initialize();
      const workId = await enqueueWork({
        retryBehavior: { maxAttempts: 3, initialBackoffMs: 100, base: 2 },
      });
      await runLoop();
      await simulateReschedule(workId, 0);
      await runLoop();

      const state = await t.run((ctx) =>
        ctx.db.query("internalState").unique(),
      );
      expect(state?.report).toMatchObject({ rescheduled: 1, retries: 0 });
      const work = await t.run((ctx) => ctx.db.get("work", workId));
      expect(work).toMatchObject({ attempts: 1, skippedAttempts: 1 });
      // The reschedule didn't use up a retry, so status doesn't show one.
      expect(await statusOf(workId)).toEqual({
        state: "pending",
        previousAttempts: 0,
      });

      // A real failure after that does count.
      await runLoop();
      await simulateCompletion(workId, { kind: "failed", error: "boom" }, 1);
      await runLoop();
      expect(await statusOf(workId)).toEqual({
        state: "pending",
        previousAttempts: 1,
      });
    });
  });

  // ────────────────────────────────────────────────────────────────────
  // Cancellation
  // ────────────────────────────────────────────────────────────────────

  describe("cancellation", () => {
    it("removes queued work even when it is already marked canceled", async () => {
      await initialize();
      const workId = await enqueueWork({ canceled: true });
      await t.mutation(api.lib.cancel, { id: workId });

      await runLoop();

      const o = await observe();
      expect(o.pendingStart).toHaveLength(0);
      expect(o.pendingCancelation).toHaveLength(0);
      // Completed as canceled, holding a slot until that completion lands.
      expect(o.running.map((r) => r.workId)).toEqual([workId]);
    });

    it("removes a pendingStart cancellation before the work runs", async () => {
      await initialize();
      const workId = await enqueueWork();
      await t.mutation(api.lib.cancel, { id: workId });

      await runLoop();

      const o = await observe();
      expect(o.pendingStart).toHaveLength(0);
      // Its canceled completion holds a slot until it lands.
      expect(o.running.map((r) => r.workId)).toEqual([workId]);
      // Work is marked canceled by the loop. Final deletion happens when
      // the scheduled `complete` mutation runs (separate concern).
      const work = await t.run(async (ctx) => ctx.db.get("work", workId));
      expect(work?.canceled).toBe(true);
    });

    it("marks an already-running work as canceled", async () => {
      await initialize();
      const workId = await enqueueWork();
      await runLoop(); // start it
      expect((await observe()).running).toHaveLength(1);

      await t.mutation(api.lib.cancel, { id: workId });
      await runLoop(); // process the cancellation

      const work = await t.run(async (ctx) => ctx.db.get("work", workId));
      expect(work?.canceled).toBe(true);
    });

    it("is a graceful no-op for already-finished work", async () => {
      await initialize();
      const workId = await enqueueWork();
      await runLoop();
      await simulateCompletion(
        workId,
        { kind: "success", returnValue: null },
        0,
      );
      await runLoop();

      // Work doc already gone — cancel should not throw.
      await t.mutation(api.lib.cancel, { id: workId });
      const o = await observe();
      expect(o.pendingCancelation).toHaveLength(0);
    });
  });

  // ────────────────────────────────────────────────────────────────────
  // getBatch: the work-vs-idle decision and its scheduling hints
  // ────────────────────────────────────────────────────────────────────

  describe("getBatch", () => {
    it("starts committed work even when the fake wall clock lags the snapshot", async () => {
      await initialize();
      const now = Date.now();
      vi.setSystemTime(now + SECOND);
      const workId = await enqueueWork();
      vi.setSystemTime(now);

      const result = await t.query(internal.loop.getBatch, {
        name: WORKER_NAME,
      });
      // Convex (and convex-test) pins Date.now() to at least the snapshot.
      assert(result.kind === "work");
      await t.mutation(internal.loop.run, result.batch);
      expect((await observe()).running.map((r) => r.workId)).toEqual([workId]);
    });

    it("returns idle when there's nothing to do", async () => {
      await initialize();
      const result = await t.query(internal.loop.getBatch, {
        name: WORKER_NAME,
      });
      expect(result.kind).toBe("idle");
      // Nothing running and no future work → no wake-up hint.
      if (result.kind === "idle") {
        expect(result.timeoutMs).toBeUndefined();
        expect(result.cooldownMs).toBe(STATUS_COOLDOWN);
      }
    });

    it("uses a longer idle cooldown while saturated", async () => {
      await initialize({ maxParallelism: 1 });
      await enqueueWork();
      await runLoop();

      const result = await t.query(internal.loop.getBatch, {
        name: WORKER_NAME,
      });
      assert(result.kind === "idle");
      expect(result.cooldownMs).toBe(SATURATED_STATUS_COOLDOWN);
    });

    it("uses the normal idle cooldown while capacity remains", async () => {
      await initialize({ maxParallelism: 2 });
      await enqueueWork();
      await runLoop();

      const result = await t.query(internal.loop.getBatch, {
        name: WORKER_NAME,
      });
      assert(result.kind === "idle");
      expect(result.cooldownMs).toBe(STATUS_COOLDOWN);
    });

    it("returns a work batch when a pending start is ready", async () => {
      await initialize();
      const workId = await enqueueWork();
      const result = await t.query(internal.loop.getBatch, {
        name: WORKER_NAME,
      });
      assert(result.kind === "work");
      expect(result.batch.starts.map((s) => s.workId)).toEqual([workId]);
      expect(result.batch.recovery).toBe(false);
    });

    it("idles with a timeoutMs when only far-future work remains", async () => {
      await initialize();
      // Ordered by its start time, so beyond the sweep's one-time
      // verification the loop never has to look at it.
      await enqueueWork({}, { runAt: Date.now() + 10 * MINUTE });
      await runLoop(); // the sweep verifies the entry, once

      const result = await t.query(internal.loop.getBatch, {
        name: WORKER_NAME,
      });
      assert(result.kind === "idle");
      expect(result.timeoutMs).toBeGreaterThan(0);
    });

    it("caps the idle timeout for a start past the scheduler's limit", async () => {
      await initialize();
      // As an earlier version could write it, from an unbounded retry backoff.
      await enqueueWork({}, { segment: toTimestamp(Date.now() + 10 * YEAR) });

      const result = await runLoop();
      assert(result.kind === "idle");
      expect(result.timeoutMs).toBe(MAX_DELAY_MS);
    });

    it("sweeps near-future work once, then idles until it's due", async () => {
      await initialize();
      const runAt = Date.now() + 100 * SECOND;
      // Keyed at its start time directly; the sweep just verifies its enqueue
      // committed in order, once, and never rewrites it.
      const workId = await enqueueWork({}, { runAt });

      const first = await runLoop();
      assert(first.kind === "work");
      expect(first.batch.starts).toHaveLength(0);
      expect(first.batch.sweepStarts).toHaveLength(0);
      expect(first.batch.sweepStop).toBeDefined();

      let o = await observe();
      expect(o.running).toHaveLength(0);
      expect(o.pendingStart[0].segment).toBe(toTimestamp(runAt));
      // The sweep cursor covers its commit stamp now.
      expect(o.segmentCursors!.sweep).toBe(o.pendingStart[0].scanTs as bigint);

      const second = await runLoop();
      assert(second.kind === "idle");
      expect(second.timeoutMs).toBe(
        runAt - (await t.query(async () => Date.now())),
      );

      // It starts when it comes due, untouched in the meantime.
      vi.setSystemTime(runAt);
      await runLoop();
      o = await observe();
      expect(o.pendingStart).toHaveLength(0);
      expect(o.running.map((r) => r.workId)).toEqual([workId]);
    });

    it("idles with a timeoutMs for the next recovery scan when that's sooner than future work", async () => {
      await initialize();
      await enqueueWork();
      await runLoop(); // start it: running=1, lastRecovery=now

      // Future work well past the ~1min recovery period.
      await enqueueWork({}, { runAt: Date.now() + 10 * MINUTE });
      await runLoop(); // the sweep verifies the entry, once

      const result = await t.query(internal.loop.getBatch, {
        name: WORKER_NAME,
      });
      assert(result.kind === "idle");
      const { lastRecovery } = await observe();
      const untilNextRecovery =
        fromTimestamp(lastRecovery + RECOVERY_PERIOD_NS) - Date.now();
      // Date.now() is pinned per query, so allow a few ms of skew.
      assert(result.timeoutMs !== undefined);
      expect(Math.abs(result.timeoutMs - untilNextRecovery)).toBeLessThan(10);
      expect(result.timeoutMs).toBeLessThan(5 * MINUTE);
    });
  });

  // ────────────────────────────────────────────────────────────────────
  // Scheduled work: keyed at its start time, invisible until due
  // ────────────────────────────────────────────────────────────────────

  describe("scheduled work", () => {
    it("never lets a scheduled backlog sit in front of ready work", async () => {
      // A bulk enqueue of near-future work sorts above the eligibility bound,
      // so it costs the ready item below nothing — no re-keying, no waiting.
      await initialize({ maxParallelism: 3 });
      const runAt = Date.now() + 100 * SECOND;
      for (let i = 0; i < 70; i++) await enqueueWork({}, { runAt });
      const readyId = await enqueueWork();

      await runLoop();

      const o = await observe();
      expect(o.running.map((r) => r.workId)).toEqual([readyId]);
      expect(o.pendingStart).toHaveLength(70);
      for (const p of o.pendingStart) {
        expect(p.segment).toBe(toTimestamp(runAt));
        expect(p.scanTs).toBeDefined();
      }
      // The sweep verified all 70 in one pass; nothing left to do before the
      // sooner of their due time and the next stuck-job recovery check.
      const idle = await runLoop();
      assert(idle.kind === "idle");
      expect(idle.timeoutMs).toBeLessThanOrEqual(100 * SECOND);
    });

    it("starts due scheduled work and ready work in eligibility order", async () => {
      await initialize({ maxParallelism: 1 });
      const scheduledId = await enqueueWork({}, { runAt: Date.now() + SECOND });
      const readyId = await enqueueWork();
      vi.setSystemTime(Date.now() + SECOND);

      // The ready item became eligible first: its commit precedes the runAt.
      await runLoop();
      let o = await observe();
      expect(o.running.map((r) => r.workId)).toEqual([readyId]);

      await simulateCompletion(
        readyId,
        { kind: "success", returnValue: null },
        0,
      );
      await runLoop();
      o = await observe();
      expect(o.pendingStart).toHaveLength(0);
      expect(o.running.map((r) => r.workId)).toEqual([scheduledId]);
    });

    it("starts scheduled work once it's due, without ever rewriting it", async () => {
      await initialize();
      const workId = await enqueueWork({}, { runAt: Date.now() + SECOND });

      vi.setSystemTime(Date.now() + SECOND);
      await runLoop();

      const o = await observe();
      expect(o.pendingStart).toHaveLength(0);
      expect(o.running.map((r) => r.workId)).toEqual([workId]);
    });

    it("holds due work while saturated, and starts it as capacity frees", async () => {
      await initialize({ maxParallelism: 1 });
      const firstId = await enqueueWork();
      await runLoop(); // fills the only slot
      const dueId = await enqueueWork({}, { runAt: Date.now() + SECOND });
      vi.setSystemTime(Date.now() + 2 * SECOND);

      await runLoop(); // the sweep verifies the new entry, once
      const idle = await runLoop();
      expect(idle.kind).toBe("idle"); // saturated: nothing can start
      expect((await observe()).pendingStart).toHaveLength(1);

      // A completion frees the slot; the same iteration starts the work.
      await simulateCompletion(
        firstId,
        { kind: "success", returnValue: null },
        0,
      );
      await runLoop();
      const o = await observe();
      expect(o.pendingStart).toHaveLength(0);
      expect(o.running.map((r) => r.workId)).toEqual([dueId]);
    });
  });

  // ────────────────────────────────────────────────────────────────────
  // The out-of-order sweep: entries whose enqueue lost the race
  // ────────────────────────────────────────────────────────────────────

  describe("out-of-order sweep", () => {
    /**
     * A near-future enqueue whose commit took longer than its delay: the
     * entry appears with a `segment` the cursor already passed, where the
     * segment scan will never see it. Its `scanTs` commit stamp is how the
     * sweep finds it.
     */
    async function enqueueBehindCursor(cursor: bigint): Promise<Id<"work">> {
      return t.run(async (ctx) => {
        const workId = await ctx.db.insert("work", {
          fnType: "action",
          fnHandle: "test_handle",
          fnName: "test_handle",
          fnArgs: {},
          attempts: 0,
        });
        const pendingStartId = await ctx.db.insert("pendingStart", {
          workId,
          segment: cursor - 1n,
          scanTs: ctx.db.vars.commitTs,
        });
        await ctx.db.patch("work", workId, { pendingStartId });
        return workId;
      });
    }

    it("starts an entry whose enqueue lost the race with the cursor", async () => {
      await initialize({ maxParallelism: 2 });
      // Run something so the incoming cursor is somewhere real.
      const readyId = await enqueueWork();
      await runLoop();
      const cursor = (await observe()).segmentCursors!.incoming;
      expect(cursor).toBeGreaterThan(0n);

      const lostId = await enqueueBehindCursor(cursor);

      await runLoop();
      const o = await observe();
      expect(o.running.map((r) => r.workId)).toContain(lostId);
      expect(o.pendingStart).toHaveLength(0);
      // Its commit stamp is covered, so the sweep never re-reads it.
      expect(o.segmentCursors!.sweep).toBeGreaterThan(0n);
      expect(readyId).toBeDefined();
    });

    it("starts sweep entries in segment order before the ready scan", async () => {
      await initialize({ maxParallelism: 5 });
      const running = await enqueueWork();
      await runLoop();
      const cursor = (await observe()).segmentCursors!.incoming;
      const newer = await enqueueBehindCursor(cursor);
      const older = await enqueueBehindCursor(cursor - 1n);
      const ready = await enqueueWork();
      const laterReady = await enqueueWork();

      await runLoop();

      const o = await observe();
      expect(o.running.map((r) => r.workId)).toEqual([
        running,
        older,
        newer,
        ready,
        laterReady,
      ]);
      expect(o.pendingStart).toHaveLength(0);
    });

    it("waits for capacity to retire an out-of-order entry, without losing it", async () => {
      await initialize({ maxParallelism: 1 });
      const firstId = await enqueueWork();
      await runLoop(); // fills the only slot
      const cursor = (await observe()).segmentCursors!.incoming;
      const lostId = await enqueueBehindCursor(cursor);

      // Saturated: the entry can't start, so the sweep leaves its stamp
      // uncovered rather than passing it.
      const idle = await runLoop();
      expect(idle.kind).toBe("idle");
      expect((await observe()).pendingStart.map((p) => p.workId)).toEqual([
        lostId,
      ]);

      await simulateCompletion(
        firstId,
        { kind: "success", returnValue: null },
        0,
      );
      await runLoop();
      const o = await observe();
      expect(o.pendingStart).toHaveLength(0);
      expect(o.running.map((r) => r.workId)).toEqual([lostId]);
    });

    it("caps the cursor at the snapshot when starting wall-keyed work", async () => {
      await initialize();
      const runAt = Date.now() + SECOND;
      const workId = await enqueueWork({}, { runAt });
      await runLoop(); // sweep verifies the entry
      // Nothing commits between here and the read, so the snapshot stays
      // below the key while the wall clock says it's due.
      vi.setSystemTime(runAt);
      await runLoop();

      let o = await observe();
      expect(o.running.map((r) => r.workId)).toEqual([workId]);
      // The cursor stops at the snapshot, not the wall-clock key: a commit
      // racing this iteration could land between the two.
      expect(o.segmentCursors!.incoming).toBeLessThanOrEqual(
        toTimestamp(runAt),
      );

      // Work committing after that snapshot is still found.
      const laterId = await enqueueWork();
      await runLoop();
      o = await observe();
      expect(o.running.map((r) => r.workId)).toContain(laterId);
    });
  });

  // ────────────────────────────────────────────────────────────────────
  // Cursor invariant: an entry is never left behind the cursor
  //
  // Loop-written keys stay at or above the snapshot, which caps the cursor.
  // ────────────────────────────────────────────────────────────────────

  describe("cursor invariant", () => {
    it("starts a retry whose backoff is shorter than the cursor's resolution", async () => {
      await initialize();
      const workId = await enqueueWork({
        retryBehavior: { maxAttempts: 3, initialBackoffMs: 0, base: 2 },
      });
      await runLoop();
      await simulateCompletion(workId, { kind: "failed", error: "boom" }, 0);
      // A ready entry enqueued after the completion sorts above a wall-clock
      // retry key, so a cursor advancing to it would strand the retry.
      const laterId = await enqueueWork();

      await runLoop();
      let o = await observe();
      expect(o.running.map((r) => r.workId)).toEqual([laterId]);
      const retry = o.pendingStart.find((p) => p.workId === workId);
      assert(retry);
      // Date.now() >= snapshot, so it's eligible next iteration.
      expect(retry.segment).toBeGreaterThanOrEqual(o.segmentCursors!.incoming);
      await runLoop();
      o = await observe();
      expect(o.pendingStart).toHaveLength(0);
      expect(o.running.map((r) => r.workId)).toContain(workId);
    });

    it("keeps a sub-millisecond runAt exact and starts it within a millisecond", async () => {
      await initialize();
      // Use the transaction's clock: convex-test may pin it ahead of the
      // external fake clock to preserve Date.now() >= snapshotTs.
      const { runAt, workId } = await t.run(async (ctx) => {
        const runAt = Date.now() + 0.5;
        const workId = await enqueueHandler(ctx, createLogger("WARN"), {
          fnType: "action",
          fnHandle: "test_handle",
          fnName: "test_handle",
          fnArgs: {},
          runAt,
        });
        return { runAt, workId };
      });
      const entry = (await observe()).pendingStart.find(
        (p) => p.workId === workId,
      );
      assert(entry);
      expect(entry.segment).toBe(toTimestamp(runAt));

      vi.setSystemTime(Math.ceil(runAt));
      await runLoop();
      expect((await observe()).running.map((r) => r.workId)).toEqual([workId]);
    });
  });

  // ────────────────────────────────────────────────────────────────────
  // Recovery: stuck running jobs get cleaned up
  // ────────────────────────────────────────────────────────────────────

  describe("recovery", () => {
    it("flags a recovery iteration and advances lastRecovery for silent workers", async () => {
      await initialize();
      // Pre-populate state.running with an old entry.
      const workId = await t.run(async (ctx) => {
        const wid = await ctx.db.insert("work", {
          fnType: "action",
          fnHandle: "h",
          fnName: "h",
          fnArgs: {},
          attempts: 0,
        });
        const scheduledId = await ctx.scheduler.runAfter(
          0,
          internal.worker.runActionWrapper,
          {
            workId: wid,
            fnHandle: "h",
            fnArgs: {},
            logLevel: "WARN",
            attempt: 0,
          },
        );
        const s = await ctx.db.query("internalState").unique();
        assert(s);
        await ctx.db.patch("internalState", s._id, {
          running: [
            {
              workId: wid,
              scheduledId,
              // Started 10 minutes ago — past 5-minute recovery threshold.
              started: Date.now() - 10 * MINUTE,
            },
          ],
          // Force recovery to be eligible to run this iteration.
          lastRecovery: 0n,
        });
        return wid;
      });

      // getBatch should flag this as a recovery iteration.
      const batchResult = await t.query(internal.loop.getBatch, {
        name: WORKER_NAME,
      });
      assert(batchResult.kind === "work");
      expect(batchResult.batch.recovery).toBe(true);

      await runLoop();

      const after = await observe();
      // lastRecovery advanced past 0.
      expect(after.lastRecovery).toBeGreaterThan(0n);
      // Work is still in running (recovery removes it via complete, which
      // happens in a separately-scheduled mutation).
      expect(after.running.map((r) => r.workId)).toContain(workId);
    });
  });

  // ────────────────────────────────────────────────────────────────────
  // Backwards compatibility with the pre-migration API
  // ────────────────────────────────────────────────────────────────────

  describe("backwards compatibility", () => {
    async function workerStatus() {
      const status = await t.query(components.batchWorker.lib.status, {
        name: WORKER_NAME,
      });
      return status?.kind ?? null;
    }

    it("internal.loop.main forwarder resumes the batch-worker loop", async () => {
      await initialize();
      expect(await workerStatus()).toBeNull(); // loop not running yet

      // A pre-migration scheduled call lands here after deploy. It pings
      // batch-worker, which registers and starts the loop.
      await t.mutation(internal.loop.main, { generation: 1n, segment: 123n });

      expect(await workerStatus()).toBe("running");
    });

    it("internal.loop.updateRunStatus forwarder resumes the batch-worker loop", async () => {
      await initialize();
      expect(await workerStatus()).toBeNull();

      await t.mutation(internal.loop.updateRunStatus, {
        generation: 1n,
        segment: 123n,
      });

      expect(await workerStatus()).toBe("running");
    });
  });
});
