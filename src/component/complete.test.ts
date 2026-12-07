import { convexTest } from "convex-test";
import {
  afterEach,
  assert,
  beforeEach,
  describe,
  expect,
  it,
  vi,
} from "vitest";
import batchWorker from "@convex-dev/batch-worker/test";
import { api, components, internal } from "./_generated/api.js";
import { completeHandler } from "./complete.js";
import schema from "./schema.js";
import { WORKER_NAME } from "./shared.js";

const modules = import.meta.glob("./**/*.ts");

describe("complete", () => {
  async function setupTest() {
    const t = convexTest(schema, modules);
    batchWorker.register(t);
    return t;
  }

  let t: Awaited<ReturnType<typeof setupTest>>;

  beforeEach(async () => {
    vi.useFakeTimers();
    t = await setupTest();

    // Set up globals for logging
    await t.run(async (ctx) => {
      await ctx.db.insert("globals", {
        maxParallelism: 10,
        logLevel: "WARN",
      });
    });
  });

  afterEach(() => {
    vi.useRealTimers();
  });

  async function workerStatus() {
    return await t.query(components.batchWorker.lib.status, {
      name: WORKER_NAME,
    });
  }

  async function seedSaturatedRunningWork(retryBehavior?: {
    maxAttempts: number;
    initialBackoffMs: number;
    base: number;
  }) {
    return await t.run(async (ctx) => {
      const globals = await ctx.db.query("globals").unique();
      assert(globals);
      await ctx.db.patch("globals", globals._id, { maxParallelism: 1 });

      const workId = await ctx.db.insert("work", {
        fnType: "mutation",
        fnHandle: "testHandle",
        fnName: "testFunction",
        fnArgs: { test: "data" },
        attempts: 0,
        ...(retryBehavior ? { retryBehavior } : {}),
      });
      const scheduledId = await ctx.scheduler.runAfter(
        60_000,
        internal.worker.runMutationWrapper,
        {
          workId,
          fnHandle: "testHandle",
          fnArgs: { test: "data" },
          fnType: "mutation",
          logLevel: "WARN",
          attempt: 0,
        },
      );
      await ctx.db.insert("internalState", {
        segmentCursors: {
          incoming: 0n,
          completion: 0n,
          cancelation: 0n,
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
        running: [{ workId, scheduledId, started: Date.now() }],
      });
      return workId;
    });
  }

  describe("completeHandler", () => {
    it("should process a successful job and delete the work", async () => {
      // Enqueue a work item
      const workId = await t.mutation(api.lib.enqueue, {
        fnHandle: "testHandle",
        fnName: "testFunction",
        fnArgs: { test: "data" },
        fnType: "mutation",
        runAt: Date.now(),
        config: {
          maxParallelism: 10,
          logLevel: "WARN",
        },
      });

      // Simulate a successful job completion
      await t.run(async (ctx) => {
        await completeHandler(ctx, {
          jobs: [
            {
              workId,
              runResult: { kind: "success", returnValue: "test result" },
              attempt: 0,
            },
          ],
        });
      });

      // Verify work was deleted
      await t.run(async (ctx) => {
        const work = await ctx.db.get("work", workId);
        expect(work).toBeNull();
      });

      // Verify pendingCompletion was created
      await t.run(async (ctx) => {
        const pendingCompletions = await ctx.db
          .query("pendingCompletion")
          .withIndex("workId", (q) => q.eq("workId", workId))
          .collect();
        expect(pendingCompletions).toHaveLength(1);
        expect(pendingCompletions[0].runResult.kind).toBe("success");
        expect(pendingCompletions[0].retry).toBe(false);
      });
    });

    it("completes work whose stored payload is already gone", async () => {
      // Big args are stored in the payload table and deleted on completion.
      // If the payload is already missing (corruption, manual deletion), the
      // completion must still succeed: one bad job would otherwise fail the
      // whole completion batch — and wedge the recovery scan forever.
      const workId = await t.mutation(api.lib.enqueue, {
        fnHandle: "testHandle",
        fnName: "testFunction",
        fnArgs: { filler: "x".repeat(10_000) },
        fnType: "action",
        runAt: Date.now(),
        config: {
          maxParallelism: 10,
          logLevel: "WARN",
        },
      });
      await t.run(async (ctx) => {
        const work = await ctx.db.get("work", workId);
        assert(work?.payloadId);
        await ctx.db.delete("payload", work.payloadId);
      });

      await t.run(async (ctx) => {
        await completeHandler(ctx, {
          jobs: [
            {
              workId,
              runResult: { kind: "failed", error: "poisoned" },
              attempt: 0,
            },
          ],
        });
      });

      // Work reached its terminal state despite the missing payload.
      await t.run(async (ctx) => {
        const work = await ctx.db.get("work", workId);
        expect(work).toBeNull();
        const pendingCompletions = await ctx.db
          .query("pendingCompletion")
          .withIndex("workId", (q) => q.eq("workId", workId))
          .collect();
        expect(pendingCompletions).toHaveLength(1);
        expect(pendingCompletions[0].runResult.kind).toBe("failed");
      });
    });

    it.each(["action", "mutation"] as const)(
      "keeps the old payload if storing the next step's payload fails (%s)",
      async (fnType) => {
        // The context alone goes in a payload document; the next step's 20 KB
        // args join it, which layoutPayload accepts. The combined payload is
        // under 1 MiB, so the insert failure below is injected, to exercise
        // continueWithArgs inserting the new payload before it deletes the old
        // one: onComplete still gets the context from the old payload.
        const context = "c".repeat(600_000);
        const workId = await t.mutation(api.lib.enqueue, {
          fnHandle: "testHandle",
          fnName: "testFunction",
          fnArgs: {},
          fnType,
          runAt: Date.now(),
          config: { maxParallelism: 10, logLevel: "WARN" },
          onComplete: { fnHandle: "testOnComplete", context },
        });
        const schedulerSpy = vi.fn();
        await t.run(async (ctx) => {
          const db = new Proxy(ctx.db, {
            get(target, prop, receiver) {
              if (prop === "insert") {
                return (table: string, doc: object) => {
                  if (table === "payload") {
                    throw new Error("Value is too large");
                  }
                  return target.insert(table as never, doc as never);
                };
              }
              const value = Reflect.get(target, prop, receiver);
              return typeof value === "function" ? value.bind(target) : value;
            },
          });
          await completeHandler(
            {
              ...ctx,
              db,
              scheduler: { ...ctx.scheduler, runAfter: schedulerSpy },
            },
            {
              jobs: [
                {
                  workId,
                  runResult: { kind: "success", returnValue: null },
                  attempt: 0,
                  continueWith: { args: { a: "x".repeat(20_000) }, delayMs: 0 },
                },
              ],
            },
          );
        });
        expect(schedulerSpy).toHaveBeenCalledWith(
          0,
          "testOnComplete",
          expect.objectContaining({
            workId,
            context,
            result: expect.objectContaining({
              kind: "failed",
              error:
                fnType === "mutation"
                  ? expect.stringMatching(
                      /Value is too large.*The mutation's writes were committed\./,
                    )
                  : expect.not.stringMatching(/writes were committed/),
            }),
          }),
        );
      },
    );

    it("deletes the next step's payload if patching the work fails", async () => {
      // continueWithArgs inserts the next step's payload, then patches the
      // work to point at it. If the patch throws, the work still points at
      // its old payload, so the new one must be deleted, not left orphaned.
      const context = "c".repeat(20_000);
      const workId = await t.mutation(api.lib.enqueue, {
        fnHandle: "testHandle",
        fnName: "testFunction",
        fnArgs: {},
        fnType: "action",
        runAt: Date.now(),
        config: { maxParallelism: 10, logLevel: "WARN" },
        onComplete: { fnHandle: "testOnComplete", context },
      });
      const oldPayloads = await t.run((ctx) =>
        ctx.db.query("payload").collect(),
      );
      expect(oldPayloads).toHaveLength(1);
      const schedulerSpy = vi.fn();
      await t.run(async (ctx) => {
        let workPatches = 0;
        const db = new Proxy(ctx.db, {
          get(target, prop, receiver) {
            if (prop === "patch") {
              return (table: string, id: never, value: never) => {
                // completeHandler patches the work's attempt counts first;
                // the second patch on "work" is continueWithArgs'.
                if (table === "work" && ++workPatches === 2) {
                  throw new Error("injected patch failure");
                }
                return target.patch(table as never, id, value);
              };
            }
            const value = Reflect.get(target, prop, receiver);
            return typeof value === "function" ? value.bind(target) : value;
          },
        });
        await completeHandler(
          {
            ...ctx,
            db,
            scheduler: { ...ctx.scheduler, runAfter: schedulerSpy },
          },
          {
            jobs: [
              {
                workId,
                runResult: { kind: "success", returnValue: null },
                attempt: 0,
                continueWith: { args: { a: "x".repeat(20_000) }, delayMs: 0 },
              },
            ],
          },
        );
      });
      expect(schedulerSpy).toHaveBeenCalledWith(
        0,
        "testOnComplete",
        expect.objectContaining({
          workId,
          context,
          result: expect.objectContaining({
            kind: "failed",
            error: expect.stringMatching(/injected patch failure/),
          }),
        }),
      );
      // Only the old payload is left; the failed job's cleanup may remove
      // it too, but the next step's payload must not survive.
      const payloads = await t.run((ctx) => ctx.db.query("payload").collect());
      expect(
        payloads.filter((p) => p._id !== oldPayloads[0]!._id),
      ).toHaveLength(0);
    });

    it("should process a failed job with retry behavior", async () => {
      // Enqueue a work item with retry behavior
      const workId = await t.mutation(api.lib.enqueue, {
        fnHandle: "testHandle",
        fnName: "testFunction",
        fnArgs: { test: "data" },
        fnType: "mutation",
        runAt: Date.now(),
        config: {
          maxParallelism: 10,
          logLevel: "WARN",
        },
        retryBehavior: {
          maxAttempts: 3,
          initialBackoffMs: 100,
          base: 2,
        },
      });

      // Simulate a failed job completion
      await t.run(async (ctx) => {
        await completeHandler(ctx, {
          jobs: [
            {
              workId,
              runResult: { kind: "failed", error: "test error" },
              attempt: 0,
            },
          ],
        });
      });

      // Verify work was not deleted (since it should be retried)
      await t.run(async (ctx) => {
        const work = await ctx.db.get("work", workId);
        expect(work).not.toBeNull();
        expect(work?.attempts).toBe(1); // Incremented from 0
      });

      // Verify pendingCompletion was created with retry=true
      await t.run(async (ctx) => {
        const pendingCompletions = await ctx.db
          .query("pendingCompletion")
          .withIndex("workId", (q) => q.eq("workId", workId))
          .collect();
        expect(pendingCompletions).toHaveLength(1);
        expect(pendingCompletions[0].runResult.kind).toBe("failed");
        expect(pendingCompletions[0].retry).toBe(true);
      });
    });

    it("should not retry a non-retryable failed job", async () => {
      // The nonRetryable flag should override remaining retry attempts.
      const workId = await t.mutation(api.lib.enqueue, {
        fnHandle: "testHandle",
        fnName: "testFunction",
        fnArgs: { test: "data" },
        fnType: "mutation",
        runAt: Date.now(),
        config: {
          maxParallelism: 10,
          logLevel: "WARN",
        },
        retryBehavior: {
          maxAttempts: 3,
          initialBackoffMs: 100,
          base: 2,
        },
      });

      await t.run(async (ctx) => {
        await completeHandler(ctx, {
          jobs: [
            {
              workId,
              runResult: { kind: "failed", error: "terminal error" },
              attempt: 0,
              nonRetryable: true,
            },
          ],
        });
      });

      await t.run(async (ctx) => {
        const work = await ctx.db.get("work", workId);
        expect(work).toBeNull();

        const pendingCompletions = await ctx.db
          .query("pendingCompletion")
          .withIndex("workId", (q) => q.eq("workId", workId))
          .collect();
        expect(pendingCompletions).toHaveLength(1);
        expect(pendingCompletions[0].runResult.kind).toBe("failed");
        assert(pendingCompletions[0].runResult.kind === "failed");
        expect(pendingCompletions[0].runResult.error).toBe("terminal error");
        expect(pendingCompletions[0].retry).toBe(false);
      });
    });

    it("should process a failed job that has reached max attempts", async () => {
      // Enqueue a work item with retry behavior
      const workId = await t.mutation(api.lib.enqueue, {
        fnHandle: "testHandle",
        fnName: "testFunction",
        fnArgs: { test: "data" },
        fnType: "mutation",
        runAt: Date.now(),
        config: {
          maxParallelism: 10,
          logLevel: "WARN",
        },
        retryBehavior: {
          maxAttempts: 2, // Only 1 retry allowed
          initialBackoffMs: 100,
          base: 2,
        },
      });

      // Update the work to simulate it's already been attempted once
      await t.run(async (ctx) => {
        const work = await ctx.db.get("work", workId);
        if (work) {
          await ctx.db.patch("work", work._id, { attempts: 1 });
        }
      });

      // Simulate a failed job completion on the final attempt
      await t.run(async (ctx) => {
        await completeHandler(ctx, {
          jobs: [
            {
              workId,
              runResult: { kind: "failed", error: "test error" },
              attempt: 1,
            },
          ],
        });
      });

      // Verify work was deleted (since max attempts reached)
      await t.run(async (ctx) => {
        const work = await ctx.db.get("work", workId);
        expect(work).toBeNull();
      });

      // Verify pendingCompletion was created with retry=false
      await t.run(async (ctx) => {
        const pendingCompletions = await ctx.db
          .query("pendingCompletion")
          .withIndex("workId", (q) => q.eq("workId", workId))
          .collect();
        expect(pendingCompletions).toHaveLength(1);
        expect(pendingCompletions[0].runResult.kind).toBe("failed");
        expect(pendingCompletions[0].retry).toBe(false);
      });
    });

    it("should process a canceled job", async () => {
      // Enqueue a work item
      const workId = await t.mutation(api.lib.enqueue, {
        fnHandle: "testHandle",
        fnName: "testFunction",
        fnArgs: { test: "data" },
        fnType: "mutation",
        runAt: Date.now(),
        config: {
          maxParallelism: 10,
          logLevel: "WARN",
        },
      });

      // Simulate a canceled job completion
      await t.run(async (ctx) => {
        await completeHandler(ctx, {
          jobs: [
            {
              workId,
              runResult: { kind: "canceled" },
              attempt: 0,
            },
          ],
        });
      });

      // Verify work was deleted
      await t.run(async (ctx) => {
        const work = await ctx.db.get("work", workId);
        expect(work).toBeNull();
      });

      // Verify no pendingCompletion was created for canceled jobs
      await t.run(async (ctx) => {
        const pendingCompletions = await ctx.db
          .query("pendingCompletion")
          .withIndex("workId", (q) => q.eq("workId", workId))
          .collect();
        expect(pendingCompletions).toHaveLength(0);
      });
    });

    it("should ping after inserting a terminal completion even when saturated", async () => {
      const workId = await seedSaturatedRunningWork();
      expect(await workerStatus()).toBeNull();

      await t.run(async (ctx) => {
        await completeHandler(ctx, {
          jobs: [
            {
              workId,
              runResult: { kind: "success", returnValue: "test result" },
              attempt: 0,
            },
          ],
        });
      });

      expect((await workerStatus())?.kind).toBe("running");
      await t.run(async (ctx) => {
        const pendingCompletions = await ctx.db
          .query("pendingCompletion")
          .withIndex("workId", (q) => q.eq("workId", workId))
          .collect();
        expect(pendingCompletions).toHaveLength(1);
        expect(pendingCompletions[0].retry).toBe(false);
      });
    });

    it("should ping after inserting a retry completion even when saturated", async () => {
      const workId = await seedSaturatedRunningWork({
        maxAttempts: 3,
        initialBackoffMs: 100,
        base: 2,
      });
      expect(await workerStatus()).toBeNull();

      await t.run(async (ctx) => {
        await completeHandler(ctx, {
          jobs: [
            {
              workId,
              runResult: { kind: "failed", error: "test error" },
              attempt: 0,
            },
          ],
        });
      });

      expect((await workerStatus())?.kind).toBe("running");
      await t.run(async (ctx) => {
        const pendingCompletions = await ctx.db
          .query("pendingCompletion")
          .withIndex("workId", (q) => q.eq("workId", workId))
          .collect();
        expect(pendingCompletions).toHaveLength(1);
        expect(pendingCompletions[0].retry).toBe(true);
      });
    });

    it("should call onComplete handler for successful jobs", async () => {
      // Create a spy on runMutation
      // const runMutationSpy = vi.fn();
      const schedulerSpy = vi.fn();

      // Enqueue a work item with onComplete handler
      const workId = await t.mutation(api.lib.enqueue, {
        fnHandle: "testHandle",
        fnName: "testFunction",
        fnArgs: { test: "data" },
        fnType: "mutation",
        runAt: Date.now(),
        config: {
          maxParallelism: 10,
          logLevel: "WARN",
        },
        onComplete: {
          fnHandle: "testOnComplete",
          context: { someContext: "value" },
        },
      });

      // Simulate a successful job completion with a spy on runMutation
      await t.run(async (ctx) => {
        // Create a modified context with a spy on runMutation
        const spyCtx = {
          ...ctx,
          // runMutation: runMutationSpy,
          scheduler: {
            ...ctx.scheduler,
            runAfter: schedulerSpy,
          },
        };

        await completeHandler(spyCtx, {
          jobs: [
            {
              workId,
              runResult: { kind: "success", returnValue: "test result" },
              attempt: 0,
            },
          ],
        });

        // Verify onComplete was called with the right arguments
        expect(schedulerSpy).toHaveBeenCalledWith(
          0,
          "testOnComplete",
          expect.objectContaining({
            workId,
            context: { someContext: "value" },
            result: { kind: "success", returnValue: "test result" },
          }),
        );
      });
    });

    it("should handle multiple jobs in a single call", async () => {
      // Enqueue multiple work items
      const workId1 = await t.mutation(api.lib.enqueue, {
        fnHandle: "testHandle",
        fnName: "testFunction",
        fnArgs: { test: 1 },
        fnType: "mutation",
        runAt: Date.now(),
        config: {
          maxParallelism: 10,
          logLevel: "WARN",
        },
      });

      const workId2 = await t.mutation(api.lib.enqueue, {
        fnHandle: "testHandle",
        fnName: "testFunction",
        fnArgs: { test: 2 },
        fnType: "mutation",
        runAt: Date.now(),
        config: {
          maxParallelism: 10,
          logLevel: "WARN",
        },
        retryBehavior: {
          maxAttempts: 3,
          initialBackoffMs: 100,
          base: 2,
        },
      });

      // Simulate completion of multiple jobs
      await t.run(async (ctx) => {
        await completeHandler(ctx, {
          jobs: [
            {
              workId: workId1,
              runResult: { kind: "success", returnValue: "result 1" },
              attempt: 0,
            },
            {
              workId: workId2,
              runResult: { kind: "failed", error: "error 2" },
              attempt: 0,
            },
          ],
        });
      });

      // Verify both jobs were processed correctly
      await t.run(async (ctx) => {
        // First job should be deleted
        const work1 = await ctx.db.get("work", workId1);
        expect(work1).toBeNull();

        // Second job should still exist (for retry)
        const work2 = await ctx.db.get("work", workId2);
        expect(work2).not.toBeNull();
        expect(work2?.attempts).toBe(1);

        // Both should have pendingCompletion entries
        const pendingCompletions = await ctx.db
          .query("pendingCompletion")
          .collect();
        expect(pendingCompletions).toHaveLength(2);
      });
    });

    it("should handle mismatched attempt numbers", async () => {
      // Enqueue a work item
      const workId = await t.mutation(api.lib.enqueue, {
        fnHandle: "testHandle",
        fnName: "testFunction",
        fnArgs: { test: "data" },
        fnType: "mutation",
        runAt: Date.now(),
        config: {
          maxParallelism: 10,
          logLevel: "WARN",
        },
      });

      // Update the work to have a different attempt number
      await t.run(async (ctx) => {
        const work = await ctx.db.get("work", workId);
        if (work) {
          await ctx.db.patch("work", work._id, { attempts: 5 });
        }
      });

      // Simulate a job completion with mismatched attempt number
      await t.run(async (ctx) => {
        await completeHandler(ctx, {
          jobs: [
            {
              workId,
              runResult: { kind: "success", returnValue: "test result" },
              attempt: 0, // Mismatched with the work's attempt number (5)
            },
          ],
        });
      });

      // Verify work was not modified
      await t.run(async (ctx) => {
        const work = await ctx.db.get("work", workId);
        expect(work).not.toBeNull();
        expect(work?.attempts).toBe(5); // Should remain unchanged
      });

      // Verify no pendingCompletion was created
      await t.run(async (ctx) => {
        const pendingCompletions = await ctx.db
          .query("pendingCompletion")
          .withIndex("workId", (q) => q.eq("workId", workId))
          .collect();
        expect(pendingCompletions).toHaveLength(0);
      });
    });

    it("should only process the first call with the same attempt number for retries", async () => {
      // Enqueue a work item with retry behavior
      const workId = await t.mutation(api.lib.enqueue, {
        fnHandle: "testHandle",
        fnName: "testFunction",
        fnArgs: { test: "data" },
        fnType: "mutation",
        runAt: Date.now(),
        config: {
          maxParallelism: 10,
          logLevel: "WARN",
        },
        retryBehavior: {
          maxAttempts: 3,
          initialBackoffMs: 100,
          base: 2,
        },
      });

      // First call to completeHandler with a failed result
      await t.run(async (ctx) => {
        await completeHandler(ctx, {
          jobs: [
            {
              workId,
              runResult: { kind: "failed", error: "first error" },
              attempt: 0,
            },
          ],
        });
      });

      // Verify the first call was processed correctly
      await t.run(async (ctx) => {
        // Work should still exist (for retry)
        const work = await ctx.db.get("work", workId);
        expect(work).not.toBeNull();
        expect(work?.attempts).toBe(1); // Incremented from 0

        // pendingCompletion should be created with retry=true
        const pendingCompletions = await ctx.db
          .query("pendingCompletion")
          .withIndex("workId", (q) => q.eq("workId", workId))
          .collect();
        expect(pendingCompletions).toHaveLength(1);
        expect(pendingCompletions[0].runResult.kind).toBe("failed");
        expect(pendingCompletions[0].retry).toBe(true);
        assert(pendingCompletions[0].runResult.kind === "failed");
        // Check the error message from the first call
        expect(pendingCompletions[0].runResult.error).toBe("first error");
      });

      // Create a spy to track if the second call processes anything
      const runMutationSpy = vi.fn();

      // Second call to completeHandler with the same attempt number
      await t.run(async (ctx) => {
        // Create a modified context with a spy on runMutation
        const spyCtx = {
          ...ctx,
          runMutation: runMutationSpy,
        };

        await completeHandler(spyCtx, {
          jobs: [
            {
              workId,
              runResult: { kind: "failed", error: "second error" },
              attempt: 0, // Same attempt number as the first call
            },
          ],
        });
      });

      // Verify the second call was not processed
      await t.run(async (ctx) => {
        // Work should still have the same attempt count
        const work = await ctx.db.get("work", workId);
        expect(work).not.toBeNull();
        expect(work?.attempts).toBe(1); // Still 1, not incremented again

        // No additional pendingCompletion should be created
        const pendingCompletions = await ctx.db
          .query("pendingCompletion")
          .withIndex("workId", (q) => q.eq("workId", workId))
          .collect();
        expect(pendingCompletions).toHaveLength(1);
        expect(pendingCompletions[0].runResult.kind).toBe("failed");
        assert(pendingCompletions[0].runResult.kind === "failed");
        expect(pendingCompletions[0].retry).toBe(true);
        expect(pendingCompletions[0].runResult.error).toBe("first error");

        // The runMutation spy should not have been called
        expect(runMutationSpy).not.toHaveBeenCalled();
      });
    });
  });
});
