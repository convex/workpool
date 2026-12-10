import {
  createFunctionHandle,
  makeFunctionReference,
  type FunctionArgs,
} from "convex/server";
import { convexTest } from "convex-test";
import { getConvexSize, v } from "convex/values";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import batchWorker from "@convex-dev/batch-worker/test";
import { api, internal } from "./_generated/api.js";
import type { Id } from "./_generated/dataModel.js";
import {
  action,
  internalMutation,
  mutation,
  type MutationCtx,
} from "./_generated/server.js";
import schema from "./schema.js";
import { modules } from "./setup.test.js";
import { MINUTE, SECOND, HOUR, vResult } from "./shared.js";

const BIG = 1_100_000;
const userRan = vi.fn<(name: string) => void>();
const onCompleteRan =
  vi.fn<
    (context: string, kind: string, returnSize: number, ctxSize: number) => void
  >();
const completeFaults = new Map<string, number>();

function setup() {
  const t = convexTest({
    schema,
    modules: {
      ...modules,
      "./complete.ts": async () => {
        const actual = await import("./complete.js");
        return {
          ...actual,
          complete: internalMutation({
            args: { jobs: v.array(actual.vCompleteJob) },
            handler: async (ctx, args) => {
              for (const job of args.jobs as { workId: string }[]) {
                const remaining = completeFaults.get(job.workId) ?? 0;
                if (remaining > 0) {
                  completeFaults.set(job.workId, remaining - 1);
                  throw new Error("injected: complete failed");
                }
              }
              return actual.completeHandler(ctx, args as never);
            },
          }),
        };
      },
      "./userFns.ts": async () => ({
        write: mutation({
          args: {},
          handler: async (ctx) => {
            await ctx.db.insert("payload", { args: { effect: "work" } });
            return "r".repeat(BIG);
          },
        }),
        exhaust: mutation({
          args: {},
          handler: async (ctx) => {
            await ctx.db.insert("payload", {
              args: { effect: "committed work" },
            });
            // No room to spill the result. Scheduling it after the user's
            // 10 MiB call exceeds the transaction's 16 MiB scheduler budget.
            for (let i = 0; i < 10; i++)
              await ctx.storage.store(new Blob(["x"]));
            await ctx.scheduler.runAfter(
              HOUR,
              makeFunctionReference<"mutation">("userFns:work"),
              { name: "scheduled by work", pad: "s".repeat(10 * 1024 * 1024) },
            );
            return "r".repeat(7 * 1024 * 1024);
          },
        }),
        work: mutation({
          args: { name: v.string(), pad: v.optional(v.string()) },
          handler: async (_ctx, { name }) => {
            userRan(name);
            return "r".repeat(BIG);
          },
        }),
        act: action({
          args: { name: v.string(), pad: v.optional(v.string()) },
          handler: async (_ctx, { name }) => {
            userRan(name);
            return "r".repeat(BIG);
          },
        }),
        onComplete: mutation({
          args: { workId: v.string(), context: v.any(), result: vResult },
          handler: async (_ctx, { context, result }) => {
            onCompleteRan(
              context?.name,
              result.kind,
              result.kind === "success" ? getConvexSize(result.returnValue) : 0,
              getConvexSize(context ?? null),
            );
          },
        }),
      }),
    },
    transactionLimits: true,
  });
  batchWorker.register(t);
  return t;
}
type T = ReturnType<typeof setup>;

async function enqueue(
  t: T,
  name: string,
  opts: { action?: boolean; bigArgs?: boolean; bigContext?: boolean } = {},
) {
  const h = await t.run(async () => ({
    work: await createFunctionHandle(
      makeFunctionReference<"mutation">("userFns:work"),
    ),
    act: await createFunctionHandle(
      makeFunctionReference<"action">("userFns:act"),
    ),
    onComplete: await createFunctionHandle(
      makeFunctionReference<"mutation">("userFns:onComplete"),
    ),
  }));
  return t.mutation(api.lib.enqueue, {
    fnHandle: opts.action ? h.act : h.work,
    fnName: name,
    fnArgs: { name, ...(opts.bigArgs ? { pad: "a".repeat(BIG) } : {}) },
    fnType: opts.action ? "action" : "mutation",
    runAt: Date.now(),
    config: { maxParallelism: 1, logLevel: "ERROR" },
    onComplete: {
      fnHandle: h.onComplete,
      context: { name, ...(opts.bigContext ? { pad: "c".repeat(BIG) } : {}) },
    },
  });
}

async function drive(t: T, ms: number) {
  for (let elapsed = 0; elapsed < ms; elapsed += 2 * SECOND) {
    vi.advanceTimersByTime(2 * SECOND);
    await t.finishInProgressScheduledFunctions();
  }
}
const files = (t: T) =>
  t.run(
    async (ctx) => (await ctx.db.system.query("_storage").collect()).length,
  );
const deadLetters = async (t: T) =>
  (await t.query(internal.deadLetter.list, {})).page;
const workDoc = (t: T, id: Id<"work">) =>
  t.run(async (ctx) => ctx.db.get("work", id));

describe("file-backed completion recovery", () => {
  beforeEach(() => {
    vi.useFakeTimers();
    userRan.mockClear();
    onCompleteRan.mockClear();
    completeFaults.clear();
  });
  afterEach(() => {
    vi.restoreAllMocks();
    vi.useRealTimers();
  });

  it("a failed complete re-run once still delivers the file-backed return value", async () => {
    const t = setup();
    const a = await enqueue(t, "A", { bigArgs: true, bigContext: true });
    completeFaults.set(a, 1);
    await drive(t, 10 * MINUTE);
    expect(userRan).toHaveBeenCalledTimes(1);
    expect(onCompleteRan).toHaveBeenCalledTimes(1);
    const [, kind, returnSize, ctxSize] = onCompleteRan.mock.calls[0]!;
    expect(kind).toBe("success");
    expect(returnSize).toBeGreaterThan(1_000_000);
    expect(ctxSize).toBeGreaterThan(1_000_000);
    expect(await files(t)).toBe(0);
  });

  it("deadLetter.retry delivers the file-backed return value and cleans up", async () => {
    const t = setup();
    const a = await enqueue(t, "A", { bigArgs: true, bigContext: true });
    completeFaults.set(a, 2);
    await drive(t, 10 * MINUTE);
    const [letter] = await deadLetters(t);
    expect(letter).toMatchObject({ workId: a, resultAvailable: true });
    expect(await files(t)).toBe(3); // args, context, return value
    await t.mutation(internal.deadLetter.retry, { id: letter!.id });
    await drive(t, 10 * SECOND);
    expect(onCompleteRan).toHaveBeenCalledTimes(1);
    expect(onCompleteRan.mock.calls[0]![2]).toBeGreaterThan(1_000_000);
    expect(await files(t)).toBe(0);
  });

  it("deadLetter.discard deletes args, context and return value files", async () => {
    const t = setup();
    const a = await enqueue(t, "A", { bigArgs: true, bigContext: true });
    const work = await workDoc(t, a);
    expect(work?.argsFileId).toBeDefined();
    expect(work?.contextFileId).toBeDefined();
    completeFaults.set(a, 2);
    await drive(t, 10 * MINUTE);
    const [letter] = await deadLetters(t);
    expect(letter).toMatchObject({ workId: a });
    await t.mutation(internal.deadLetter.discard, { id: letter!.id });
    expect(await workDoc(t, a)).toBeNull();
    expect(await deadLetters(t)).toEqual([]);
    expect(await files(t)).toBe(0);
  });

  it("an action whose inline complete fails spills its return value from the action and delivers it", async () => {
    const t = setup();
    const a = await enqueue(t, "A", { action: true });
    // The inline complete fails; the fallback scheduled complete succeeds.
    completeFaults.set(a, 1);
    await drive(t, 10 * MINUTE);
    expect(userRan).toHaveBeenCalledTimes(1);
    expect(onCompleteRan).toHaveBeenCalledTimes(1);
    expect(onCompleteRan.mock.calls[0]![1]).toBe("success");
    expect(onCompleteRan.mock.calls[0]![2]).toBeGreaterThan(1_000_000);
    expect(await files(t)).toBe(0);
    // The fallback complete's args held a file id, not the 1.1 MB value.
    const maxArgs = await t.run(async (ctx) =>
      Math.max(
        ...(await ctx.db.system.query("_scheduled_functions").collect())
          .filter((s) => s.name.endsWith("complete"))
          .map((s) => getConvexSize(s.args)),
      ),
    );
    expect(maxArgs).toBeLessThan(10_000);
  });

  it("discarding a dead-lettered action deletes the file it spilled", async () => {
    const t = setup();
    const a = await enqueue(t, "A", { action: true, bigArgs: true });
    completeFaults.set(a, 3); // inline, fallback, rerun
    await drive(t, 10 * MINUTE);
    const [letter] = await deadLetters(t);
    expect(letter).toMatchObject({ workId: a, resultAvailable: true });
    await t.mutation(internal.deadLetter.discard, { id: letter!.id });
    expect(await files(t)).toBe(0);
  });

  it("discard cleans up after scheduler retention removes the completion", async () => {
    const t = setup();
    const id = await enqueue(t, "retention", {
      bigArgs: true,
      bigContext: true,
    });
    completeFaults.set(id, 2);
    await drive(t, 10 * MINUTE);
    const [letter] = await deadLetters(t);
    // Simulate the result becoming unavailable, without depending on test
    // scheduler retention (which convex-test doesn't implement).
    await t.run(async (ctx) => {
      await ctx.db.patch("deadLetter", letter!.id, { completionId: undefined });
      await ctx.db.patch("work", id, { completionId: undefined });
    });
    expect(await deadLetters(t)).toMatchObject([{ resultAvailable: false }]);
    await expect(
      t.mutation(internal.deadLetter.retry, { id: letter!.id }),
    ).rejects.toThrow(/no longer available/);
    await t.mutation(internal.deadLetter.discard, { id: letter!.id });
    expect(await files(t)).toBe(0);
    expect(onCompleteRan).not.toHaveBeenCalled();
  });

  it("a success scheduling error rolls back the mutation, files and scheduled work", async () => {
    const t = setup();
    const { workId, fnHandle } = await t.run(async (ctx) => {
      const fnHandle = await createFunctionHandle(
        makeFunctionReference<"mutation">("userFns:exhaust"),
      );
      const workId = await ctx.db.insert("work", {
        fnHandle,
        fnType: "mutation",
        fnName: "exhaust",
        fnArgs: {},
        attempts: 0,
      });
      return { workId, fnHandle };
    });
    await expect(
      t.mutation(internal.worker.runMutationWrapper, {
        workId,
        fnHandle,
        fnArgs: {},
        fnType: "mutation",
        attempt: 0,
        logLevel: "ERROR",
      }),
    ).rejects.toThrow(/scheduled|limit/i);
    expect(await workDoc(t, workId)).toMatchObject({ attempts: 0 });
    expect(await files(t)).toBe(0);
    await t.run(async (ctx) => {
      expect(await ctx.db.query("payload").collect()).toEqual([]);
      expect(
        await ctx.db.system.query("_scheduled_functions").collect(),
      ).toEqual([]);
    });
  });

  it("a catchable success scheduling error cannot commit work with a failed result", async () => {
    const t = setup();
    const { workId, fnHandle } = await t.run(async (ctx) => {
      const fnHandle = await createFunctionHandle(
        makeFunctionReference<"mutation">("userFns:write"),
      );
      const workId = await ctx.db.insert("work", {
        fnHandle,
        fnType: "mutation",
        fnName: "write",
        fnArgs: {},
        attempts: 0,
      });
      return { workId, fnHandle };
    });
    const { runMutationWrapper } = await import("./worker.js");
    const handler = (
      runMutationWrapper as unknown as {
        _handler: (
          ctx: MutationCtx,
          args: FunctionArgs<typeof internal.worker.runMutationWrapper>,
        ) => Promise<void>;
      }
    )._handler;
    await expect(
      t.run(async (ctx) => {
        // One recoverable scheduler error: if caught with the user handler's
        // error, the second (failed-result) scheduling call would succeed.
        vi.spyOn(ctx.scheduler, "runAfter").mockRejectedValueOnce(
          new Error("injected scheduling failure"),
        );
        await handler(ctx, {
          workId,
          fnHandle,
          fnArgs: {},
          fnType: "mutation",
          attempt: 0,
          logLevel: "ERROR",
        });
      }),
    ).rejects.toThrow(/injected scheduling failure/);
    await t.run(async (ctx) => {
      expect(await ctx.db.query("payload").collect()).toEqual([]);
      expect(await ctx.db.system.query("_storage").collect()).toEqual([]);
      expect(
        await ctx.db.system.query("_scheduled_functions").collect(),
      ).toEqual([]);
      expect(await ctx.db.get("work", workId)).toMatchObject({ attempts: 0 });
    });
  });

  it("a small-args job durably owns its large result before completion", async () => {
    const t = setup();
    const id = await enqueue(t, "return only");
    completeFaults.set(id, 2);
    await drive(t, 10 * MINUTE);
    const work = await workDoc(t, id);
    expect(work?.argsFileId).toBeUndefined();
    expect(work?.contextFileId).toBeUndefined();
    expect(work?.returnValueFileId).toBeDefined();
    const storedSize = await t.run(
      async (ctx) => (await ctx.storage.get(work!.returnValueFileId!))?.size,
    );
    expect(storedSize).toBeGreaterThan(BIG);
    const [letter] = await deadLetters(t);
    await t.mutation(internal.deadLetter.discard, { id: letter!.id });
    expect(await files(t)).toBe(0);
  });

  it("discard supports prototype rows with the return file only in scheduled args", async () => {
    const t = setup();
    const id = await enqueue(t, "old prototype");
    completeFaults.set(id, 2);
    await drive(t, 10 * MINUTE);
    await t.run((ctx) =>
      ctx.db.patch("work", id, { returnValueFileId: undefined }),
    );
    const [letter] = await deadLetters(t);
    await t.mutation(internal.deadLetter.discard, { id: letter!.id });
    expect(await files(t)).toBe(0);
  });

  it("nothing leaks on the happy path", async () => {
    const t = setup();
    await enqueue(t, "A", { bigArgs: true, bigContext: true });
    await enqueue(t, "B", { action: true, bigArgs: true, bigContext: true });
    await drive(t, MINUTE);
    expect(onCompleteRan).toHaveBeenCalledTimes(2);
    expect(await files(t)).toBe(0);
  });
});
