/**
 * Args, onComplete context and return values too large for a document go to
 * file storage. These run real jobs and callbacks through the client with
 * Convex's per-transaction limits enforced, and check after every test that
 * the component left no files, payload documents or work behind.
 */
import {
  defineSchema,
  defineTable,
  type FunctionReference,
  mutationGeneric,
  queryGeneric,
} from "convex/server";
import { convexToJson, getConvexSize, v, type Value } from "convex/values";
import { defineTestApp, type TestConvexRoot } from "convex-test";
import batchWorker from "@convex-dev/batch-worker/test";
import { afterEach, beforeEach, describe, expect, test, vi } from "vitest";
import componentSchema from "../component/schema.js";
import type { ComponentApi } from "../component/_generated/component.js";
import { FILE_STORAGE_THRESHOLD } from "../component/shared.js";
import { vOnCompleteArgs, type WorkId, Workpool } from "./index.js";

const MiB = 1 << 20;
const TIMEOUT = 120_000;

type Placement = "inline" | "doc" | "file" | "none";
type InspectState = {
  files: number;
  payloads: number;
  work: { args: Placement; context: Placement }[];
  maxScheduledArgsSize: number;
};

// Reads the component's own tables.
const inspect = {
  state: queryGeneric({
    args: {},
    handler: async (ctx): Promise<InspectState> => {
      const work = await ctx.db.query("work").collect();
      const scheduled = await ctx.db.system
        .query("_scheduled_functions")
        .collect();
      return {
        files: (await ctx.db.system.query("_storage").collect()).length,
        payloads: (await ctx.db.query("payload").collect()).length,
        work: await Promise.all(
          work.map(async (w) => {
            const payload = w.payloadId
              ? await ctx.db.get("payload", w.payloadId)
              : null;
            return {
              args: w.argsFileId
                ? "file"
                : w.fnArgs !== undefined
                  ? "inline"
                  : payload?.args !== undefined
                    ? "doc"
                    : "none",
              context: w.contextFileId
                ? "file"
                : w.onComplete?.context !== undefined
                  ? "inline"
                  : payload?.context !== undefined
                    ? "doc"
                    : "none",
            } as const;
          }),
        ),
        maxScheduledArgsSize: Math.max(
          0,
          ...scheduled.map((s) => getConvexSize(s.args)),
        ),
      };
    },
  }),
  /** Like deleting the component's files from the dashboard. */
  deleteFiles: mutationGeneric({
    args: {},
    handler: async (ctx) => {
      for (const file of await ctx.db.system.query("_storage").collect()) {
        await ctx.storage.delete(file._id);
      }
    },
  }),
};
const componentModules = import.meta.glob("../component/**/*.ts");
type Inspect = {
  testInspect: {
    state: FunctionReference<
      "query",
      "public",
      Record<string, never>,
      InspectState
    >;
    deleteFiles: FunctionReference<"mutation", "public">;
  };
};
function register(t: TestConvexRoot<any>, name: string) {
  batchWorker.register(t, `${name}/batchWorker`);
  return t.registerComponent(name, componentSchema, {
    ...componentModules,
    "../component/testInspect.ts": async () => inspect,
  }) as unknown as ComponentApi & Inspect;
}

// Values that only survive an exact round trip.
const SPECIAL = {
  negativeZero: -0,
  nan: NaN,
  infinity: -Infinity,
  big: 1234567890123456789n,
  bytes: new Uint8Array([0, 1, 254, 255]).buffer,
  nested: [null, true, { text: 'é😀\u0000"\\' }],
};
const encode = (value: Value | undefined) =>
  JSON.stringify(convexToJson(value ?? null));
const SPECIAL_JSON = encode(SPECIAL);

/** A value whose getConvexSize is exactly `size`. */
function sized<T extends Value>(make: (filler: string) => T, size: number): T {
  const base = getConvexSize(make(""));
  if (size < base) throw new Error(`size ${size} is below ${base}`);
  return make("x".repeat(size - base));
}
const blob = (tag: string) => (filler: string) => ({
  tag,
  special: SPECIAL,
  filler,
});
/** Checks a value made by `blob` survived intact. */
function intact(value: unknown, tag: string): boolean {
  const v = value as { tag?: string; special?: Value; filler?: string };
  return (
    v?.tag === tag &&
    encode(v.special) === SPECIAL_JSON &&
    typeof v.filler === "string" &&
    /^x*$/.test(v.filler)
  );
}

const schema = defineSchema({
  events: defineTable({
    key: v.string(),
    kind: v.union(v.literal("run"), v.literal("callback")),
    workId: v.optional(v.string()),
    resultKind: v.optional(v.string()),
    error: v.optional(v.string()),
    size: v.optional(v.number()),
    intact: v.optional(v.boolean()),
    contextSize: v.optional(v.number()),
    contextIntact: v.optional(v.boolean()),
    returnSize: v.optional(v.number()),
    returnIntact: v.optional(v.boolean()),
  }).index("key", ["key"]),
});
const app = defineTestApp({ schema, components: { workpool: { register } } });

const runArgs = {
  key: v.string(),
  payload: v.optional(v.any()),
  returnSize: v.optional(v.number()),
  fail: v.optional(v.boolean()),
  failures: v.optional(v.number()),
  // Files the job stores itself, using up its transaction's file budget.
  storeFiles: v.optional(v.number()),
};
type RunArgs = { key: string; payload?: Value; returnSize?: number } & Record<
  string,
  Value
>;
const returnValue = (returnSize: number | undefined) =>
  returnSize === undefined ? "done" : sized(blob("return"), returnSize);

/** Every onComplete call, including ones whose writes rolled back. */
const callbackLog: { contextSize: number; contextIntact: boolean }[] = [];

const fixtures = {
  recordRun: app.internalMutation({
    args: { key: v.string(), size: v.number(), intact: v.boolean() },
    returns: v.number(),
    handler: async (ctx, args) => {
      await ctx.db.insert("events", { ...args, kind: "run" });
      const runs = await ctx.db
        .query("events")
        .withIndex("key", (q) => q.eq("key", args.key))
        .collect();
      return runs.filter((e) => e.kind === "run").length;
    },
  }),
  action: app.internalAction({
    args: runArgs,
    handler: async (ctx, args): Promise<Value> => {
      const attempt: number = await ctx.runMutation(refs.recordRun, {
        key: args.key,
        size: getConvexSize(args),
        intact: args.payload === undefined || intact(args.payload, "args"),
      });
      if (args.fail || attempt <= (args.failures ?? 0)) {
        throw new Error("work failed");
      }
      return returnValue(args.returnSize);
    },
  }),
  mutation: app.internalMutation({
    args: runArgs,
    handler: async (ctx, args) => {
      await ctx.db.insert("events", {
        key: args.key,
        kind: "run",
        size: getConvexSize(args),
        intact: args.payload === undefined || intact(args.payload, "args"),
      });
      for (let i = 0; i < (args.storeFiles ?? 0); i++) {
        await ctx.storage.store(new Blob(["x"]));
      }
      if (args.fail) throw new Error("work failed");
      return returnValue(args.returnSize);
    },
  }),
  query: app.internalQuery({
    args: runArgs,
    handler: async (_ctx, args) => {
      if (args.payload !== undefined && !intact(args.payload, "args")) {
        throw new Error("args not intact");
      }
      if (args.fail) throw new Error("work failed");
      return returnValue(args.returnSize);
    },
  }),
  onComplete: app.internalMutation({
    args: vOnCompleteArgs(v.any()),
    handler: async (ctx, { workId, context, result }) => {
      const contextIntact =
        context?.payload === undefined || intact(context.payload, "context");
      callbackLog.push({
        contextSize: getConvexSize(context ?? null),
        contextIntact,
      });
      await ctx.db.insert("events", {
        key: context?.key ?? "none",
        kind: "callback",
        workId,
        resultKind: result.kind,
        ...(result.kind === "failed" ? { error: result.error } : {}),
        contextSize: getConvexSize(context ?? null),
        contextIntact,
        ...(result.kind === "success"
          ? {
              returnSize: getConvexSize(result.returnValue),
              returnIntact:
                result.returnValue === "done" ||
                intact(result.returnValue, "return"),
            }
          : {}),
      });
      if (context?.throw) throw new Error("callback failed");
    },
  }),
  /** Stores files in the caller's transaction, then enqueues. */
  enqueueAfterStoring: app.internalMutation({
    args: { files: v.number(), args: v.any() },
    handler: async (ctx, { files, args }) => {
      for (let i = 0; i < files; i++) {
        await ctx.storage.store(new Blob(["x"]));
      }
      await pool.enqueueAction(ctx, refs.action, args);
    },
  }),
};
const { internal, createTest } = app.defineModules({ fixtures });
const refs = internal.fixtures;
const pool = new Workpool(app.components.workpool, { maxParallelism: 20 });

type Kind = "action" | "mutation" | "query";
const SIZES = {
  small: 200,
  doc: 50_000,
  threshold: FILE_STORAGE_THRESHOLD,
  justOver: FILE_STORAGE_THRESHOLD + 1,
  oneMiB: MiB,
  nearMax: 16 * MiB - 64 * 1024,
};
type SizeName = keyof typeof SIZES;
const PLACEMENT: Record<SizeName, Placement> = {
  small: "inline",
  doc: "doc",
  threshold: "doc",
  justOver: "file",
  oneMiB: "file",
  nearMax: "file",
};

/** Job args of exactly `size` bytes, holding a checkable payload. */
function argsOfSize(key: string, size: number): RunArgs {
  return sized((filler) => ({ key, payload: blob("args")(filler) }), size);
}
function contextOfSize(key: string, size: number) {
  return sized((filler) => ({ key, payload: blob("context")(filler) }), size);
}

describe("large payloads", () => {
  let t: ReturnType<typeof createTest>;
  beforeEach(() => {
    vi.useFakeTimers();
    callbackLog.length = 0;
    t = createTest({ transactionLimits: true });
  });
  afterEach(async () => {
    await drain();
    // Nothing is left behind, whichever path the jobs took.
    expect(await state()).toMatchObject({ files: 0, payloads: 0, work: [] });
    vi.useRealTimers();
  });
  const drain = () => t.finishAllScheduledFunctions(vi.runAllTimers);
  const state = () => t.query(app.components.workpool.testInspect.state, {});
  const events = (key: string) =>
    t.query((ctx) =>
      ctx.db
        .query("events")
        .withIndex("key", (q) => q.eq("key", key))
        .collect(),
    );
  const callbacks = async (key: string) =>
    (await events(key)).filter((e) => e.kind === "callback");
  const runs = async (key: string) =>
    (await events(key)).filter((e) => e.kind === "run");

  function enqueue(
    kind: Kind,
    args: RunArgs,
    opts: {
      context?: Value;
      runAt?: number;
      retry?: { maxAttempts: number; initialBackoffMs: number; base: number };
    } = {},
  ) {
    const options = {
      onComplete: refs.onComplete,
      context: opts.context ?? { key: args.key },
      runAt: opts.runAt,
      retry: opts.retry,
    };
    return t.mutation((ctx) => {
      switch (kind) {
        case "action":
          return pool.enqueueAction(ctx, refs.action, args, options);
        case "mutation":
          return pool.enqueueMutation(ctx, refs.mutation, args, options);
        case "query":
          return pool.enqueueQuery(ctx, refs.query, args, options);
      }
    });
  }

  describe("args", () => {
    const cases = (["action", "mutation", "query"] as const).flatMap((kind) =>
      (Object.keys(SIZES) as SizeName[]).map((size) => [kind, size] as const),
    );
    test.each(cases)(
      "%s job with %s args",
      async (kind, sizeName) => {
        const size = SIZES[sizeName];
        const args = argsOfSize("k", size);
        expect(getConvexSize(args)).toBe(size);
        const id = await enqueue(kind, args);
        expect((await state()).work).toEqual([
          { args: PLACEMENT[sizeName], context: "inline" },
        ]);
        await drain();
        if (kind !== "query") {
          expect(await runs("k")).toMatchObject([{ size, intact: true }]);
        }
        expect(await callbacks("k")).toMatchObject([
          { workId: id, resultKind: "success", returnIntact: true },
        ]);
        // Args are passed by reference unless they're small.
        expect((await state()).maxScheduledArgsSize).toBeLessThan(10_000);
      },
      TIMEOUT,
    );

    test(
      "args over 16 MiB encoded are rejected before anything is stored",
      async () => {
        const args = argsOfSize("k", 16 * MiB + 1);
        await expect(enqueue("action", args)).rejects.toThrow(
          /Function arguments for function .* too large/,
        );
      },
      TIMEOUT,
    );
  });

  describe("onComplete context", () => {
    const cases = (["success", "failed", "canceled"] as const).flatMap(
      (result) =>
        (Object.keys(SIZES) as SizeName[]).map(
          (size) => [result, size] as const,
        ),
    );
    test.each(cases)(
      "%s callback gets %s context",
      async (result, sizeName) => {
        const size = SIZES[sizeName];
        const context = contextOfSize("k", size);
        const id = await enqueue(
          "action",
          { key: "k", fail: result === "failed" },
          {
            context,
            runAt: result === "canceled" ? Date.now() + 60_000 : undefined,
          },
        );
        expect((await state()).work).toEqual([
          { args: "inline", context: PLACEMENT[sizeName] },
        ]);
        if (result === "canceled") {
          await t.mutation((ctx) => pool.cancel(ctx, id));
        }
        await drain();
        expect(await callbacks("k")).toMatchObject([
          {
            workId: id,
            resultKind: result,
            contextSize: size,
            contextIntact: true,
          },
        ]);
        if (size > FILE_STORAGE_THRESHOLD) {
          expect((await state()).maxScheduledArgsSize).toBeLessThan(10_000);
        }
      },
      TIMEOUT,
    );

    test.each(["action", "mutation", "query"] as const)(
      "%s job with large args and context in separate files",
      async (kind) => {
        const args = argsOfSize("k", 2 * MiB);
        const context = contextOfSize("k", 3 * MiB);
        await enqueue(kind, args, { context });
        expect((await state()).work).toEqual([
          { args: "file", context: "file" },
        ]);
        await drain();
        expect(await callbacks("k")).toMatchObject([
          { resultKind: "success", contextSize: 3 * MiB, contextIntact: true },
        ]);
      },
      TIMEOUT,
    );

    test(
      "args and context that each fit a document, but not together",
      async () => {
        const args = argsOfSize("k", 600_000);
        const context = contextOfSize("k", 500_000);
        await enqueue("mutation", args, { context });
        // The larger one moves to a file.
        expect((await state()).work).toEqual([
          { args: "file", context: "doc" },
        ]);
        await drain();
        expect(await runs("k")).toMatchObject([
          { size: 600_000, intact: true },
        ]);
        expect(await callbacks("k")).toMatchObject([
          { contextSize: 500_000, contextIntact: true },
        ]);
      },
      TIMEOUT,
    );

    test(
      "a throwing inline callback is retried by runOnComplete with its context",
      async () => {
        const context = { ...contextOfSize("k", 2 * MiB), throw: true };
        await enqueue("action", { key: "k" }, { context });
        await drain();
        // Inline in `complete`, then once more from the scheduled runner. Both
        // threw, so their writes rolled back.
        const call = {
          contextSize: getConvexSize(context),
          contextIntact: true,
        };
        expect(callbackLog).toEqual([call, call]);
        expect(await callbacks("k")).toEqual([]);
      },
      TIMEOUT,
    );
  });

  describe("return values", () => {
    const sizes = [
      "small",
      "threshold",
      "justOver",
      "oneMiB",
      "nearMax",
    ] as const;
    const cases = (["mutation", "action", "query"] as const).flatMap((kind) =>
      sizes.map((size) => [kind, size] as const),
    );
    test.each(cases)(
      "%s job returning %s",
      async (kind, sizeName) => {
        const size = SIZES[sizeName];
        await enqueue(kind, { key: "k", returnSize: size });
        await drain();
        expect(await callbacks("k")).toMatchObject([
          { resultKind: "success", returnSize: size, returnIntact: true },
        ]);
        if (size > FILE_STORAGE_THRESHOLD) {
          // Large values stay out of scheduled function arguments.
          expect((await state()).maxScheduledArgsSize).toBeLessThan(10_000);
        }
      },
      TIMEOUT,
    );

    test(
      "a mutation job that used up the file budget passes its return value inline",
      async () => {
        await enqueue("mutation", {
          key: "k",
          returnSize: 2 * MiB,
          storeFiles: 10,
        });
        await drain();
        expect(await callbacks("k")).toMatchObject([
          { resultKind: "success", returnSize: 2 * MiB, returnIntact: true },
        ]);
      },
      TIMEOUT,
    );
  });

  describe("retries and cancelation", () => {
    test(
      "an action job reads its args file on every attempt",
      async () => {
        const retry = { maxAttempts: 3, initialBackoffMs: 10, base: 2 };
        await enqueue(
          "action",
          { ...argsOfSize("k", 2 * MiB), failures: 2 },
          { context: contextOfSize("k", 2 * MiB), retry },
        );
        await drain();
        expect(await runs("k")).toMatchObject(Array(3).fill({ intact: true }));
        expect(await callbacks("k")).toMatchObject([
          { resultKind: "success", contextIntact: true },
        ]);
      },
      TIMEOUT,
    );

    test(
      "retry exhaustion delivers the failure with large context",
      async () => {
        const retry = { maxAttempts: 3, initialBackoffMs: 10, base: 2 };
        await enqueue(
          "action",
          { ...argsOfSize("k", 2 * MiB), fail: true },
          { context: contextOfSize("k", 2 * MiB), retry },
        );
        await drain();
        expect(await runs("k")).toHaveLength(3);
        expect(await callbacks("k")).toMatchObject([
          { resultKind: "failed", error: "work failed", contextIntact: true },
        ]);
      },
      TIMEOUT,
    );

    test(
      "canceling more jobs with context files than one mutation can read",
      async () => {
        // Each enqueue is its own transaction, so each can store its files.
        const ids: WorkId[] = [];
        for (let i = 0; i < 12; i++) {
          ids.push(
            await enqueue("action", argsOfSize("k", 1.1 * MiB), {
              context: contextOfSize("k", 1.1 * MiB),
              runAt: Date.now() + 60_000,
            }),
          );
        }
        expect((await state()).files).toBe(24);
        // The loop completes all of these in one batch.
        await t.mutation(async (ctx) => {
          for (const id of ids) await pool.cancel(ctx, id);
        });
        await drain();
        const delivered = await callbacks("k");
        expect(delivered).toHaveLength(12);
        expect(
          delivered.every(
            (e) => e.resultKind === "canceled" && e.contextIntact,
          ),
        ).toBe(true);
      },
      TIMEOUT,
    );
  });

  describe("batches and the per-transaction file limits", () => {
    test(
      "a batch from an action can hold more files than one mutation",
      async () => {
        const items = Array.from({ length: 23 }, () =>
          argsOfSize("k", 1.1 * MiB),
        );
        const ids = await t.action((ctx) =>
          pool.enqueueActionBatch(ctx, refs.action, items, {
            onComplete: refs.onComplete,
            context: { key: "k" },
          }),
        );
        expect(ids).toHaveLength(23);
        await drain();
        expect(await runs("k")).toHaveLength(23);
        expect((await callbacks("k")).every((e) => e.resultKind === "success"));
      },
      TIMEOUT,
    );

    test(
      "a batch with a large shared context counts a file per job",
      async () => {
        const items = Array.from({ length: 6 }, () =>
          argsOfSize("k", 1.1 * MiB),
        );
        await t.action((ctx) =>
          pool.enqueueActionBatch(ctx, refs.action, items, {
            onComplete: refs.onComplete,
            context: contextOfSize("k", 1.1 * MiB),
          }),
        );
        await drain();
        expect(await callbacks("k")).toHaveLength(6);
      },
      TIMEOUT,
    );

    test(
      "enqueueing more large jobs than a mutation can store fails cleanly",
      async () => {
        const items = Array.from({ length: 11 }, () =>
          argsOfSize("k", 1.1 * MiB),
        );
        await expect(
          t.mutation((ctx) => pool.enqueueActionBatch(ctx, refs.action, items)),
        ).rejects.toThrow(/Not enough file storage left in this transaction/);
        expect(await state()).toMatchObject({ files: 0, work: [] });
      },
      TIMEOUT,
    );

    test(
      "a direct enqueueBatch call over the limit fails before storing",
      async () => {
        const items = Array.from({ length: 11 }, () => ({
          fnHandle: "function://unused",
          fnName: "unused",
          fnArgs: argsOfSize("k", 1.1 * MiB),
          fnType: "action" as const,
          runAt: Date.now(),
        }));
        await expect(
          t.mutation(app.components.workpool.lib.enqueueBatch, {
            items,
            config: {},
          }),
        ).rejects.toThrow(/11 job\(s\) need 11 file\(s\)/);
        expect(await state()).toMatchObject({ files: 0, work: [] });
      },
      TIMEOUT,
    );

    test(
      "enqueueing more bytes than a mutation can store fails cleanly",
      async () => {
        const items = Array.from({ length: 3 }, () => argsOfSize("k", 6 * MiB));
        await expect(
          t.mutation((ctx) => pool.enqueueActionBatch(ctx, refs.action, items)),
        ).rejects.toThrow(/Not enough file storage left in this transaction/);
        // From an action, each one gets its own mutation.
        await t.action((ctx) =>
          pool.enqueueActionBatch(ctx, refs.action, items),
        );
        await drain();
        expect(await runs("k")).toHaveLength(3);
      },
      TIMEOUT,
    );

    test(
      "enqueue explains when the caller already used the file budget",
      async () => {
        await expect(
          t.mutation(refs.enqueueAfterStoring, {
            files: 10,
            args: argsOfSize("k", 1.1 * MiB),
          }),
        ).rejects.toThrow(/only 0 file\(s\) and \d+ bytes are left/);
        // Args that fit a document don't need a file.
        await t.mutation(refs.enqueueAfterStoring, {
          files: 10,
          args: argsOfSize("k", 50_000),
        });
        await drain();
        expect(await runs("k")).toHaveLength(1);
      },
      TIMEOUT,
    );
  });

  describe("missing files", () => {
    test(
      "a job whose context file is gone still finishes",
      async () => {
        const id = await enqueue(
          "action",
          { key: "k" },
          { context: contextOfSize("k", 2 * MiB), runAt: Date.now() + 1000 },
        );
        await t.mutation(app.components.workpool.testInspect.deleteFiles, {});
        await drain();
        expect(await runs("k")).toHaveLength(1);
        // Like a missing payload document, the callback gets no context, which
        // its validator rejects.
        expect(callbackLog).toEqual([]);
        expect(await t.query((ctx) => pool.status(ctx, id))).toEqual({
          state: "finished",
        });
      },
      TIMEOUT,
    );

    test.each(["action", "query"] as const)(
      "a %s job whose args file is gone fails",
      async (kind) => {
        await enqueue(kind, argsOfSize("k", 2 * MiB), {
          runAt: Date.now() + 1000,
        });
        await t.mutation(app.components.workpool.testInspect.deleteFiles, {});
        await drain();
        expect(await runs("k")).toHaveLength(0);
        expect(await callbacks("k")).toMatchObject([
          { resultKind: "failed", error: expect.stringMatching(/is missing/) },
        ]);
      },
      TIMEOUT,
    );
  });

  describe("cleanup", () => {
    test.each(["clearOldWork", "clearPending"] as const)(
      "danger.%s deletes files",
      async (fn) => {
        await enqueue("action", argsOfSize("k", 2 * MiB), {
          context: contextOfSize("k", 2 * MiB),
          runAt: Date.now() + 60_000,
        });
        expect((await state()).files).toBe(2);
        await t.mutation(
          (
            app.components.workpool as unknown as Record<
              string,
              Record<string, FunctionReference<"mutation", "internal">>
            >
          ).danger[fn],
          { before: Date.now() + 1 },
        );
      },
      TIMEOUT,
    );
  });
});
