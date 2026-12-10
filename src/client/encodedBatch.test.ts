import {
  defineSchema,
  defineTable,
  type FunctionReference,
  queryGeneric,
} from "convex/server";
import { convexToJson, getConvexSize, v, type Value } from "convex/values";
import { defineTestApp, type TestConvexRoot } from "convex-test";
import batchWorker from "@convex-dev/batch-worker/test";
import { afterEach, beforeEach, describe, expect, test, vi } from "vitest";
import componentSchema from "../component/schema.js";
import type { ComponentApi } from "../component/_generated/component.js";
import { vOnCompleteArgs, Workpool } from "./index.js";

const TIMEOUT = 300_000;

const inspect = {
  state: queryGeneric({
    args: {},
    handler: async (ctx) => {
      const scheduled = await ctx.db.system
        .query("_scheduled_functions")
        .collect();
      return {
        files: (await ctx.db.system.query("_storage").collect()).length,
        payloads: (await ctx.db.query("payload").collect()).length,
        work: (await ctx.db.query("work").collect()).length,
        failedScheduled: scheduled
          .filter((s) => s.state.kind === "failed")
          .map((s) => s.name),
      };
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
      {
        files: number;
        payloads: number;
        work: number;
        failedScheduled: string[];
      }
    >;
  };
};
function register(t: TestConvexRoot<any>, name: string) {
  batchWorker.register(t, `${name}/batchWorker`);
  return t.registerComponent(name, componentSchema, {
    ...componentModules,
    "../component/testInspect.ts": async () => inspect,
  }) as unknown as ComponentApi & Inspect;
}

const schema = defineSchema({
  events: defineTable({
    key: v.string(),
    kind: v.union(v.literal("run"), v.literal("callback")),
    resultKind: v.optional(v.string()),
    contextSize: v.optional(v.number()),
    returnSize: v.optional(v.number()),
  }).index("key", ["key"]),
});
const app = defineTestApp({ schema, components: { workpool: { register } } });

const fixtures = {
  action: app.internalAction({
    args: { key: v.string(), payload: v.optional(v.any()) },
    handler: async (ctx, args): Promise<Value> => {
      await ctx.runMutation(refs.recordRun, { key: args.key });
      return "done";
    },
  }),
  recordRun: app.internalMutation({
    args: { key: v.string() },
    handler: async (ctx, { key }) => {
      await ctx.db.insert("events", { key, kind: "run" });
    },
  }),
  onComplete: app.internalMutation({
    args: vOnCompleteArgs(v.any()),
    handler: async (ctx, { context, result }) => {
      await ctx.db.insert("events", {
        key: context?.key ?? "none",
        kind: "callback",
        resultKind: result.kind,
        contextSize: getConvexSize(context ?? null),
        ...(result.kind === "success"
          ? { returnSize: getConvexSize(result.returnValue) }
          : {}),
      });
    },
  }),
};
const { internal, createTest } = app.defineModules({ fixtures });
const refs = internal.fixtures;
const pool = new Workpool(app.components.workpool, { maxParallelism: 20 });

/** Random floats, like embeddings: JSON is about 2.1x getConvexSize. */
function floats(key: string, size: number) {
  const n = Math.floor((size - 30) / 9);
  return {
    key,
    payload: Array.from({ length: n }, () => 0.1234567890123456),
  };
}

describe("encoded batch sizing", () => {
  let t: ReturnType<typeof createTest>;
  beforeEach(() => {
    vi.useFakeTimers();
    t = createTest({ transactionLimits: true });
  });
  afterEach(() => vi.useRealTimers());
  const drain = () => t.finishAllScheduledFunctions(vi.runAllTimers);
  const state = () => t.query(app.components.workpool.testInspect.state, {});
  const events = (key: string) =>
    t.query((ctx) =>
      ctx.db
        .query("events")
        .withIndex("key", (q) => q.eq("key", key))
        .collect(),
    );

  test.each(["floats", "int64", "escaped UTF-8", "context"])(
    "splits %s from an action by encoded bytes",
    async (kind) => {
      // 7 x ~1.14 MB by getConvexSize fits the client's 8 MB / 10 file split,
      // but each file is ~2.4 MB of JSON, so one call needs ~17 MB of files.
      const value =
        kind === "int64"
          ? {
              key: "k",
              payload: Array.from(
                { length: 126_660 },
                () => 1234567890123456789n,
              ),
            }
          : kind === "escaped UTF-8"
            ? { key: "k", payload: "\u0000é".repeat(380_000) }
            : floats("k", 1_140_000);
      const items = Array.from({ length: 7 }, () =>
        kind === "context" ? { key: "k" } : value,
      );
      const options =
        kind === "context"
          ? { onComplete: refs.onComplete, context: value }
          : {};
      const encoded = new TextEncoder().encode(
        JSON.stringify(convexToJson(value)),
      ).byteLength;
      expect(encoded * items.length).toBeGreaterThan(16 * 1024 * 1024);
      const total = items.reduce((s, i) => s + getConvexSize(i), 0);
      expect(total).toBeLessThan(8_000_000);
      // Splitting calls inside one mutation still shares its file budget.
      await expect(
        t.mutation((ctx) =>
          pool.enqueueActionBatch(ctx, refs.action, items, options),
        ),
      ).rejects.toThrow(/Not enough file storage/);
      expect(await state()).toMatchObject({ files: 0, work: 0 });
      await t.action((ctx) =>
        pool.enqueueActionBatch(ctx, refs.action, items, options),
      );
      await drain();
      expect(await events("k")).toHaveLength(kind === "context" ? 14 : 7);
      expect(await state()).toMatchObject({ files: 0, work: 0 });
    },
    TIMEOUT,
  );
});
