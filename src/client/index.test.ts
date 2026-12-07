import {
  type ApiFromModules,
  defineSchema,
  defineTable,
  internalActionGeneric,
  internalMutationGeneric,
  makeFunctionReference,
  type DataModelFromSchemaDefinition,
  type FunctionArgs,
  type FunctionReference,
  type GenericDataModel,
  type GenericMutationCtx,
} from "convex/server";
import { type Infer, type ObjectType, v } from "convex/values";
import { defineTestApp } from "convex-test";
import {
  afterEach,
  beforeEach,
  describe,
  expect,
  expectTypeOf,
  test,
  vi,
} from "vitest";
import workpool from "../test.js";
import type { api } from "../component/_generated/api.js";
import {
  type Continuation,
  continueWith,
  type EnqueueOptions,
  NonRetryableError,
  type OnCompleteArgs,
  type RetryOption,
  Workpool,
  type WorkId,
  type WorkpoolComponent,
  vContinuation,
  vOnCompleteArgs,
  vResult,
  vWorkId,
} from "./index.js";

const schema = defineSchema({
  events: defineTable({
    key: v.string(),
    kind: v.union(
      v.literal("attempt"),
      v.literal("work"),
      v.literal("callback"),
    ),
    workId: v.optional(vWorkId),
    result: v.optional(vResult),
    context: v.optional(v.any()),
  }).index("key", ["key"]),
});
const runArgs = {
  key: v.string(),
  fail: v.optional(v.boolean()),
  failures: v.optional(v.number()),
  nonRetryable: v.optional(v.boolean()),
  payload: v.optional(v.string()),
};
type RunArgs = ObjectType<typeof runArgs>;
type Context = { key: string; padding?: string; throw?: boolean };
// An application with real callback functions and a nested workpool component.
const app = defineTestApp({
  schema,
  components: {
    workpool,
  },
});

// Observe real callback execution while retaining Convex validation and rollback.
const callback = vi.fn(
  async (
    ctx: GenericMutationCtx<DataModelFromSchemaDefinition<typeof schema>>,
    args: OnCompleteArgs<Context | undefined> & { workId: WorkId },
  ) => {
    await ctx.db.insert("events", {
      key: args.context?.key ?? "default",
      kind: "callback",
      workId: args.workId,
      context: args.context,
      result: args.result,
    });
    if (args.context?.throw) {
      throw new Error("callback failed");
    }
    return null;
  },
);
let actionGate: Promise<void> | undefined;
const fixtures = {
  attempt: app.internalMutation({
    args: { key: v.string() },
    returns: v.number(),
    handler: async (ctx, { key }) => {
      await ctx.db.insert("events", { key, kind: "attempt" });
      const events = await ctx.db
        .query("events")
        .withIndex("key", (q) => q.eq("key", key))
        .collect();
      return events.filter((e) => e.kind === "attempt").length;
    },
  }),
  action: app.internalAction({
    args: runArgs,
    returns: v.string(),
    handler: async (ctx, args): Promise<string> => {
      const attempt = await ctx.runMutation(refs.attempt, { key: args.key });
      await actionGate;
      if (args.fail || attempt <= (args.failures ?? 0)) {
        if (args.nonRetryable) throw new NonRetryableError("work failed");
        throw new Error("work failed");
      }
      return "action result";
    },
  }),
  mutation: app.internalMutation({
    args: runArgs,
    returns: v.string(),
    handler: async (ctx, args) => {
      await ctx.db.insert("events", { key: args.key, kind: "work" });
      if (args.fail) throw new Error("work failed");
      return "mutation result";
    },
  }),
  query: app.internalQuery({
    args: runArgs,
    returns: v.string(),
    handler: async (_ctx, args) => {
      if (args.fail) throw new Error("work failed");
      return "query result";
    },
  }),
  complete: app.internalMutation({
    args: vOnCompleteArgs(
      v.object({
        key: v.string(),
        padding: v.optional(v.string()),
        throw: v.optional(v.boolean()),
      }),
    ),
    returns: v.null(),
    handler: callback,
  }),
  optionalComplete: app.internalMutation({
    args: vOnCompleteArgs(),
    returns: v.null(),
    handler: callback,
  }),
};
const { internal, createTest } = app.defineModules({ callbacks: fixtures });
const refs = internal.callbacks;
const pool = new Workpool(app.components.workpool, {
  maxParallelism: 3,
  logLevel: "ERROR",
});
const retries = { maxAttempts: 3, initialBackoffMs: 1, base: 2 };
type Kind = "action" | "mutation" | "query";
type Mode = "all" | "failed" | "canceled";
const ALL_KINDS = ["success", "failed", "canceled"] as const;
const excludeFilters = [
  undefined,
  [],
  ["success"],
  ["failed"],
  ["canceled"],
  ["success", "failed"],
  ["success", "canceled"],
  ["failed", "canceled"],
  ["success", "failed", "canceled"],
  ["failed", "failed"],
] as const;

describe("completion callbacks through the client and scheduler", () => {
  let t: ReturnType<typeof setup>;
  function setup() {
    return createTest();
  }
  beforeEach(() => {
    vi.useFakeTimers();
    callback.mockClear();
    actionGate = undefined;
    t = setup();
  });
  afterEach(async () => {
    await t.finishAllScheduledFunctions(vi.runAllTimers);
    vi.useRealTimers();
  });
  const drain = () => t.finishAllScheduledFunctions(vi.runAllTimers);
  const events = (key: string) =>
    t.query((ctx) =>
      ctx.db
        .query("events")
        .withIndex("key", (q) => q.eq("key", key))
        .collect(),
    );

  describe.each(excludeFilters.map((excludeKinds) => ({ excludeKinds })))(
    "exclude filter $excludeKinds",
    ({ excludeKinds }) => {
      test.each(["success", "failed", "canceled"] as const)(
        "dispatches a %s result at most once and finishes the job",
        async (result) => {
          const id = await t.mutation((ctx) =>
            pool.enqueueMutation(
              ctx,
              refs.mutation,
              { key: "filtered", fail: result === "failed" },
              {
                onComplete: refs.complete,
                onCompleteExcludeKinds: excludeKinds,
                context: { key: "filtered" },
                runAt: result === "canceled" ? Date.now() + 60_000 : undefined,
              },
            ),
          );
          if (result === "canceled")
            await t.mutation((ctx) => pool.cancel(ctx, id));
          await drain();
          const selected = !(
            excludeKinds as readonly string[] | undefined
          )?.includes(result);
          expect(callback).toHaveBeenCalledTimes(selected ? 1 : 0);
          const recorded = (await events("filtered")).filter(
            (e) => e.kind === "callback",
          );
          expect(recorded).toMatchObject(
            selected ? [{ workId: id, result: { kind: result } }] : [],
          );
          expect(await t.query((ctx) => pool.status(ctx, id))).toEqual({
            state: "finished",
          });
        },
      );
    },
  );

  function enqueue(
    kind: Kind,
    args: RunArgs,
    options: {
      mode?: Mode;
      context?: Context;
      retry?: RetryOption["retry"];
      runAt?: number;
    } = {},
  ) {
    const { mode = "failed", context = { key: args.key }, ...rest } = options;
    const opts = {
      onComplete: refs.complete,
      onCompleteExcludeKinds:
        mode === "all" ? undefined : ALL_KINDS.filter((k) => k !== mode),
      context,
      ...rest,
    };
    return t.mutation((ctx) => {
      switch (kind) {
        case "action":
          return pool.enqueueAction(ctx, refs.action, args, opts);
        case "mutation":
          return pool.enqueueMutation(ctx, refs.mutation, args, opts);
        case "query":
          return pool.enqueueQuery(ctx, refs.query, args, opts);
      }
    });
  }

  test.each(["action", "mutation", "query"] as const)(
    "a failure filter skips successful %s work",
    async (kind) => {
      const id = await enqueue(kind, { key: kind });
      await drain();
      expect(callback).not.toHaveBeenCalled();
      expect(await t.query((ctx) => pool.status(ctx, id))).toEqual({
        state: "finished",
      });
    },
  );

  test.each(["action", "mutation", "query"] as const)(
    "a failure filter reuses an existing completion handler for failed %s work",
    async (kind) => {
      const id = await enqueue(kind, { key: kind, fail: true });
      await drain();
      expect(callback).toHaveBeenCalledTimes(1);
      expect(
        (await events(kind)).filter((e) => e.kind === "callback"),
      ).toMatchObject([
        {
          workId: id,
          context: { key: kind },
          result: { kind: "failed", error: "work failed" },
        },
      ]);
      expect(await t.query((ctx) => pool.status(ctx, id))).toEqual({
        state: "finished",
      });
      if (kind === "mutation") {
        expect((await events(kind)).some((e) => e.kind === "work")).toBe(false);
      }
    },
  );

  test("a failure filter runs once after retry exhaustion", async () => {
    await enqueue("action", { key: "retry", fail: true }, { retry: retries });
    await drain();
    expect(callback).toHaveBeenCalledTimes(1);
    expect((await events("retry")).map((e) => e.kind)).toEqual([
      "attempt",
      "attempt",
      "attempt",
      "callback",
    ]);
  });

  test("a failure filter is skipped if a retry succeeds", async () => {
    await enqueue("action", { key: "retry", failures: 2 }, { retry: retries });
    await drain();
    expect(callback).not.toHaveBeenCalled();
    expect((await events("retry")).map((e) => e.kind)).toEqual([
      "attempt",
      "attempt",
      "attempt",
    ]);
  });

  test("NonRetryableError skips remaining attempts and invokes the failure callback", async () => {
    await enqueue(
      "action",
      { key: "terminal", fail: true, nonRetryable: true },
      { retry: retries },
    );
    await drain();
    expect(callback).toHaveBeenCalledTimes(1);
    expect((await events("terminal")).map((e) => e.kind)).toEqual([
      "attempt",
      "callback",
    ]);
    expect((await events("terminal"))[1].result).toEqual({
      kind: "failed",
      error: "work failed",
      errorData: {
        __convexWorkpoolNonRetryable: true,
        message: "work failed",
      },
    });
  });

  test.each(["all", "failed", "canceled"] as const)(
    "%s preserves cancellation semantics",
    async (mode) => {
      const id = await enqueue(
        "action",
        { key: "cancel", fail: true },
        { mode, runAt: Date.now() + 60_000 },
      );
      await t.mutation((ctx) => pool.cancel(ctx, id));
      await drain();
      const recorded = await events("cancel");
      if (mode === "failed") {
        expect(callback).not.toHaveBeenCalled();
        expect(recorded).toEqual([]);
      } else {
        expect(callback).toHaveBeenCalledTimes(1);
        expect(recorded).toMatchObject([
          { workId: id, kind: "callback", result: { kind: "canceled" } },
        ]);
      }
      expect(await t.query((ctx) => pool.status(ctx, id))).toEqual({
        state: "finished",
      });
    },
  );

  test.each(["action", "mutation", "query"] as const)(
    "a cancellation filter skips successful and failed %s work",
    async (kind) => {
      const ids = [
        await enqueue(kind, { key: "success" }, { mode: "canceled" }),
        await enqueue(
          kind,
          { key: "failure", fail: true },
          { mode: "canceled", retry: retries },
        ),
      ];
      await drain();
      expect(callback).not.toHaveBeenCalled();
      expect(await t.query((ctx) => pool.statusBatch(ctx, ids))).toEqual([
        { state: "finished" },
        { state: "finished" },
      ]);
      if (kind === "action") {
        expect(await events("failure")).toHaveLength(3);
      }
    },
  );

  test("a cancellation filter runs once when a job is canceled during retry backoff", async () => {
    const id = await enqueue(
      "action",
      { key: "backoff", fail: true },
      {
        mode: "canceled",
        retry: { ...retries, initialBackoffMs: 60_000 },
      },
    );
    await vi.waitFor(
      async () => {
        expect(await t.query((ctx) => pool.status(ctx, id))).toEqual({
          state: "pending",
          previousAttempts: 1,
        });
      },
      { timeout: 10_000 },
    );
    expect(callback).not.toHaveBeenCalled();
    await t.mutation((ctx) => pool.cancel(ctx, id));
    await t.mutation((ctx) => pool.cancel(ctx, id));
    await drain();
    expect(callback).toHaveBeenCalledTimes(1);
    expect((await events("backoff")).map((e) => e.kind)).toEqual([
      "attempt",
      "callback",
    ]);
    expect((await events("backoff"))[1]).toMatchObject({
      workId: id,
      result: { kind: "canceled" },
    });
    expect(await t.query((ctx) => pool.status(ctx, id))).toEqual({
      state: "finished",
    });
  });

  test.each([
    { name: "success", fail: false, retry: false, expected: "success" },
    { name: "failure", fail: true, retry: false, expected: "failed" },
    {
      name: "prevented retry",
      fail: true,
      retry: retries,
      expected: "canceled",
    },
    {
      name: "non-retryable failure",
      fail: true,
      nonRetryable: true,
      retry: retries,
      expected: "failed",
    },
    {
      name: "exhausted retries",
      fail: true,
      retry: { ...retries, maxAttempts: 1 },
      expected: "failed",
    },
  ] as const)(
    "canceling running work dispatches by its final result ($name)",
    async ({ name, fail, retry, expected, ...args }) => {
      let release!: () => void;
      actionGate = new Promise<void>((resolve) => {
        release = resolve;
      });
      try {
        const id = await t.mutation((ctx) =>
          pool.enqueueAction(
            ctx,
            refs.action,
            { key: name, fail, ...args },
            {
              onComplete: refs.complete,
              onCompleteExcludeKinds: ["success"],
              context: { key: name },
              retry,
            },
          ),
        );
        await vi.waitFor(
          async () => {
            expect((await events(name)).map((e) => e.kind)).toEqual([
              "attempt",
            ]);
          },
          { timeout: 10_000 },
        );
        await t.mutation((ctx) => pool.cancel(ctx, id));
        expect(await t.query((ctx) => pool.status(ctx, id))).toMatchObject({
          state: "running",
        });
        expect(callback).not.toHaveBeenCalled();

        release();
        await drain();
        expect(await t.query((ctx) => pool.status(ctx, id))).toEqual({
          state: "finished",
        });
        const recorded = await events(name);
        expect(recorded.filter((e) => e.kind === "attempt")).toHaveLength(1);
        expect(recorded.filter((e) => e.kind === "callback")).toMatchObject(
          expected === "success" ? [] : [{ result: { kind: expected } }],
        );
        if (expected === "success") {
          expect(callback).not.toHaveBeenCalled();
        } else {
          expect(callback).toHaveBeenCalledTimes(1);
          expect(recorded[1]).toMatchObject({
            workId: id,
            result: { kind: expected },
          });
        }
      } finally {
        release();
      }
    },
  );

  test.each(["action", "mutation", "query"] as const)(
    "cancelAll invokes the cancellation callback for each pending %s in a batch",
    async (kind) => {
      const args = [{ key: "first" }, { key: "second" }];
      const options = {
        onComplete: refs.complete,
        onCompleteExcludeKinds: ["success"] as const,
        context: { key: "batch-cancel" },
        runAt: Date.now() + 60_000,
      };
      const ids = await t.mutation((ctx) => {
        switch (kind) {
          case "action":
            return pool.enqueueActionBatch(ctx, refs.action, args, options);
          case "mutation":
            return pool.enqueueMutationBatch(ctx, refs.mutation, args, options);
          case "query":
            return pool.enqueueQueryBatch(ctx, refs.query, args, options);
        }
      });
      // convex-test gives consecutive inserts fractional creation timestamps.
      // Move beyond those timestamps before cancelAll takes its cutoff.
      await vi.advanceTimersByTimeAsync(1);
      await t.mutation((ctx) => pool.cancelAll(ctx));
      await drain();
      expect(callback).toHaveBeenCalledTimes(2);
      const recorded = await events("batch-cancel");
      expect(recorded.map((e) => e.workId).sort()).toEqual([...ids].sort());
      expect(recorded.every((e) => e.result?.kind === "canceled")).toBe(true);
      expect(await t.query((ctx) => pool.statusBatch(ctx, ids))).toEqual([
        { state: "finished" },
        { state: "finished" },
      ]);
      expect(await events("first")).toEqual([]);
      expect(await events("second")).toEqual([]);
    },
  );

  test.each([false, true])(
    "a cancellation filter restores large context (large arguments: %s)",
    async (largeArgs) => {
      const context = { key: "large-cancel", padding: "x".repeat(12_000) };
      const id = await enqueue(
        "action",
        {
          key: context.key,
          ...(largeArgs ? { payload: context.padding } : {}),
        },
        { mode: "canceled", context, runAt: Date.now() + 60_000 },
      );
      await t.mutation((ctx) => pool.cancel(ctx, id));
      await drain();
      expect(callback).toHaveBeenCalledTimes(1);
      expect(await events(context.key)).toMatchObject([
        { workId: id, context, result: { kind: "canceled" } },
      ]);
    },
  );

  test("a failing cancellation callback rolls back without starting the work", async () => {
    const id = await enqueue(
      "mutation",
      { key: "broken-cancel" },
      {
        mode: "canceled",
        context: { key: "broken-cancel", throw: true },
        runAt: Date.now() + 60_000,
      },
    );
    await t.mutation((ctx) => pool.cancel(ctx, id));
    await drain();
    expect(callback).toHaveBeenCalledTimes(1);
    expect(await events("broken-cancel")).toEqual([]);
    expect(await t.query((ctx) => pool.status(ctx, id))).toEqual({
      state: "finished",
    });
  });

  test.each(["action", "mutation", "query"] as const)(
    "onComplete still receives successful %s results",
    async (kind) => {
      const id = await enqueue(kind, { key: kind }, { mode: "all" });
      await drain();
      expect(callback).toHaveBeenCalledTimes(1);
      expect(
        (await events(kind)).filter((e) => e.kind === "callback"),
      ).toMatchObject([
        {
          workId: id,
          result: { kind: "success", returnValue: `${kind} result` },
        },
      ]);
    },
  );

  test.each([false, true])(
    "a failure filter restores large context (large arguments: %s)",
    async (largeArgs) => {
      const context = { key: "large", padding: "x".repeat(12_000) };
      const id = await enqueue(
        "action",
        {
          key: "large",
          fail: true,
          ...(largeArgs ? { payload: "x".repeat(12_000) } : {}),
        },
        { context },
      );
      await drain();
      expect(callback).toHaveBeenCalledTimes(1);
      const recorded = await events("large");
      expect(recorded.map((e) => e.kind)).toEqual(["attempt", "callback"]);
      expect(recorded[1]).toMatchObject({
        context,
        result: { kind: "failed", error: "work failed" },
      });
      expect(await t.query((ctx) => pool.status(ctx, id))).toEqual({
        state: "finished",
      });
    },
  );

  test.each(["failed", "canceled"] as const)(
    "%s supports omitted context",
    async (mode) => {
      const id = await t.mutation((ctx) =>
        pool.enqueueMutation(
          ctx,
          refs.mutation,
          { key: "default", fail: true },
          mode === "failed"
            ? {
                onComplete: refs.optionalComplete,
                onCompleteExcludeKinds: ["success", "canceled"],
              }
            : {
                onComplete: refs.optionalComplete,
                onCompleteExcludeKinds: ["success", "failed"],
                runAt: Date.now() + 60_000,
              },
        ),
      );
      if (mode === "canceled") {
        await t.mutation((ctx) => pool.cancel(ctx, id));
      }
      await drain();
      expect(callback).toHaveBeenCalledTimes(1);
      expect((await events("default"))[0]).toMatchObject({
        workId: id,
        result: { kind: mode === "failed" ? "failed" : "canceled" },
      });
      expect((await events("default"))[0].context).toBeUndefined();
    },
  );

  test.each(["action", "mutation", "query"] as const)(
    "batch %s enqueue only calls back for failed items",
    async (kind) => {
      const args = [{ key: "success" }, { key: "failure", fail: true }];
      const opts = {
        onComplete: refs.complete,
        onCompleteExcludeKinds: ["success", "canceled"] as const,
        context: { key: "batch" },
      };
      const ids = await t.mutation((ctx) => {
        switch (kind) {
          case "action":
            return pool.enqueueActionBatch(ctx, refs.action, args, opts);
          case "mutation":
            return pool.enqueueMutationBatch(ctx, refs.mutation, args, opts);
          case "query":
            return pool.enqueueQueryBatch(ctx, refs.query, args, opts);
        }
      });
      await drain();
      expect(callback).toHaveBeenCalledTimes(1);
      expect(await events("batch")).toMatchObject([
        { workId: ids[1], result: { kind: "failed" } },
      ]);
      expect(await t.query((ctx) => pool.statusBatch(ctx, ids))).toEqual([
        { state: "finished" },
        { state: "finished" },
      ]);
    },
  );

  test("a failing failure callback rolls back without retrying the original work", async () => {
    const id = await enqueue(
      "action",
      { key: "broken", fail: true },
      { retry: retries, context: { key: "broken", throw: true } },
    );
    await drain();
    expect(callback).toHaveBeenCalledTimes(1);
    expect((await events("broken")).map((e) => e.kind)).toEqual([
      "attempt",
      "attempt",
      "attempt",
    ]);
    expect(await t.query((ctx) => pool.status(ctx, id))).toEqual({
      state: "finished",
    });
  });

  test.each([false, true])(
    "rejects invalid result kinds at runtime (batch: %s)",
    async (batch) => {
      const opts = {
        onComplete: refs.complete,
        onCompleteExcludeKinds: ["running"],
        context: { key: "invalid" },
      } as unknown as EnqueueOptions<Context>;
      await expect(
        t.mutation((ctx) =>
          batch
            ? pool.enqueueMutationBatch(
                ctx,
                refs.mutation,
                [{ key: "invalid" }],
                opts,
              )
            : pool.enqueueMutation(
                ctx,
                refs.mutation,
                { key: "invalid" },
                opts,
              ),
        ),
      ).rejects.toThrow(/Validator error/);
      await drain();
      expect(await events("invalid")).toEqual([]);
      expect(callback).not.toHaveBeenCalled();
    },
  );

  test.each([false, true])(
    "omits callback metadata when onComplete is disabled (batch: %s)",
    async (batch) => {
      for (const [index, options] of [{}, { onComplete: null }].entries()) {
        const key = `disabled-${index}`;
        await t.mutation((ctx) =>
          batch
            ? pool.enqueueMutationBatch(ctx, refs.mutation, [{ key }], options)
            : pool.enqueueMutation(ctx, refs.mutation, { key }, options),
        );
        await drain();
        expect((await events(key)).map((event) => event.kind)).toEqual([
          "work",
        ]);
      }
      expect(callback).not.toHaveBeenCalled();
    },
  );
});

type MutationCtx = GenericMutationCtx<GenericDataModel>;
const action = makeFunctionReference<"action", { value: number }, number>(
  "work:action",
);
const onComplete = makeFunctionReference<
  "mutation",
  OnCompleteArgs<{ label: string }, number>
>("work:onComplete");

test("onComplete retains context and return value types", () => {
  // tsc checks these call sites; the function is never invoked at runtime.
  expectTypeOf((pool: Workpool, ctx: MutationCtx) => {
    void pool.enqueueAction(
      ctx,
      action,
      { value: 1 },
      // @ts-expect-error The callback requires a string label.
      { onComplete, context: { label: 1 } },
    );
    const stringAction = makeFunctionReference<
      "action",
      { value: number },
      string
    >("work:stringAction");
    void pool.enqueueAction(
      ctx,
      // @ts-expect-error The callback requires a number result.
      stringAction,
      { value: 1 },
      { onComplete, context: { label: "job" } },
    );
    return pool.enqueueAction(
      ctx,
      action,
      { value: 1 },
      { onComplete, context: { label: "job" } },
    );
  }).returns.toEqualTypeOf<Promise<WorkId>>();
});

test("continueWith args are checked against the job's args", () => {
  type StepArgs = { cursor?: string; total: number };
  // continueWith accepts arg objects with optional properties.
  const next = continueWith<StepArgs>({ total: 1 });
  expectTypeOf(next).toEqualTypeOf<Continuation<StepArgs>>();
  // tsc checks these call sites; the function is never invoked at runtime.
  expectTypeOf((pool: Workpool, ctx: MutationCtx) => {
    const stepAction = makeFunctionReference<
      "action",
      StepArgs,
      number | Continuation<StepArgs>
    >("work:stepAction");
    void pool.enqueueAction(
      ctx,
      stepAction,
      { total: 0 },
      { onComplete, context: { label: "job" } },
    );
    const wrongStepAction = makeFunctionReference<
      "action",
      StepArgs,
      number | Continuation<{ page: number }>
    >("work:wrongStepAction");
    return pool.enqueueAction(
      ctx,
      // @ts-expect-error The continuation's args don't match the job's args.
      wrongStepAction,
      { total: 0 },
      { onComplete, context: { label: "job" } },
    );
  }).returns.toEqualTypeOf<Promise<WorkId>>();
});

// Registered functions, so the references below have the types codegen gives
// them; the handlers never run.
const unionReturns = v.union(v.number(), vContinuation);
// The handler's return type is the validator's, as when it's declared as
// Promise<Infer<typeof returns>>. Before vContinuation's args were typed any,
// its Record<string, any> args didn't fit { n: number } (TS2345).
const _unionReturnsJob = internalActionGeneric({
  args: { n: v.number() },
  returns: unionReturns,
  handler: async (_ctx, { n }): Promise<Infer<typeof unionReturns>> =>
    n > 3 ? n : continueWith({ n: n + 1 }),
});
const _wrongContinueJob = internalActionGeneric({
  args: { n: v.number() },
  handler: async (_ctx, { n }) => (n > 3 ? n : continueWith({ page: n })),
});
const _typedOnComplete = internalMutationGeneric({
  args: vOnCompleteArgs(v.object({ label: v.string() }), v.number()),
  handler: async () => {},
});
type Refs = ApiFromModules<{
  jobs: {
    unionReturnsJob: typeof _unionReturnsJob;
    wrongContinueJob: typeof _wrongContinueJob;
    typedOnComplete: typeof _typedOnComplete;
  };
}>["jobs"];
const continueRefs = {
  unionReturnsJob: makeFunctionReference(
    "jobs:unionReturnsJob",
  ) as unknown as Refs["unionReturnsJob"],
  wrongContinueJob: makeFunctionReference(
    "jobs:wrongContinueJob",
  ) as unknown as Refs["wrongContinueJob"],
  typedOnComplete: makeFunctionReference(
    "jobs:typedOnComplete",
  ) as unknown as Refs["typedOnComplete"],
};

test("a returns validator with vContinuation fits a typed onComplete", () => {
  // vContinuation's args are typed any, since the validator can't know the
  // next step's args, so this pattern compiles but its continueWith args
  // aren't checked against { n: number }.
  expectTypeOf((pool: Workpool, ctx: MutationCtx) => {
    void pool.enqueueAction(ctx, continueRefs.unionReturnsJob, { n: 0 });
    return pool.enqueueAction(
      ctx,
      continueRefs.unionReturnsJob,
      { n: 0 },
      { onComplete: continueRefs.typedOnComplete, context: { label: "job" } },
    );
  }).returns.toEqualTypeOf<Promise<WorkId>>();
});

test("mismatched continueWith args fail with or without onComplete", () => {
  // With no returns validator, the handler's inferred return type carries
  // continueWith's args, so they're checked against the job's args.
  expectTypeOf((pool: Workpool, ctx: MutationCtx) => {
    void pool.enqueueAction(
      ctx,
      // @ts-expect-error continueWith({ page }) doesn't fit { n: number }.
      continueRefs.wrongContinueJob,
      { n: 0 },
      { onComplete: continueRefs.typedOnComplete, context: { label: "job" } },
    );
    // Without options there's no onComplete to infer the return type from,
    // so any non-continuation return is accepted, but continuation args are
    // still checked.
    return pool.enqueueAction(
      ctx,
      // @ts-expect-error continueWith({ page }) doesn't fit { n: number }.
      continueRefs.wrongContinueJob,
      { n: 0 },
    );
  }).returns.toEqualTypeOf<Promise<WorkId>>();
});

test("continueWith only accepts Convex values as args", () => {
  // Optional properties are fine: their values include undefined.
  expectTypeOf(
    continueWith<{ cursor?: string; ids: number[] }>({ ids: [1] }),
  ).toEqualTypeOf<Continuation<{ cursor?: string; ids: number[] }>>();
  // @ts-expect-error A function isn't a Convex value.
  continueWith({ callback: () => {} });
});

test("completion validators preserve the declared context and result", () => {
  const _args = vOnCompleteArgs(v.object({ label: v.string() }), v.number());
  type Args = Infer<typeof _args>;
  expectTypeOf<Args["context"]>().toEqualTypeOf<{ label: string }>();
  expectTypeOf<
    Extract<Args["result"], { kind: "success" }>["returnValue"]
  >().toEqualTypeOf<number>();
});

test("runAt and runAfter are mutually exclusive", () => {
  // @ts-expect-error Only one scheduling option can be specified.
  const options: EnqueueOptions = { runAt: 1, runAfter: 2 };
  expectTypeOf(options).toMatchTypeOf<EnqueueOptions>();
});

test("exclude filters accept existing handlers on all enqueue methods", () => {
  const options = {
    onComplete,
    onCompleteExcludeKinds: ["success"] as const,
    context: { label: "job" },
  };
  const mutation = makeFunctionReference<"mutation", { value: number }, number>(
    "work:mutation",
  );
  const query = makeFunctionReference<"query", { value: number }, number>(
    "work:query",
  );
  expectTypeOf((pool: Workpool, ctx: MutationCtx) =>
    pool.enqueueAction(ctx, action, { value: 1 }, options),
  ).returns.toEqualTypeOf<Promise<WorkId>>();
  expectTypeOf((pool: Workpool, ctx: MutationCtx) =>
    pool.enqueueMutation(ctx, mutation, { value: 1 }, options),
  ).returns.toEqualTypeOf<Promise<WorkId>>();
  expectTypeOf((pool: Workpool, ctx: MutationCtx) =>
    pool.enqueueQuery(ctx, query, { value: 1 }, options),
  ).returns.toEqualTypeOf<Promise<WorkId>>();
  expectTypeOf((pool: Workpool, ctx: MutationCtx) =>
    pool.enqueueActionBatch(ctx, action, [{ value: 1 }], options),
  ).returns.toEqualTypeOf<Promise<WorkId[]>>();
  expectTypeOf((pool: Workpool, ctx: MutationCtx) =>
    pool.enqueueMutationBatch(ctx, mutation, [{ value: 1 }], options),
  ).returns.toEqualTypeOf<Promise<WorkId[]>>();
  expectTypeOf((pool: Workpool, ctx: MutationCtx) =>
    pool.enqueueQueryBatch(ctx, query, [{ value: 1 }], options),
  ).returns.toEqualTypeOf<Promise<WorkId[]>>();
});

test("exclude filters only accept terminal result kinds", () => {
  // @ts-expect-error A running job has no terminal result.
  const options: EnqueueOptions = { onCompleteExcludeKinds: ["running"] };
  expectTypeOf(options).toMatchTypeOf<EnqueueOptions>();
  expectTypeOf({
    onComplete: null,
    onCompleteExcludeKinds: [],
  }).toMatchTypeOf<EnqueueOptions>();
});

test("generated enqueue types match the component validators", () => {
  expectTypeOf<
    FunctionArgs<WorkpoolComponent["lib"]["enqueue"]>
  >().toEqualTypeOf<FunctionArgs<typeof api.lib.enqueue>>();
  expectTypeOf<
    FunctionArgs<WorkpoolComponent["lib"]["enqueueBatch"]>
  >().toEqualTypeOf<FunctionArgs<typeof api.lib.enqueueBatch>>();
});

// Registered so the references have the types codegen gives them; the
// handlers never run.
const _literalStepJob = internalActionGeneric({
  args: { phase: v.union(v.literal("scan"), v.literal("delete")) },
  handler: async (_ctx, { phase }) =>
    phase === "scan" ? continueWith({ phase: "delete" }) : 1,
});
const _extraKeyJob = internalActionGeneric({
  args: { n: v.number() },
  handler: async (_ctx, { n }) => (n > 1 ? 1 : continueWith({ n, extra: 1 })),
});
type StepRefs = ApiFromModules<{
  jobs: {
    literalStepJob: typeof _literalStepJob;
    extraKeyJob: typeof _extraKeyJob;
  };
}>["jobs"];

test("continueWith args checks accept valid patterns and reject extra keys", () => {
  // tsc checks these call sites; the functions are never invoked at runtime.
  expectTypeOf(
    (
      pool: Workpool,
      ctx: MutationCtx,
      refs: StepRefs,
      flag: boolean,
      wrapped: FunctionReference<"action", "internal", { n: number }, string>,
    ) => {
      // A literal-union arg: continueWith({ phase: "delete" }) fits.
      void pool.enqueueAction(ctx, refs.literalStepJob, { phase: "scan" });
      // Explicit type arguments, as before the continuation check existed.
      void pool.enqueueAction<{ n: number }, unknown, string>(ctx, wrapped, {
        n: 1,
      });
      // A union of references with different return types.
      const numberAction = makeFunctionReference<
        "action",
        { n: number },
        number
      >("work:numberAction");
      void pool.enqueueAction(ctx, flag ? wrapped : numberAction, { n: 1 });
      return pool.enqueueAction(
        ctx,
        // @ts-expect-error `extra` isn't one of the job's args.
        refs.extraKeyJob,
        { n: 0 },
      );
    },
  ).returns.toEqualTypeOf<Promise<WorkId>>();
});

test("continueWith accepts args declared as an interface", () => {
  interface StepArgs {
    cursor?: string;
  }
  const args: StepArgs = { cursor: "a" };
  expectTypeOf(continueWith(args)).toEqualTypeOf<Continuation<StepArgs>>();
});
