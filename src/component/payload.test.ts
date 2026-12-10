import { convexTest } from "convex-test";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import batchWorker from "@convex-dev/batch-worker/test";
import { api, internal } from "./_generated/api.js";
import type { Id } from "./_generated/dataModel.js";
import { completeHandler, type CompleteJob } from "./complete.js";
import { decodeValue, encodeValue } from "./payload.js";
import schema from "./schema.js";
import {
  FILE_STORAGE_THRESHOLD,
  INLINE_METADATA_THRESHOLD,
  layoutPayload,
  MAX_DOC_SIZE,
} from "./shared.js";

const modules = import.meta.glob("./**/*.ts");

describe("layoutPayload", () => {
  const T = FILE_STORAGE_THRESHOLD;
  const I = INLINE_METADATA_THRESHOLD;
  it.each([
    // [argsSize, contextSize, args, context]
    [100, 0, "inline", "inline"],
    [100, 100, "inline", "inline"],
    [I - 1, 0, "inline", "inline"],
    [I, 0, "doc", "inline"],
    [I, I - 1, "doc", "inline"],
    [I, I, "doc", "doc"],
    [100, I, "inline", "doc"],
    [I / 2, I / 2, "inline", "doc"],
    [T, 0, "doc", "inline"],
    [T + 1, 0, "file", "inline"],
    [T + 1, 100, "file", "inline"],
    [T + 1, I, "file", "doc"],
    [100, T, "inline", "doc"],
    [100, T + 1, "inline", "file"],
    [T + 1, T + 1, "file", "file"],
    [16 << 20, 16 << 20, "file", "file"],
    // Each fits a payload document, but not both: the larger one moves.
    [600_000, 500_000, "file", "doc"],
    [500_000, 600_000, "doc", "file"],
    [500_000, 500_000, "file", "doc"],
  ] as const)(
    "args %i bytes, context %i bytes -> %s, %s",
    (argsSize, contextSize, args, context) => {
      expect(layoutPayload(argsSize, contextSize)).toEqual({ args, context });
    },
  );

  it("keeps the payload document under the document limit", () => {
    for (const argsSize of [I, 400_000, 999_000, T]) {
      for (const contextSize of [0, I, 400_000, 999_000, T]) {
        const layout = layoutPayload(argsSize, contextSize);
        const inDoc =
          (layout.args === "doc" ? argsSize : 0) +
          (layout.context === "doc" ? contextSize : 0);
        expect(inDoc).toBeLessThanOrEqual(MAX_DOC_SIZE);
      }
    }
  });
});

describe("file encoding", () => {
  it("round-trips values JSON can't represent directly", async () => {
    const value = {
      negativeZero: -0,
      nan: NaN,
      infinity: Infinity,
      big: -(2n ** 63n),
      bytes: new Uint8Array([0, 255]).buffer,
      text: "\u0000é😀",
      nested: [[], {}, null, false],
    };
    const decoded = await decodeValue(encodeValue(value));
    expect(decoded).toEqual(value);
    expect(Object.is((decoded as typeof value).negativeZero, -0)).toBe(true);
  });
});

describe("return value files in complete", () => {
  let t: ReturnType<typeof setup>;
  function setup() {
    const t = convexTest(schema, modules);
    batchWorker.register(t);
    return t;
  }
  beforeEach(async () => {
    vi.useFakeTimers();
    t = setup();
    await t.run((ctx) =>
      ctx.db.insert("globals", { maxParallelism: 10, logLevel: "ERROR" }),
    );
  });
  afterEach(() => {
    vi.useRealTimers();
  });

  async function enqueue(onComplete?: { fnHandle: string }) {
    return await t.mutation(api.lib.enqueue, {
      fnHandle: "testHandle",
      fnName: "testFunction",
      fnArgs: {},
      fnType: "mutation",
      runAt: Date.now(),
      config: { maxParallelism: 10, logLevel: "ERROR" },
      ...(onComplete ? { onComplete } : {}),
    });
  }
  const storeFile = () =>
    t.run((ctx) => ctx.storage.store(encodeValue({ big: "value" })));
  const fileExists = (id: Id<"_storage">) =>
    t.run(async (ctx) => (await ctx.db.system.get("_storage", id)) !== null);
  const success = (
    workId: Id<"work">,
    returnValueFileId: Id<"_storage">,
    attempt = 0,
  ): CompleteJob => ({
    workId,
    runResult: { kind: "success", returnValue: null },
    attempt,
    returnValueFileId,
  });

  it("deletes the file when the work is gone", async () => {
    const workId = await enqueue();
    await t.run((ctx) => ctx.db.delete("work", workId));
    const fileId = await storeFile();
    await t.run((ctx) =>
      completeHandler(ctx, { jobs: [success(workId, fileId)] }),
    );
    expect(await fileExists(fileId)).toBe(false);
  });

  it("deletes the file when the attempt doesn't match", async () => {
    const workId = await enqueue();
    const fileId = await storeFile();
    await t.run((ctx) =>
      completeHandler(ctx, { jobs: [success(workId, fileId, 3)] }),
    );
    expect(await fileExists(fileId)).toBe(false);
    expect(await t.run((ctx) => ctx.db.get("work", workId))).not.toBeNull();
  });

  it("deletes the file when the work already has a pending completion", async () => {
    const workId = await enqueue();
    await t.run((ctx) =>
      ctx.db.insert("pendingCompletion", {
        workId,
        runResult: { kind: "success", returnValue: null },
        retry: false,
        segment: 1n,
      }),
    );
    const fileId = await storeFile();
    await t.run((ctx) =>
      completeHandler(ctx, { jobs: [success(workId, fileId)] }),
    );
    expect(await fileExists(fileId)).toBe(false);
  });

  it("deletes the file when there's no onComplete", async () => {
    const workId = await enqueue();
    const fileId = await storeFile();
    await t.run((ctx) =>
      completeHandler(ctx, { jobs: [success(workId, fileId)] }),
    );
    expect(await fileExists(fileId)).toBe(false);
    expect(await t.run((ctx) => ctx.db.get("work", workId))).toBeNull();
  });

  it("hands the file to runOnComplete, which deletes it even if the callback fails", async () => {
    const workId = await enqueue({ fnHandle: "function://missing" });
    const fileId = await storeFile();
    await t.run((ctx) =>
      completeHandler(ctx, { jobs: [success(workId, fileId)] }),
    );
    // The work is done, but the scheduled callback still needs the file.
    expect(await t.run((ctx) => ctx.db.get("work", workId))).toBeNull();
    expect(await fileExists(fileId)).toBe(true);
    const scheduled = await t.run((ctx) =>
      ctx.db.system.query("_scheduled_functions").collect(),
    );
    const runner = scheduled.find((s) => s.name.includes("runOnComplete"));
    expect(runner?.args[0]).toMatchObject({
      workId,
      returnValueFileId: fileId,
      result: { kind: "success", returnValue: null },
    });
    await t.mutation(internal.complete.runOnComplete, runner!.args[0]);
    expect(await fileExists(fileId)).toBe(false);
  });
});
