import { describe, expect, it, vi } from "vitest";
import type { ActionCtx } from "./_generated/server.js";
import type { Id } from "./_generated/dataModel.js";
import { createLogger } from "./logging.js";
import { completeInline } from "./worker.js";

describe("completeInline", () => {
  it("schedules complete without inline onComplete when the inline run fails", async () => {
    // Simulates `complete` aborting in a way its own try/catch can't catch,
    // for example the inline onComplete going over a transaction limit.
    const runMutation = vi
      .fn()
      .mockRejectedValueOnce(new Error("Too many documents read"))
      .mockResolvedValueOnce(null);
    const ctx = { runMutation } as unknown as ActionCtx;
    const job = {
      workId: "work-id" as Id<"work">,
      attempt: 0,
      runResult: { kind: "success" as const, returnValue: null },
      runOnCompleteInline: true,
    };

    await completeInline(ctx, createLogger("ERROR"), job);

    expect(runMutation).toHaveBeenCalledTimes(2);
    expect(runMutation.mock.calls[0][1]).toEqual({ jobs: [job] });
    // The fallback goes through `scheduleCompletion`, which records the
    // scheduled `complete` for recovery. It must not run onComplete inline
    // again, or it fails the same way and the job never completes.
    expect(runMutation.mock.calls[1][1]).toEqual({
      job: { ...job, runOnCompleteInline: false },
    });
  });
});
