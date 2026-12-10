import { defineSchema, defineTable } from "convex/server";
import { v } from "convex/values";

export default defineSchema({
  // One row per benchmarked job. Times are Date.now() in milliseconds.
  jobs: defineTable({
    run: v.string(),
    kind: v.string(),
    size: v.number(),
    workId: v.optional(v.string()),
    // Driver, before and after the enqueue mutation returned.
    t0: v.optional(v.number()),
    t1: v.optional(v.number()),
    // When the job's function started, and when its onComplete ran.
    started: v.optional(v.number()),
    completed: v.optional(v.number()),
    returnSize: v.optional(v.number()),
    error: v.optional(v.string()),
  }).index("run", ["run"]),
});
