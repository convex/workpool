import { defineSchema, defineTable } from "convex/server";
import { v } from "convex/values";
import {
  fnType,
  vConfig,
  vOnCompleteFnContext,
  retryBehavior,
  vResult,
} from "./shared.js";
import { deprecated } from "convex-helpers/validators";

// When a queue entry becomes eligible, in nanoseconds since the epoch: the
// commit timestamp of the enqueue for ready work, or the start time for
// scheduled work.
const segment = v.commitTs();
// Epoch time in nanoseconds. CommitTs resolves to this after committing.
const timestamp = v.int64();

export default defineSchema({
  // Written from kickLoop, read everywhere.
  globals: defineTable(vConfig),
  // Singleton, only read & written by `run`.
  internalState: defineTable({
    /** @deprecated batch-worker now owns the generation guard. */
    generation: deprecated,
    // Track where we've scanned to, so we skip tombstones on re-scan.
    // Legacy cursors used 100ms buckets.
    segmentCursors: v.object({
      incoming: timestamp,
      completion: timestamp,
      cancelation: timestamp,
      // Cursor into scanTs. Absent until legacy queue pointers and cursors are upgraded.
      sweep: v.optional(timestamp),
    }),
    // When the loop last checked for stuck jobs, in nanoseconds.
    // Legacy 100ms buckets are interpreted as long ago.
    lastRecovery: timestamp,
    report: v.object({
      completed: v.number(), // finished running, counts retries & failures
      succeeded: v.number(), // finished successfully, regardless of retries
      failed: v.number(), // failed after all retries
      retries: v.number(), // failure that turned into a retry
      rescheduled: v.optional(v.number()), // RescheduleError, not a failure
      continued: v.optional(v.number()), // continueWith step, not a failure
      canceled: v.number(), // cancelations processed
      conflicted: v.optional(v.number()),
      lastReportTs: v.number(),
    }),
    running: v.array(
      v.object({
        workId: v.id("work"),
        scheduledId: v.id("_scheduled_functions"),
        started: v.number(),
      }),
    ),
  }),

  // Written on enqueue. Deleted by `complete` for success, failure, canceled.
  work: defineTable({
    fnType,
    fnHandle: v.string(),
    fnName: v.string(),
    fnArgs: v.optional(v.any()),
    // Reference to large args/onComplete context if stored separately
    payloadId: v.optional(v.id("payload")),
    payloadSize: v.optional(v.number()),
    attempts: v.number(), // number of completed attempts
    // Attempts that don't count toward retryBehavior.maxAttempts: ones that
    // threw RescheduleError, and every attempt before the current
    // continueWith step (continueWithArgs in complete.ts sets it to attempts).
    skippedAttempts: v.optional(v.number()),
    onComplete: v.optional(vOnCompleteFnContext),
    retryBehavior: v.optional(retryBehavior),
    canceled: v.optional(v.boolean()),
    // May point to a deleted entry after starting, or be absent on legacy work.
    pendingStartId: v.optional(v.id("pendingStart")),
    // The scheduled `complete` for the current attempt, written in the same
    // transaction that schedules it. Recovery checks it instead of the work,
    // and its stored args hold the result if it has to be retried by hand.
    completionId: v.optional(v.id("_scheduled_functions")),
    // Set when recovery has already re-run this attempt's completion once.
    // A second failure goes to the dead-letter queue.
    completionRerun: v.optional(v.boolean()),
  }),

  // Work waiting to start, one document per work item.
  pendingStart: defineTable({
    workId: v.id("work"),
    segment,
    // The enqueue's commit timestamp, present iff the document could have
    // committed out of order (a scheduled start within five minutes).
    scanTs: v.optional(v.commitTs()),
  })
    .index("scanTs", ["scanTs", "segment"])
    .index("segment", ["segment"]),

  // Written by complete, read & deleted by `main`.
  pendingCompletion: defineTable({
    segment,
    runResult: vResult,
    workId: v.id("work"),
    retry: v.boolean(),
    // Set when the job threw RescheduleError or returned continueWith, and
    // should run again after this delay. Implies retry.
    rescheduleDelayMs: v.optional(v.number()),
    // Set when rescheduleDelayMs came from continueWith, so handleCompletions
    // in loop.ts counts it in report.continued instead of report.rescheduled.
    continued: v.optional(v.boolean()),
  })
    .index("workId", ["workId"])
    .index("segment", ["segment"]),

  // Written on cancelation, read & deleted by `main`.
  pendingCancelation: defineTable({
    segment,
    workId: v.id("work"),
  })
    .index("workId", ["workId"])
    .index("segment", ["segment"]),

  // Work whose completion failed. Its slot is freed and its onComplete hasn't
  // run; the work stays until it's retried or discarded (see deadLetter.ts).
  deadLetter: defineTable({
    workId: v.id("work"),
    attempt: v.number(),
    // The failed `complete`. Its args hold the work's result while the
    // scheduler keeps the record. Absent if the record was already gone.
    completionId: v.optional(v.id("_scheduled_functions")),
    error: v.string(),
  }).index("workId", ["workId", "attempt"]),

  // Store large data separately to avoid document size limits
  payload: defineTable({
    args: v.optional(v.record(v.string(), v.any())),
    context: v.optional(v.any()),
  }),
});
