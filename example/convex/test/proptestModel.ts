/**
 * The behavior proptest.test.ts expects from a Workpool, as pure functions.
 * This file is the thing to review: if a rule here is wrong, the test is
 * wrong. It uses only the public API's terms (`RunResult`, and the `state`
 * and `previousAttempts` that `Workpool.status` returns) and imports nothing
 * from the component.
 *
 * Rules 1 to 6 are invariants. Rules 7 and 8 are how cancel behaves today;
 * a different design could be correct too, and changing it on purpose means
 * editing that rule here. Every failure message starts with its rule number.
 *
 * 1. Parallelism. No more than `maxParallelism` job functions run at once.
 *    After the limit is lowered, jobs that already started may finish, so the
 *    old limit applies until the pool is empty.
 * 2. One attempt at a time. A job never has two attempts running at once.
 * 3. Everything ends. Once the scheduler is idle, every job's status is
 *    "finished" and the component has no rows left for it.
 * 4. Attempts (`outcomeWithoutCancel`). A job nobody cancels runs its attempts
 *    in order and stops at the first one that returns, the first one that
 *    throws `NonRetryableError`, or its last allowed attempt. An action
 *    enqueued with `retry: { maxAttempts }` is allowed `maxAttempts`;
 *    mutations, queries and `retry: false` actions are allowed one.
 * 5. onComplete. A job with an onComplete handler gets exactly one committed
 *    call, carrying the job's result. If the result's kind is in
 *    `onCompleteExcludeKinds`, the handler is not called.
 * 6. A throwing onComplete is called at least once, always with the same
 *    result, commits nothing, and does not stop rule 3 from holding. The test
 *    does not check how many times it is called.
 * 7. Cancel while pending (`outcomeAfterCancel`). If `status` says "pending"
 *    when the cancel is sent, no attempt starts afterwards and the result is
 *    "canceled". Canceling a finished job changes nothing.
 * 8. Cancel while running (`outcomeAfterCancel`). If `status` says "running"
 *    with `previousAttempts: n`, attempt n + 1 runs to its end and no attempt
 *    starts after it. If that attempt would have ended the job anyway (rule
 *    4), the job keeps that attempt's result. Otherwise the result is
 *    "canceled".
 */
import type { RunResult } from "@convex-dev/workpool";

/** What one attempt of a job does: return, throw, or throw NonRetryableError. */
export type AttemptBehavior = "ok" | "throw" | "nonRetryable";

export type JobModel = {
  key: string;
  kind: "action" | "mutation" | "query";
  /** `retry.maxAttempts` for an action; undefined means `retry: false`. */
  maxAttempts: number | undefined;
  /** Behavior of attempt 1, 2, ...; attempts past the end return. */
  attempts: AttemptBehavior[];
};

/** `Workpool.status` for a job, read just before a cancel is sent. */
export type StatusAtCancel =
  | { state: "finished" }
  | { state: "pending"; previousAttempts: number }
  | { state: "running"; previousAttempts: number };

export type Outcome = {
  /** Which rule above produced this outcome, for failure messages. */
  rule: 4 | 7 | 8;
  /** How many attempts start over the job's whole life. */
  runs: number;
  result: RunResult;
};

/** Rule 4: which attempt ends the job, and with which result. */
export function outcomeWithoutCancel(job: JobModel): Outcome {
  const allowed =
    job.kind === "action" && job.maxAttempts ? job.maxAttempts : 1;
  for (let attempt = 1; attempt <= allowed; attempt++) {
    const behavior = job.attempts[attempt - 1] ?? "ok";
    if (behavior === "ok") {
      return {
        rule: 4,
        runs: attempt,
        result: { kind: "success", returnValue: { key: job.key, attempt } },
      };
    }
    if (behavior === "nonRetryable") {
      return {
        rule: 4,
        runs: attempt,
        result: { kind: "failed", error: `terminal ${job.key} #${attempt}` },
      };
    }
    if (attempt === allowed) {
      return {
        rule: 4,
        runs: attempt,
        result: { kind: "failed", error: `fail ${job.key} #${attempt}` },
      };
    }
  }
  throw new Error("unreachable");
}

/**
 * Rules 7 and 8: the outcome of a job given its status when the first cancel
 * that covers it was sent. Later cancels of the same job change nothing.
 */
export function outcomeAfterCancel(
  job: JobModel,
  status: StatusAtCancel,
): Outcome {
  const uncanceled = outcomeWithoutCancel(job);
  if (status.state === "finished") return uncanceled;
  if (status.state === "pending") {
    return {
      rule: 7,
      runs: status.previousAttempts,
      result: { kind: "canceled" },
    };
  }
  // A job stays "running" between its last attempt ending and the main loop
  // deleting it, and by then `previousAttempts` already counts that attempt.
  // Capping at `uncanceled.runs` covers that case.
  const runs = Math.min(status.previousAttempts + 1, uncanceled.runs);
  return {
    rule: 8,
    runs,
    result: runs < uncanceled.runs ? { kind: "canceled" } : uncanceled.result,
  };
}
