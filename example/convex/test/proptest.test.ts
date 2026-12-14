/// <reference types="vite/client" />
/**
 * Property-based tests: fast-check generates random sequences of enqueue,
 * cancel, cancelAll, maxParallelism changes and clock advances, and runs them
 * end to end through the Workpool client against the `testWorkpool`
 * component in convex-test.
 *
 * ./proptestModel.ts states the expected behavior as eight numbered rules.
 * This file generates the sequences, runs them, and compares what happened
 * with the model; each failure message starts with the rule it breaks. The
 * job functions live in ./proptest.ts and report each attempt to a harness
 * object on `globalThis`.
 */
import fc from "fast-check";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import workpool from "@convex-dev/workpool/test";
import type { RunResult, WorkId } from "@convex-dev/workpool";
import { internal } from "../_generated/api";
import { initConvexTest } from "../setup.test";
import type { JobSpec, PropHarness } from "./proptest";
import {
  outcomeAfterCancel,
  outcomeWithoutCancel,
  type AttemptBehavior,
  type JobModel,
  type StatusAtCancel,
} from "./proptestModel";

type Kind = RunResult["kind"];

type EnqueueOp = {
  type: "enqueue";
  kind: JobSpec["kind"];
  // Only actions take a retry policy in the Workpool client.
  maxAttempts: number | undefined;
  onComplete: { throws: boolean; excludeKinds: Kind[] } | null;
  attempts: AttemptBehavior[];
  delaysMs: number[];
};
type Op =
  | EnqueueOp
  | { type: "cancel"; index: number }
  | { type: "cancelAll" }
  | { type: "setMaxParallelism"; value: number }
  | { type: "advance"; ms: number };

const kindArb = fc.constantFrom<Kind>("success", "failed", "canceled");
const enqueueArb: fc.Arbitrary<EnqueueOp> = fc.record({
  type: fc.constant("enqueue" as const),
  kind: fc.constantFrom<JobSpec["kind"]>(
    "action",
    "action",
    "mutation",
    "query",
  ),
  maxAttempts: fc.option(fc.integer({ min: 1, max: 4 }), { nil: undefined }),
  onComplete: fc.option(
    fc.record({
      throws: fc.oneof(
        { weight: 4, arbitrary: fc.constant(false) },
        { weight: 1, arbitrary: fc.constant(true) },
      ),
      excludeKinds: fc.oneof(
        { weight: 4, arbitrary: fc.constant<Kind[]>([]) },
        { weight: 1, arbitrary: fc.uniqueArray(kindArb, { maxLength: 2 }) },
      ),
    }),
    { nil: null, freq: 4 },
  ),
  attempts: fc.array(
    fc.constantFrom<AttemptBehavior>(
      "ok",
      "ok",
      "throw",
      "throw",
      "nonRetryable",
    ),
    { minLength: 4, maxLength: 4 },
  ),
  delaysMs: fc.array(fc.constantFrom(0, 0, 5, 50, 200), {
    minLength: 4,
    maxLength: 4,
  }),
});
const opArb: fc.Arbitrary<Op> = fc.oneof(
  { weight: 6, arbitrary: enqueueArb },
  {
    weight: 2,
    arbitrary: fc.record({
      type: fc.constant("cancel" as const),
      index: fc.nat({ max: 30 }),
    }),
  },
  { weight: 1, arbitrary: fc.constant({ type: "cancelAll" as const }) },
  {
    weight: 1,
    arbitrary: fc.record({
      type: fc.constant("setMaxParallelism" as const),
      value: fc.integer({ min: 1, max: 4 }),
    }),
  },
  {
    weight: 5,
    arbitrary: fc.record({
      type: fc.constant("advance" as const),
      ms: fc.constantFrom(0, 1, 10, 50, 100, 300, 1000),
    }),
  },
);
const scenarioArb = fc.record({
  maxParallelism: fc.integer({ min: 1, max: 4 }),
  ops: fc.array(opArb, { minLength: 1, maxLength: 25 }),
});

/**
 * Recorded when the first cancel or cancelAll that covers a job is sent.
 * convex-test runs scheduled functions only from fake timers, and no timer
 * fires between the `statusBatch` read and the cancel's commit, so `status`
 * is the job's status when the cancel commits.
 */
type CancelRecord = {
  status: StatusAtCancel;
  /** Harness `seq` when the cancel was sent; later starts have a higher one. */
  seq: number;
};

type ModelJob = {
  spec: JobSpec;
  op: EnqueueOp;
  model: JobModel;
  id: WorkId;
  cancel: CancelRecord | undefined;
};

/** JSON with sorted object keys, so results compare regardless of key order. */
function canonical(value: unknown): string {
  return JSON.stringify(value, (_key, v: unknown) =>
    v && typeof v === "object" && !Array.isArray(v)
      ? Object.fromEntries(
          Object.entries(v as Record<string, unknown>).sort(([a], [b]) =>
            a < b ? -1 : a > b ? 1 : 0,
          ),
        )
      : v,
  );
}

/** The fields of component rows this file reads (every table has one). */
type Row = { _id: string; workId?: string };
type ComponentCtx = {
  db: { query: (table: string) => { collect: () => Promise<any[]> } };
};
type T = ReturnType<typeof initConvexTest> & {
  // convex-test's accessor has runInComponent at runtime but its type omits
  // it; it runs the handler against a component's own tables.
  runInComponent: <R>(
    path: string,
    fn: (ctx: ComponentCtx) => Promise<R>,
  ) => Promise<R>;
};

const POOL = "testWorkpool";

async function componentTables(t: T) {
  return await t.runInComponent(POOL, async (ctx) => ({
    work: await ctx.db.query("work").collect(),
    pendingStart: await ctx.db.query("pendingStart").collect(),
    pendingCompletion: await ctx.db.query("pendingCompletion").collect(),
    pendingCancelation: await ctx.db.query("pendingCancelation").collect(),
    payload: await ctx.db.query("payload").collect(),
    running: ((await ctx.db.query("internalState").collect())[0]?.running ??
      []) as Row[],
  }));
}

function installHarness(maxParallelism: number): PropHarness {
  const h: PropHarness = {
    jobs: new Map(),
    starts: new Map(),
    seq: 0,
    inFlight: 0,
    inFlightByKey: new Map(),
    violations: [],
    allowedParallelism: maxParallelism,
    onCompleteCalls: [],
  };
  globalThis.__workpoolProptest = h;
  return h;
}

/**
 * Runs `ops` against a fresh convex-test instance and returns the list of
 * invariant violations found (empty means the property holds).
 */
async function runScenario(scenario: {
  maxParallelism: number;
  ops: Op[];
}): Promise<string[]> {
  vi.clearAllTimers();
  const h = installHarness(scenario.maxParallelism);
  const t = initConvexTest() as T;
  workpool.register(t, POOL);
  const errors: string[] = [];
  const jobs: ModelJob[] = [];
  let maxParallelism = scenario.maxParallelism;
  await t.mutation(internal.test.proptest.setMaxParallelism, {
    maxParallelism,
  });

  const enqueue = async (op: EnqueueOp) => {
    const spec: JobSpec = {
      key: `j${jobs.length}`,
      kind: op.kind,
      attempts: op.attempts,
      delaysMs: op.kind === "action" ? op.delaysMs : [],
      onCompleteThrows: op.onComplete?.throws ?? false,
    };
    h.jobs.set(spec.key, spec);
    const id = (await t.mutation(internal.test.proptest.enqueue, {
      key: spec.key,
      kind: op.kind,
      maxAttempts: op.kind === "action" ? op.maxAttempts : undefined,
      withOnComplete: op.onComplete !== null,
      excludeKinds: op.onComplete?.excludeKinds,
      maxParallelism,
    })) as WorkId;
    const model: JobModel = {
      key: spec.key,
      kind: op.kind,
      maxAttempts: op.kind === "action" ? op.maxAttempts : undefined,
      attempts: op.attempts,
    };
    const job: ModelJob = { spec, op, model, id, cancel: undefined };
    jobs.push(job);
    return job;
  };

  // Reads `Workpool.statusBatch` for each job not yet covered by a cancel,
  // records it, then sends the cancel.
  const sendCancel = async (
    targets: ModelJob[],
    send: () => Promise<unknown>,
  ) => {
    const fresh = targets.filter((j) => !j.cancel);
    const statuses = (await t.query(internal.test.proptest.statuses, {
      ids: fresh.map((j) => j.id),
    })) as StatusAtCancel[];
    for (const [i, job] of fresh.entries()) {
      job.cancel = { status: statuses[i]!, seq: ++h.seq };
    }
    await send();
  };

  for (const [step, op] of scenario.ops.entries()) {
    switch (op.type) {
      case "enqueue":
        await enqueue(op);
        break;
      case "cancel": {
        const job = jobs[op.index % Math.max(1, jobs.length)];
        if (!job) break;
        await sendCancel([job], () =>
          t.mutation(internal.test.proptest.cancel, { id: job.id }),
        );
        break;
      }
      case "cancelAll":
        // `cancelAll` in src/component/lib.ts only cancels work with
        // `_creationTime <= Date.now()`. Under fake timers the clock stands
        // still while convex-test's mutation clock runs up to 1ms ahead of
        // it (TransactionManager.begin rounds the last commit up to the next
        // ms), so work enqueued just before can be skipped (see the "cancelAll
        // cancels work enqueued just before it" test below). Move the clock
        // 5ms, without firing timers, so this op tests cancelation, not that
        // edge.
        vi.setSystemTime(Date.now() + 5);
        await sendCancel(jobs, () =>
          t.mutation(internal.test.proptest.cancelAll, {}),
        );
        break;
      case "setMaxParallelism":
        maxParallelism = op.value;
        // Lowering the limit doesn't stop jobs already running (and
        // `getBatch` in loop.ts reads globals in a query, so a batch planned
        // before the change can still start); allow the old limit until the
        // pool next drains.
        h.allowedParallelism = Math.max(h.allowedParallelism, op.value);
        await t.mutation(internal.test.proptest.setMaxParallelism, {
          maxParallelism,
        });
        break;
      case "advance":
        await vi.advanceTimersByTimeAsync(op.ms);
        break;
    }
    const tables = await componentTables(t);
    if (tables.running.length > h.allowedParallelism) {
      errors.push(
        `rule 1: step ${step}: internalState.running has ${tables.running.length} > ${h.allowedParallelism}`,
      );
    }
    if (tables.running.length === 0 && h.inFlight === 0) {
      h.allowedParallelism = maxParallelism;
    }
    if (errors.length || h.violations.length) {
      return [...errors, ...h.violations];
    }
  }

  try {
    await t.finishAllScheduledFunctions(vi.runAllTimers, 300);
  } catch (e) {
    errors.push(`rule 3: did not quiesce: ${String(e).slice(0, 200)}`);
  }
  errors.push(...h.violations);

  const tables = await componentTables(t);
  for (const table of [
    "work",
    "pendingStart",
    "pendingCompletion",
    "pendingCancelation",
    "payload",
    "running",
  ] as const) {
    if (tables[table].length > 0) {
      const keys = tables[table].map(
        (row: Row) =>
          jobs.find((j) => j.id === (row.workId ?? row._id))?.spec.key ??
          row._id,
      );
      errors.push(
        `rule 3: after drain, ${table} still has rows for ${keys.join(",")}`,
      );
    }
  }
  const statuses = await t.query(internal.test.proptest.statuses, {
    ids: jobs.map((j) => j.id),
  });
  const committed = await t.query(
    internal.test.proptest.committedOnCompletes,
    {},
  );

  for (const [i, job] of jobs.entries()) {
    const { key } = job.spec;
    const expected = job.cancel
      ? outcomeAfterCancel(job.model, job.cancel.status)
      : outcomeWithoutCancel(job.model);
    const err = (rule: number, msg: string) =>
      errors.push(`rule ${rule}: ${key}: ${msg}`);
    if (statuses[i]?.state !== "finished") {
      err(3, `status ${JSON.stringify(statuses[i])}, expected finished`);
    }
    const starts = h.starts.get(key) ?? [];
    if (starts.length !== expected.runs) {
      const at = job.cancel
        ? ` (${JSON.stringify(job.cancel.status)} at cancel)`
        : "";
      err(
        expected.rule,
        `ran ${starts.length} times, expected ${expected.runs}${at}`,
      );
    }
    if (job.cancel && expected.rule !== 4) {
      // Rule 7 allows no start after the cancel. Rule 8 allows one: the
      // attempt `status` counted as running may not have reached the job
      // function yet.
      const allowed = expected.rule === 7 ? 0 : 1;
      const late = starts.filter((s) => s > job.cancel!.seq).length;
      if (late > allowed) {
        err(
          expected.rule,
          `${late} attempts started after cancel, allowed ${allowed}`,
        );
      }
    }

    const calls = h.onCompleteCalls.filter((c) => c.key === key);
    const rows = committed.filter((c) => c.key === key);
    const onComplete = job.op.onComplete;
    if (!onComplete) {
      if (calls.length) err(5, `onComplete called without one configured`);
      continue;
    }
    const expectedKind = expected.result.kind;
    if (onComplete.excludeKinds.includes(expectedKind)) {
      if (calls.length) {
        err(
          5,
          `onComplete called ${calls.length} times for excluded ${expectedKind}`,
        );
      }
      continue;
    }
    const rule = onComplete.throws ? 6 : 5;
    const results = new Set(calls.map((c) => canonical(c.result)));
    if (results.size > 1) {
      err(rule, `onComplete got differing results ${[...results]}`);
    }
    const result = calls[0]?.result;
    if (!result) {
      err(rule, `onComplete never called, expected ${expectedKind}`);
      continue;
    }
    if (onComplete.throws) {
      if (rows.length) {
        err(6, `throwing onComplete committed ${rows.length} times`);
      }
    } else {
      if (calls.length !== 1) err(5, `onComplete called ${calls.length} times`);
      if (rows.length !== 1) {
        err(5, `onComplete committed ${rows.length} times`);
      }
    }
    const { errorData: _ignored, ...comparable } = result as RunResult & {
      errorData?: unknown;
    };
    if (canonical(comparable) !== canonical(expected.result)) {
      err(
        expected.rule,
        `onComplete result ${canonical(comparable)}, expected ${canonical(expected.result)}`,
      );
    }
  }
  return errors;
}

/**
 * PROPTEST_RUNS=n raises the random test's run count for longer hunts; unset,
 * empty or not a positive integer means 400. A run takes roughly 0.1-0.3s, so
 * the timeout allows 1s per run with a 120s floor.
 */
const DEFAULT_RUNS = 400;
const envRuns = Number(process.env.PROPTEST_RUNS);
const numRuns =
  Number.isInteger(envRuns) && envRuns > 0 ? envRuns : DEFAULT_RUNS;
const randomTimeoutMs = Math.max(120_000, numRuns * 1_000);

describe("workpool property tests", () => {
  beforeEach(() => {
    vi.useFakeTimers();
    // Failing jobs log through createLogger and convex-test logs failed
    // scheduled functions; both are expected here and drown the report.
    vi.spyOn(console, "error").mockImplementation(() => {});
    vi.spyOn(console, "warn").mockImplementation(() => {});
    vi.spyOn(console, "info").mockImplementation(() => {});
    vi.spyOn(console, "log").mockImplementation(() => {});
  });
  afterEach(() => {
    vi.restoreAllMocks();
    vi.useRealTimers();
    globalThis.__workpoolProptest = undefined;
  });

  it(
    "random operation sequences follow the rules in proptestModel.ts",
    async () => {
      await fc.assert(
        fc.asyncProperty(scenarioArb, async (scenario) => {
          expect(await runScenario(scenario)).toEqual([]);
        }),
        { numRuns },
      );
    },
    randomTimeoutMs,
  );

  // Found by the property above (shrunk): `cancelAll` in src/component/lib.ts
  // selects work with `_creationTime <= (before ?? Date.now())`. Under
  // convex-test, work enqueued in the same millisecond can have a
  // `_creationTime` a fraction above that mutation's Date.now(), so cancelAll
  // skips it and it runs. Here j2's _creationTime is T+0.002 while cancelAll
  // sees Date.now() = T. Nobody has checked whether a real deployment can
  // hand out a creation time ahead of a later mutation's Date.now().
  //
  // `it.fails` passes while the assertion below fails, so this asserts only
  // the correct outcome. When cancelAll catches j2, vitest reports this test
  // as failing; change `it.fails` to `it` then.
  it.fails("cancelAll cancels work enqueued just before it", async () => {
    const h = installHarness(1);
    const t = initConvexTest() as T;
    workpool.register(t, POOL);
    await t.mutation(internal.test.proptest.setMaxParallelism, {
      maxParallelism: 1,
    });
    for (const key of ["j0", "j1", "j2"]) {
      h.jobs.set(key, {
        key,
        kind: "action",
        attempts: ["ok"],
        delaysMs: [],
        onCompleteThrows: false,
      });
      await t.mutation(internal.test.proptest.enqueue, {
        key,
        kind: "action",
        withOnComplete: true,
        maxParallelism: 1,
      });
    }
    // The test clock moves 1ms but stays behind convex-test's mutation
    // clock, which runs ahead of a frozen fake clock (see the cancelAll op
    // in runScenario).
    vi.setSystemTime(Date.now() + 1);
    await t.mutation(internal.test.proptest.cancelAll, {});
    await t.finishAllScheduledFunctions(vi.runAllTimers);
    const outcome = {
      started: [...h.starts.keys()].sort(),
      onComplete: h.onCompleteCalls.map((c) => [c.key, c.result.kind]).sort(),
    };
    // No job had started, so all should end canceled without running.
    expect(outcome).toEqual({
      started: [],
      onComplete: [
        ["j0", "canceled"],
        ["j1", "canceled"],
        ["j2", "canceled"],
      ],
    });
  });
});
