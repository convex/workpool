/**
 * Checks the real handlers against the properties in spec/Workpool.tla.
 *
 * TLC proves the properties for the model. This test is the link from the
 * model to the code: it takes random walks through the same steps the model
 * has (one committed transaction per step, in any order, with platform
 * faults), running the real mutations for each step, and checks the model's
 * invariants P1-P11 after every step. At the end of a walk it stops injecting
 * faults, lets everything run, and checks the liveness properties L1 and L2.
 *
 * Scheduled functions never fire on their own here: the clock only moves by
 * `vi.setSystemTime`, which doesn't run timers. Each walk picks which pending
 * scheduled function commits next, and writes the outcome to its
 * `_scheduled_functions` row so `recover` reads what the platform would show.
 *
 * WORKPOOL_WALKS sets how many walks to take (default 150).
 * WORKPOOL_SEED replays one walk.
 */
import { createFunctionHandle, makeFunctionReference } from "convex/server";
import { convexTest } from "convex-test";
import { v } from "convex/values";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import batchWorker from "@convex-dev/batch-worker/test";
import { api, internal } from "./_generated/api.js";
import type { Doc, Id } from "./_generated/dataModel.js";
import { mutation } from "./_generated/server.js";
import type { CompleteJob } from "./complete.js";
import schema from "./schema.js";
import { modules } from "./setup.test.js";
import { MINUTE, vResult, WORKER_NAME } from "./shared.js";

const WALKS = Number(process.env.WORKPOOL_WALKS ?? 150);
const STEPS_PER_WALK = 60;
const SETTLE_EVERY = Number(process.env.WORKPOOL_SETTLE_EVERY ?? 10);

type ScheduledId = Id<"_scheduled_functions">;
type Result = "success" | "failed";

/** One action inside a `runBatch`, as far as its wrapper has got. */
type ActionItem = {
  workId: Id<"work">;
  attempt: number;
  st: "pending" | "running" | "ran" | "needSched" | "returning";
  result?: Result;
};

/** A pending scheduled function the walk can commit or fail. */
type Pending =
  | { kind: "runBatch"; id: ScheduledId; items: ActionItem[] }
  | { kind: "mutation"; id: ScheduledId; args: Record<string, unknown> }
  | { kind: "complete"; id: ScheduledId; args: { jobs: CompleteJob[] } }
  | { kind: "recover"; id: ScheduledId; args: Record<string, unknown> }
  | { kind: "onComplete"; id: ScheduledId; args: Record<string, unknown> };

// Ghost state: what the user's functions observed, keyed by the item's index.
let onCompleteCalls: number[] = [];
let mutationCommits: number[] = [];
let nextMutationFails = false;

function setup() {
  const t = convexTest(schema, {
    ...modules,
    "./conformanceFns.ts": async () => ({
      work: mutation({
        args: { item: v.number() },
        handler: async (_ctx, { item }) => {
          if (nextMutationFails) throw new Error("user mutation failed");
          mutationCommits[item]++;
        },
      }),
      // Never invoked: the walk plays the part of `runBatch` step by step.
      act: mutation({ args: { item: v.number() }, handler: async () => {} }),
      onComplete: mutation({
        args: { workId: v.string(), context: v.number(), result: vResult },
        handler: async (_ctx, { context }) => {
          onCompleteCalls[context]++;
        },
      }),
    }),
  });
  batchWorker.register(t);
  return t;
}

/** mulberry32: a small seeded generator, so a failing walk can be replayed. */
function rng(seed: number) {
  let a = seed >>> 0;
  return () => {
    a = (a + 0x6d2b79f5) >>> 0;
    let x = Math.imul(a ^ (a >>> 15), 1 | a);
    x = (x + Math.imul(x ^ (x >>> 7), 61 | x)) ^ x;
    return ((x ^ (x >>> 14)) >>> 0) / 4294967296;
  };
}

/** The size of one explored system, like a TLC config. */
type Config = {
  /** One entry per work item: whether it is an action (else a mutation). */
  isAction: boolean[];
  /** One entry per work item: whether a client may cancel it. */
  clientCancels: boolean[];
  maxParallelism: number;
  maxAttempts: number;
  maxFaults: number;
  /** Whether an operator retries and discards dead letters. */
  operator: boolean;
};

/**
 * A fresh Workpool with nothing enqueued, and the steps that can be taken on
 * it. `label` goes in failure messages, to say how to reproduce the run.
 */
async function makeWorld(config: Config, label: string) {
  const { isAction, clientCancels, maxParallelism } = config;
  const numItems = isAction.length;
  const t = setup();
  onCompleteCalls = Array(numItems).fill(0);
  mutationCommits = Array(numItems).fill(0);
  const runs: number[] = Array(numItems).fill(0);
  const workIds: (Id<"work"> | undefined)[] = Array(numItems).fill(undefined);
  const cancelRequested: boolean[] = Array(numItems).fill(false);
  const discarded: boolean[] = Array(numItems).fill(false);
  const itemOf = (workId: Id<"work">) => workIds.indexOf(workId);
  let faults = 0;
  let now = Date.UTC(2026, 0, 1);
  vi.setSystemTime(now);
  const tick = (ms: number) => vi.setSystemTime((now += ms));
  const trace: string[] = [];

  const handles = await t.run(async () => ({
    work: await createFunctionHandle(
      makeFunctionReference<"mutation">("conformanceFns:work"),
    ),
    act: await createFunctionHandle(
      makeFunctionReference<"mutation">("conformanceFns:act"),
    ),
    onComplete: await createFunctionHandle(
      makeFunctionReference<"mutation">("conformanceFns:onComplete"),
    ),
  }));

  const pending = new Map<ScheduledId, Pending>();
  const seen = new Set<ScheduledId>();
  let batch: Record<string, unknown> | undefined;
  /** The deadLetter table as of the last step. */
  let letters: Doc<"deadLetter">[] = [];
  /** A name for each tracked scheduled function that doesn't use its id. */
  const fnLabel = new Map<ScheduledId, string>();
  /** How each scheduled function that is no longer pending ended. */
  const finished = new Map<ScheduledId, "success" | "failed">();
  /** The attempt each `runBatch` or mutation wrapper was scheduled to run. */
  const attemptRunBy = new Map<string, number>();
  const jobsLabel = (jobs: { workId: Id<"work">; attempt: number }[]) =>
    jobs.map((j) => `${itemOf(j.workId)}@${j.attempt}`).join(",");

  /** Record what happened to a scheduled function, as the platform would. */
  async function setState(id: ScheduledId, kind: "success" | "failed") {
    await t.run(async (ctx) => {
      const db = ctx.db as unknown as {
        patch: (id: string, value: unknown) => Promise<void>;
      };
      await db.patch(id, {
        state: kind === "failed" ? { kind, error: "injected fault" } : { kind },
        completedTime: Date.now(),
      });
    });
    pending.delete(id);
    finished.set(id, kind);
  }

  /** Start tracking scheduled functions created by the last step. */
  async function discover() {
    const docs = await t.run((ctx) =>
      ctx.db.system.query("_scheduled_functions").collect(),
    );
    for (const doc of docs) {
      if (seen.has(doc._id)) continue;
      seen.add(doc._id);
      const args = doc.args[0] as Record<string, unknown>;
      const id = doc._id;
      if (doc.name.endsWith("worker:runBatch")) {
        const items = (
          args.items as { workId: Id<"work">; attempt: number }[]
        ).map(({ workId, attempt }) => ({
          workId,
          attempt,
          st: "pending" as const,
        }));
        pending.set(id, { kind: "runBatch", id, items });
        for (const item of items) {
          attemptRunBy.set(`${id}/${item.workId}`, item.attempt);
        }
        fnLabel.set(id, `runBatch(${jobsLabel(items)})`);
      } else if (doc.name.endsWith("worker:runMutationWrapper")) {
        pending.set(id, { kind: "mutation", id, args });
        attemptRunBy.set(`${id}/${args.workId}`, args.attempt as number);
        fnLabel.set(id, `mutation(${jobsLabel([args as never])})`);
      } else if (doc.name.endsWith("complete:complete")) {
        const jobs = args as { jobs: CompleteJob[] };
        pending.set(id, { kind: "complete", id, args: jobs });
        const kinds = jobs.jobs.map((j) => j.runResult.kind).join(",");
        fnLabel.set(id, `complete(${jobsLabel(jobs.jobs)}:${kinds})`);
      } else if (doc.name.endsWith("recovery:recover")) {
        pending.set(id, { kind: "recover", id, args });
      } else if (doc.name.endsWith("conformanceFns:onComplete")) {
        pending.set(id, { kind: "onComplete", id, args });
      }
      // Anything else is batch-worker's own loop, which the walk replaces.
    }
    letters = await t.run((ctx) => ctx.db.query("deadLetter").collect());
    // onComplete is the user's function, outside the protocol: run it now.
    for (const fn of [...pending.values()]) {
      if (fn.kind !== "onComplete") continue;
      await t.mutation(
        makeFunctionReference<"mutation">("conformanceFns:onComplete"),
        fn.args,
      );
      await setState(fn.id, "success");
    }
  }

  const jobFor = (item: ActionItem): CompleteJob => ({
    workId: item.workId,
    attempt: item.attempt,
    runResult:
      item.result === "success"
        ? { kind: "success", returnValue: null }
        : { kind: "failed", error: "user action failed" },
    ...(item.result === "success" ? { runOnCompleteInline: true } : {}),
  });

  /** `weight` is how likely the walk is to pick the step (default 3). */
  type Step = {
    name: string;
    fault?: boolean;
    weight?: number;
    run: () => Promise<void>;
  };

  function steps(allowFaults: boolean): Step[] {
    const out: Step[] = [];
    const fault = (step: Step) => {
      if (allowFaults && faults < config.maxFaults) {
        out.push({ ...step, fault: true, weight: 1 });
      }
    };
    if (allowFaults) {
      workIds.forEach((workId, item) => {
        if (workId === undefined) {
          out.push({
            name: `enqueue(${item})`,
            run: async () => {
              workIds[item] = await t.mutation(api.lib.enqueue, {
                fnHandle: isAction[item] ? handles.act : handles.work,
                fnName: `item${item}`,
                fnArgs: { item },
                fnType: isAction[item] ? "action" : "mutation",
                runAt: Date.now(),
                onComplete: { fnHandle: handles.onComplete, context: item },
                retryBehavior: {
                  maxAttempts: config.maxAttempts,
                  initialBackoffMs: 1,
                  base: 1,
                },
                config: { maxParallelism, logLevel: "ERROR" },
              });
            },
          });
        } else if (clientCancels[item] && !cancelRequested[item]) {
          out.push({
            name: `cancel(${item})`,
            weight: 0.5,
            run: async () => {
              cancelRequested[item] = true;
              await t.mutation(api.lib.cancel, { id: workId });
            },
          });
        }
      });
    }
    if (allowFaults && config.operator) {
      for (const letter of letters) {
        const item = itemOf(letter.workId);
        out.push({
          name: `deadLetter.discard(${item}@${letter.attempt})`,
          weight: 0.3,
          run: async () => {
            const work = await t.run((ctx) =>
              ctx.db.get("work", letter.workId),
            );
            if (work?.attempts === letter.attempt) discarded[item] = true;
            await t.mutation(internal.deadLetter.discard, { id: letter._id });
          },
        });
        out.push({
          name: `deadLetter.retry(${item}@${letter.attempt})`,
          weight: 0.3,
          // `retry` throws if the scheduler no longer has the result.
          run: async () => {
            await t
              .mutation(internal.deadLetter.retry, { id: letter._id })
              .catch(() => {});
          },
        });
      }
    }
    if (batch === undefined) {
      for (const recovery of [false, true]) {
        out.push({
          name: `getBatch(${recovery ? "after a recovery period" : "soon"})`,
          weight: recovery ? 1 : 2,
          run: async () => {
            tick(recovery ? 6 * MINUTE : 50);
            const result = await t.query(internal.loop.getBatch, {
              name: WORKER_NAME,
            });
            if (result.kind === "work") batch = result.batch;
          },
        });
      }
    } else {
      out.push({
        name: "run",
        run: async () => {
          const args = batch!;
          batch = undefined;
          // `run` throws if deadLetter.retry deleted a pendingCompletion the
          // batch names; batch-worker then calls getBatch again.
          await t.mutation(internal.loop.run, args as never).catch(() => {});
        },
      });
    }
    for (const fn of pending.values()) {
      if (fn.kind === "runBatch") {
        fn.items.forEach((item) => {
          const label = `${itemOf(item.workId)}@${item.attempt}`;
          if (item.st === "pending") {
            out.push({
              name: `action ${label} starts`,
              run: async () => {
                item.st = "running";
                runs[itemOf(item.workId)]++;
              },
            });
          } else if (item.st === "running") {
            for (const result of ["success", "failed"] as const) {
              out.push({
                name: `action ${label} returns ${result}`,
                run: async () => {
                  item.st = "ran";
                  item.result = result;
                },
              });
            }
          } else if (item.st === "ran") {
            const completeInline = () =>
              t.mutation(internal.complete.complete, { jobs: [jobFor(item)] });
            out.push({
              name: `action ${label} completes inline`,
              run: async () => {
                await completeInline();
                item.st = "returning";
              },
            });
            fault({
              name: `action ${label}: inline complete throws`,
              run: async () => {
                item.st = "needSched";
              },
            });
            fault({
              name: `action ${label}: inline complete commits, reply lost`,
              run: async () => {
                await completeInline();
                item.st = "needSched";
              },
            });
          } else if (item.st === "needSched") {
            out.push({
              name: `action ${label} calls scheduleCompletion`,
              run: async () => {
                await t.mutation(internal.worker.scheduleCompletion, {
                  job: { ...jobFor(item), runOnCompleteInline: false },
                });
                item.st = "returning";
              },
            });
          }
        });
        if (fn.items.every((item) => item.st === "returning")) {
          out.push({
            name: `runBatch ${fn.id} returns`,
            run: () => setState(fn.id, "success"),
          });
        }
        fault({
          name: `runBatch ${fn.id} dies`,
          run: () => setState(fn.id, "failed"),
        });
      } else if (fn.kind === "mutation") {
        const item = itemOf(fn.args.workId as Id<"work">);
        for (const result of ["success", "failed"] as const) {
          out.push({
            name: `mutation ${item}@${fn.args.attempt} commits (${result})`,
            run: async () => {
              runs[item]++;
              nextMutationFails = result === "failed";
              await t.mutation(
                internal.worker.runMutationWrapper,
                fn.args as never,
              );
              nextMutationFails = false;
              await setState(fn.id, "success");
            },
          });
        }
        fault({
          name: `mutation wrapper ${item}@${fn.args.attempt} fails`,
          run: () => setState(fn.id, "failed"),
        });
      } else if (fn.kind === "complete") {
        const label = fn.args.jobs
          .map((j) => `${itemOf(j.workId)}@${j.attempt}:${j.runResult.kind}`)
          .join(",");
        out.push({
          name: `complete(${label}) commits`,
          run: async () => {
            await t.mutation(internal.complete.complete, fn.args);
            await setState(fn.id, "success");
          },
        });
        fault({
          name: `complete(${label}) fails`,
          run: () => setState(fn.id, "failed"),
        });
      } else if (fn.kind === "recover") {
        out.push({
          name: `recover ${fn.id} commits`,
          run: async () => {
            await t.mutation(internal.recovery.recover, fn.args as never);
            await setState(fn.id, "success");
          },
        });
      }
    }
    return out;
  }

  /** The model's invariants P1-P11, read from the tables. */
  async function checkInvariants() {
    const db = await t.run(async (ctx) => ({
      state: await ctx.db.query("internalState").first(),
      works: await ctx.db.query("work").collect(),
      pendingStart: await ctx.db.query("pendingStart").collect(),
      pendingCompletion: await ctx.db.query("pendingCompletion").collect(),
    }));
    const running = db.state?.running ?? [];
    const works = new Map(db.works.map((w) => [w._id, w] as const));
    const executing: { item: ActionItem; id: ScheduledId }[] = [];
    for (const fn of pending.values()) {
      if (fn.kind !== "runBatch") continue;
      for (const item of fn.items) {
        if (item.st === "running") executing.push({ item, id: fn.id });
      }
    }
    const fail = (property: string, detail: unknown) => {
      throw new Error(
        `${property} violated (${label}): ${JSON.stringify(detail)}\n` +
          trace.map((s, i) => `  ${i + 1}. ${s}`).join("\n"),
      );
    };
    if (executing.length > maxParallelism) {
      fail("P1 ParallelismBound", executing.length);
    }
    for (const { item, id } of executing) {
      const same = executing.filter((e) => e.item.workId === item.workId);
      if (same.length > 1) fail("P2 OneAttemptAtATime", itemOf(item.workId));
      if (
        !running.some((r) => r.workId === item.workId && r.scheduledId === id)
      ) {
        fail("P3 ExecutingHoldsSlot", itemOf(item.workId));
      }
    }
    for (const fn of pending.values()) {
      if (fn.kind !== "recover") continue;
      const jobs = fn.args.jobs as {
        workId: Id<"work">;
        attempt: number;
        scheduledId: ScheduledId;
      }[];
      for (const job of jobs) {
        const ran = attemptRunBy.get(`${job.scheduledId}/${job.workId}`);
        if (ran !== undefined && ran !== job.attempt) {
          fail("P11 RecoverJudgesOwnAttempt", { ...job, ran });
        }
      }
    }
    workIds.forEach((workId, item) => {
      if (onCompleteCalls[item] > 1) fail("P4 OnCompleteAtMostOnce", item);
      if (mutationCommits[item] > 1) fail("P6 MutationAtMostOnce", item);
      if (runs[item] > config.maxAttempts) fail("P7 AttemptBound", item);
      if (workId === undefined) return;
      const work = works.get(workId);
      if (!work && !discarded[item] && onCompleteCalls[item] !== 1) {
        fail("P5 GoneMeansCompleted", item);
      }
      if (work?.canceled && !cancelRequested[item]) {
        fail("P8 NoSpuriousCancel", item);
      }
      if (db.pendingCompletion.filter((c) => c.workId === workId).length > 1) {
        fail("P9 UniquePendingCompletion", item);
      }
      if (
        db.pendingStart.some((p) => p.workId === workId) &&
        running.some((r) => r.workId === workId)
      ) {
        fail("P10 StartXorRunning", item);
      }
    });
    return { running, works };
  }

  async function take(step: Step) {
    trace.push(step.name);
    if (step.fault) faults++;
    await step.run();
    await discover();
    return checkInvariants();
  }

  /**
   * L1 and L2: with no more faults, clients or operators, everything pending
   * runs and the loop keeps iterating with a recovery pass each time, as
   * Fairness in the spec says. Every item must end up terminal with no slot
   * held.
   */
  async function settle() {
    let quietRounds = 0;
    for (let round = 0; quietRounds < 3; round++) {
      if (round > 100) {
        throw new Error(
          `L1/L2: walk did not settle (${label})\n` + trace.join("\n"),
        );
      }
      let progressed = false;
      for (;;) {
        const next = steps(false).find((s) => !s.name.startsWith("getBatch"));
        if (!next) break;
        progressed = true;
        await take(next);
      }
      await take(steps(false).find((s) => s.name.includes("recovery period"))!);
      if (batch !== undefined) {
        progressed = true;
        await take(steps(false).find((s) => s.name === "run")!);
      }
      quietRounds = progressed || pending.size > 0 ? 0 : quietRounds + 1;
    }
    const { running, works } = await checkInvariants();
    const stuck = workIds.filter((workId) => {
      const work = workId && works.get(workId);
      return (
        work &&
        !letters.some(
          (l) => l.workId === work._id && l.attempt === work.attempts,
        )
      );
    });
    if (stuck.length > 0 || running.length > 0) {
      throw new Error(
        `L1/L2 violated (${label}): ${stuck.length} items unfinished, ` +
          `${running.length} slots held\n` +
          trace.map((s, i) => `  ${i + 1}. ${s}`).join("\n"),
      );
    }
  }

  /**
   * The state as a string that is the same for any two runs that reached the
   * same tables by different orders: ids are replaced by item numbers and
   * scheduled-function labels, and clock values are left out.
   */
  async function canonical() {
    const db = await t.run(async (ctx) => ({
      state: await ctx.db.query("internalState").first(),
      works: await ctx.db.query("work").collect(),
      pendingStart: await ctx.db.query("pendingStart").collect(),
      pendingCompletion: await ctx.db.query("pendingCompletion").collect(),
      pendingCancelation: await ctx.db.query("pendingCancelation").collect(),
    }));
    const fn = (id: ScheduledId | undefined) =>
      id === undefined
        ? null
        : `${fnLabel.get(id) ?? "?"}:${finished.get(id) ?? "pending"}`;
    const items = workIds.map((workId, item) => {
      if (workId === undefined) return null;
      const work = db.works.find((w) => w._id === workId);
      const of = <T extends { workId: Id<"work"> }>(rows: T[]) =>
        rows.filter((r) => r.workId === workId);
      return {
        work: work && [
          work.attempts,
          !!work.canceled,
          fn(work.completionId),
          !!work.completionRerun,
        ],
        pendingStart: of(db.pendingStart).length,
        pendingCompletion: of(db.pendingCompletion).map((c) => [
          c.retry,
          c.runResult.kind,
        ]),
        pendingCancelation: of(db.pendingCancelation).length,
        running: of(db.state?.running ?? []).map((r) => [
          fn(r.scheduledId),
          r.attempt,
        ]),
        deadLetters: of(letters).map((l) => [l.attempt, fn(l.completionId)]),
        ghost: [
          runs[item],
          onCompleteCalls[item],
          mutationCommits[item],
          cancelRequested[item],
          discarded[item],
        ],
      };
    });
    const waiting = [...pending.values()].map((p) => {
      if (p.kind === "runBatch") {
        return `${fnLabel.get(p.id)}:${p.items.map((i) => `${i.st}/${i.result}`)}`;
      }
      if (p.kind === "recover") {
        const jobs = p.args.jobs as {
          workId: Id<"work">;
          attempt: number;
          scheduledId: ScheduledId;
        }[];
        return `recover(${jobs.map((j) => `${itemOf(j.workId)}@${j.attempt}<-${fn(j.scheduledId)}`)})`;
      }
      return fnLabel.get(p.id);
    });
    const held = batch as
      | undefined
      | {
          recovery: boolean;
          completions: { workId: Id<"work">; retry: boolean }[];
          cancelations: { workId: Id<"work"> }[];
          starts: { workId: Id<"work"> }[];
          sweepStarts: { workId: Id<"work"> }[];
        };
    const ids = (rows: { workId: Id<"work"> }[]) =>
      rows.map((r) => itemOf(r.workId));
    return JSON.stringify({
      items,
      // Pending `recover` calls are a set: a second identical one changes
      // nothing the first didn't.
      waiting: [...new Set(waiting)].sort(),
      faults,
      batch: held && [
        held.recovery,
        held.completions.map((c) => [itemOf(c.workId), c.retry]),
        ids(held.cancelations),
        ids(held.starts),
        ids(held.sweepStarts),
      ],
    });
  }

  return { steps, take, settle, canonical, trace };
}

/** A random walk of STEPS_PER_WALK steps, then `settle`. */
async function walk(seed: number) {
  const random = rng(seed);
  const numItems = 2 + Math.floor(random() * 2);
  const world = await makeWorld(
    {
      maxParallelism: 1 + Math.floor(random() * 2),
      isAction: Array.from({ length: numItems }, () => random() < 0.6),
      clientCancels: Array.from({ length: numItems }, () => random() < 0.3),
      maxAttempts: 3,
      maxFaults: 2,
      operator: true,
    },
    `WORKPOOL_SEED=${seed}`,
  );
  for (let i = 0; i < STEPS_PER_WALK; i++) {
    const enabled = world.steps(true);
    const total = enabled.reduce((sum, s) => sum + (s.weight ?? 3), 0);
    let at = random() * total;
    const step = enabled.find((s) => (at -= s.weight ?? 3) < 0);
    await world.take(step ?? enabled[enabled.length - 1]);
  }
  await world.settle();
}

/**
 * Every interleaving of `config`, breadth first. convex-test can't copy a
 * database, so each state is reached by replaying its path from an empty
 * one. A state already seen (by `canonical`) is not explored again. From
 * every SETTLE_EVERY-th new state, `settle` checks L1 and L2. Returns the number of states.
 */
async function explore(config: Config, name: string, maxStates: number) {
  const replay = async (path: string[]) => {
    const world = await makeWorld(config, `${name}, shortest path`);
    for (const stepName of path) {
      const step = world.steps(true).find((s) => s.name === stepName);
      if (!step) throw new Error(`replay diverged at ${stepName}`);
      await world.take(step);
    }
    return world;
  };
  const visited = new Set<string>([await (await replay([])).canonical()]);
  const queue: string[][] = [[]];
  while (queue.length > 0 && visited.size < maxStates) {
    const path = queue.shift()!;
    const names = (await replay(path)).steps(true).map((s) => s.name);
    for (const stepName of names) {
      const world = await replay(path);
      await world.take(world.steps(true).find((s) => s.name === stepName)!);
      const key = await world.canonical();
      if (visited.has(key)) continue;
      visited.add(key);
      queue.push([...path, stepName]);
      // `settle` costs as much as several replays, so it runs on a sample.
      if (visited.size % SETTLE_EVERY === 0) await world.settle();
    }
  }
  return { states: visited.size, complete: queue.length === 0 };
}

describe("conformance with spec/Workpool.tla", () => {
  beforeEach(() => {
    vi.useFakeTimers();
    // The component logs every injected fault at ERROR.
    vi.spyOn(console, "error").mockImplementation(() => {});
    vi.spyOn(console, "warn").mockImplementation(() => {});
  });
  afterEach(() => {
    vi.useRealTimers();
    vi.restoreAllMocks();
  });

  const seeds = process.env.WORKPOOL_SEED
    ? [Number(process.env.WORKPOOL_SEED)]
    : Array.from({ length: WALKS }, (_, i) => i + 1);

  it(`holds P1-P11, L1 and L2 on ${seeds.length} random walks`, async () => {
    for (const seed of seeds) {
      await walk(seed);
    }
    expect(seeds.length).toBeGreaterThan(0);
  }, 600_000);

  const one = { clientCancels: [false], maxParallelism: 1, operator: false };
  const exhaustive: [string, Config][] = [
    [
      "1 mutation, 2 attempts, 1 fault",
      { ...one, isAction: [false], maxAttempts: 2, maxFaults: 1 },
    ],
    [
      "1 action, 2 attempts, 1 fault",
      { ...one, isAction: [true], maxAttempts: 2, maxFaults: 1 },
    ],
    [
      "1 action, 3 attempts, 1 fault",
      { ...one, isAction: [true], maxAttempts: 3, maxFaults: 1 },
    ],
  ];
  // Each config takes minutes to finish (spec/README.md has the counts), so
  // a default run stops early. Set WORKPOOL_MAX_STATES high to finish them.
  const maxStates = Number(process.env.WORKPOOL_MAX_STATES ?? 60);
  it.each(exhaustive)(
    "holds on every interleaving: %s",
    async (name, config) => {
      const started = vi.getRealSystemTime();
      const { states, complete } = await explore(config, name, maxStates);
      console.log(
        `${name}: ${states} states, ${complete ? "all" : "not all"} explored, ` +
          `${Math.round((vi.getRealSystemTime() - started) / 1000)}s`,
      );
      expect(states).toBeGreaterThan(1);
    },
    3_600_000,
  );
});

// Referenced so the type import documents what `running` rows look like.
export type RunningEntry = Doc<"internalState">["running"][number];
