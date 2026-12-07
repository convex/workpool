import { v, type Validator, type Value } from "convex/values";
import { clampDelayMs } from "./shared.js";

const CONTINUE_MARKER = "__convexWorkpoolContinue";

/**
 * What {@link continueWith} accepts: an object whose values are Convex values
 * or undefined. A mapped type rather than `Record<string, ...>`, so args
 * declared as a TypeScript interface, which has no index signature, fit too.
 */
export type ContinuationArgs<Args> = {
  [K in keyof Args]: Value | undefined;
};

/**
 * Returned from a workpool job by {@link continueWith}. Workpool runs the job
 * again with `args` instead of finishing it.
 */
// Args allows `undefined` values so arg objects with optional properties
// (`{ cursor?: string }`) type-check, while still rejecting values Convex
// can't pass as function arguments, such as functions.
export type Continuation<Args extends ContinuationArgs<Args>> = {
  readonly [CONTINUE_MARKER]: true;
  args: Args;
  delayMs: number;
};

/**
 * Return this from a workpool job to run the same function again with new
 * arguments, instead of finishing. Use it for work that proceeds in steps,
 * such as paging through a table: each step returns `continueWith` with the
 * cursor for the next page, and the last step returns its result.
 *
 * Unlike throwing, returning commits a mutation's writes, so each step keeps
 * its progress.
 *
 * - `onComplete` is called once: after the final step, or when a step fails
 *   for good (retries exhausted or a non-retryable error), is canceled, or
 *   can't store the next step's args.
 * - Each step gets the job's full `retryBehavior`: failures in earlier steps
 *   don't count against later ones, and `previousAttempts` in `status`
 *   starts again at 0.
 * - If the job is canceled, the next step doesn't run.
 *
 * If your function declares a `returns` validator, include
 * {@link vContinuation} in it.
 *
 * @param args The arguments for the next step. They must match the function's
 *   argument validator.
 * @param options.delayMs How long to wait before the next step, in
 *   milliseconds. Defaults to 0. Delays over four years are capped at four
 *   years. (Enqueue treats a `runAt` over four years out differently: it
 *   logs an error and runs the job one year from now.)
 */
export function continueWith<Args extends ContinuationArgs<Args>>(
  args: Args,
  options?: { delayMs?: number },
): Continuation<Args> {
  const delayMs = options?.delayMs ?? 0;
  if (!Number.isFinite(delayMs) || delayMs < 0) {
    throw new Error(
      `continueWith delayMs must be a non-negative number, got ${delayMs}`,
    );
  }
  return { [CONTINUE_MARKER]: true, args, delayMs: clampDelayMs(delayMs) };
}

/**
 * Validates the value returned by {@link continueWith}. At runtime `args` must
 * be an object; its TypeScript type is `any` so a function declaring
 * `returns: v.union(v.number(), vContinuation)` still fits the enqueue
 * methods, which require continuation args to match the job's args. With
 * `v.record`'s type, `Record<string, any>`, args like `{ n: number }` would
 * not match.
 */
export const vContinuation = v.object({
  [CONTINUE_MARKER]: v.literal(true),
  args: v.record(v.string(), v.any()) as unknown as Validator<
    any,
    "required",
    string
  >,
  delayMs: v.number(),
});

/**
 * If `value` came from {@link continueWith}, returns its args and delay.
 * Returns `{ error }` if `value` has the continueWith marker but no usable
 * `args`, so the worker fails the job instead of treating the marker object
 * as its final result. `args` must be a plain object whose keys `v.record`
 * accepts: an array, an ArrayBuffer or a key like `_cursor` would pass a
 * looser check here, then fail `complete`'s `v.record` validator after the
 * job ran, leaving it stuck in `running`. The delay is clamped again here
 * because the value can be built by hand, skipping continueWith's check.
 */
export function getContinuation(
  value: unknown,
):
  | { args: Record<string, unknown>; delayMs: number }
  | { error: string }
  | undefined {
  if (
    typeof value !== "object" ||
    value === null ||
    (value as Partial<Continuation<never>>)[CONTINUE_MARKER] !== true
  ) {
    return undefined;
  }
  const { args, delayMs } = value as Partial<Continuation<never>>;
  if (!isPlainObject(args)) {
    return {
      error: `Returned a continueWith value without an args object (got ${describeNonObject(
        args,
      )}); use continueWith(args) to build it`,
    };
  }
  const badKey = Object.keys(args).find((key) => !isValidRecordKey(key));
  if (badKey !== undefined) {
    // `complete`'s `v.record` validator rejects these keys after the job's
    // function has already run (and, for a mutation, committed), so fail the
    // job here with a clear error instead.
    return {
      error: `continueWith args can't have the key ${JSON.stringify(
        badKey,
      )}: keys must be non-empty ASCII and not start with "$" or "_"`,
    };
  }
  return {
    args,
    // clampDelayMs caps Infinity at four years and maps NaN and negative
    // delays to 0.
    delayMs: typeof delayMs === "number" ? clampDelayMs(delayMs) : 0,
  };
}

/**
 * The keys `v.record(v.string(), ...)` accepts, per its docs in
 * convex/values: non-empty, ASCII only, not starting with "$" or "_".
 */
function isValidRecordKey(key: string): boolean {
  return (
    key.length > 0 &&
    !key.startsWith("$") &&
    !key.startsWith("_") &&
    // eslint-disable-next-line no-control-regex
    /^[\x00-\x7f]*$/.test(key)
  );
}

/** True for `{...}` objects, the only kind Convex accepts as function args. */
function isPlainObject(value: unknown): value is Record<string, unknown> {
  if (typeof value !== "object" || value === null) return false;
  const proto = Object.getPrototypeOf(value);
  return proto === Object.prototype || proto === null;
}

function describeNonObject(value: unknown): string {
  if (value === null) return "null";
  if (Array.isArray(value)) return "an array";
  if (typeof value === "object") {
    return `a ${Object.getPrototypeOf(value)?.constructor?.name ?? "non-plain object"}`;
  }
  return typeof value;
}
