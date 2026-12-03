# Changelog

## 0.5.1

### Patch Changes

- Free the slot of a mutation job whose completion fails, instead of holding it
  forever ([#280](https://github.com/convex/workpool/issues/280)).

  Recovery runs a failed completion once more from its stored arguments. If that
  fails too, recovery puts the work in a dead-letter queue and its onComplete
  doesn't run. List it with
  `npx convex run --component workpool deadLetter:list`, then run
  `deadLetter:retry` or `deadLetter:discard` with its `id`, replacing `workpool`
  with each component instance's name.

  Mutation jobs already stuck from an earlier version stay stuck until you run
  `npx convex run --component workpool recovery:recoverLegacyCompletions` once
  after upgrading. It finds each job's lost completion and, if it failed or was
  canceled, runs it once more the same way. A job whose completion can't be
  found goes to the dead-letter queue.

  Canceled work that hasn't started now completes through the queue, so each
  canceled job's completion takes a slot and many cancels stay within
  `maxParallelism`. Canceled work scheduled for later completes as soon as a
  slot is free.

- When completing an action job inline fails, schedule the retry of `complete`
  without running onComplete inline, so an onComplete that aborts its
  transaction can't leave the job holding a running slot forever.

- Add an optional `LOG_LEVEL` environment variable to the component, which takes
  precedence over the `logLevel` client option and also applies to the internal
  batch worker ([#210](https://github.com/convex/workpool/issues/210)). Set it
  with `app.use(workpool, { env: { LOG_LEVEL: "INFO" } })`, or bind it to one of
  your app's env vars to change it without a code change.

  The `logLevel` option on `Workpool` is deprecated.

- An action or query job whose inline completion and fallback completion both
  failed held its running slot forever
  ([#297](https://github.com/convex/workpool/issues/297)). The fallback is now
  recorded on the work, so recovery runs it once more and, if that fails too,
  dead-letters the job and frees the slot. Jobs already stuck this way from an
  earlier version aren't repaired by `recoverLegacyCompletions`.

## 0.5.0

### Minor Changes

- a14eb53: Order queues by commit timestamp and recover near-term scheduled work
  that commits behind the queue cursor. Requires Convex 1.47 or later.

  Queued work from older versions migrates automatically, preserving scheduled
  start times. Large queues may briefly delay new work during migration. Before
  upgrading from a version earlier than 0.4.15, deploy 0.4.15 and run
  `npx convex run --component workpool migrations:backfillPendingStartIds`,
  replacing `workpool` with each component instance's name.

  Downgrading after this upgrade is unsupported because the queue format
  changes.

## 0.4.16

### Patch Changes

- 3202652: Preserve `ConvexError` data in failed job results (#257).

## 0.4.15

- Upgrades @convex-dev/batch-worker to 0.3. Requires Convex 1.43 or later.
- Records each pendingStart ID on its work document, so the next minor version
  can report status accurately for work already in flight. **Not backwards
  compatible due to this schema change.**
- Adds a one-off migration that records the queue entry on work enqueued before
  this version and removes queue entries whose work is gone. Before upgrading to
  0.5, deploy this version and run
  `npx convex run --component workpool migrations:backfillPendingStartIds`,
  replacing `workpool` with each component instance's name.

## 0.4.14

- Updates the /test entrypoint for compatibility with convex-test's new
  `defineTestApp` capability.

## 0.4.13

- Avoid unused local in shared.ts type assertion (#242)

## 0.4.12

- Adds onCompleteExcludeKinds to filter callbacks by result kind (#237). Use
  this to avoid callbacks on success or canceled results if you don't care about
  those cases.

## 0.4.11

- Bump Batch Worker dependency to prevent OCC conflicts on enqueue.
- Keeps the Batch Worker running for a 10-second cooldown while Workpool is
  saturated, reducing enqueue retries with worker status transitions.

## 0.4.10

- Adds `vRunResult` and type-safety for passing onComplete handlers with return
  values and context validator.
- Expands `vOnCompleteArgs` to take an optional second parameter for the
  validator for the return value to expect.
- Adds a `returnValue` named parameter to `workpool.defineOnComplete` that does
  the same.

## 0.4.9

- Runs actions and queries in batches of up to 32 from a single scheduled
  action, instead of scheduling them individually. This reduces scheduled
  function use and reduces the number of actions used (previously each action
  had another action wrapping it).

## 0.4.8

- Reduces "generation mismatch" errors and unnecessary "kick"s from healthchecks

## 0.4.7

- Reduces database conflict retries (OCC conflicts) from enqueuing or completing
  work while tasks are being dispatched, improving throughput for workpools at
  scale (uses a "snapshot query").
- Changes the out-of-order commit buffer to 15 seconds from 30 to reduce the
  number of "tombstones" read while finding new work, but checks for older work
  once a minute.
- Fixes a race condition where a task could get recovered twice if the scheduler
  is many minutes behind.
- Allows throwing NonRetryableError to prevent retries.
- Limits the batch size of starting work to 64: this doesn't limit how many
  in-flight tasks there can be, just many can be started from one main loop
  iteration. This enables setting a much higher parallelism limit on larger
  deployments, without risking reading too much data in one transaction /
  slowing down transactions.

## 0.4.6

- Fails gracefully if the work being started has already been deleted. It will
  delete the pendingStart entry and continue

## 0.4.5

- Reverts recovering work from the scheduler for now

## 0.4.4

- Improves `register` type for `convex-test@0.0.43` compatibility

## 0.4.3

- Attempts to first run the completion handler inline in runActionWrapper to log
  errors, and then schedule it if it fails.
- Cools down status changes in the workpool so it stays running and polls for 5s
  in 100ms increments to avoid conflicts
- Doesn't kick the main loop from completion unless it's scheduled & saturated
- Recovers and re-enqueues work that may be stuck retrying with long backoffs in
  the scheduler

## 0.4.2

- Schedules recovery in batches when there are many old jobs in flight

## 0.4.1

- Logs the scheduled function ID in the "started" event for better debugging of
  delayed / slow executions.

## 0.4.0

- Stores args & onComplete.context separately in "payloads" when they are
  > 8kb, and enforces < 1MB for args+context storage.
- Breaks up batch enqueue calls based on args & context sizes.
- Iterates through completions, recovery, cancelation, etc. to avoid reading too
  much data.
- Lazily loads args before executing functions, if they were >8kb.
- Note: the schema is backwards-compatible, but if you want to go back to an
  older version of the code, you'll need to either use 0.3.2 or clear out any
  work items that are using "payloads"

## 0.3.2

- Adds forwards-compatible schema for upcoming args storage in "payloads"
- Renames "recover" to "healthcheck"
- Fix report generation when maxParallelism is 0

## 0.3.1

- Only warn if the limit is set to >100
- Allow setting maxParallelism to 0 to pause the workpool
- Allow updating configs like maxParallelism directly via function calls, and
  allow enqueueing without specifying maxParallelism, to inherit the current
  config. Note: if configs are specified on the Workpool class, each call will
  overwrite the current config.

## 0.3.0

- Move definition of retry default next to retry type.
- Adds /test and /\_generated/component.js entrypoints
- Drops commonjs support
- Improves source mapping for generated files
- Changes to a statically generated component API

## 0.2.19

- Expose a /test entrypoint to make testing registration easier.
- Update the packaging structure.
- Allow using static type generation and passing onComplete handlers without
  type errors from the branded string being stripped.
- Allow limiting how many jobs are canceled at once.

## 0.2.18

- Add batch enqueue and status functions.
- Improved the vOnCompleteArgs type helper to replace vOnCompleteValidator
- Reduce contention if the main loop is about to run.
- Passing a context is optional in the helper function
- Stop storing the return value in the pendingCompletions table, as success
  always passes the value directly to the call today.
- You can enqueue a function handle (e.g. to call a Component function directly
- Allows running workpool functions directly in a Workflow
