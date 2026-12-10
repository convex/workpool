# Large payloads in file storage

Prototype on `ian/file-storage-payloads`. Measurements are in
[report.md](report.md).

## Goal

Let jobs take args and onComplete context up to about 16 MiB, and return values
that large, without changing anything for values that fit today. Keep large
values out of scheduled functions' arguments, which count toward the
deployment's 8 MiB/s write limit and are kept for a week.

## Where values live

| value              | < 8 KB        | 8 KB – 1,000,000 B | > 1,000,000 B                                                  |
| ------------------ | ------------- | ------------------ | -------------------------------------------------------------- |
| args               | work document | payload document   | file (`work.argsFileId`)                                       |
| onComplete context | work document | payload document   | file (`work.contextFileId`)                                    |
| return value       | passed inline | passed inline      | file when it would be written into a scheduled function's args |

- The cut-off is the existing `MAX_DOC_SIZE` (1,000,000 bytes, by
  `getConvexSize`), now `FILE_STORAGE_THRESHOLD` in `shared.ts`. Values at or
  under it are stored exactly as on main.
- Args and context share one payload document, as today. If each fits but
  together they'd exceed the document limit (e.g. 600 KB + 500 KB), the larger
  one moves to a file. On main that case fails at enqueue with "Value is too
  large".
- Args and context get separate files, so a worker reads only the args, and
  `complete` can delete the args file while handing the context file to a
  scheduled callback.
- `layoutPayload` (shared.ts) makes this decision. The client uses the same
  function to plan batches.

**Encoding.** A file holds `JSON.stringify(convexToJson(value))` as
`application/json`, so it can be inspected from the dashboard and round-trips
every Convex value (bigint, bytes, -0, NaN). It is larger than `getConvexSize`
for some types: strings about 1×, `ArrayBuffer` 4/3 (base64), float-heavy arrays
about 1.5–2×, int64 about 3×. The 16 MiB limit applies to the encoded size, so
"up to 16 MiB" holds for text-like payloads but not for 16 MiB of floats or
bytes. See open question 4.

## Lifecycle

```mermaid
sequenceDiagram
  participant C as client enqueue (mutation)
  participant L as loop
  participant W as worker
  participant X as complete
  participant R as runOnComplete
  C->>C: store args/context files (budget checked)
  L->>W: schedule with argsFileId (no blob)
  W->>W: read args file (every attempt)
  W->>X: mutation job: large return value -> file, pass returnValueFileId
  X->>X: inline callback (action/query jobs): read files if budget allows
  X->>R: otherwise schedule with file ids (hand-off)
  R->>R: read files, run callback, delete files even if it throws
  X->>X: delete args file, payload doc, anything not handed off
```

Who owns each file and who deletes it:

- **Args file**: belongs to the work. Each attempt reads it; it stays across
  retries. `complete` deletes it when the work reaches a terminal state
  (success, failure after the last retry, cancelation). `danger.clearPending`
  and `danger.clearOldWork` also delete it.
- **Context file**: belongs to the work until `complete`. Then either `complete`
  reads it and runs the callback inline and deletes it, or hands it to
  `runOnComplete`, which deletes it after the callback whether or not the
  callback succeeds. If onComplete is absent or excludes the result kind,
  `complete` deletes it.
- **Return value file**: created by the mutation wrapper for mutation jobs, or
  by `runBatch` when its inline `complete` fails and it falls back to
  scheduling. The `complete` job that carries the id owns it: it delivers it
  (inline or by hand-off to `runOnComplete`) or deletes it on every other path:
  work already gone, attempt mismatch, a completion already pending, a retry, no
  onComplete or an excluded kind.
- **Action return values** are not stored in files on the normal path. They
  already go from the action to `complete` as mutation arguments, which are not
  persisted. Storing from an action costs about 200 ms more (Nov 25 benchmark),
  so files are only used when the inline `complete` fails and the value would
  otherwise be written into the scheduled `complete`'s args.

Nothing is written into scheduled function arguments above the threshold, except
in the fallbacks described below. The tests assert that every scheduled
function's args stay under 10 KB whenever a value went to a file.

## Per-transaction file limits

A mutation can store 10 files and 16 MiB, and read 10 files and 16 MiB (deletes
are uncapped). Nested calls share the caller's budget: the user's mutation that
calls `enqueue`, and the user's mutation that the wrapper runs. Every store or
read checks `ctx.meta.getTransactionMetrics()` first:

- **enqueue / enqueueBatch.** The component encodes the whole batch, then checks
  the files and bytes it needs against what's left in the transaction, and
  throws before writing anything:
  `Not enough file storage left in this transaction to enqueue …: 11 job(s) need 11 file(s) and … bytes, but only 10 file(s) and … bytes are left. … Enqueue jobs with args or context over 1000000 bytes from an action, or spread them over several mutations.`
- **Client `enqueue*Batch`.** It already splits batches at 8 MB of args per
  mutation, and now also at 10 files. From an action each split is its own
  transaction, so a batch of any size works. From a mutation every split shares
  the caller's transaction, so one mutation can enqueue at most 10 file-backed
  values and 16 MiB of them, including files the caller stored itself. Past that
  it fails with the error above. (With the 1,000,000 B threshold the 8 MB split
  already keeps each call to at most 7 files; the 10-file check matters if the
  threshold is lowered.)
- **Mutation wrapper.** If the user's mutation used up the write budget, the
  return value is passed inline in the scheduled `complete` (main's behavior)
  and a warning is logged.
- **`complete`.** It reads files only for an inline callback, and reserves read
  budget first (synchronously, so concurrent jobs in one batch can't
  overcommit). Without budget it hands the files to `runOnComplete` instead.
  Batched completions (cancelation, recovery) never read files: each job with a
  file gets its own `runOnComplete`, which reads at most two. Tested by
  canceling 12 jobs whose contexts are files in one `complete`; without the
  budget check that hits "Too many files read by this mutation (limit: 10)".
- **`runOnComplete`** checks the read budget too. If context plus return value
  exceed 16 MiB, the callback couldn't receive them anyway (16 MiB argument
  limit); it logs an error and deletes the files.

## Context safety

The context is never deleted before it has been delivered or handed off:

- Args and context are stored separately, so nothing that touches args touches
  the context.
- `complete` decides how the callback runs before deleting the payload, and
  keeps the context file when a scheduled `runOnComplete` took it.
- If an inline callback throws, `runOnComplete` gets the same context file and
  tries once more, like main's reschedule of a failed inline callback.
- Retries don't touch the payload.

For `continueWith` (#273): its `continueWithArgs` deletes the old payload before
inserting the new one, so a failed insert (args + context over 1 MiB) loses the
context. On this branch it can be rebuilt as
`writePayload(preparePayload(fnName, newArgs, context))` (which stores a fresh
copy of the context and spills to a file if needed), then
`deletePayload(old work)`, then patch the work. Writing before deleting keeps
the context through every failure. The context file costs one extra read and
write per continuation; reusing the old context file instead would save that but
needs an "except the context" path in `deletePayload`, which already has
`keepContextFile`.

## Compatibility

- **Upgrade, no migration.** All new fields are optional (`work.argsFileId`,
  `work.contextFileId`, `work.returnValueFileId`, the worker's `argsFileId`,
  `complete`'s `returnValueFileId`). Existing work, payload documents and
  in-flight scheduled functions take the same paths as on main.
- **Old convex.** `ctx.storage.store` in mutations arrived in convex 1.48. The
  peer dependency stays `^1.47.0`: on 1.47 values up to 1,000,000 B work as
  before, and larger ones fail with main's "too large" error plus a hint to
  upgrade. Return values fall back to inline.
- **Downgrade to 0.5.0 or 0.5.1.** Stop producers and drain jobs, completions,
  and file-backed callbacks before downgrading. Canceling jobs alone is not
  enough: their completions and callbacks still need to run. Resolve dead
  letters (retry or discard) while the file-aware version is still installed.
  `work.returnValueFileId` now blocks the old work schema while a large return
  is awaiting completion, including jobs with small args and context. This is
  only a partial safeguard: after completion hands the files to scheduled
  `complete:runOnComplete`, the work row is gone. Check that no `complete` or
  `runOnComplete` is pending/in progress, and resolve failed file-backed
  callbacks before downgrading; schema validation alone is not a drain check.
  Old code cannot read these files: 0.5.1 rejects the new completion argument,
  and retrying that dead letter in 0.5.1 can deliver null as a successful result
  and leak the file. Upgrade back to the file-aware version to resolve it.
  Existing prototype rows whose completion record has already expired cannot
  recover the return file ID retroactively.

## Behavior differences from main

- A callback whose context or return value is in a file, and that isn't run
  inline, runs inside `workpool/complete:runOnComplete`. The dashboard shows
  that function rather than the callback, and a throwing callback is logged by
  the runner instead of marking the scheduled function failed: rethrowing would
  roll back the file deletes.
- Missing files (e.g. deleted from the dashboard): a missing args file fails the
  attempt ("Payload file … is missing"), a missing context file delivers
  `undefined` like a missing payload document does, and a missing return value
  file delivers a failed result.
- `enqueue*Batch` with a large shared context stores one context file per job,
  as payload documents do today.
- A mutation job with a large args file uses part of its transaction's 16 MiB
  read budget before the job runs.

## Alternatives not taken

- **Chunk large values across payload documents.** No 10-file limit, but the
  bytes count toward the 16 MiB per-transaction write limit and the 8 MiB/s
  deployment write limit (a 15 MiB enqueue would be throttled), and database I/O
  costs 2–3× file egress.
- **Store the file in the client before calling the component.** Lets the client
  handle limits, but the component can't delete the app's files, so cleanup
  would depend on the app.
- **Always use files for return values.** From an action, storing costs about
  220 ms even for 1 KB; passing the value inline to `complete` is ~4× faster at
  15 MiB.
- **Compression.** The Convex runtime has no `CompressionStream`; a JS
  compressor costs CPU in every job.

## Open questions

1. **Threshold.** 1,000,000 B keeps every value that fits today on the payload
   table. Files are cheaper above ~20 KB but add ~30 ms per write and ~20 ms per
   read (Nov 25), so a lower threshold trades latency for cost. See the report
   for end-to-end numbers.
2. **Configurable?** A constant now. Options: a component env var like
   `LOG_LEVEL` (per installation, no code change), or a `Workpool` option passed
   on each enqueue (per pool, but enqueue and complete must agree for a job's
   lifetime, so it would have to be recorded per job).
3. **enqueueBatch from a mutation.** One transaction can hold at most 10
   file-backed values (16 MiB). Is a clear error enough, or should the client
   detect a mutation ctx and tell callers up front? An action-only path (each
   batch its own transaction) already works for any size.
4. **Encoding.** JSON is inspectable but 4/3× for bytes and up to ~3× for
   numbers. A binary encoding bounded by `getConvexSize` would make "16 MiB"
   true for every value type and let the client plan batches exactly.
5. **Callback failures in `runOnComplete`.** Logged, not a failed scheduled
   function. Could tie into #280's dead-letter table.
6. **Large `errorData`.** A `ConvexError`'s data is still passed inline in
   `pendingCompletion` and scheduled args, as on main.
7. **Changeset.** Not written; release notes are yours.

## Not covered by tests

- `runBatch`'s fallback when its inline `complete` throws (spilling an action's
  return value from the action). convex-test can't easily make that mutation
  fail without also failing the scheduled retry.
- The convex < 1.48 error path.
