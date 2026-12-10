# Large payloads in file storage: results

Branch `ian/file-storage-payloads` (df0ee52) against main (1caa54b). Design in
[DESIGN.md](DESIGN.md).

## Summary

- **Works up to 15 MiB.** Args, onComplete context and return values over
  1,000,000 bytes go to file storage, for action and mutation jobs. On the cloud
  deployment every job at 1, 2, 8 and 15 MiB completed; main rejects args over
  1,000,000 bytes at enqueue. After ~200 branch jobs the component had no files,
  payload documents or work left.
- **No change at or under 1,000,000 bytes.** Those values take the same path as
  on main; the numbers match within run-to-run noise.
- **Cost of a file-backed job**, from 1 MiB to 15 MiB of args: enqueue takes ~60
  ms per MiB (194 ms at 1 MiB, ~1.0 s at 15 MiB), and the job starts 0.2–0.6 s
  after enqueue returns (main's doc-backed jobs: 0.2–0.3 s; the extra at 8–15
  MiB is an action reading its args file). Database I/O per job drops to ~16–27
  KiB; the value is written once and read once as a file.
- **Mutation return values are the clearest win.** On main a large return value
  is written into scheduled function args twice (`complete`, then the
  onComplete). At 8 MiB and 15 MiB that trips the deployment's 8 MiB/s write
  limit: in the 15 MiB run, 34 `complete` attempts, 29 onComplete attempts and
  55 loop iterations failed with "Too many writes per second" before retries got
  through. Job start to onComplete took 3.3 s / 4.4 s (p50) on main, and 0.64 s
  / 1.04 s on the branch, with no errors.
- **Threshold.** Moving 100 KiB or 1 MB args from the payload table to files
  (threshold lowered to 50,000 B) adds ~55–65 ms to enqueue and ~20–100 ms to
  start, and turns 0.3–2.9 MiB of database I/O per job into ~16 KiB plus one
  file write and one read of the value.

## Setup

- Cloud dev deployment `effervescent-cormorant-916` (workpool-test project,
  expires around Dec 9), Dec 1. Same app for each build
  (`bench/convex/bench.ts`); only the workpool build changed.
- One job at a time: a driver action enqueues a job through a mutation
  (`pool.enqueueAction` / `enqueueMutation`, with onComplete), waits for the
  onComplete, then enqueues the next. 10 jobs per size up to 2 MiB, 6 at 8 and
  15 MiB, after one warm-up job. Payloads are random base64 strings, so nothing
  downstream can compress them. Sizes are the job's whole args object by
  `getConvexSize`.
- **enqueue**: the driver's round trip for the enqueue mutation, including
  sending the args and storing them. **start**: enqueue returned → the job's
  function began (loop wake-up, scheduling, reading the args). **finish**: the
  job began → its onComplete began. Times are Date.now() on Convex servers;
  medians shown, p90s are in `bench/results/*/`.
- **I/O per job**: the sum of `usageStats` from `npx convex logs --jsonl` for
  every execution during the run except the driver's polling, divided by the
  jobs run. Database bytes are read + written. Scheduled function args aren't
  counted in `usageStats` (main's 15 MiB mutation return values show ~36 KiB of
  database bytes per job).
- Start latency is mostly the loop waking up and varies by ±100 ms between runs,
  so differences under ~100 ms in that column are noise.

## Args

Medians in ms. "fails" is main's "Function arguments … too large: N bytes (max:
1000000 bytes)".

#### Action jobs

| size        | enqueue main | enqueue branch | start main | start branch | finish main | finish branch | I/O per job, main | I/O per job, branch                               |
| ----------- | ------------ | -------------- | ---------- | ------------ | ----------- | ------------- | ----------------- | ------------------------------------------------- |
| 100 KiB     | 96           | 101            | 258        | 278          | 5           | 5             | 315 KiB           | 315 KiB                                           |
| 1,000,000 B | 140          | 135            | 282        | 296          | 6           | 6             | 2.9 MiB           | 2.9 MiB                                           |
| 1 MiB       | fails        | 194            | fails      | 378          | fails       | 6             | —                 | 16 KiB + 1.0 MiB file write + 1.0 MiB file read   |
| 2 MiB       | fails        | 258            | fails      | 307          | fails       | 9             | —                 | 16 KiB + 2.0 MiB file write + 2.0 MiB file read   |
| 8 MiB       | fails        | 599            | fails      | 584          | fails       | 12            | —                 | 21 KiB + 8.0 MiB file write + 8.0 MiB file read   |
| 15 MiB      | fails        | 1016           | fails      | 611          | fails       | 14            | —                 | 25 KiB + 15.0 MiB file write + 15.0 MiB file read |

#### Mutation jobs

| size        | enqueue main | enqueue branch | start main | start branch | finish main | finish branch | I/O per job, main | I/O per job, branch                               |
| ----------- | ------------ | -------------- | ---------- | ------------ | ----------- | ------------- | ----------------- | ------------------------------------------------- |
| 100 KiB     | 94           | 98             | 202        | 206          | 148         | 158           | 315 KiB           | 315 KiB                                           |
| 1,000,000 B | 158          | 145            | 323        | 157          | 181         | 180           | 2.9 MiB           | 2.9 MiB                                           |
| 1 MiB       | fails        | 210            | fails      | 228          | fails       | 217           | —                 | 16 KiB + 1.0 MiB file write + 1.0 MiB file read   |
| 2 MiB       | fails        | 256            | fails      | 220          | fails       | 236           | —                 | 17 KiB + 2.0 MiB file write + 2.0 MiB file read   |
| 8 MiB       | fails        | 613            | fails      | 250          | fails       | 410           | —                 | 22 KiB + 8.0 MiB file write + 8.0 MiB file read   |
| 15 MiB      | fails        | 1052           | fails      | 314          | fails       | 601           | —                 | 27 KiB + 15.0 MiB file write + 15.0 MiB file read |

- Enqueue grows ~60 ms per MiB once args are in a file, almost all of it the
  store (the 15 MiB enqueue mutation spends 0.06 s in user code of 0.92 s).
- An action job reads its args file in the worker action: ~17 ms per MiB of
  start latency, including decoding (0.5 s of `runBatch` user time at 15 MiB). A
  mutation job reads it in the wrapper mutation instead (0.2 s of user time at
  15 MiB), so its start latency barely moves and its finish grows instead.
- At 1,000,000 bytes main reads the payload document twice per job (2.9 MiB of
  I/O for a 1 MB value): once in the worker and again in `complete`, which reads
  the whole document to look for an onComplete context even when there is none.
  Unchanged on the branch for values that stay in documents; could be fixed
  separately by recording whether the context is in the payload.

## Return values

Args are 1,000 bytes; the job returns a value of the given size, which its
onComplete receives.

#### Action jobs

| size        | start main | start branch | finish main | finish branch | I/O per job, main | I/O per job, branch |
| ----------- | ---------- | ------------ | ----------- | ------------- | ----------------- | ------------------- |
| 100 KiB     | 290        | 272          | 12          | 12            | 20 KiB            | 20 KiB              |
| 1,000,000 B | 274        | 224          | 50          | 44            | 20 KiB            | 20 KiB              |
| 1 MiB       | 361        | 244          | 56          | 47            | 20 KiB            | 20 KiB              |
| 2 MiB       | 256        | 231          | 89          | 87            | 19 KiB            | 19 KiB              |
| 8 MiB       | 222        | 220          | 272         | 267           | 23 KiB            | 23 KiB              |
| 15 MiB      | 228        | 320          | 444         | 452           | 24 KiB            | 26 KiB              |

Same path on both: the action passes its value to `complete` as mutation
arguments, which aren't stored. The branch only uses a file if that inline
`complete` fails and it falls back to scheduling (not exercised here).

#### Mutation jobs

| size        | start main | start branch | finish main     | finish branch   | I/O per job, main | I/O per job, branch                               |
| ----------- | ---------- | ------------ | --------------- | --------------- | ----------------- | ------------------------------------------------- |
| 100 KiB     | 215        | 198          | 152             | 182             | 20 KiB            | 20 KiB                                            |
| 1,000,000 B | 195        | 177          | 250             | 263             | 20 KiB            | 20 KiB                                            |
| 1 MiB       | 210        | 214          | 264             | 263             | 21 KiB            | 22 KiB + 1.0 MiB file write + 1.0 MiB file read   |
| 2 MiB       | 216        | 317          | 410             | 326             | 23 KiB            | 24 KiB + 2.0 MiB file write + 2.0 MiB file read   |
| 8 MiB       | 382        | 218          | 3288            | 640             | 28 KiB            | 28 KiB + 8.0 MiB file write + 8.0 MiB file read   |
| 15 MiB      | 302        | 287          | 4407 (p90 5227) | 1039 (p90 1040) | 36 KiB            | 34 KiB + 15.0 MiB file write + 15.0 MiB file read |

- Main writes the value into scheduled function args twice. Those writes don't
  show in `usageStats`, but they count toward the 8 MiB/s write limit. In the 15
  MiB run (7 jobs), 34 of 43 `complete` executions, 29 of 36 onComplete
  executions and 55 of 124 loop iterations failed with "Too many writes per
  second … limited to 8 MiB bytes written per second". Every job finished only
  after retries, and the loop errors would delay every other job in the pool,
  and other writers in the deployment, while it lasts.
- The branch writes the value to a file in the wrapper mutation, and
  `runOnComplete` reads it, runs the callback and deletes the file. No errors.
  The 15 MiB wrapper used 0.47 s of user execution time of its 1 s limit (0.92 s
  wall time), including the test job generating its own 15 MiB of random data;
  `runOnComplete` used 0.2 s.

## Threshold lowered to 50,000 bytes

The same branch build with `FILE_STORAGE_THRESHOLD = 50000`, so 100 KiB and
1,000,000 B values go to files, against main where they're in payload documents
(or scheduled args, for mutation return values).

| run                                | enqueue main | enqueue 50K | start main | start 50K | finish main | finish 50K | I/O per job, main | I/O per job, 50K                                |
| ---------------------------------- | ------------ | ----------- | ---------- | --------- | ----------- | ---------- | ----------------- | ----------------------------------------------- |
| args 100 KiB, action               | 96           | 156         | 258        | 301       | 5           | 5          | 315 KiB           | 15 KiB + 100 KiB file write + 100 KiB file read |
| args 1,000,000 B, action           | 140          | 202         | 282        | 362       | 6           | 6          | 2.9 MiB           | 16 KiB + 978 KiB file write + 978 KiB file read |
| args 100 KiB, mutation             | 94           | 156         | 202        | 308       | 148         | 209        | 315 KiB           | 16 KiB + 100 KiB file write + 100 KiB file read |
| args 1,000,000 B, mutation         | 158          | 212         | 323        | 274       | 181         | 232        | 2.9 MiB           | 17 KiB + 978 KiB file write + 978 KiB file read |
| return value 100 KiB, mutation     | 92           | 100         | 215        | 273       | 152         | 209        | 20 KiB            | 22 KiB + 100 KiB file write + 100 KiB file read |
| return value 1,000,000 B, mutation | 84           | 102         | 195        | 198       | 250         | 291        | 20 KiB            | 23 KiB + 978 KiB file write + 978 KiB file read |

Per job, files cost ~55–65 ms more to enqueue and somewhat more to start or
finish, and cut database I/O to ~16 KiB. At 100 KiB that's 315 KiB of database
I/O replaced by 200 KiB of file traffic; at 1 MB, 2.9 MiB replaced by ~1.9 MiB.
Which is cheaper depends on the per-GB prices for database I/O and file
bandwidth (the Nov 25 analysis put the crossover around 20 KB); whether ~60 ms
per job is worth it is open question 1 in DESIGN.md.

## Tests

`npm run check` passes: 386 tests (288 existing, 98 new), typecheck, lint
(main's 5 warnings), prettier.

- `src/client/largePayload.test.ts` (72): real action, mutation and query jobs
  and onComplete callbacks through the client, with convex-test's
  per-transaction limits enforced (`transactionLimits: true`). After every test
  the component must have no files, payload documents or work.
  - args and context at 200 B, 50 KB, exactly 1,000,000 B, 1,000,001 B, exactly
    1 MiB and 16 MiB − 64 KiB, checking where each is stored and that bigint,
    bytes, -0, NaN and unicode survive the round trip;
  - context delivered on success, failure and cancelation at each size; args and
    context in separate files; 600 KB + 500 KB moving the larger to a file;
  - return values at each size for all three job types, asserting no scheduled
    function's args exceed 10 KB when a value went to a file;
  - retries reading the args file each attempt, retry exhaustion, a throwing
    inline callback retried by `runOnComplete` with its context;
  - canceling 12 jobs with context files in one `complete`;
  - batches: 23 × 1.1 MiB from an action; over 10 files or 16 MiB from a
    mutation failing with the explanatory error and nothing stored; a direct
    `enqueueBatch` call over the limit; a caller that already used the file
    budget; a mutation job that used it, falling back to an inline return value;
  - missing args and context files; `danger.clearOldWork` and `clearPending`
    deleting files.
- `src/component/payload.test.ts` (26): `layoutPayload` boundaries, the encoding
  round trip, and `complete` deleting an undelivered return value file when the
  work is gone, the attempt doesn't match, a completion is already pending, or
  there's no onComplete; the hand-off to `runOnComplete`.
- Checked by breaking the code on purpose: skipping the args file delete (21
  tests fail), dropping the context-file hand-off (10 fail), skipping the
  return-value spill (3 fail), and removing the read budget check (convex-test
  throws "Too many files read by this mutation (limit: 10)").

## Caveats

- 6–10 jobs per size on one dev deployment, one job at a time. Throughput and
  concurrent large jobs weren't measured; concurrent file-backed jobs don't
  touch the write limit, but large enqueues still share one transaction's 16
  MiB.
- Payloads were strings. JSON makes bytes 4/3× and numbers up to ~3× larger, so
  15 MiB of floats wouldn't fit (DESIGN.md, open question 4).
- `runBatch`'s fallback (spilling an action's return value from the action when
  its inline `complete` fails) has no test.

## Reproducing

```sh
cd bench
./setup.sh ..                 # or another checkout, built with npm run build
npx convex dev --once --typecheck disable
./sweep.sh branch             # SIZES="…" KINDS="…" to narrow it
python3 analyze.py results/main results/branch
```

`.env.local` (not committed) points at the dev deployment. Raw results and logs
for this report are in `bench/results/` in the worktree, not committed.
