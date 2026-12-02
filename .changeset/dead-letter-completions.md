---
"@convex-dev/workpool": patch
---

Free the slot of a mutation job whose completion fails, instead of holding it
forever (#280).

Recovery runs a failed completion once more from its stored arguments. If that
fails too, recovery puts the work in a dead-letter queue and its onComplete
doesn't run. List it with `npx convex run --component workpool deadLetter:list`,
then run `deadLetter:retry` or `deadLetter:discard` with its `id`, replacing
`workpool` with each component instance's name.

Mutation jobs already stuck from an earlier version stay stuck until you run
`npx convex run --component workpool recovery:recoverLegacyCompletions` once
after upgrading. It finds each job's lost completion and, if it failed or was
canceled, runs it once more the same way. A job whose completion can't be found
goes to the dead-letter queue.

Canceled work that hasn't started now completes through the queue, so each
canceled job's completion takes a slot and many cancels stay within
`maxParallelism`. Canceled work scheduled for later completes as soon as a slot
is free.
