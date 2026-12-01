---
"@convex-dev/workpool": minor
---

Free the slot of a mutation job whose completion fails, instead of holding it
forever (#280).

Recovery puts that work in a dead-letter queue instead of retrying its
completion, and its onComplete doesn't run. List it with
`npx convex run --component workpool deadLetter:list`, then run
`deadLetter:retry` or `deadLetter:discard` with its `id`, replacing `workpool`
with each component instance's name.

Jobs already stuck from an earlier version stay stuck until you run
`npx convex run --component workpool recovery:recoverLegacyCompletions` once
after upgrading, which sends them to the dead-letter queue.

Canceled work that hasn't started now completes through the queue, so each
canceled job's onComplete takes a slot and many cancels stay within
`maxParallelism`. Canceled work scheduled for later completes as soon as a slot
is free.
