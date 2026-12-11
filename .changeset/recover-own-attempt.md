---
"@convex-dev/workpool": patch
---

Fix recovery failing the wrong attempt. If an attempt completed and was queued
for retry while the main loop was building a recovery check for it, the check
could later record a failure for the retry, which was waiting or still running.
The job could then be canceled without anyone canceling it, lose its slot while
running, or run two attempts at once. Each running job now records which attempt
it is.
