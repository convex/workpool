---
"@convex-dev/workpool": patch
---

Log a `deadLettered` event, at the default log level, for each job that moves to
the dead-letter queue, with its work id, function name, attempt and error, so
you can alert on it. `stats:diagnostics` also reports how many jobs are waiting
in the queue. The README has an example Axiom query.
