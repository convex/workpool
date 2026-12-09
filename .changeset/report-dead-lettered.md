---
"@convex-dev/workpool": patch
---

Add `deadLettered` to the workpool's periodic report and to `stats:diagnostics`:
the number of jobs waiting in the dead-letter queue. They stay there until
they're retried or discarded, so you can alert when it's above zero. The README
has an example Axiom query.
