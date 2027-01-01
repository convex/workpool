---
"@convex-dev/workpool": patch
---

Cap retry backoff at 4 years, so a long retry policy can't stop the pool (#300).

A retry more than 5 years out made the main loop fail each time it went idle,
and one more than about 235 years out made it fail on every iteration until that
job was canceled. `{ maxAttempts: 40, initialBackoffMs: 60_000, base: 2 }`
reached both before its 30th attempt. A NaN backoff also stopped the pool, and a
negative one never retried; both now retry right away. Pools already stopped
this way recover after upgrading.
