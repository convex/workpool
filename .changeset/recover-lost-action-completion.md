---
"@convex-dev/workpool": patch
---

An action or query job whose inline completion and fallback completion both
failed held its running slot forever (#297). The fallback is now recorded on the
work, so recovery runs it once more and, if that fails too, dead-letters the job
and frees the slot. Jobs already stuck this way from an earlier version aren't
repaired by `recoverLegacyCompletions`.
