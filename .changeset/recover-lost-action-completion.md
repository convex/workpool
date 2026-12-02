---
"@convex-dev/workpool": patch
---

An action or query job whose inline completion and fallback completion both
failed held its running slot forever. The fallback is now recorded on the work,
so recovery dead-letters the job and frees the slot.
