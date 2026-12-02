---
"@convex-dev/workpool": minor
---

`status` reports dead-lettered work as
`{ state: "deadLettered", previousAttempts, error }` instead of `running`
(#304). Code that handles each `state` should handle this one too.
