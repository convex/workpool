---
"@convex-dev/workpool": patch
---

Add an optional `LOG_LEVEL` environment variable to the component, which takes
precedence over the `logLevel` client option and also applies to the internal
batch worker (#210). Set it with
`app.use(workpool, { env: { LOG_LEVEL: "INFO" } })`, or bind it to one of your
app's env vars to change it without a code change.

The `logLevel` option on `Workpool` is deprecated.
