import { defineApp } from "convex/server";
import workpool from "@convex-dev/workpool/convex.config";
import workpoolOld from "@convex-dev/workpool-old/convex.config";
import staticHosting from "@convex-dev/static-hosting/convex.config";
import { vLogLevel } from "@convex-dev/workpool";

const app = defineApp({
  httpPrefix: "/api",
  env: { WORKPOOL_LOG_LEVEL: vLogLevel.optional() },
});
app.use(workpool, {
  name: "smallPool",
  env: { LOG_LEVEL: app.env.WORKPOOL_LOG_LEVEL },
});
app.use(workpool, {
  name: "bigPool",
  env: { LOG_LEVEL: app.env.WORKPOOL_LOG_LEVEL },
});
app.use(workpool, {
  name: "serializedPool",
  env: { LOG_LEVEL: app.env.WORKPOOL_LOG_LEVEL },
});
app.use(workpool, {
  name: "testWorkpool",
  env: { LOG_LEVEL: app.env.WORKPOOL_LOG_LEVEL },
});
app.use(workpoolOld, {
  name: "oldWorkpool",
  // Old workpool doesn't have a log level env var
  // env: { LOG_LEVEL: app.env.WORKPOOL_LOG_LEVEL },
});
app.use(staticHosting, { httpPrefix: "/" });

export default app;
