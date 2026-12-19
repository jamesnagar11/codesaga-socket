# CodeSaga socket gateway

The [gateway](src/index.ts) connects a browser session to the [execution worker](https://github.com/jamesnagar11/codesaga-worker). It uses a Redis list for requests and Pub/Sub for results.

1. The browser emits `codeRequestQueue`. The gateway pushes the serialized request onto `submissions`.
2. A worker pops the request and publishes its verdict to `workerResults`.
3. The gateway routes `codeResponse` to the result’s socket ID and maps the verdict to a submission status.

## Diagnose a missing verdict

Check `PORT`, the browser origin in `NEXT_URL`, the shared `REDIS_URL` and Prisma configuration. Run `npm ci` and `npm run dev` after provisioning dependencies. A GET to `/health` returns `Healthy`.

If the health check passes but results stall, inspect `LLEN submissions` in Redis. A growing queue points to worker capacity or connectivity. If the queue drains, compare the worker’s publish logs with the gateway’s received socket ID. Pub/Sub does not replay results missed during a disconnect.
