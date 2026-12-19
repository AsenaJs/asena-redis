---
'@asenajs/asena-redis': patch
---

Support Bun 1.5's `RedisClient`:

- Skip manual `unsubscribe`/`subscribe` replay on Bun >= 1.5 (where `RedisClient` replays `SUBSCRIBE` automatically on reconnect) to avoid racing Bun's own resubscribe, duplicate delivery, or dead channels. Probe the connection with `PING` instead so `onResubscribed` still fires only once the server has processed the restored subscription. Bun 1.4 keeps the existing replay behavior.
- Classify connection-closed errors by `error.code` first (`ERR_REDIS_CONNECTION_CLOSED`, `ERR_REDIS_CONNECTION_TIMEOUT`, `ERR_REDIS_IDLE_TIMEOUT`) and treat auth, TLS, and server errors (`ERR_REDIS_AUTHENTICATION_FAILED`, `ERR_REDIS_SERVER_ERROR`, `ERR_REDIS_INVALID_RESPONSE`, `EPROTO`, `ERR_TLS_*`) as non-connection errors so they surface instead of triggering reconnect swaps. Falls back to message matching for other client libraries.
- Update reconnect/error comments and add a short Bun 1.5 note to the README.
