# @asenajs/asena-redis

## 4.2.0

### Minor Changes

- 346c796: Add `@asenajs/asena-redis/arch` architecture rules

## 4.1.2

### Patch Changes

- 0a85549: Support Bun 1.5's `RedisClient`:
  
  - Skip manual `unsubscribe`/`subscribe` replay on Bun >= 1.5 (where `RedisClient` replays `SUBSCRIBE` automatically on reconnect) to avoid racing Bun's own resubscribe, duplicate delivery, or dead channels. Probe the connection with `PING` instead so `onResubscribed` still fires only once the server has processed the restored subscription. Bun 1.4 keeps the existing replay behavior.
  - Classify connection-closed errors by `error.code` first (`ERR_REDIS_CONNECTION_CLOSED`, `ERR_REDIS_CONNECTION_TIMEOUT`, `ERR_REDIS_IDLE_TIMEOUT`) and treat auth, TLS, and server errors (`ERR_REDIS_AUTHENTICATION_FAILED`, `ERR_REDIS_SERVER_ERROR`, `ERR_REDIS_INVALID_RESPONSE`, `EPROTO`, `ERR_TLS_*`) as non-connection errors so they surface instead of triggering reconnect swaps. Falls back to message matching for other client libraries.
  - Update reconnect/error comments and add a short Bun 1.5 note to the README.

## 4.1.1

### Patch Changes

- 5069ff2: Accept TypeScript 7 as a peer dependency and build the package with TypeScript 7. The compiler now runs in strict mode; the published JS and .d.ts output is unchanged.

## 4.1.0

### Minor Changes

- 04420b8: Declarative caching: `@Cacheable`, `@CachePut`, `@CacheEvict`, `@CacheConfig`

  Activation follows the `@Drizzle` pattern, because AsenaJS never scans `node_modules`:

  ```typescript
  // src/config/AppCache.ts
  @RedisCache({ ttl: 300 })
  export class AppCache extends CachePostProcessor {}
  ```

  ```typescript
  @Service()
  @CacheConfig({ prefix: 'user' })
  export class UserService {
    @Cacheable({ key: (id: string) => id })
    async findById(id: string) { ... }

    @CacheEvict({ key: (id: string) => id })
    async update(id: string, dto: Dto) { ... }

    @CacheEvict({ allEntries: true })
    async purge() { ... }
  }
  ```

  Options resolve per field, nearest level first: method > `@CacheConfig` > `@RedisCache`.

  **Failure policy.** Runtime Redis failures fail open: a warning on the framework logger and the
  call carries on as though there were no cache. A failed read runs the method and skips the write
  for that call; a failed write or eviction still returns the method's result.

  Each Redis command the cache sends has a time limit, set with the `timeout` option in
  milliseconds (default `500`): every `GET`, `SET` and `DEL`, and each `SCAN` round and delete
  batch of an `allEntries` eviction. A command past the limit counts as failed, so the call fails
  open even when the client queues commands while Redis is down.

  **Configuration mistakes fail at bootstrap:** a decorator on something that is not a function,
  `@Cacheable` together with `@CachePut`, a `ttl` that is not a positive whole number of seconds
  up to `Number.MAX_SAFE_INTEGER` (Redis refuses an `EX` from about `9.22e15`), a `timeout` that is
  not a positive number of milliseconds up to `2147483647` (the largest delay a timer holds), and
  `allEntries` without a prefix.

  **Wiring mistakes surface on the first call, not at boot**, because a post-processor sees the
  component graph while it is still being built:

  - no `@Redis` service is registered;
  - more than one is registered and the decorator does not name one;
  - the named service does not exist;
  - the Redis service was replaced by something that is not an `AsenaRedisService`, such as a plain
    test double registered through `overrides`.

  The error is thrown before the method for `@Cacheable` and for `@CacheEvict` with
  `beforeInvocation`, and after the method has run for `@CachePut` and `@CacheEvict`. Name the
  service explicitly whenever there is more than one.

  **Limitations:**

  - A cached value is whatever survives `JSON.parse(JSON.stringify(x))`: a `Date` returns as a string,
    a `Map` as `{}`. A value that cannot be serialized at all is returned to the caller with the write
    skipped and a warning.
  - Wrapped methods always return a Promise.
  - The decorators are typed for methods, so TypeScript rejects them on an arrow-function property.
    Applied to one anyway (plain JavaScript, or Bun running without a type check), the property is
    wrapped and cached like a method and keeps its `this`.
  - A command that times out is not cancelled. With the client's offline queue on, it is sent when
    the connection returns: a late `SET` stores the value computed during the outage with a fresh
    TTL, and can overwrite a newer entry written after the reconnect, for example by another
    instance of the application.
  - `allEntries` uses `SCAN` (non-blocking, not a snapshot) and clears every key under the prefix,
    including keys written by other classes sharing it.
  - No stampede protection: concurrent misses on the same key all run the method.

  Writes are one atomic `SET key value EX ttl`. `RedisClientAdapter` is unchanged.

### Patch Changes

- 1f1bdd6: Fix `NodeRedisAdapter` on a dropped connection: the connection error escaped as an uncaught
  exception and node-redis never reconnected. The adapter now listens for `'error'`, logs one
  `console.error` line per outage, and the client reconnects when Redis is back. Clients made with
  `duplicate()` get the same listener before they connect.
- 5f787b7: Accept @asenajs/asena 0.13 as a peer.

## 4.0.1

### Patch Changes

- 321cbc3: `@asenajs/asena` 0.12.x is now an accepted peer. No behaviour change.

## 4.0.0

### Major Changes

- d93a217: Requires `@asenajs/asena` `^0.11.0` as the peer dependency and Bun 1.4. Core 0.10.x is outside the peer range.

### Minor Changes

- f7cf771: The `@Redis` decorator now accepts a thunk — `@Redis(() => ({ config: { url: process.env.REDIS_URL } }))` — so options are resolved when the service is constructed instead of when the class is defined. A service in a shared package can now read environment-dependent values at runtime. The thunk form registers the service under the decorated class's own name; use the object form's `name` field to choose the registration key explicitly. The thunk's return value is what the service stores — nothing outside it is mutated.

  The Redis Streams helpers used by the microservice transport are now exported from the package root: `xadd`, `xgroupCreate`, `xgroupDelConsumer`, `xreadgroup`, `xrange`, `xack`, `xpending`, `xpendingConsumer`, `xinfoConsumers`, `xclaim`, `entryTimestamp`, plus the reply normalizers `normalizeStreamsReply`, `normalizeEntries`, `normalizeFields` and the types `StreamEntry`, `PendingEntry`, `ConsumerInfo`. New `xrange(client, key, start = '-', end = '+', count?)` reads a stream range and returns normalized `StreamEntry[]` — consumers no longer need to rewrite the RESP2/RESP3 normalisation themselves.

  `AsenaRedisService` gains `ping(timeoutMs = 1000)`, which resolves with `'PONG'` or rejects with `Redis PING timed out after <n>ms`. This matters with the offline queue enabled: against a down Redis a command waits in the queue instead of failing, so an unbounded readiness probe hangs forever. `testConnection()` now goes through `ping()` — behaviour change: it still returns `false` immediately when disconnected, but a probe that never gets a reply now returns `false` after the timeout instead of hanging.

## 3.1.1

### Patch Changes

- b8fe913: Swap the publisher connection when bun rejects an in-flight command

  - Bun >= 1.4 rejects in-flight Redis commands itself (`ERR_REDIS_CONNECTION_CLOSED`) when the connection drops instead of leaving them pending, so the wedge watchdog never fired and the poisoned connection was never replaced
  - The publisher guard now runs the same poison-and-swap on that rejection path and rethrows the original error

## 3.1.0

### Minor Changes

- 3196bb3: `RedisTransport` implements `publishRemote()`

  The wire half of `publish()`: the Redis publish alone, with no `server.publish()`. `AsenaSocket`
  calls it after doing local delivery itself through Bun's socket-level `ws.publish()` — the only
  primitive that leaves the publishing socket out — so configuring this transport no longer starts
  echoing every `socket.publish()` back to its sender.

  `publish()` is unchanged and still does both halves; it is what the service-level `this.to()` uses,
  which is meant to reach everyone. The `podId` deduplication in `handleMessage()` covers the new path
  unmodified, so the publishing pod does not pick its own envelope back up off the wire either.

  Pairs with `@asenajs/asena` 0.10.1, which is what calls it. Against `0.10.0` — which the `^0.10.0`
  peer range still allows — the method is simply never called and behaviour is what it was.

  **Binary payloads carry only the bytes the caller passed.** A partial `ArrayBufferView` was encoded
  as `Buffer.from(data.buffer)`, which is the whole backing store rather than the view, so
  `socket.publishBinary('room', new Uint8Array(frame, 8, 16))` put the entire underlying buffer on the
  wire. Local subscribers got the 16 bytes through `ws.publishBinary()` while every other pod got the
  full store — the two halves of one broadcast disagreed. The bug predates this release inside
  `publish()`; extracting `publishRemote()` made that line the standard route for binary
  `socket.publish()`, so it is fixed here rather than carried forward.

## 3.0.0

### Major Changes

- `@OnStop` releases the connection, and the core peer moves to `^0.10.0`

  Nothing in the framework ever called `AsenaRedisService.disconnect()`, so every `@Redis` service
  held an open socket past `server.stop()` — and `Website/docs/packages/redis.md` claimed the
  opposite. `server.stop()` now closes the service's connection **and** every connection handed out
  by `createSubscriber()`, which were previously untracked and impossible to close.

  `@PostConstruct` on `onStart()` is now `@OnStart` — the same metadata key, renamed with the core.

  **Breaking:**

  - Requires `@asenajs/asena@^0.10.0`. A 0.9.x application cannot use this version.
  - A client supplied through `@Redis({ client })` is now closed on `server.stop()` as well. It was
    always what `disconnect()` did; nothing called `disconnect()` before. If you share one client
    across two services, the first stop hook closes it for both.

## 2.0.0

### Major Changes

- `@Redis` keeps everything the decorated class inherited

  The decorator replaces the class it decorates with a wrapper. The wrapper extended
  `AsenaRedisService` rather than the target, and the copy loops beside it only walked the target's
  _own_ prototype — so every method, getter and static the class inherited from an intermediate
  base class was dropped, `instanceof` against that base was false, and nothing failed until the
  first call.

  The wrapper now extends the target. The member and metadata copy loops are removed: everything is
  reachable through the prototype chain, and the metadata loop was actively harmful — it flattened
  an inherited `NameKey` onto the wrapper, so a `@Redis` class extending another `@Redis` class
  registered under its parent's name and the container promoted the entry to an array.

  The type parameter is now constrained to `AsenaRedisService`, matching `@Database`. Decorating a
  class that does not extend it used to work by accident.

  `duplicate()` on both client adapters preserved the wrong prototype — `Object.create(BunRedisAdapter.prototype)`
  and `new NodeRedisAdapter(...)` rather than the receiver's own constructor — so a user subclass
  added for instrumentation lost its identity on every duplicate. `duplicate()` is on the pub/sub
  and microservice-transport hot path.

  Requires `@asenajs/asena` 0.9.0 or later: the wrapper registers under the target's own name, and
  older versions reported that as a circular dependency.

- Readiness stops reporting healthy while this instance's replies are being dropped

  `RedisMicroserviceTransport.isConnected` was `connected && publisher.isConnected`. It never looked
  at the reply subscriber, and the reply subscriber is what every `send()` depends on: a responder
  answers with `PUBLISH` on a plain pub/sub channel — no replay — and then ACKs the request entry
  unconditionally, so a reply published while the caller's reply channel has no subscriber is dropped
  by Redis and never redelivered. The caller only ever sees a `TIMEOUT`.

  The publisher and the reply subscriber are separate connections that come back separately, and
  Redis drops every subscription with the socket. Bun's `RedisClient` reconnects on its own but does
  **not** restore subscription state (verified: on a raw client the channel stays at zero subscribers
  forever after one blip), so the adapter replays it — one `UNSUBSCRIBE`+`SUBSCRIBE` round trip
  _after_ the socket already reports open. That round trip is the window, and the publisher was
  usually back before it closed.

  Measured over 60 connection outages against a client-only caller (an HTTP gateway that only
  `send()`s) and a separate responder, with 25 requests issued at the instant readiness read true:
  **77 of 1500 requests were lost, every one of them behind a green endpoint.** In all 60 outages the
  endpoint reported ready while `PUBSUB NUMSUB` on its own reply channel was still 0, for 0.5–1.8 ms.
  The loss is bursty rather than spread out — most outages lost one request, four lost 17 or more of
  the 25, because a whole burst can land inside the window. Across 12 restarts of a real Redis
  container the same instance reported ready-but-unsubscribed in 9 of the 10 rounds where the window
  could be sampled, and in 2 of the 12 restarts readiness never reported 503 at all.

  `isConnected` now additionally requires the reply subscription to be live: the subscriber's socket
  open **and** its `SUBSCRIBE` acknowledged since the last reconnect. The reply subscriber is wired
  into the same connection-event handling the publisher already had, with the same identity guard the
  kafka reply consumer uses, so a superseded connection's late event cannot vouch for the connection
  that replaced it and nothing can report ready after `destroy()`. Adapters gained an optional
  `onResubscribed(channel)` — the moment a replay has actually landed, which `onConnected` does not
  mean. `NodeRedisAdapter` maps it to `ready`, which node-redis emits only after its own resubscribe
  resolves.

  Re-running the same 60 outages after the change: **0 of 1500 lost**, and readiness never went green
  before the reply channel had a subscriber, in 60 of 60. All 12 real container restarts now report
  503 during the outage, including the two that previously went unnoticed. Recovery is not slower:
  readiness went green a mean 151 ms after the link returned both before and after.

  **This changes what a 503 from the health endpoint means.** It no longer means only "the publisher
  socket is down"; it also means "this instance's reply channel is not being served, so a `send()`
  issued now cannot complete". The visible consequence is that an instance stays 503 slightly longer
  after an outage — through the resubscribe, not just the reconnect — and that it now reports 503 for
  outages the publisher-only check missed. **Liveness probes must be more forgiving than readiness
  probes**, or an orchestrator will restart instances that were about to recover on their own.

  A replay that fails on a live connection is now retried and, if it still fails, logged instead of
  swallowed. Previously the channel was left unsubscribed on a healthy socket with nothing to retry
  from and no error anywhere.

  **Known limitation — the reply channel is still lossy, by design for now.** Readiness is honest
  about the window; it does not close it.

  - A request already in flight when the connection drops is still lost. The responder publishes the
    reply during the outage, nothing is subscribed, and the entry is ACKed either way — the caller
    gets a `TIMEOUT` and retrying is its decision. RPC remains at-most-once per attempt.
  - Readiness is driven by connection events, so a health check landing between the socket being
    marked open and the connect event being dispatched can still read green for at most one event-loop
    turn.
  - A custom `RedisClientAdapter` that implements `onConnected` but neither `onResubscribed` nor
    subscription restoration is taken at its word on connect. Both built-in adapters report honestly.

  A durable reply channel — replies on a stream instead of pub/sub — is deliberately deferred past
  0.9.0. Until then, treat `send()` across a Redis outage as retryable rather than reliable.

## 1.1.0

### Minor Changes

- 1e3e9d3: ### Microservice transport over Redis Streams

  `RedisMicroserviceTransport` implements Asena 0.8's `MicroserviceTransport` SPI, so `@MessageController` / `@MessagePattern` / `@EventPattern` and `ulak.send` / `ulak.emit` work over Redis:
  - **Request/response** on a stream per pattern (`asena:ms:req:<pattern>`), distributed to exactly one replica by consumer group; replies go back over per-instance pub/sub (`asena:ms:reply:<instanceId>`) since the caller is alive and waiting.
  - **Events** on a shared stream (`asena:ms:evt`) with one consumer group per service, wildcard patterns matched locally, at-least-once with explicit ACK.
  - **Retry and DLQ:** a background `XPENDING` + `XCLAIM` sweep rescues entries from crashed replicas, counts delivery attempts, and moves poison events to `asena:ms:dlq` after `maxRetries`. RPC errors are final — the caller receives them and the entry is ACKed.
  - **Backpressure and draining:** `maxInFlight` bounds concurrent handlers, and `destroy()` drains in-flight work within `drainTimeout` before disconnecting.
  - Accepts either a `RedisConfig` or an existing `AsenaRedisService`, in which case it reuses that service's connection instead of opening its own.
  - Options: `serviceName` (required — the consumer group identity), `streamPrefix`, `requestTimeout`, `maxRetries`, `claimIdleMs`, `maxStreamLength`, `blockMs`, `count`, `maxInFlight`, `handlerTimeout`, `drainTimeout`, `commandTimeout`.

  ### Connection resilience
  - **Wedged-connection recovery.** Blocking reads and publisher commands are now bounded. A blocking read that overruns its `BLOCK` window, or a publisher command that exceeds `commandTimeout`, is treated as a wedged connection: it is replaced rather than left hanging. This works around Bun's `RedisClient` poisoning its reply queue on disconnect, where in-flight commands never settle.
  - **Connection lifecycle events** on the adapter seam: `onConnected` / `onConnectionLost`. `NodeRedisAdapter` maps them to node-redis's `ready` / `reconnecting` / `end` events.

  Requires `@asenajs/asena` ≥ 0.8.0 (the `@asenajs/asena/microservice` subpath).

### Patch Changes

- 1e3e9d3: Message and event pattern validation errors now mention the `prefix: false` escape hatch, matching Asena 0.8's uniform `@MessageController` prefix rule. Error message text only — no behavior change.
