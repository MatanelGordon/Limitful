# Redis synchronization

> [TypeScript v1](./README.md) follows
> [Redis synchronization](../../subsystems/redis-synchronization.md).

`@limitful/redis` implements the
[`SynchronizationProvider`](./synchronization-provider.md) contract on a Redis
client that your application owns. Every resource comes from a creator function.

## Easy: one synchronized controller

```ts
import { createRateController } from "limitful";
import { createRedisSynchronization } from "@limitful/redis";
import { createNodeRedisAdapter } from "@limitful/redis/node-redis";

const synchronization = createRedisSynchronization({
  adapter: createNodeRedisAdapter(redisClient),
  keyPrefix: "billing:limitful",
});

const controller = createRateController({
  concurrency: 50,
  maxQueued: 1_000,
  synchronization: synchronization.scope("vendor-api"),
});

const callVendor = controller.wrap(vendorCall);

// Ordered shutdown: stop new work, release claims, then leave membership.
await controller.close({ mode: "drain" }).orThrow();
await synchronization.close().orThrow();
```

This is accurate mode: every start obtains an atomic Redis claim while Redis is
healthy. The synchronizer owns a healthcheck of its own. Nothing is sent before
the first claim.

A throughput controller takes the same kind of scope. Reservations use Redis
time, so the clocks of the machines are never compared.

## Moderate: share one healthcheck

Create the healthcheck separately to use several synchronizers in one process:

```ts
const healthcheck = createRedisHealthcheck({
  adapter,
  keyPrefix: "billing:limitful",
  instanceId: hostname(),
  heartbeatEvery: seconds(10),
  staleAfter: seconds(45),
  backendTimeout: milliseconds(500),
});

const accurate = createRedisSynchronization({ healthcheck });
const loose = createLooseRedisSynchronization({
  healthcheck,
  resampleEvery: minutes(1),
});

const payments = createRateController({
  concurrency: 80,
  synchronization: accurate.scope("payments"),
});
const analytics = createThroughputController({
  limit: 20_000,
  per: minutes(1),
  strategy: { type: "token-bucket", capacity: 2_000 },
  synchronization: loose.scope("analytics"),
});
```

An injected healthcheck is borrowed: closing a synchronizer does not close it.
Close the controllers, then the synchronizers, then the healthcheck. An accurate
synchronizer may take an `adapter` of its own, to send claims over another
connection than the heartbeats.

## Advanced: groups, outage policy and events

```ts
const synchronization = createRedisSynchronization({
  healthcheck,
  backendTimeout: milliseconds(350),
  recheckEvery: milliseconds(50),
  outage: { membership: "frozen", startupLocalShare: 2 },
});

const unsubscribe = synchronization.subscribe((event) => {
  switch (event.type) {
    case "degraded":
      return alerts.redisCoordinationDegraded(event);
    case "recovered":
      return audit.reconciliation(event);
    case "peer-evicted":
      return metrics.increment("limitful.peer.evicted");
  }
});
```

Scope names become part of Redis keys. Transform a raw tenant or API key into an
opaque, stable name first. Limitful does not hash it for you.

## Adapter

Every Redis operation is one Lua script, so an adapter has one method:

```ts
export interface RedisAdapter {
  execute(
    operation: RedisOperation, // script, keys, args
    options: Readonly<{ signal: AbortSignal }>,
  ): Promise<RedisReply>;
}
```

| Client                       | Adapter                                                           |
| ---------------------------- | ----------------------------------------------------------------- |
| `redis`, client or pool      | `createNodeRedisAdapter` from `@limitful/redis/node-redis`        |
| `redis`, cluster             | `createNodeRedisClusterAdapter` from `@limitful/redis/node-redis` |
| `ioredis`, client or cluster | `createIoredisAdapter` from `@limitful/redis/ioredis`             |
| Anything else                | `createRedisAdapter({ send })` from `@limitful/redis`             |

They describe the client structurally, so the package depends on neither.
`createRedisAdapter` sends `EVALSHA` and falls back to `EVAL` when Redis does not
know the script. Redis 5 or later is required, because the scripts read the
server time and then write.

## Redis representation

| Key                                   | Type       | Content                                             |
| ------------------------------------- | ---------- | --------------------------------------------------- |
| `P:members`                           | Sorted set | Live processes by the time of their last heartbeat  |
| `P:claims:S`                          | Sorted set | Claims of scope `S` by the end of their lease       |
| `P:{P:S}:group:G` and `P:{P:S}:groups` | Sorted set | Claims of group `G`, and of all groups of the scope |
| `P:{P:S}:rate` and `P:{P:S}:rate:log` | Hash, sorted set | Throughput state, and its reservations by time |

`P` is the key prefix. Keys that one script uses together share the hash tag
`{P:S}`. The others have none and spread over a cluster naturally.

- A claim is the member `instance|reservation|controller`. Counting is by
  cardinality, never `INCR` or `DECR`.
- A claim is a lease of `staleAfter` that its owner extends with every heartbeat.
  A dead process therefore frees its claims although nobody knows its keys.
- Repeating an operation has no further effect, because its identity is already
  a member. A reservation is remembered for as long as it counts, and for at
  least 10 seconds.
- One throughput rule governs a scope at a time. A newer epoch replaces it at
  once. Any other rule replaces it when no live process uses it any more, for
  example after a deployment.
- A concurrency denial names a wait of `recheckEvery`, because a script-only
  adapter cannot be told when another process releases a claim.
- A throughput denial names the exact wait. Waiting jobs also ask again once per
  heartbeat, because another process may have refunded credits by then.
- Every key expires once no process needs it.

## Outage behavior

A call that fails or exceeds `backendTimeout` moves every synchronizer of the
healthcheck to degraded mode. Each process continues on its limit divided by the
last known number of processes, and counts what it already runs. The share never
grows before Redis is back.

Redis is then tried once per second. The first heartbeat that succeeds starts the
recovery: new claims wait while the process removes finished claims, records
running ones and reports starts that still count. Only then does the full limit
apply again.

No queue, task or input is stored in Redis, and no caller-supplied job ID either.

## Defaults

| Option                     | Default                       |
| -------------------------- | ----------------------------- |
| `keyPrefix`                | `"limitful"`                  |
| `instanceId`               | A random ID. A given one gets a random part per start |
| `heartbeatEvery`           | 10 seconds                    |
| `staleAfter`               | 45 seconds. More than twice `heartbeatEvery` |
| `backendTimeout`           | 500 ms                        |
| `recheckEvery`             | 100 ms                        |
| `resampleEvery`            | 1 minute                      |
| `outage.membership`        | `"frozen"`, the only policy   |
| `outage.startupLocalShare` | The controller's own limit    |
