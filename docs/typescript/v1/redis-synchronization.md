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
import { createClient } from "redis";

const redisClient = createClient();
redisClient.on("error", report);
await redisClient.connect();

const synchronization = createRedisSynchronization({
  adapter: createNodeRedisAdapter(redisClient),
  keyPrefix: "billing:limitful",
});

const controller = createRateController({
  concurrency: 50,
  maxQueued: 1_000,
  synchronization: synchronization.scope("vendor-api"),
});

const callVendor = controller.wrap(fetchUser);

// Ordered shutdown: stop new work, release claims, then leave membership.
await controller.close({ mode: "drain" }).orThrow();
await synchronization.close().orThrow();
await redisClient.close();
```

This is accurate mode: every start obtains an atomic Redis claim while Redis is
healthy. See [what "exact" needs](#what-exact-needs). The synchronizer owns a
healthcheck of its own. Nothing is sent before the first claim.

A throughput controller takes the same kind of scope. Reservations use Redis
time, so the clocks of the machines are never compared.

## Moderate: share one healthcheck

Create the healthcheck separately to use several synchronizers in one process:

<!-- dx: continues -->
```ts
import {
  createThroughputController,
  milliseconds,
  minutes,
  seconds,
} from "limitful";
import {
  createLooseRedisSynchronization,
  createRedisHealthcheck,
} from "@limitful/redis";

const healthcheck = createRedisHealthcheck({
  adapter: createNodeRedisAdapter(redisClient),
  keyPrefix: "billing:limitful",
  instanceId: "worker",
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
connection than the heartbeats. An option that a synchronizer would not use is
refused at creation.

A loose synchronizer counts a new process from its next heartbeat. A lower number
counts from the next sample, so that a restart does not change every share twice.

## Advanced: groups, outage policy and events

<!-- dx: continues -->
```ts
const synchronization = createRedisSynchronization({
  adapter: createNodeRedisAdapter(redisClient),
  backendTimeout: milliseconds(350),
  recheckEvery: milliseconds(50),
  outage: { membership: "frozen", startupLocalShare: 2 },
});

const unsubscribe = synchronization.subscribe((event) => {
  switch (event.type) {
    case "degraded":
      return report(event.cause);
    case "recovered":
      return console.info(`Redis is back, ${event.instances} processes`);
    case "peer-evicted":
      return metrics.observe("limitful.peer.evicted", 1);
  }
});
```

Scope names become part of Redis keys. Transform a raw tenant or API key into an
opaque, stable name first. Limitful does not hash it for you.

A listener that throws does not disturb the others. Its error goes to
`onListenerError`.

## Adapter

Every Redis operation is one Lua script, so an adapter has one method:

<!-- dx: reference -->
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
server time and then write. Version 6 of `redis` starts with a command that Redis 5
does not know, so it needs the option `RESP: 2` there.

## Redis representation

| Key | Type | Content |
| --- | --- | --- |
| `P:members` | Sorted set | Live processes by the time of their last heartbeat |
| `P:claims-of:S` | Sorted set | Claims of scope `S` by the end of their lease |
| `P:{P:S}:group:G` | Sorted set | Claims of group `G` in scope `S` |
| `P:{P:S}:groups` | Sorted set | Claims of all groups of the scope |
| `P:{P:S}:rate` | Hash | Throughput state, with one field per distinct rule and per quota that a gone rule left partly spent |
| `P:{P:S}:rate:log` | Sorted set | Its reservations by time |
| `P:{P:S}:rate:rules` | Hash | The rule of every live controller |

`P` is the key prefix. Keys that one script uses together share the hash tag
`{P:S}`. The others have none and spread over a cluster naturally.

- A claim is the member `instance|reservation|controller`. Counting is by
  cardinality, never `INCR` or `DECR`.
- A claim is a lease of `staleAfter` that its owner extends after every heartbeat,
  one pass over all claims at a time. The heartbeat itself does not wait for that
  pass. A dead process therefore frees its claims although nobody knows its keys.
- Repeating an operation has no further effect, because its identity is already
  a member. A reservation is remembered for as long as it counts, and for at
  least 10 seconds. Of older ones, the last 64 are kept too, and of the rest only their
  number and the time of the last one, for an `update()` to a longer period.
- Every live controller has one throughput rule in the scope. A start needs the
  consent of all of them and spends its credits under each. Equal rules count as one,
  and every further one makes the script do its work once more. An `update()` replaces
  the rule of that controller only, with its next claim. A rule goes when its
  controller closes or a dynamic group is evicted. If Redis is away then, it is told
  after the recovery. After a crash a rule goes with its lease.
- What a rule has spent of a quota stays when the rule goes, until the quota is
  whole again. Rules with the same quota (`capacity`, `credits` and `every`) share it,
  in whatever order they join and leave: a new one has no more left than any of the
  others, and the others go on with what a leaving one had left. A `manual` quota
  never comes back by itself, so it is kept only as long as the rest of the state.
- A token bucket that takes over from a window counts every earlier start of the
  scope as made with the last one. It may therefore begin with fewer tokens than the
  in-memory limit, at worst empty, and never with more.
- `smooth` counts a start that is late by less than 1 ms as on time, measured by the
  clock of Redis. The way to Redis often takes longer than that, and then a start
  counts from when it arrives. So a fast `smooth` limit stays below `limit`.
- A concurrency denial names a wait of `recheckEvery`, because a script-only
  adapter cannot be told when another process releases a claim.
- A throughput denial names the exact wait. Waiting jobs also ask again once per
  heartbeat, because another process may have refunded credits by then.
- A period, spacing or quota interval longer than 1e12 ms, about 30 years, counts
  as that long.
- Every key expires once no process needs it.

## What "exact" needs

An accurate limit is as reliable as the data in Redis. It holds as long as Redis
keeps what it has confirmed:

- **No eviction.** Set `maxmemory-policy` to `noeviction`. Another policy may
  delete claims while they run.
- **No lost writes.** A restart without persistence, `FLUSHALL`, or a failover to a
  replica that lags behind loses claims. Every process notices at its next heartbeat,
  reports `degraded` with the cause, and records its running tasks again. Until then
  the limit can be exceeded. Throughput state is not restored: it starts with full
  credits.
- **Heartbeats in time.** A process that is silent for longer than `staleAfter` loses
  its claims, although its tasks may still run.
- **A steady server clock.** If the clock of Redis is set back, for example by a
  failover to a server that is behind, nothing that was counted is free again. A step
  of up to `staleAfter` pauses throughput starts for that long. After a longer one
  they continue at once, from where they were. A clock that jumps forward counts as
  time that has passed. So a jump of more than `staleAfter`, also by a failover to a
  server that is ahead, ends concurrency claims although their tasks still run: more
  tasks than the limit can then run until those end.
- **Setting a clock right is handled only in part.** After a set-back, a jump forward
  of more than `staleAfter` first makes up for the step in throughput. That keeps a
  window or quota from opening more than about `staleAfter` early, as long as the
  scope was called when the clock went back and then at least every `staleAfter`.
  After a longer quiet gap (every process stopped, or Redis unreachable) a window can
  still open early. Such a gap is also not counted as time, up to the size of the
  step, so a limit can wait longer than it needs to.

- **Leases in time.** Extending takes one call per busy group or scope. At most 32
  scopes are worked on at once, and for each at most 32 calls are on their way. A
  pass must end within `staleAfter - heartbeatEvery`, 35 seconds by default. For one
  grouped scope that is about `busy groups x latency < 32 x 35 s`: some 11,000 busy
  groups at 100 ms, or 2,200 at 500 ms. A process whose pass takes longer reports
  `degraded` with the cause, and stays so until a pass is short enough again. A
  larger `staleAfter` allows more.

## Outage behavior

A call that fails or exceeds `backendTimeout` moves every synchronizer of the
healthcheck to degraded mode. No job fails because of it, and a lost Redis never stops
the application:

1. Each process continues on its limit divided by the last known number of processes,
   and counts what it already runs. The share is rounded down, but is at least one.
   It never grows before Redis is back. So with more processes than the limit allows
   tasks, the total exceeds the limit.
2. A process that starts during the outage knows no other process. It uses
   `outage.startupLocalShare`, or else its whole limit.
3. Redis is tried once per second. The first heartbeat that succeeds starts the
   recovery: the process removes finished claims, records running ones and reports
   starts that still count. Only then is the limit shared again.
4. Work that started without Redis may still run then, and other processes may need
   longer to come back. The limit is exact again once all of them are back and that
   work has ended.
5. Right after a recovery, other processes may not have joined again. So a lower
   number of processes than before the outage counts from the next heartbeat on, and
   for a loose synchronizer from its next sample.

`close()` reports the starts of an outage that still count, whether or not the
recovery has run. It does so for a few scopes at a time, so closing takes longer the
more scopes have such starts. A Redis that keeps failing or does not answer is given
up on, and `close()` then returns `synchronization-close-failed`: those starts are
not counted, so other processes may exceed the limit until they no longer matter.

Claims wait for a recovery, but no longer than `backendTimeout`. After that, the local
share decides. A claim can therefore take twice that time: once for the recovery and
once for its own call. Loose claims do not wait for a recovery.

No queue, task or input is stored in Redis, and no caller-supplied job ID either.

## Defaults

| Option                     | Default                       |
| -------------------------- | ----------------------------- |
| `keyPrefix`                | `"limitful"`. Must not contain braces or the segment `claims-of` |
| `instanceId`               | A random ID. A given one gets a random part per start |
| `heartbeatEvery`           | 10 seconds                    |
| `staleAfter`               | 45 seconds. More than twice `heartbeatEvery` |
| `backendTimeout`           | 500 ms                        |
| `recheckEvery`             | 100 ms                        |
| `resampleEvery`            | 1 minute                      |
| `outage.membership`        | `"frozen"`, the only policy   |
| `outage.startupLocalShare` | The controller's own limit    |
