# Redis synchronization

> **Not in the package yet.** This page describes the design.
> [TypeScript v1](./README.md) follows
> [Redis synchronization](../../subsystems/redis-synchronization.md).

`@limitful/redis` implements the structural
[`SynchronizationProvider`](./synchronization-provider.md) contract. It accepts
an application-owned Redis adapter and exports creator functions; users never
call `new RedisSynchronization()`.

## Easy: one synchronized controller

The easy creator owns its healthcheck internally.

```ts
import {
  createRedisAdapter,
  createRedisSynchronization,
} from "@limitful/redis";

const adapter = createRedisAdapter({
  send: (command, options) => redisClient.sendCommand(command, options),
});

const synchronization = createRedisSynchronization({
  adapter,
  keyPrefix: "billing:limitful",
  instanceId: crypto.randomUUID(),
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
healthy.

### Easy throughput variant

```ts
const controller = createThroughputController({
  limit: 1_000,
  per: seconds(1),
  strategy: { type: "sliding-window" },
  maxQueued: 10_000,
  synchronization: synchronization.scope("search-api"),
});
```

The atomic reservation uses Redis time. Local monotonic clocks are not compared
between machines.

## Moderate: share one healthcheck

Applications with several providers or explicit lifecycle ownership create the
healthcheck separately:

```ts
const healthcheck = createRedisHealthcheck({
  adapter,
  keyPrefix: "billing:limitful",
  instanceId: processIncarnationId,
  heartbeatEvery: seconds(10),
  staleAfter: seconds(45),
  backendTimeout: milliseconds(500),
});

const accurate = createRedisSynchronization({
  adapter,
  healthcheck,
});

const loose = createLooseRedisSynchronization({
  healthcheck,
  resampleEvery: minutes(1),
});

const payments = createRateController({
  concurrency: 80,
  maxQueued: 2_000,
  synchronization: accurate.scope("payments"),
});

const analytics = createThroughputController({
  limit: 20_000,
  per: minutes(1),
  strategy: { type: "token-bucket", capacity: 2_000 },
  maxQueued: 20_000,
  synchronization: loose.scope("analytics"),
});

const controllers = await Promise.all([
  payments.close({ mode: "drain" }),
  analytics.close({ mode: "cancel-pending" }),
]);

const providers = await Promise.all([accurate.close(), loose.close()]);
const health = await healthcheck.close();
for (const result of [...controllers, ...providers, health]) {
  if (!result.ok) report(result.error);
}
```

Injected healthchecks are borrowed, so synchronizer shutdown does not close
them. The application closes the shared healthcheck last.

## Advanced: groups, outage policy, and events

```ts
const synchronization = createRedisSynchronization({
  adapter,
  healthcheck,
  backendTimeout: milliseconds(350),
  outage: {
    membership: "frozen",
    startupLocalShare: 2,
  },
  scripts: {
    load: "eager",
    retryUnknownWithSameReservationId: true,
  },
});

const controller = createDynamicGroupController<ApiRequest, ApiKey>({
  groupBy: (input) => input.apiKey,
  configureGroup: (apiKey) => ({
    limit: quotaFor(apiKey),
    per: seconds(1),
    strategy: { type: "token-bucket", capacity: burstFor(apiKey) },
    maxQueued: 500,
    synchronization: synchronization.scope(`api-key:${opaqueScopeId(apiKey)}`),
  }),
  idleTimeToLive: minutes(10),
  maxActiveGroups: 20_000,
  globalConcurrency: 500,
});

const unsubscribe = synchronization.subscribe((event) => {
  switch (event.type) {
    case "degraded":
      alerts.redisCoordinationDegraded(event);
      return;
    case "recovered":
      audit.reconciliation(event);
      return;
    case "peer-evicted":
      metrics.increment("limitful.peer.evicted");
      return;
    default:
      return assertNever(event);
  }
});
```

Dynamic raw keys should be transformed into an opaque stable scope segment so
Redis keys and telemetry do not reveal API keys. This transform is application
policy; Limitful does not hash arbitrary request objects.

## Public resources

```ts
export interface RedisHealthcheck {
  snapshot(): RedisHealthSnapshot;
  subscribe(listener: (event: RedisHealthEvent) => void): () => void;
  close(): LimitfulPromise<void, RedisCloseError>;
}

export interface RedisSynchronization extends SynchronizationProvider {
  readonly mode: "accurate";
}

export interface LooseRedisSynchronization extends SynchronizationProvider {
  readonly mode: "loose";
}

export declare const createRedisHealthcheck: (
  options: RedisHealthcheckOptions,
) => RedisHealthcheck;

export declare const createRedisSynchronization: (
  options: RedisSynchronizationOptions,
) => RedisSynchronization;

export declare const createLooseRedisSynchronization: (
  options: LooseRedisSynchronizationOptions,
) => LooseRedisSynchronization;
```

All constructors are private/unexported. Resources are class-shaped only where
lifecycle state benefits from it.

## Adapter boundary

The adapter supports abortable command/script execution and Redis server time.
It does not expose a controller-specific API and Limitful does not own the
client connection.

```ts
export interface RedisAdapter {
  execute(
    operation: RedisOperation,
    options: Readonly<{ signal: AbortSignal }>,
  ): Promise<RedisReply>;
}
```

Package-provided adapter helpers for popular clients may live in optional export
paths. The semantic provider contract remains independent of `node-redis`,
`ioredis`, Bun, Deno, and edge-client command shapes.

## Redis representation and idempotency

- Membership and heartbeats use stable instance-incarnation IDs and Redis time.
- Concurrency claims are identity members, never authoritative `INCR`/`DECR`
  counters.
- Grouped concurrency checks group and global membership atomically in one
  script.
- Throughput reservations atomically read server time, advance strategy state,
  check the configuration epoch, and record a reservation ID.
- Retrying an unknown operation reuses its reservation ID and cannot spend or
  release twice.
- Claims and reservations have explicit retention/lease rules so a dead process
  cannot leak capacity forever.

Redis Cluster keys used by one atomic script share a deliberate hash tag derived
from the configured prefix and scope. The library never relies on accidental
same-slot placement.

## Outage behavior

Redis calls time out after 500 ms by default. A timeout moves the provider to
degraded mode and controllers continue on finite local shares. Frozen membership
never grows a share while blind. Recovery reconciles uncertain reservation IDs,
expired peers, claims, and epochs before accurate operation resumes.

No local queue, task function, or task input is stored in Redis. This adapter is
coordination, not a distributed job queue.
