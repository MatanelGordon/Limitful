# @limitful/redis

Shares the limits of [`limitful`](https://www.npmjs.com/package/limitful)
between processes through Redis. Your application keeps its own Redis client.

```sh
npm install limitful @limitful/redis
```

It needs Redis 5 or later, or a compatible server such as Valkey. Redis Cluster
works too. Version 6 of the `redis` package needs the option `RESP: 2` to connect to
Redis 5.

## Share one limit

```ts
import { createRateController } from "limitful";
import { createRedisSynchronization } from "@limitful/redis";
import { createNodeRedisAdapter } from "@limitful/redis/node-redis";
import { createClient } from "redis";

const client = createClient();
client.on("error", (error) => console.error(error));
await client.connect();

const synchronization = createRedisSynchronization({
  adapter: createNodeRedisAdapter(client),
  keyPrefix: "billing:limitful",
});

const controller = createRateController({
  concurrency: 50,
  synchronization: synchronization.scope("vendor-api"),
});
```

All processes with the same `keyPrefix` and scope name now run at most 50 tasks
together. The scope also works with throughput and grouped controllers.

On shutdown, close from the inside out:

```ts
await controller.close();
await synchronization.close();
await client.close();
```

## Accurate or loose

|                        | `createRedisSynchronization`        | `createLooseRedisSynchronization`              |
| ---------------------- | ----------------------------------- | ---------------------------------------------- |
| The limit              | Exact while Redis is healthy and keeps its data | Divided by the live processes, so approximate |
| Redis calls            | One per start, and one per release  | Only the heartbeat                             |
| A process joins        | Nothing changes                     | Briefly over the limit, up to one heartbeat  |
| More processes than `N` | Some of them wait                  | Each runs one task, so the total exceeds `N`   |

## Clients

| Client                    | Adapter                                                         |
| ------------------------- | --------------------------------------------------------------- |
| `redis`, client or pool   | `createNodeRedisAdapter` from `@limitful/redis/node-redis`        |
| `redis`, cluster          | `createNodeRedisClusterAdapter` from `@limitful/redis/node-redis` |
| `ioredis`, client or cluster | `createIoredisAdapter` from `@limitful/redis/ioredis`          |
| Anything else             | `createRedisAdapter({ send })` from `@limitful/redis`             |

`send` receives a raw command and resolves to its reply:

<!-- smoke -->

```ts
import { createRedisAdapter } from "@limitful/redis";

declare const sendToRedis: (command: readonly string[]) => Promise<unknown>;

export const createAdapter = () =>
  createRedisAdapter({
    // `options` has an abort signal, and the key to route by in a cluster.
    send: (command, options) => sendToRedis(command),
  });
```

## When Redis is away

Jobs never fail because of Redis. A call that fails or takes longer than
`backendTimeout` means that Redis is down. Each process then continues on its
share: the limit divided by the last known number of processes. When Redis is
back, it first learns what is running, and then the full limit applies again. It is
exact as soon as every process is back and work from the outage has ended.

`synchronization.subscribe()` reports `degraded`, `recovered` and
`peer-evicted`. A process that dies frees its claims after `staleAfter`.

## What an exact limit needs

- Redis must not evict keys: set `maxmemory-policy` to `noeviction`.
- Redis must not lose writes. After a restart without persistence, or a failover to a
  replica that lags behind, the limit can be exceeded until the next heartbeat. The
  processes then report `degraded` and record their running tasks again. Time limits
  start again with full credits.

## Options

| Option                     | Default             | Meaning                                                            |
| -------------------------- | ------------------- | ------------------------------------------------------------------ |
| `keyPrefix`                | `"limitful"`        | Starts every key. Equal prefixes share limits and count each other |
| `instanceId`               | random              | Names the process in events. A random part is always added         |
| `heartbeatEvery`           | 10 seconds          | How often a process reports that it is alive                       |
| `staleAfter`               | 45 seconds          | Silence after which a process counts as dead                       |
| `backendTimeout`           | 500 ms              | The longest a Redis call may take                                  |
| `recheckEvery`             | 100 ms              | Accurate: wait before asking again when other processes are busy   |
| `resampleEvery`            | 1 minute            | Loose: how often a lower number of processes is taken over         |
| `outage.startupLocalShare` | the whole limit     | Limit of a process that starts while Redis is away                 |

To use both synchronizers in one process, or to close them separately, share one
`createRedisHealthcheck()` and pass it as `healthcheck`. Close it last.

## Work on this package

Most tests use a Redis in memory. The others need a real one, and are skipped with a
warning if `LIMITFUL_REDIS_URL` is not set. They only touch keys with a prefix of
their own.

```sh
docker run --rm -d -p 127.0.0.1:6379:6379 --name limitful-redis redis:7.4-alpine
LIMITFUL_REDIS_URL=redis://127.0.0.1:6379 npm test
```

If the variable is set and there is no Redis, the tests fail. The tests of cluster
clients need a Redis in cluster mode. One that owns all slots is enough, and it can run
all other tests too:

```sh
docker run --rm -d -p 127.0.0.1:6380:6380 --name limitful-cluster redis:7.4-alpine \
  redis-server --port 6380 --cluster-enabled yes --cluster-announce-ip 127.0.0.1
docker exec limitful-cluster redis-cli -p 6380 cluster addslotsrange 0 16383
LIMITFUL_REDIS_URL=redis://127.0.0.1:6380 npm test
```
