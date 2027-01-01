import { Cluster, Redis } from "ioredis";
import { createRateController, type SynchronizationEvent } from "limitful";
import { createCluster } from "redis";
import { afterEach, describe, expect, it, vi } from "vitest";
import {
  createLooseRedisSynchronization,
  createRedisSynchronization,
  type RedisAdapter,
  type RedisSynchronizationOptions,
} from "../../src/index.js";
import { createIoredisAdapter } from "../../src/ioredis.js";
import {
  createNodeRedisAdapter,
  createNodeRedisClusterAdapter,
} from "../../src/node-redis.js";
import {
  ask,
  concurrency,
  giveBack,
  grouped,
  item,
  ms,
  slidingRule,
  take,
  takeAll,
  throughput,
} from "../support/claims.js";
import { connect, REDIS_URL, useRedis } from "../support/real-redis.js";
import { startProxy } from "../support/redis-proxy.js";

/** Compiles only if the adapters fit the clients that the applications have. */
export const clusterAdapters = (): RedisAdapter[] => [
  createNodeRedisClusterAdapter(createCluster({ rootNodes: [] })),
  createIoredisAdapter(new Cluster([])),
];

const url = REDIS_URL as string;

describe.skipIf(REDIS_URL === undefined)("several processes on Redis", () => {
  const redis = useRedis();
  const cleanups: (() => unknown)[] = [];
  afterEach(async () => {
    while (cleanups.length > 0) await cleanups.pop()?.();
  });

  const nodeRedis = async (target = url) => {
    const client = await connect(target);
    cleanups.push(() => client.destroy());
    return createNodeRedisAdapter(client);
  };
  const ioredis = async () => {
    const client = new Redis(url);
    cleanups.push(() => client.disconnect());
    return createIoredisAdapter(client);
  };

  const fast = {
    heartbeatEvery: ms(50),
    staleAfter: ms(250),
    backendTimeout: ms(200),
    recheckEvery: ms(10),
  };
  const start = (
    adapter: RedisAdapter,
    keyPrefix: string,
    options: Partial<RedisSynchronizationOptions> = {},
  ) => {
    const synchronization = createRedisSynchronization({
      adapter,
      keyPrefix,
      ...fast,
      ...options,
    });
    cleanups.push(() => synchronization.close());
    const events: SynchronizationEvent[] = [];
    synchronization.subscribe((event) => events.push(event));
    return { synchronization, events, scope: synchronization.scope("s") };
  };

  it.each([
    ["node-redis", nodeRedis],
    ["ioredis", ioredis],
  ])("runs every script through %s", async (_, connectTo) => {
    const prefix = redis.prefix();
    const { scope, synchronization } = start(await connectTo(), prefix);
    const plain = await take(scope, concurrency(1));
    expect((await ask(scope, concurrency(1))).type).toBe("denied");
    await giveBack(scope, plain);
    await takeAll(scope, () => grouped("g", 3, 2));
    const rule = slidingRule(2, 60_000);
    const reserved = await takeAll(scope, () => throughput(rule));
    expect(reserved).toHaveLength(2);
    await giveBack(scope, item(reserved, 0));
    expect(await takeAll(scope, () => throughput(rule))).toHaveLength(1);
    expect(synchronization.snapshot()).toMatchObject({
      health: "healthy",
      instances: 1,
    });

    const keys = await redis.client.keys(`${prefix}:*`);
    expect(keys).toHaveLength(5);
    for (const key of keys) {
      expect(await redis.client.pTTL(key)).toBeGreaterThan(0);
    }
    (await synchronization.close()).orThrow();
    expect((await redis.client.keys(`${prefix}:*`)).sort()).toEqual([
      `${prefix}:{${prefix}:s}:rate`,
      `${prefix}:{${prefix}:s}:rate:log`,
    ]);
  });

  // SP-029, RDS-022
  it("keeps controllers of several processes under one limit", async () => {
    const prefix = redis.prefix();
    const adapters = [await nodeRedis(), await ioredis(), await nodeRedis()];
    let running = 0;
    let peak = 0;
    const controllers = adapters.map((adapter) =>
      createRateController({
        concurrency: 4,
        synchronization: start(adapter, prefix).scope,
      }),
    );
    const jobs = controllers.flatMap((controller) => {
      const work = controller.wrap(async (_: object) => {
        running++;
        peak = Math.max(peak, running);
        await redis.client.ping();
        running--;
      });
      return Array.from({ length: 40 }, () => work({}));
    });
    for (const job of await Promise.all(jobs)) job.orThrow();
    expect(peak).toBeGreaterThan(1);
    expect(peak).toBeLessThanOrEqual(4);
    for (const controller of controllers) (await controller.close()).orThrow();
  });

  it("keeps every window of a shared rate under its limit", async () => {
    const prefix = redis.prefix();
    const processes = [
      start(await nodeRedis(), prefix),
      start(await ioredis(), prefix),
    ];
    const rule = slidingRule(10, 100);
    const until = Date.now() + 500;
    await Promise.all(
      processes.map(async ({ scope }) => {
        while (Date.now() < until) await ask(scope, throughput(rule));
      }),
    );
    const log = await redis.client.zRangeWithScores(
      `${prefix}:{${prefix}:s}:rate:log`,
      0,
      -1,
    );
    const times = log.map(({ score }) => score);
    expect(times.length).toBeGreaterThan(30);
    for (let index = 10; index < times.length; index++) {
      const window = item(times, index) - item(times, index - 10);
      expect(window).toBeGreaterThanOrEqual(100_000);
    }
  });

  // RDS-008, RDS-024, SP-022
  it("frees the claims of a killed process when its leases end", async () => {
    const prefix = redis.prefix();
    const proxy = await startProxy(url);
    cleanups.push(proxy.close);
    const killed = start(await nodeRedis(proxy.url), prefix);
    const survivor = start(await nodeRedis(), prefix);
    await takeAll(killed.scope, () => concurrency(3), 2);
    await takeAll(survivor.scope, () => concurrency(3), 1);
    expect((await ask(survivor.scope, concurrency(3))).type).toBe("denied");

    proxy.cut();
    await vi.waitFor(async () => {
      await take(survivor.scope, concurrency(3));
    }, 3_000);
    await take(survivor.scope, concurrency(3));
    await vi.waitFor(() => {
      expect(survivor.events.map(({ type }) => type)).toEqual(["peer-evicted"]);
    }, 3_000);
    expect(survivor.synchronization.snapshot()).toMatchObject({
      health: "healthy",
      instances: 1,
    });
  });

  it("extends the leases of a live process", async () => {
    const prefix = redis.prefix();
    const a = start(await nodeRedis(), prefix);
    const b = start(await ioredis(), prefix);
    await take(a.scope, concurrency(1));
    const until = Date.now() + 600;
    while (Date.now() < until) {
      expect((await ask(b.scope, concurrency(1))).type).toBe("denied");
    }
  });

  // RDS-010, RDS-014, SP-030, SP-034
  it("survives a lost connection and reconciles when it is back", async () => {
    const prefix = redis.prefix();
    const proxy = await startProxy(url);
    cleanups.push(proxy.close);
    const a = start(await nodeRedis(proxy.url), prefix);
    const b = start(await nodeRedis(), prefix);
    await take(b.scope, concurrency(100));
    const held = [await take(a.scope, concurrency(6))];
    await vi.waitFor(() => {
      expect(a.scope.snapshot().instances).toBe(2);
    }, 3_000);

    proxy.cut();
    held.push(...(await takeAll(a.scope, () => concurrency(6))));
    expect(a.scope.snapshot().health).toBe("degraded");
    expect(held).toHaveLength(3);

    proxy.restore();
    await vi.waitFor(() => {
      expect(a.scope.snapshot().health).toBe("healthy");
    }, 5_000);
    expect(await redis.client.zCard(`${prefix}:claims:s`)).toBe(4);
    expect(await takeAll(b.scope, () => concurrency(6))).toHaveLength(2);
    expect(a.events.map(({ type }) => type)).toEqual(["degraded", "recovered"]);
  });

  it("does not notice that the script cache was flushed", async () => {
    const { events, scope } = start(await nodeRedis(), redis.prefix());
    for (let round = 0; round < 3; round++) {
      await redis.client.scriptFlush();
      await giveBack(scope, await take(scope, concurrency(1)));
    }
    expect(events).toEqual([]);
  });

  // RDS-006
  it("divides a loose limit by the processes that are alive", async () => {
    const keyPrefix = redis.prefix();
    const startLoose = async () => {
      const synchronization = createLooseRedisSynchronization({
        adapter: await nodeRedis(),
        keyPrefix,
        heartbeatEvery: ms(50),
        staleAfter: ms(250),
        resampleEvery: ms(50),
      });
      cleanups.push(() => synchronization.close());
      return synchronization.scope("s");
    };
    const scopes = [await startLoose(), await startLoose()];
    // Both have to join before either of them can count two.
    for (const scope of scopes) {
      await giveBack(scope, await take(scope, concurrency(1_000)));
    }
    for (const scope of scopes) {
      await vi.waitFor(async () => {
        await giveBack(scope, await take(scope, concurrency(1_000)));
        expect(scope.snapshot().instances).toBe(2);
      }, 3_000);
      expect(await takeAll(scope, () => concurrency(8))).toHaveLength(4);
    }
  });
});
