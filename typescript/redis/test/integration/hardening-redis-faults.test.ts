import { Redis } from "ioredis";
import { createRateController, type SynchronizationEvent } from "limitful";
import { afterEach, describe, expect, it, vi } from "vitest";
import { randomFrom } from "../../../main/test/support/random.js";
import {
  createRedisSynchronization,
  type RedisAdapter,
} from "../../src/index.js";
import { createIoredisAdapter } from "../../src/ioredis.js";
import { createNodeRedisAdapter } from "../../src/node-redis.js";
import { ms } from "../support/claims.js";
import { connect, REDIS_URL, useRedis } from "../support/real-redis.js";
import { startProxy } from "../support/redis-proxy.js";

const LIMIT = 3;
const url = REDIS_URL as string;

const sleep = (duration: number) =>
  new Promise((resolve) => setTimeout(resolve, duration));

describe.skipIf(REDIS_URL === undefined)(
  "connections that break and stall under load",
  () => {
    const redis = useRedis();
    const cleanups: (() => unknown)[] = [];
    afterEach(async () => {
      while (cleanups.length > 0) await cleanups.pop()?.();
    });

    // ioredis sends what had no answer again after a reconnect, and node-redis
    // does not.
    const clients: Record<string, (url: string) => Promise<RedisAdapter>> = {
      "node-redis": async (target) => {
        const client = await connect(target);
        cleanups.push(() => client.destroy());
        return createNodeRedisAdapter(client);
      },
      ioredis: async (target) => {
        const client = new Redis(target, { retryStrategy: () => 50 });
        client.on("error", () => undefined);
        cleanups.push(() => client.disconnect());
        return createIoredisAdapter(client);
      },
    };

    it.each(Object.keys(clients))(
      "leave no claim behind and no limit exceeded afterwards, with %s",
      async (name) => {
        const below = randomFrom(1);
        const keyPrefix = redis.prefix();
        let running = 0;
        let peak = 0;
        let submitted = 0;
        let settled = 0;

        const processes = await Promise.all(
          [1, 2, 3].map(async () => {
            const proxy = await startProxy(url);
            cleanups.push(() => proxy.close());
            const synchronization = createRedisSynchronization({
              adapter: await clients[name]!(proxy.url),
              keyPrefix,
              heartbeatEvery: ms(200),
              staleAfter: ms(5_000),
              backendTimeout: ms(250),
              recheckEvery: ms(20),
            });
            const events: string[] = [];
            synchronization.subscribe(({ type }: SynchronizationEvent) =>
              events.push(type),
            );
            const controller = createRateController({
              concurrency: LIMIT,
              synchronization: synchronization.scope("vendor"),
            });
            const run = controller.wrap(async (_: object) => {
              running++;
              peak = Math.max(peak, running);
              await sleep(5 + below(40));
              running--;
            });
            const call = () => {
              submitted++;
              void run({}).then(() => settled++);
            };
            return { proxy, synchronization, controller, call, events };
          }),
        );

        const load = async (duration: number) => {
          for (let passed = 0; passed < duration; passed += 10) {
            processes[below(3)]!.call();
            await sleep(10);
          }
        };

        for (let round = 0; round < 8; round++) {
          const { proxy } = processes[below(3)]!;
          const isStall = below(2) === 0;
          if (isStall) proxy.stall();
          else proxy.cut();
          await load(100 + below(500));
          if (isStall) proxy.resume();
          else proxy.restore();
          await load(below(200));
        }

        const allDone = () => expect(settled).toBe(submitted);
        await vi.waitFor(allDone, 20_000);
        await vi.waitFor(() => {
          for (const { synchronization } of processes) {
            expect(synchronization.snapshot().health).toBe("healthy");
          }
        }, 20_000);
        // Longer than a heartbeat, so that everything has been told.
        await sleep(600);
        const claims = `${keyPrefix}:claims-of:vendor`;
        // Only a claim of an abandoned command could be left, until its lease ends.
        await vi.waitFor(
          async () => expect(await redis.client.zCard(claims)).toBe(0),
          { timeout: 20_000, interval: 100 },
        );

        const degraded = () =>
          processes.flatMap(({ events }) =>
            events.filter((type) => type === "degraded"),
          ).length;
        const before = degraded();
        peak = 0;
        await load(500);
        // A busy machine can make Redis look lost, which allows more.
        if (degraded() === before) expect(peak).toBeLessThanOrEqual(LIMIT);
        expect(peak).toBeGreaterThan(0);
        await vi.waitFor(allDone, 20_000);

        for (const { controller, synchronization } of processes) {
          await controller.close();
          await synchronization.close();
        }
        expect(await redis.client.zCard(claims)).toBe(0);
        expect(await redis.client.zCard(`${keyPrefix}:members`)).toBe(0);
      },
    );
  },
);
