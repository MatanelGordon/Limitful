import process from "node:process";
import {
  createRateController,
  createThroughputController,
  seconds,
} from "limitful";
import { describe, expect, it } from "vitest";
import {
  createLooseRedisSynchronization,
  createRedisSynchronization,
} from "../../src/index.js";
import { createNodeRedisAdapter } from "../../src/node-redis.js";
import { connect, REDIS_URL, useRedis } from "../support/real-redis.js";

const handles = (type: string): number =>
  process.getActiveResourcesInfo().filter((it) => it === type).length;

const turn = () => new Promise<void>((resolve) => setImmediate(resolve));

describe.skipIf(REDIS_URL === undefined)("on a real Redis", () => {
  const redis = useRedis();

  // LC-007, RDS-009
  it.each([
    ["accurate", createRedisSynchronization],
    ["loose", createLooseRedisSynchronization],
  ] as const)(
    "the %s synchronization leaves no timer and no socket behind",
    async (_, create) => {
      // Of the connection that stays open, and of the test runner.
      await redis.client.ping();
      const timers = handles("Timeout");
      const sockets = handles("TCPSocketWrap");
      const timersOnWatch = new Set<unknown>();
      const { setTimeout, clearTimeout } = globalThis;
      globalThis.setTimeout = ((callback: () => void, delay?: number) => {
        const handle = setTimeout(() => {
          timersOnWatch.delete(handle);
          callback();
        }, delay);
        // Those of the client are its own business.
        if (new Error().stack?.includes("/main/src/clock.ts") === true) {
          timersOnWatch.add(handle);
        }
        return handle;
      }) as typeof setTimeout;
      globalThis.clearTimeout = (handle) => {
        timersOnWatch.delete(handle);
        clearTimeout(handle);
      };
      try {
        for (let life = 0; life < 10; life++) {
          const client = await connect();
          const provider = create({
            adapter: createNodeRedisAdapter(client),
            keyPrefix: redis.prefix(),
          });
          const rate = createRateController({
            concurrency: 2,
            synchronization: provider.scope("rate"),
            executionTimeout: seconds(3_600),
            queueWaitTimeout: seconds(3_600),
          });
          const throughput = createThroughputController({
            limit: 2,
            per: seconds(3_600),
            strategy: { type: "sliding-window" },
            synchronization: provider.scope("throughput"),
          });
          const first = rate.wrap(async () => 1);
          const second = throughput.wrap(async () => 1);
          const calls = [first({}), first({}), first({}), second({})];
          const waiting = [second({}), second({}), second({})];
          for (const call of calls) expect((await call).ok).toBe(true);
          await rate.close();
          await throughput.close({ mode: "cancel-pending" });
          await Promise.all(waiting);
          expect((await provider.close()).ok).toBe(true);
          await client.close();
        }
      } finally {
        globalThis.setTimeout = setTimeout;
        globalThis.clearTimeout = clearTimeout;
      }
      for (let i = 0; i < 20; i++) await turn();
      await redis.client.ping();
      expect(timersOnWatch.size).toBe(0);
      expect(handles("TCPSocketWrap")).toBeLessThanOrEqual(sockets);
      expect(handles("Timeout")).toBeLessThanOrEqual(timers + 1);
    },
  );
});
