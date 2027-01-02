import { randomUUID } from "node:crypto";
import { createClient } from "redis";
import { afterAll, beforeAll, vi } from "vitest";
import {
  createNodeRedisAdapter,
  type NodeRedisClient,
} from "../../src/node-redis.js";

/** Where the integration tests find a Redis that they may write to. */
export const REDIS_URL = process.env["LIMITFUL_REDIS_URL"];

if (REDIS_URL === undefined) {
  console.warn(
    "LIMITFUL_REDIS_URL is not set, so the tests against a real Redis are skipped.",
  );
}

export const connect = async (url = REDIS_URL as string) => {
  const client = createClient({
    url,
    socket: { reconnectStrategy: 50 },
    commandOptions: { timeout: 30_000 },
  });
  // Lost connections are part of these tests.
  client.on("error", () => undefined);
  await client.connect();
  return client;
};

export type Client = Awaited<ReturnType<typeof connect>>;

/** One connection for a whole file, and prefixes that no other test uses. */
export function useRedis() {
  // Real round trips take their time on a busy machine.
  vi.setConfig({ testTimeout: 30_000, hookTimeout: 30_000 });
  let client: Client;
  beforeAll(async () => {
    client = await connect();
  });
  afterAll(async () => {
    const mine = await client.keys(`${RUN}*`);
    for (const key of mine) await client.del(key);
    await client.close();
  });
  return {
    get client(): Client {
      return client;
    },
    get adapter() {
      return createNodeRedisAdapter(client satisfies NodeRedisClient);
    },
    prefix: () => `${RUN}:${randomUUID().slice(0, 8)}`,
  };
}

const RUN = `limitful-test-${randomUUID().slice(0, 8)}`;
