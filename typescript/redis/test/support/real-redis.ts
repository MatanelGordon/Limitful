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
  let connected: Client | undefined;
  const client = (): Client => {
    if (connected === undefined) throw new Error("There is no connection.");
    return connected;
  };
  beforeAll(async () => {
    // Without this, a Redis that is missing would only look like a slow one.
    const probe = createClient({
      url: REDIS_URL as string,
      socket: { reconnectStrategy: false },
    });
    probe.on("error", () => undefined);
    await probe.connect();
    probe.destroy();
    connected = await connect();
  });
  afterAll(async () => {
    if (connected === undefined) return;
    const mine = await connected.keys(`${RUN}*`);
    for (const key of mine) await connected.del(key);
    await connected.close();
  });
  return {
    get client(): Client {
      return client();
    },
    get adapter() {
      return createNodeRedisAdapter(client() satisfies NodeRedisClient);
    },
    prefix: () => `${RUN}:${randomUUID().slice(0, 8)}`,
  };
}

const RUN = `limitful-test-${randomUUID().slice(0, 8)}`;
