import { milliseconds, seconds } from "limitful";
import { beforeEach, describe, expect, it } from "vitest";
import { settle, VirtualClock } from "../../main/test/support/virtual-clock.js";
import {
  createLooseRedisSynchronization,
  createRedisHealthcheck,
  createRedisSynchronization,
  type RedisHealthcheckOptions,
  type RedisHealthEvent,
} from "../src/index.js";
import { ask, concurrency, take } from "./support/claims.js";
import { FakeRedis } from "./support/fake-redis.js";

let clock: VirtualClock;
let redis: FakeRedis;

beforeEach(() => {
  clock = new VirtualClock();
  redis = new FakeRedis(clock);
});

/** A process of the same service, with a loose synchronizer to make it join. */
const startProcess = async (options: Partial<RedisHealthcheckOptions> = {}) => {
  const adapter = redis.adapter();
  const healthcheck = createRedisHealthcheck({ adapter, clock, ...options });
  const events: RedisHealthEvent[] = [];
  healthcheck.subscribe((event) => events.push(event));
  const synchronization = createLooseRedisSynchronization({ healthcheck });
  const scope = synchronization.scope("scope");
  await ask(scope, concurrency(100));
  const typesOf = () => events.map(({ type }) => type);
  return { adapter, healthcheck, synchronization, scope, events, typesOf };
};

describe("RedisHealthcheck", () => {
  it("sends nothing before the first claim", async () => {
    const healthcheck = createRedisHealthcheck({
      adapter: redis.adapter(),
      clock,
    });
    createRedisSynchronization({ healthcheck }).scope("scope");
    await clock.advance(60_000);
    expect(redis.calls).toEqual([]);
    expect(clock.pendingTimers).toBe(0);
    (await healthcheck.close()).orThrow();
    expect(redis.calls).toEqual([]);
  });

  // RDS-001, RDS-002
  it("keeps one member per process and counts the members", async () => {
    const a = await startProcess();
    await startProcess();
    await clock.advance(30_000);
    expect(redis.members()).toHaveLength(2);
    expect(a.healthcheck.snapshot()).toMatchObject({
      state: "open",
      health: "healthy",
      instances: 2,
    });
  });

  it("adds a random part to a fixed instance name", async () => {
    const a = await startProcess({ instanceId: "host" });
    const b = await startProcess({ instanceId: "host" });
    expect(a.healthcheck.snapshot().instanceId).toMatch(/^host:/);
    expect(a.healthcheck.snapshot().instanceId).not.toBe(
      b.healthcheck.snapshot().instanceId,
    );
    expect(redis.members()).toHaveLength(2);
  });

  // RDS-007, RDS-020
  it("refreshes its score with server time on every interval", async () => {
    const a = await startProcess({ heartbeatEvery: seconds(5) });
    const { instanceId } = a.healthcheck.snapshot();
    const score = () => redis.sets.get("limitful:members")?.get(instanceId);
    const joined = score() as number;
    expect(joined).toBe(clock.now() + redis.serverOffset);
    await clock.advance(4_999);
    expect(score()).toBe(joined);
    await clock.advance(1);
    expect(score()).toBe(joined + 5_000);
  });

  // RDS-008, SP-022, SP-023
  it("lets every live process remove a silent one", async () => {
    const a = await startProcess();
    const b = await startProcess();
    const dead = await startProcess();
    await clock.advance(10_000);
    expect(a.healthcheck.snapshot().instances).toBe(3);
    dead.adapter.isDown = true;
    await clock.advance(60_000);
    expect(a.healthcheck.snapshot().instances).toBe(2);
    expect(b.healthcheck.snapshot().instances).toBe(2);
    const evictions = [...a.events, ...b.events].filter(
      (event) => event.type === "peer-evicted",
    );
    expect(evictions).toEqual([
      expect.objectContaining({
        instanceId: dead.healthcheck.snapshot().instanceId,
        // Without the one that was removed.
        instances: 2,
      }),
    ]);
  });

  // RDS-003, RDS-005, RDS-009
  it("removes only itself on close, and only once", async () => {
    const a = await startProcess();
    const b = await startProcess();
    const first = a.healthcheck.close();
    expect(a.healthcheck.close()).toBe(first);
    (await first).orThrow();
    expect(redis.members()).toEqual([b.healthcheck.snapshot().instanceId]);
    expect(redis.names.filter((name) => name === "leave")).toHaveLength(1);
    await clock.advance(60_000);
    expect(redis.members()).toEqual([b.healthcheck.snapshot().instanceId]);
    expect(a.healthcheck.snapshot()).toMatchObject({
      state: "closed",
      health: "degraded",
    });
  });

  it("does not join again with a heartbeat that was still on its way", async () => {
    const a = await startProcess();
    redis.latency = 100;
    await clock.advance(10_050);
    const closing = a.healthcheck.close();
    await clock.advance(1_000);
    (await closing).orThrow();
    expect(redis.members()).toEqual([]);
    expect(clock.pendingTimers).toBe(0);
  });

  it("reports a close that Redis did not hear of", async () => {
    const a = await startProcess();
    a.adapter.isDown = true;
    expect(await a.healthcheck.close()).toMatchObject({
      ok: false,
      error: { type: "synchronization-close-failed" },
    });
  });

  // SP-031
  it("is shared by several synchronizers of one process", async () => {
    const healthcheck = createRedisHealthcheck({
      adapter: redis.adapter(),
      clock,
    });
    const accurate = createRedisSynchronization({ healthcheck });
    const loose = createLooseRedisSynchronization({ healthcheck });
    await take(accurate.scope("a"), concurrency(1));
    await take(loose.scope("a"), concurrency(1));
    expect(redis.members()).toHaveLength(1);
    expect(redis.names.filter((name) => name === "heartbeat")).toHaveLength(1);
    expect(accurate.snapshot().instances).toBe(1);
    expect(loose.snapshot().instances).toBe(1);
    (await accurate.close()).orThrow();
    (await loose.close()).orThrow();
    expect(healthcheck.snapshot().state).toBe("open");
    (await healthcheck.close()).orThrow();
  });

  // SP-010
  it("reports the loss and the return of Redis once each", async () => {
    const a = await startProcess();
    redis.isDown = true;
    await clock.advance(20_000);
    expect(a.healthcheck.snapshot().health).toBe("degraded");
    redis.isDown = false;
    await clock.advance(1_000);
    expect(a.healthcheck.snapshot().health).toBe("healthy");
    expect(a.typesOf()).toEqual(["instances-changed", "degraded", "recovered"]);
    expect(a.events[1]).toMatchObject({
      cause: new Error("connection refused"),
      instances: 1,
    });
  });

  // SP-032, SP-033
  it.each([
    [undefined, 500],
    [milliseconds(120), 120],
  ])("treats a slow answer as an outage: %s", async (timeout, expected) => {
    const a = await startProcess(
      timeout === undefined ? {} : { backendTimeout: timeout },
    );
    redis.latency = expected + 50;
    await clock.advance(10_000 + expected - 1);
    expect(a.healthcheck.snapshot().health).toBe("healthy");
    await clock.advance(1);
    expect(a.healthcheck.snapshot().health).toBe("degraded");
  });

  it("accepts an answer that arrived while the event loop was blocked", async () => {
    const a = await startProcess();
    redis.latency = 450;
    await clock.advance(10_000);
    // Both the timeout and the answer are overdue, and the timeout runs first.
    clock.skip(5_000);
    await clock.advance(0);
    expect(a.healthcheck.snapshot().health).toBe("healthy");
  });

  // RDS-012, RDS-013
  it("lets a count during an outage shrink its share but not grow it", async () => {
    const a = await startProcess();
    const b = await startProcess();
    await clock.advance(10_000);
    expect(a.healthcheck.snapshot().instances).toBe(2);
    // An accurate synchronizer whose own connection is broken blocks recovery.
    const broken = redis.adapter();
    const accurate = createRedisSynchronization({
      healthcheck: a.healthcheck,
      adapter: broken,
    });
    await take(accurate.scope("x"), concurrency(8));
    broken.isDown = true;
    await clock.advance(10_000);
    expect(a.healthcheck.snapshot().health).toBe("degraded");

    (await b.healthcheck.close()).orThrow();
    await clock.advance(5_000);
    expect(a.healthcheck.snapshot().instances).toBe(2);

    await startProcess();
    await startProcess();
    await startProcess();
    await clock.advance(5_000);
    expect(a.healthcheck.snapshot().instances).toBe(4);

    broken.isDown = false;
    await clock.advance(1_000);
    expect(a.healthcheck.snapshot()).toMatchObject({
      health: "healthy",
      instances: 4,
    });
  });

  // RDS-016, RDS-017
  it("starts every key with the prefix and tags only keys used together", async () => {
    const a = await startProcess({ keyPrefix: "app" });
    const accurate = createRedisSynchronization({
      healthcheck: a.healthcheck,
    });
    await take(accurate.scope("plain"), concurrency(1));
    await settle();
    for (const { keys } of redis.calls) {
      for (const key of keys) expect(key).toMatch(/^app:/);
      if (keys.length === 1) expect(keys[0]).not.toMatch(/[{}]/);
    }
  });

  it("keeps a throwing listener away from the healthcheck", async () => {
    const reported: unknown[] = [];
    const healthcheck = createRedisHealthcheck({
      adapter: redis.adapter(),
      clock,
      onListenerError: (error) => reported.push(error),
    });
    const failure = new Error("listener");
    healthcheck.subscribe(() => {
      throw failure;
    });
    healthcheck.subscribe(async () => {
      throw failure;
    });
    const scope = createLooseRedisSynchronization({ healthcheck }).scope("a");
    await take(scope, concurrency(1));
    await settle();
    expect(reported).toEqual([failure, failure]);
    expect(healthcheck.snapshot().health).toBe("healthy");
  });

  it.each<[string, Partial<Record<string, unknown>>]>([
    ["adapter.execute", { adapter: {} }],
    ["keyPrefix", { keyPrefix: "" }],
    ["keyPrefix", { keyPrefix: "a{b}" }],
    ["instanceId", { instanceId: "" }],
    ["keyPrefix", { keyPrefix: "a:claims-of:b" }],
    ["heartbeatEvery", { heartbeatEvery: 0 }],
    ["staleAfter", { staleAfter: 20_000 }],
    ["backendTimeout", { backendTimeout: Number.NaN }],
    ["clock.now", { clock: {} }],
    ["onListenerError", { onListenerError: 1 }],
  ])("rejects a wrong %s at creation", (name, options) => {
    expect(() =>
      createRedisHealthcheck({
        adapter: redis.adapter(),
        ...options,
      }),
    ).toThrow(name);
  });
});
