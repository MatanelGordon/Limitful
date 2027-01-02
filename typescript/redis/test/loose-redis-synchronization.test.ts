import { createRateController, type SynchronizationEvent } from "limitful";
import { beforeEach, describe, expect, it } from "vitest";
import { ManualTask } from "../../main/test/support/tasks.js";
import { settle, VirtualClock } from "../../main/test/support/virtual-clock.js";
import {
  createLooseRedisSynchronization,
  createRedisHealthcheck,
  createRedisSynchronization,
  type LooseRedisSynchronizationOptions,
} from "../src/index.js";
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
} from "./support/claims.js";
import { FakeRedis } from "./support/fake-redis.js";

let clock: VirtualClock;
let redis: FakeRedis;

beforeEach(() => {
  clock = new VirtualClock();
  redis = new FakeRedis(clock);
});

const startProcess = (
  options: Partial<LooseRedisSynchronizationOptions> = {},
) => {
  const adapter = redis.adapter();
  const synchronization = createLooseRedisSynchronization({
    adapter,
    clock,
    ...options,
  });
  const events: SynchronizationEvent[] = [];
  synchronization.subscribe((event) => events.push(event));
  return {
    adapter,
    synchronization,
    scope: synchronization.scope("analytics"),
    events,
  };
};

const join = async (count: number) => {
  const all = Array.from({ length: count }, () => startProcess());
  for (const { scope } of all) {
    await giveBack(scope, await take(scope, concurrency(100)));
  }
  // The first ones learn about the last ones with their next sample.
  await clock.advance(60_000);
  for (const { scope } of all) {
    await giveBack(scope, await take(scope, concurrency(100)));
    expect(scope.snapshot().instances).toBe(count);
  }
  redis.calls.length = 0;
  return all;
};

const joinTwo = async () => {
  const all = await join(2);
  return [item(all, 0), item(all, 1)] as const;
};

const createHealthcheck = () =>
  createRedisHealthcheck({ adapter: redis.adapter(), clock });

const inGroup = (group: string) => () => grouped(group, 4, 6);

describe("LooseRedisSynchronization", () => {
  it("declares only what it can do", () => {
    const { synchronization } = startProcess();
    expect(synchronization.mode).toBe("loose");
    expect([...synchronization.capabilities].sort()).toEqual([
      "health-and-degradation",
      "membership",
    ]);
  });

  // RDS-006, RDS-025, SP-024
  it("divides a limit without any call for a start", async () => {
    const [a, b] = await joinTwo();
    const first = await takeAll(a.scope, () => concurrency(7));
    const second = await takeAll(b.scope, () => concurrency(7));
    expect([first.length, second.length]).toEqual([3, 3]);
    expect(item(first, 0).coordinated).toBe(true);
    for (const claim of first) await giveBack(a.scope, claim);
    expect(redis.calls).toEqual([]);
  });

  // SP-026
  it("divides every group limit and the global limit", async () => {
    const a = item(await join(2), 0);
    expect(await takeAll(a.scope, inGroup("x"))).toHaveLength(2);
    expect(await takeAll(a.scope, inGroup("y"))).toHaveLength(1);
    expect(redis.calls).toEqual([]);
  });

  it("divides a rate", async () => {
    const a = item(await join(4), 0);
    const rule = slidingRule(1_000, 1_000);
    const next = () => throughput(rule);
    expect(await takeAll(a.scope, next, 999)).toHaveLength(250);
    expect(redis.calls).toEqual([]);
  });

  // SP-025
  it("exceeds the limit after a join only until the next heartbeat", async () => {
    const a = item(await join(1), 0);
    const held = await takeAll(a.scope, () => concurrency(4));
    expect(held).toHaveLength(4);
    const b = startProcess();
    expect(await takeAll(b.scope, () => concurrency(4))).toHaveLength(2);
    await giveBack(a.scope, item(held, 0));
    await giveBack(a.scope, await take(a.scope, concurrency(4)));
    await clock.advance(10_000);
    expect(a.scope.snapshot().instances).toBe(2);
    await giveBack(a.scope, item(held, 1));
    expect(await takeAll(a.scope, () => concurrency(4))).toHaveLength(0);
  });

  // SP-025
  it("takes over a lower count with the next sample", async () => {
    const [a, b] = await joinTwo();
    (await b.synchronization.close()).orThrow();
    await clock.advance(30_000);
    expect(await takeAll(a.scope, () => concurrency(4))).toHaveLength(2);
    await clock.advance(30_000);
    expect(await takeAll(a.scope, () => concurrency(4))).toHaveLength(2);
    expect(a.scope.snapshot().instances).toBe(1);
  });

  it("takes back a claim that was released before its answer came", async () => {
    redis.latency = 50;
    const { scope } = startProcess();
    const request = concurrency(1);
    const pending = take(scope, request);
    await settle();
    await giveBack(scope, { request, coordinated: false });
    await clock.advance(50);
    await pending;
    await take(scope, concurrency(1));
  });

  it("does not wait for the recovery of an accurate synchronizer", async () => {
    const healthcheck = createHealthcheck();
    const accurate = createRedisSynchronization({ healthcheck }).scope("a");
    const loose = createLooseRedisSynchronization({ healthcheck }).scope("b");
    await take(accurate, concurrency(4));
    redis.isDown = true;
    await clock.advance(10_000);
    redis.isDown = false;
    redis.latency = 400;
    await clock.advance(1_500);
    expect(redis.names.at(-1)).toBe("hold");
    const before = clock.now();
    await take(loose, concurrency(4));
    expect(clock.now()).toBe(before);
  });

  it("asks a denied job to come back for the next sample", async () => {
    const a = item(await join(1), 0);
    await takeAll(a.scope, () => concurrency(1));
    await clock.advance(20_000);
    expect(await ask(a.scope, concurrency(1))).toEqual({
      type: "denied",
      retry: { type: "after", delay: 40_000 },
    });
  });

  // RDS-011, SP-018, SP-011
  it("keeps its last share during an outage and until the sample after it", async () => {
    const [a, b] = await joinTwo();
    redis.isDown = true;
    await clock.advance(70_000);
    const held = await takeAll(a.scope, () => concurrency(6));
    expect(held).toHaveLength(3);
    expect(item(held, 0).coordinated).toBe(false);
    expect(a.scope.snapshot()).toMatchObject({
      health: "degraded",
      instances: 2,
    });
    b.adapter.isDown = true;
    redis.isDown = false;
    await clock.advance(1_000);
    expect(a.scope.snapshot()).toEqual({
      type: "coordinated",
      mode: "loose",
      health: "healthy",
      instances: 2,
    });
    expect(a.events.map(({ type }) => type)).toEqual([
      "degraded",
      "peer-evicted",
      "recovered",
    ]);
    expect(await takeAll(a.scope, () => concurrency(6))).toHaveLength(0);
    await clock.advance(60_000);
    expect(await takeAll(a.scope, () => concurrency(6))).toHaveLength(3);
    expect(a.scope.snapshot().instances).toBe(1);
  });

  // RDS-006, RDS-014
  it("does not take the share of processes that are not back yet", async () => {
    const all = await join(3);
    // Redis restarts without its data, and the processes return one by one.
    redis.isDown = true;
    await clock.advance(10_000);
    redis.sets.clear();
    redis.isDown = false;
    for (const { adapter } of all) adapter.isDown = true;
    let running = 0;
    for (const { adapter, events, scope } of all) {
      adapter.isDown = false;
      await clock.advance(1_000);
      expect(events.at(-1)).toMatchObject({ type: "recovered", instances: 3 });
      running += (await takeAll(scope, () => concurrency(6))).length;
    }
    expect(running).toBe(6);
  });

  // SP-021
  it("starts in an outage with its own limit", async () => {
    redis.isDown = true;
    const { scope } = startProcess({ outage: { startupLocalShare: 2 } });
    expect(await takeAll(scope, () => concurrency(9))).toHaveLength(2);
  });

  it("closes, leaves and fails later claims", async () => {
    const { scope, synchronization } = startProcess();
    let signals = 0;
    const stop = scope.onChange(() => signals++);
    await take(scope, concurrency(1));
    (await synchronization.close()).orThrow();
    expect(signals).toBeGreaterThan(0);
    stop();
    expect(redis.members()).toEqual([]);
    const { signal } = new AbortController();
    expect(await scope.claim(concurrency(1), { signal })).toMatchObject({
      ok: false,
      error: { type: "synchronization-closed" },
    });
    expect(clock.pendingTimers).toBe(0);
  });

  it.each<[string, () => Record<string, unknown>]>([
    ["resampleEvery", () => ({ resampleEvery: -1 })],
    ["recheckEvery", () => ({ recheckEvery: ms(5) })],
    ["adapter", () => ({ healthcheck: createHealthcheck(), adapter: {} })],
    [
      "backendTimeout",
      () => ({
        healthcheck: createHealthcheck(),
        backendTimeout: ms(5),
      }),
    ],
  ])("rejects a wrong %s at creation", (name, options) => {
    const given = options();
    expect(() =>
      createLooseRedisSynchronization({
        ...("healthcheck" in given ? {} : { adapter: redis.adapter() }),
        ...given,
      } as LooseRedisSynchronizationOptions),
    ).toThrow(name);
  });

  // SP-027
  it("limits the jobs of a controller to the share", async () => {
    const a = item(await join(2), 0);
    const controller = createRateController({
      concurrency: 4,
      clock,
      synchronization: a.scope,
    });
    const task = new ManualTask();
    const work = controller.wrap(task.run);
    const jobs = [1, 2, 3, 4, 5].map((id) => work({ id }));
    await settle();
    expect(task.started).toEqual([1, 2]);
    for (const id of [1, 2, 3, 4, 5]) {
      task.succeed(id);
      await settle();
    }
    for (const job of jobs) (await job).orThrow();
    expect(task.peak).toBe(2);
    (await controller.close()).orThrow();
  });
});
