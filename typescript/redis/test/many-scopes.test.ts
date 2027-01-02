import {
  type Duration,
  seconds,
  type SynchronizationEvent,
  type SynchronizationScope,
} from "limitful";
import { beforeEach, describe, expect, it } from "vitest";
import { VirtualClock } from "../../main/test/support/virtual-clock.js";
import type { RedisAdapter } from "../src/adapter.js";
import {
  createRedisHealthcheck,
  createRedisSynchronization,
} from "../src/index.js";
import {
  ask,
  concurrency,
  giveBack,
  grouped,
  slidingRule,
  take,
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
  timing: { heartbeatEvery?: Duration; staleAfter?: Duration } = {},
) => {
  const adapter = redis.adapter();
  const healthcheck = createRedisHealthcheck({ adapter, clock, ...timing });
  const synchronization = createRedisSynchronization({ healthcheck });
  const events: SynchronizationEvent[] = [];
  synchronization.subscribe((event) => events.push(event));
  const scopes = (count: number): SynchronizationScope[] =>
    Array.from({ length: count }, (_, index) =>
      synchronization.scope(`tenant-${index}`),
    );
  return { adapter, healthcheck, synchronization, events, scopes };
};

/** From now on, a server that answers one call after the other. */
const oneAtATime = (adapter: RedisAdapter, each: number) => {
  const execute = adapter.execute.bind(adapter);
  const load = { underWay: 0, peak: 0 };
  let freeAt = 0;
  adapter.execute = async (operation, options) => {
    load.peak = Math.max(load.peak, ++load.underWay);
    freeAt = Math.max(freeAt, clock.now()) + each;
    await new Promise<void>((resolve) => {
      clock.setTimer(resolve, freeAt - clock.now());
    });
    load.underWay--;
    return execute(operation, options);
  };
  return load;
};

const startOne = (scope: SynchronizationScope) =>
  take(scope, throughput(slidingRule(5, 60_000)));

const touches = () =>
  redis.calls.filter(({ args }) => args[0] === "touch").length;

const types = (events: readonly SynchronizationEvent[]) =>
  events.map(({ type }) => type);

/** One running job in each of `count` groups of one scope. */
const holdGroups = async (scope: SynchronizationScope, count: number) => {
  for (let index = 0; index < count; index++) {
    await take(scope, grouped(`g${index}`, 1));
  }
};

const liveGroupClaims = () =>
  [...redis.sets]
    .filter(([key]) => key.includes(":group:"))
    .flatMap(([, members]) => [...members.values()])
    .filter((endsAt) => endsAt > redis.now).length;

describe("RedisSynchronization with many scopes", () => {
  // SP-032
  it("stays healthy, because a heartbeat sends only some calls at a time", async () => {
    const { adapter, events, scopes } = startProcess();
    for (const scope of scopes(200)) await startOne(scope);
    redis.calls.length = 0;
    const load = oneAtATime(adapter, 10);
    // One heartbeat, and the 2 s that this server needs for its calls.
    await clock.advance(12_500);
    expect(events).toEqual([]);
    expect(touches()).toBe(200);
    expect(load.peak).toBeLessThanOrEqual(32);
  });

  // RDS-014, SP-012
  it("is recovered only when every scope is reconciled", async () => {
    const { adapter, healthcheck, events, scopes } = startProcess();
    for (const scope of scopes(200)) await startOne(scope);
    redis.isDown = true;
    await clock.advance(10_000);
    expect(healthcheck.snapshot().health).toBe("degraded");
    redis.isDown = false;
    redis.calls.length = 0;
    oneAtATime(adapter, 10);
    await clock.advance(2_000);
    expect(touches()).toBeLessThan(200);
    expect(healthcheck.snapshot().health).toBe("degraded");
    await clock.advance(1_500);
    expect(touches()).toBe(200);
    expect(types(events)).toEqual(["degraded", "recovered"]);
  });

  // RDS-014: what ends during a recovery is told without a burst of calls
  it("tells Redis a few at a time what ended during a recovery", async () => {
    const { adapter, healthcheck, events, scopes } = startProcess();
    const held = [];
    for (const scope of scopes(200)) {
      held.push({ scope, claim: await take(scope, concurrency(1)) });
    }
    redis.isDown = true;
    await clock.advance(10_000);
    redis.isDown = false;
    const load = oneAtATime(adapter, 10);
    await clock.advance(2_500);
    expect(healthcheck.snapshot().health).toBe("degraded");
    for (const { scope, claim } of held) await giveBack(scope, claim);
    await clock.advance(5_000);
    expect(types(events)).toEqual(["degraded", "recovered"]);
    expect(load.peak).toBeLessThanOrEqual(32);
    const claims = [...redis.sets]
      .filter(([key]) => key.startsWith("limitful:claims-of:"))
      .reduce((sum, [, members]) => sum + members.size, 0);
    expect(claims).toBe(0);
  });

  // SP-032: a Redis that goes away is noticed as soon as one call is late
  it("does not wait for the whole heartbeat to report a loss", async () => {
    const { adapter, healthcheck, scopes } = startProcess();
    for (const scope of scopes(200)) await startOne(scope);
    const execute = adapter.execute.bind(adapter);
    adapter.execute = (operation, options) =>
      operation.script.name === "rate"
        ? new Promise(() => undefined)
        : execute(operation, options);
    await clock.advance(10_600);
    expect(healthcheck.snapshot().health).toBe("degraded");
  });

  // LC-007
  it.each(["synchronization", "healthcheck"] as const)(
    "closes the %s without waiting for the rest of a heartbeat",
    async (closed) => {
      const process = startProcess();
      for (const scope of process.scopes(200)) await startOne(scope);
      redis.calls.length = 0;
      redis.latency = 400;
      await clock.advance(10_100);
      let isClosed = false;
      const closing = process[closed].close();
      void closing.then(() => (isClosed = true));
      // What was under way, and then what closing has to say itself.
      await clock.advance(1_300);
      expect(isClosed).toBe(true);
      (await closing).orThrow();
      expect(touches()).toBeLessThanOrEqual(32);
    },
  );

  // RDS-024, SP-029: a live process keeps its claims, however many it has
  it("keeps 2000 busy groups of a live process at 100 ms latency", async () => {
    const a = startProcess();
    const b = startProcess();
    const [scopeA, scopeB] = [a, b].map((it) =>
      it.synchronization.scope("vendor"),
    ) as [SynchronizationScope, SynchronizationScope];
    await holdGroups(scopeA, 2_000);
    await giveBack(scopeB, await take(scopeB, concurrency(100)));
    redis.latency = 100;

    for (let second = 0; second < 180; second += 5) {
      await clock.advance(5_000);
      expect(liveGroupClaims()).toBe(2_000);
      const answer = ask(scopeB, grouped("g1999", 1));
      await clock.advance(200);
      expect((await answer).type).toBe("denied");
    }
    expect(redis.members()).toHaveLength(2);
    expect(a.events).toEqual([]);
    expect(b.events).toEqual([]);
  });

  // SP-011: leases that cannot be kept are announced, once
  it("reports degraded when the leases take too long to extend", async () => {
    const { adapter, healthcheck, events, synchronization } = startProcess({
      heartbeatEvery: seconds(1),
      staleAfter: seconds(3),
    });
    await holdGroups(synchronization.scope("vendor"), 400);
    redis.latency = 400;
    const execute = adapter.execute.bind(adapter);
    const holds = { underWay: 0, peak: 0 };
    adapter.execute = async (operation, options) => {
      if (operation.script.name !== "hold") return execute(operation, options);
      holds.peak = Math.max(holds.peak, ++holds.underWay);
      try {
        return await execute(operation, options);
      } finally {
        holds.underWay--;
      }
    };
    await clock.advance(4_500);
    expect(types(events)).toEqual(["degraded"]);
    expect(String((events[0] as { cause: unknown }).cause)).toMatch(
      /staleAfter/,
    );
    await clock.advance(30_000);
    expect(types(events)).toEqual(["degraded"]);
    expect(healthcheck.snapshot().health).toBe("degraded");
    // One pass at a time, and a bounded number of calls.
    expect(holds.peak).toBeLessThanOrEqual(32);
    // The heartbeat goes on while the leases are being extended.
    const [heartbeat] = redis.sets.get("limitful:members")?.values() ?? [];
    expect(redis.now - (heartbeat ?? 0)).toBeLessThanOrEqual(1_400);

    let isClosed = false;
    void synchronization.close().then(() => (isClosed = true));
    await clock.advance(60_000);
    expect(isClosed).toBe(true);
    const left = healthcheck.close();
    await clock.advance(1_000);
    (await left).orThrow();
    expect(clock.pendingTimers).toBe(0);
  });
});
