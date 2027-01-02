import type { SynchronizationScope } from "limitful";
import { beforeEach, describe, expect, it } from "vitest";
import { settle, VirtualClock } from "../../main/test/support/virtual-clock.js";
import {
  createRedisSynchronization,
  type RedisSynchronization,
} from "../src/index.js";
import {
  ask,
  giveBack,
  item,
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

const oneStart = (controllerId = "controller") =>
  throughput(slidingRule(1, 600_000), { controllerId });

const startProcess = () => {
  const adapter = redis.adapter();
  const synchronization = createRedisSynchronization({ adapter, clock });
  return { adapter, synchronization };
};

/** A process that has lost Redis, with one local start in each of `count` scopes. */
const startDuringOutage = async (count: number) => {
  const a = startProcess();
  const scopes = Array.from({ length: count }, (_, i) =>
    a.synchronization.scope(`t-${i}`),
  );
  // Joins, so that Redis knows the process before it is lost.
  await take(
    a.synchronization.scope("warm"),
    throughput(slidingRule(1_000, 600_000)),
  );
  a.adapter.isDown = true;
  await clock.advance(10_100);
  const claims = [];
  for (const scope of scopes) claims.push(await take(scope, oneStart()));
  return { ...a, scopes, claims };
};

/** How many of the scopes still grant the one start that was already made. */
const grantedAgain = async (count: number): Promise<number> => {
  const { synchronization } = startProcess();
  let granted = 0;
  for (let i = 0; i < count; i++) {
    const scope: SynchronizationScope = synchronization.scope(`t-${i}`);
    const decision = await ask(scope, oneStart("other"));
    if (decision.type === "granted") granted++;
  }
  (await synchronization.close()).orThrow();
  return granted;
};

/** Closes, and says how long that took on the clock of the test. */
const timeToClose = async (synchronization: RedisSynchronization) => {
  const startedAt = clock.now();
  const closing = synchronization.close();
  let took: number | undefined;
  void closing.then(() => {
    took = clock.now() - startedAt;
  });
  await clock.advance(60_000);
  return { result: await closing, took };
};

const records = () =>
  redis.calls.filter(({ args }) => args[0] === "record").length;

describe("close of RedisSynchronization after an outage", () => {
  // LC-007, RDS-015
  it("counts the starts of an outage before it closes", async () => {
    const a = await startDuringOutage(1);
    a.adapter.isDown = false;
    (await a.synchronization.close()).orThrow();
    expect(await grantedAgain(1)).toBe(0);
  });

  // LC-007, RDS-014, RDS-015
  it("counts them all when it closes while a recovery reconciles", async () => {
    const a = await startDuringOutage(100);
    redis.latency = 100;
    a.adapter.isDown = false;
    // The next retry of the heartbeat is at most 1 s away.
    await clock.advance(1_050);
    expect(records()).toBeGreaterThan(0);
    expect(records()).toBeLessThan(100);
    const { result } = await timeToClose(a.synchronization);
    result.orThrow();
    redis.latency = 0;
    expect(await grantedAgain(100)).toBe(0);
  });

  // LC-007
  it("sends the starts of a few scopes at a time", async () => {
    const a = await startDuringOutage(100);
    redis.latency = 100;
    a.adapter.isDown = false;
    const closing = a.synchronization.close();
    await settle();
    expect(records()).toBeLessThanOrEqual(32);
    await clock.advance(5_000);
    (await closing).orThrow();
    expect(records()).toBe(100);
  });

  // LC-007
  it("does not count a start that is given back while it closes", async () => {
    const a = await startDuringOutage(40);
    redis.latency = 100;
    a.adapter.isDown = false;
    const closing = a.synchronization.close();
    await settle();
    // One whose record is on its way, and one whose turn has not come.
    const early = giveBack(item(a.scopes, 0), item(a.claims, 0));
    const late = giveBack(item(a.scopes, 39), item(a.claims, 39));
    await clock.advance(5_000);
    (await closing).orThrow();
    await Promise.all([early, late]);
    redis.latency = 0;
    expect(await grantedAgain(40)).toBe(2);
  });

  // LC-007, RDS-010
  it.each(["is down", "does not answer"])(
    "ends in bounded time and reports it if Redis %s",
    async (failure) => {
      const a = await startDuringOutage(1_000);
      if (failure === "does not answer") {
        a.adapter.isDown = false;
        redis.losesAnswers = true;
      }
      const before = records();
      const { result, took } = await timeToClose(a.synchronization);
      expect(result).toMatchObject({
        ok: false,
        error: { type: "synchronization-close-failed" },
      });
      // The default `backendTimeout` is 500 ms.
      expect(took).toBeLessThanOrEqual(2_500);
      // It gives up, and does not try every scope.
      expect(records() - before).toBeLessThan(100);
      expect(clock.pendingTimers).toBe(0);
    },
  );
});
