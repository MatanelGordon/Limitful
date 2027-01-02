import type { SynchronizationEvent, SynchronizationScope } from "limitful";
import { beforeEach, describe, expect, it } from "vitest";
import { settle, VirtualClock } from "../../main/test/support/virtual-clock.js";
import {
  createRedisHealthcheck,
  createRedisSynchronization,
  type RedisSynchronizationOptions,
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

const startProcess = (options: Partial<RedisSynchronizationOptions> = {}) => {
  const adapter = redis.adapter();
  const synchronization = createRedisSynchronization({
    adapter,
    clock,
    ...options,
  });
  const events: SynchronizationEvent[] = [];
  synchronization.subscribe((event) => events.push(event));
  const signals = { count: 0 };
  const scope = synchronization.scope("vendor");
  scope.onChange(() => signals.count++);
  return { adapter, synchronization, scope, events, signals };
};

const oneStart = () => throughput(slidingRule(1, 60_000));

const claimsOf = (scope = "vendor") =>
  redis.sets.get(`limitful:claims-of:${scope}`)?.size ?? 0;

/** What the calls of one throughput operation said about each controller. */
const rulesOf = (operation: "touch" | "forget"): string[][] =>
  redis.calls
    .filter(({ args }) => args[0] === operation)
    .flatMap(({ args }) => {
      const size = operation === "touch" ? 3 : 1;
      const operands = args.slice(2);
      return Array.from({ length: operands.length / size }, (_, index) =>
        operands.slice(index * size, (index + 1) * size),
      );
    });

/** Two processes that know of each other. */
const startPair = async (
  options: Partial<RedisSynchronizationOptions> = {},
) => {
  const a = startProcess(options);
  const b = startProcess(options);
  for (const { scope } of [a, b]) {
    await giveBack(scope, await take(scope, concurrency(100)));
  }
  await clock.advance(10_000);
  expect(a.scope.snapshot().instances).toBe(2);
  expect(b.scope.snapshot().instances).toBe(2);
  redis.calls.length = 0;
  return [a, b] as const;
};

describe("RedisSynchronization while Redis is healthy", () => {
  it("declares every capability and its mode", () => {
    const { synchronization, scope } = startProcess();
    expect(synchronization.mode).toBe("accurate");
    expect(scope.mode).toBe("accurate");
    expect(scope.capabilities).toBe(synchronization.capabilities);
    expect([...scope.capabilities].sort()).toEqual([
      "atomic-concurrency-claim",
      "atomic-grouped-claim",
      "atomic-throughput-reservation",
      "authoritative-time",
      "configuration-epoch",
      "health-and-degradation",
      "idempotent-identities",
      "leases",
      "membership",
    ]);
  });

  // RDS-022, SP-029
  it("never grants more than the limit to all processes together", async () => {
    const [a, b] = await startPair();
    const held = await takeAll(a.scope, () => concurrency(5), 3);
    expect(await takeAll(b.scope, () => concurrency(5))).toHaveLength(2);
    expect(claimsOf()).toBe(5);
    expect(new Set(redis.names)).toEqual(new Set(["claim"]));
    await giveBack(a.scope, item(held, 0));
    expect(await takeAll(b.scope, () => concurrency(5))).toHaveLength(1);
  });

  // RDS-002, RDS-003, RDS-023, SP-006, SP-007
  it("counts a repeated claim once and ignores a repeated release", async () => {
    const [a, b] = await startPair();
    const request = concurrency(2);
    const claim = await take(a.scope, request);
    expect(await take(a.scope, request)).toBe(claim);
    await take(b.scope, concurrency(2));
    expect(claimsOf()).toBe(2);
    await giveBack(a.scope, claim);
    await take(b.scope, concurrency(2));
    await giveBack(a.scope, claim);
    await giveBack(b.scope, claim);
    expect(claimsOf()).toBe(2);
  });

  it("gives a repeated denied claim its original answer", async () => {
    const { scope } = startProcess();
    const claim = await take(scope, concurrency(1));
    const request = concurrency(1);
    const denied = await ask(scope, request);
    expect(denied).toEqual({
      type: "denied",
      retry: { type: "after", delay: 100 },
    });
    await giveBack(scope, claim);
    expect(await ask(scope, request)).toEqual(denied);
    expect((await ask(scope, concurrency(1))).type).toBe("granted");
  });

  // SP-009
  it("keeps scopes and prefixes apart", async () => {
    const a = startProcess();
    const other = startProcess({ keyPrefix: "other" });
    await take(a.scope, concurrency(1));
    await take(a.synchronization.scope("second"), concurrency(1));
    await take(other.scope, concurrency(1));
    expect((await ask(a.scope, concurrency(1))).type).toBe("denied");
  });

  it("treats equal scope names as one limit", async () => {
    const { synchronization, scope } = startProcess();
    await take(scope, concurrency(1));
    const same = synchronization.scope("vendor");
    expect((await ask(same, concurrency(1))).type).toBe("denied");
  });

  // RDS-026, RDS-017
  it("checks a group and the global limit in one call on keys with one tag", async () => {
    const [a, b] = await startPair();
    await takeAll(a.scope, () => grouped("free", 2, 3));
    expect(await takeAll(b.scope, () => grouped("free", 2, 3))).toEqual([]);
    expect(await takeAll(b.scope, () => grouped("paid", 2, 3))).toHaveLength(1);
    for (const { keys } of redis.calls) {
      expect(keys).toHaveLength(2);
      const tags = keys.map((key) => /\{(.*?)\}/.exec(key)?.[1]);
      expect(tags).toEqual(["limitful:vendor", "limitful:vendor"]);
    }
  });

  it("checks no global limit when there is none", async () => {
    const { scope } = startProcess();
    expect(await takeAll(scope, () => grouped("a", 2))).toHaveLength(2);
    expect(await takeAll(scope, () => grouped("b", 2))).toHaveLength(2);
  });

  it("cannot be confused by braces in a scope name", async () => {
    const { synchronization } = startProcess();
    await take(synchronization.scope("a}{b"), grouped("g", 1, 1));
    const { keys } = item(redis.calls, -1);
    expect(keys.map((key) => /\{(.*?)\}/.exec(key)?.[1])).toEqual([
      "limitful:a%7D%7Bb",
      "limitful:a%7D%7Bb",
    ]);
  });

  // SP-008
  it("reserves credits once per identity and refunds them once", async () => {
    const [a, b] = await startPair();
    const rule = slidingRule(3, 1_000);
    const request = throughput(rule, { cost: 2 });
    const claim = await take(a.scope, request);
    await take(a.scope, request);
    expect(await takeAll(b.scope, () => throughput(rule))).toHaveLength(1);
    expect(await ask(b.scope, throughput(rule))).toEqual({
      type: "denied",
      retry: { type: "after", delay: 1_000 },
    });
    await giveBack(a.scope, claim);
    await giveBack(a.scope, claim);
    expect(await takeAll(b.scope, () => throughput(rule))).toHaveLength(2);
  });

  it("names the whole wait, but asks again with every heartbeat", async () => {
    const { scope, signals } = startProcess();
    const rule = slidingRule(1, 3_600_000);
    await take(scope, throughput(rule));
    expect(await ask(scope, throughput(rule))).toEqual({
      type: "denied",
      retry: { type: "after", delay: 3_600_000 },
    });
    await clock.advance(10_000);
    expect(signals.count).toBe(1);
    await clock.advance(10_000);
    expect(signals.count).toBe(1);
  });

  // SP-012, SP-015
  it("keeps the newest rule of every open controller in force", async () => {
    const { scope } = startProcess();
    const strict = { controllerId: "a", epoch: 7 };
    await take(scope, throughput(slidingRule(1, 1_000), strict));
    await ask(scope, throughput(slidingRule(9, 1_000), { controllerId: "b" }));
    // A job that started to ask before the rule changed.
    await ask(
      scope,
      throughput(slidingRule(9, 1_000), { ...strict, epoch: 6 }),
    );
    await clock.advance(10_000);
    expect(rulesOf("touch")).toEqual([
      [
        expect.stringMatching(/\|a$/),
        "7",
        expect.stringMatching(/^sliding\|1\|/),
      ],
      [
        expect.stringMatching(/\|b$/),
        "1",
        expect.stringMatching(/^sliding\|9\|/),
      ],
    ]);
  });

  // SP-015
  it("tells Redis once that a rule is gone", async () => {
    const { scope, signals } = startProcess();
    const old = { controllerId: "a", epoch: 2 };
    await take(scope, throughput(slidingRule(1, 60_000), old));
    await ask(scope, throughput(slidingRule(9, 60_000), { controllerId: "b" }));
    scope.forgetRule("a");
    scope.forgetRule("a");
    await settle();
    expect(rulesOf("forget")).toEqual([[expect.stringMatching(/\|a$/)]]);
    expect(signals.count).toBe(1);

    // A claim that comes late does not bring the rule back.
    scope.forgetRule("never seen");
    for (const late of [
      old,
      { ...old, epoch: 3 },
      { ...old, controllerId: "never seen" },
    ]) {
      await ask(scope, throughput(slidingRule(1, 60_000), late));
      expect(redis.calls.at(-1)?.args[3]).toBe("0");
    }
    await clock.advance(10_000);
    expect(rulesOf("touch")).toHaveLength(1);
    expect(rulesOf("forget")).toHaveLength(1);
  });

  // SP-015: another connection may be faster
  it("tells Redis again if a claim was under way", async () => {
    const { scope } = startProcess();
    await take(scope, throughput(slidingRule(9, 60_000)));
    redis.latency = 20;
    const late = ask(scope, throughput(slidingRule(9, 60_000)));
    await settle();
    scope.forgetRule("controller");
    await clock.advance(20);
    await late;
    await clock.advance(20);
    expect(redis.calls.map(({ args }) => args[0]).slice(-3)).toEqual([
      "claim",
      "forget",
      "forget",
    ]);
    redis.latency = 0;
    redis.calls.length = 0;
    await clock.advance(20_000);
    expect(rulesOf("forget")).toEqual([]);
  });

  it("tells Redis after an outage that a rule is gone", async () => {
    const { events, scope } = startProcess();
    await take(scope, throughput(slidingRule(1, 60_000)));
    redis.isDown = true;
    scope.forgetRule("controller");
    await settle();
    expect(events.map(({ type }) => type)).toEqual(["degraded"]);
    redis.isDown = false;
    redis.calls.length = 0;
    await clock.advance(10_000);
    expect(events.map(({ type }) => type)).toEqual(["degraded", "recovered"]);
    expect(rulesOf("touch")).toEqual([]);
    expect(rulesOf("forget")).toEqual([
      [expect.stringMatching(/\|controller$/)],
    ]);
  });

  it("signals after a release if a claim was denied", async () => {
    const { scope, signals } = startProcess();
    const first = await take(scope, concurrency(2));
    const second = await take(scope, concurrency(2));
    await giveBack(scope, first);
    expect(signals.count).toBe(0);
    await take(scope, concurrency(2));
    await ask(scope, concurrency(2));
    await giveBack(scope, second);
    expect(signals.count).toBe(1);
  });

  // SP-016
  it("sends neither job IDs nor anything but the permission request", async () => {
    const { scope } = startProcess();
    const request = concurrency(1);
    await take(scope, request);
    expect(JSON.stringify(redis.calls.at(-1))).not.toContain(
      request.identity.jobId,
    );
  });

  // RDS-024, SP-022
  it("frees the claims of a dead process and keeps those of a live one", async () => {
    const [a, b] = await startPair();
    await takeAll(a.scope, () => concurrency(4), 2);
    await takeAll(b.scope, () => concurrency(4), 2);
    a.adapter.isDown = true;
    await clock.advance(44_999);
    expect((await ask(b.scope, concurrency(4))).type).toBe("denied");
    await clock.advance(10_000);
    expect(await takeAll(b.scope, () => concurrency(4))).toHaveLength(2);
    expect(b.events.map(({ type }) => type)).toEqual(["peer-evicted"]);
  });

  it("does not bring back a claim released while its lease was extended", async () => {
    const { scope } = startProcess();
    const claim = await take(scope, concurrency(1));
    redis.latency = 20;
    // The heartbeat and its lease calls are on their way.
    await clock.advance(10_025);
    const released = giveBack(scope, claim);
    await clock.advance(200);
    await released;
    expect(claimsOf()).toBe(0);
  });

  it("keeps a claim running when its process was evicted by mistake", async () => {
    const [a, b] = await startPair();
    await take(a.scope, concurrency(2));
    redis.sets.clear();
    await takeAll(b.scope, () => concurrency(2), 1);
    await clock.advance(10_000);
    expect(claimsOf()).toBe(2);
  });

  // RDS-014
  it("says so when Redis has lost its data, and brings it back at once", async () => {
    const [a] = await startPair();
    await takeAll(a.scope, () => concurrency(3));
    redis.sets.clear();
    await clock.advance(10_000);
    expect(a.events).toMatchObject([
      {
        type: "degraded",
        cause: { message: expect.stringMatching(/lost data/) },
      },
      { type: "recovered" },
    ]);
    expect(claimsOf()).toBe(3);
  });

  it("takes back a claim that was released before its answer came", async () => {
    const { scope } = startProcess();
    await giveBack(scope, await take(scope, concurrency(1)));
    redis.latency = 50;
    for (const next of [() => concurrency(1), oneStart, oneStart]) {
      const request = next();
      const pending = take(scope, request);
      await settle();
      await giveBack(scope, { request, coordinated: false });
      await clock.advance(200);
      await pending;
      expect(claimsOf()).toBe(0);
    }
  });

  it("removes a claim that was released while the answer about its lease got lost", async () => {
    const [a] = await startPair();
    const held = await take(a.scope, concurrency(2));
    redis.latency = 50;
    const { execute } = a.adapter;
    a.adapter.execute = async (operation, options) => {
      const reply = await execute(operation, options);
      if (operation.script.name === "hold") {
        // The release overtakes the lease, so Redis has the claim again.
        await new Promise<void>((resolve) => clock.setTimer(resolve, 200));
        redis.sets
          .get("limitful:claims-of:vendor")
          ?.set(operation.args[1] as string, Infinity);
        throw new Error("connection reset");
      }
      return reply;
    };
    await clock.advance(10_060);
    const released = giveBack(a.scope, held);
    await clock.advance(400);
    await released;
    a.adapter.execute = execute;
    await clock.advance(5_000);
    expect(a.scope.snapshot().health).toBe("healthy");
    expect(claimsOf()).toBe(0);
  });
});

describe("RedisSynchronization during an outage", () => {
  // RDS-010, RDS-011, SP-011, SP-018, SP-030
  it("continues on its share of the limit and says so", async () => {
    const [a, b] = await startPair();
    redis.isDown = true;
    const held = await takeAll(a.scope, () => concurrency(10));
    expect(held).toHaveLength(5);
    expect(held.every(({ coordinated }) => !coordinated)).toBe(true);
    expect(await takeAll(b.scope, () => concurrency(10))).toHaveLength(5);
    expect(a.scope.snapshot()).toEqual({
      type: "coordinated",
      mode: "accurate",
      health: "degraded",
      instances: 2,
    });
    expect(a.events).toEqual([
      expect.objectContaining({ type: "degraded", instances: 2 }),
    ]);
    // Only the first claim of each process waited for Redis.
    expect(redis.names.filter((name) => name === "claim")).toHaveLength(2);
  });

  // RDS-015
  it("counts what already runs against the local share", async () => {
    const [a] = await startPair();
    const held = await takeAll(a.scope, () => concurrency(10), 7);
    redis.isDown = true;
    expect(await takeAll(a.scope, () => concurrency(10))).toHaveLength(0);
    for (const claim of held.slice(0, 3)) await giveBack(a.scope, claim);
    expect(await takeAll(a.scope, () => concurrency(10))).toHaveLength(1);
  });

  it("signals local releases to jobs that wait for the share", async () => {
    const [a] = await startPair();
    redis.isDown = true;
    const held = await takeAll(a.scope, () => concurrency(4));
    expect((await ask(a.scope, concurrency(4))).type).toBe("denied");
    const before = a.signals.count;
    await giveBack(a.scope, item(held, 0));
    expect(a.signals.count).toBe(before + 1);
  });

  // SP-019
  it("divides a throughput limit and never copies all of it", async () => {
    const [a] = await startPair();
    redis.isDown = true;
    const rule = slidingRule(10, 1_000);
    expect(await takeAll(a.scope, () => throughput(rule))).toHaveLength(5);
    await clock.advance(1_000);
    expect(await takeAll(a.scope, () => throughput(rule))).toHaveLength(5);
  });

  // SP-021
  it.each([
    [undefined, 6],
    [2, 2],
    [50, 6],
  ])(
    "starts in an outage with a local limit of %s",
    async (share, expected) => {
      redis.isDown = true;
      const { scope } = startProcess({
        outage: { startupLocalShare: share },
      });
      expect(await takeAll(scope, () => concurrency(6))).toHaveLength(expected);
      expect(scope.snapshot().instances).toBeUndefined();
      redis.isDown = false;
      await clock.advance(1_000);
      expect(scope.snapshot()).toMatchObject({
        health: "healthy",
        instances: 1,
      });
    },
  );

  // RDS-014, SP-012, SP-030
  it("tells Redis what runs before the full limit is back", async () => {
    const [a, b] = await startPair();
    const before = await takeAll(a.scope, () => concurrency(6), 2);
    redis.isDown = true;
    await takeAll(a.scope, () => concurrency(6));
    await takeAll(b.scope, () => concurrency(6));
    await giveBack(a.scope, item(before, 0));
    expect(claimsOf()).toBe(2);
    redis.isDown = false;
    await clock.advance(1_000);
    expect(a.scope.snapshot().health).toBe("healthy");
    expect(claimsOf()).toBe(5);
    expect(await takeAll(b.scope, () => concurrency(6))).toHaveLength(1);
    expect(a.events.map(({ type }) => type)).toEqual(["degraded", "recovered"]);
  });

  it("holds new claims until the recovery has settled", async () => {
    const [a] = await startPair();
    redis.isDown = true;
    await takeAll(a.scope, () => concurrency(6));
    redis.isDown = false;
    redis.latency = 50;
    await clock.advance(1_060);
    redis.calls.length = 0;
    const pending = ask(a.scope, concurrency(6));
    await settle();
    expect(redis.names).not.toContain("claim");
    await clock.advance(1_000);
    expect(await pending).toMatchObject({ claim: { coordinated: true } });
  });

  // SP-032, SP-034
  it("holds a claim no longer than one call may take", async () => {
    const [a] = await startPair();
    redis.isDown = true;
    const held = await takeAll(a.scope, () => concurrency(10), 2);
    await giveBack(a.scope, item(held, 0));
    redis.isDown = false;
    // Every call of the recovery is slow, but not slow enough to count as down.
    redis.latency = 400;
    await clock.advance(1_401);
    expect(redis.names.at(-1)).toBe("release");
    const pending = ask(a.scope, concurrency(10));
    await clock.advance(500);
    expect(await pending).toMatchObject({ claim: { coordinated: false } });
    expect(a.scope.snapshot().health).toBe("degraded");
    redis.latency = 0;
    await clock.advance(2_000);
    // Redis learns about it as soon as it is back, and not with a heartbeat.
    expect(a.scope.snapshot().health).toBe("healthy");
    expect(claimsOf()).toBe(2);
  });

  it("never sends what started and ended without Redis", async () => {
    const { scope } = startProcess();
    const rule = slidingRule(100, 60_000);
    await take(scope, concurrency(2));
    redis.isDown = true;
    for (let round = 0; round < 50; round++) {
      await giveBack(scope, await take(scope, concurrency(2)));
      await giveBack(scope, await take(scope, throughput(rule)));
    }
    redis.calls.length = 0;
    redis.isDown = false;
    await clock.advance(1_000);
    expect(redis.names).toEqual(["heartbeat", "release", "hold"]);
    // Only the claim that found out was ever sent.
    expect(redis.calls[1]?.args).toHaveLength(1);
  });

  it("does not flood Redis with what is running", async () => {
    const { scope } = startProcess();
    redis.isDown = true;
    await takeAll(scope, () => concurrency(5_000), 5_000);
    redis.calls.length = 0;
    redis.isDown = false;
    redis.latency = 100;
    await clock.advance(1_150);
    expect(redis.names).toEqual(["heartbeat", "hold", "hold", "hold", "hold"]);
    await clock.advance(1_000);
    expect(claimsOf()).toBe(5_000);
    expect(scope.snapshot().health).toBe("healthy");
  });

  it("reports a listener that throws and tells the others", async () => {
    const errors: unknown[] = [];
    const { events, scope, signals } = startProcess({
      onListenerError: (error) => errors.push(error),
    });
    const failure = new Error("listener");
    scope.onChange(() => {
      throw failure;
    });
    const late = startProcess().scope;
    late.onChange(async () => {
      throw failure;
    });
    await take(scope, concurrency(9));
    redis.isDown = true;
    await clock.advance(10_000);
    expect(events.map(({ type }) => type)).toEqual(["degraded"]);
    expect(signals.count).toBe(1);
    expect(errors).toEqual([failure]);
  });

  it("stays degraded while a part of the recovery fails", async () => {
    const [a] = await startPair();
    const healthy = redis.adapter();
    a.adapter.isDown = true;
    await takeAll(a.scope, () => concurrency(6));
    const { execute } = healthy;
    a.adapter.execute = async (operation, options) => {
      if (operation.script.name === "hold") throw new Error("OOM");
      return execute(operation, options);
    };
    await clock.advance(5_000);
    expect(a.scope.snapshot().health).toBe("degraded");
    a.adapter.execute = execute;
    await clock.advance(1_000);
    expect(a.scope.snapshot().health).toBe("healthy");
  });

  // SP-034
  it("counts a claim once whose answer got lost", async () => {
    const [a] = await startPair();
    redis.losesAnswers = true;
    const asking = take(a.scope, concurrency(4));
    await clock.advance(500);
    const claim = await asking;
    expect(claim.coordinated).toBe(false);
    expect(claimsOf()).toBe(1);
    redis.losesAnswers = false;
    await clock.advance(1_000);
    expect(claimsOf()).toBe(1);
    await giveBack(a.scope, claim);
    expect(claimsOf()).toBe(0);
  });

  it("removes a claim whose answer got lost if the share denied it", async () => {
    const [a] = await startPair();
    await takeAll(a.scope, () => concurrency(4), 2);
    redis.losesAnswers = true;
    const asking = ask(a.scope, concurrency(4));
    await clock.advance(500);
    expect((await asking).type).toBe("denied");
    expect(claimsOf()).toBe(3);
    redis.losesAnswers = false;
    await clock.advance(1_000);
    expect(claimsOf()).toBe(2);
  });

  // SP-008, SP-034
  it("spends a reservation once whose answer got lost", async () => {
    const [a, b] = await startPair();
    const rule = slidingRule(4, 60_000);
    redis.losesAnswers = true;
    const asking = take(a.scope, throughput(rule));
    await clock.advance(500);
    expect((await asking).coordinated).toBe(false);
    redis.losesAnswers = false;
    await clock.advance(1_000);
    expect(await takeAll(b.scope, () => throughput(rule))).toHaveLength(3);
  });

  it("counts starts of the outage that still matter, and not returned ones", async () => {
    const [a, b] = await startPair();
    const rule = slidingRule(8, 60_000);
    redis.isDown = true;
    const claims = await takeAll(a.scope, () => throughput(rule));
    expect(claims).toHaveLength(4);
    await giveBack(a.scope, item(claims, 0));
    redis.isDown = false;
    await clock.advance(11_000);
    expect(b.scope.snapshot().health).toBe("healthy");
    expect(await takeAll(b.scope, () => throughput(rule))).toHaveLength(5);
  });

  it("does not count starts that are older than the rule remembers", async () => {
    const [a] = await startPair();
    const rule = slidingRule(8, 1_000);
    redis.isDown = true;
    await takeAll(a.scope, () => throughput(rule));
    await clock.advance(5_000);
    redis.calls.length = 0;
    redis.isDown = false;
    await clock.advance(1_000);
    expect(a.scope.snapshot().health).toBe("healthy");
    expect(redis.calls.map(({ args }) => args[0])).not.toContain("record");
  });
});

describe("closing RedisSynchronization", () => {
  // RDS-009, LC-007
  it("gives back its claims and leaves, and stops all timers", async () => {
    const a = startProcess();
    const b = startProcess();
    await takeAll(a.scope, () => concurrency(3), 2);
    await take(b.scope, concurrency(3));
    const first = a.synchronization.close();
    expect(a.synchronization.close()).toBe(first);
    (await first).orThrow();
    expect(claimsOf()).toBe(1);
    expect(redis.members()).toHaveLength(1);
    expect(a.synchronization.snapshot()).toMatchObject({
      state: "closed",
      health: "degraded",
    });
    (await b.synchronization.close()).orThrow();
    expect(clock.pendingTimers).toBe(0);
  });

  it("fails later claims with a typed error and tells waiting jobs", async () => {
    const { scope, signals, synchronization } = startProcess();
    await take(scope, concurrency(1));
    await ask(scope, concurrency(1));
    const before = signals.count;
    (await synchronization.close()).orThrow();
    expect(signals.count).toBeGreaterThan(before);
    const { signal } = new AbortController();
    expect(await scope.claim(concurrency(1), { signal })).toMatchObject({
      ok: false,
      error: { type: "synchronization-closed" },
    });
  });

  it("gives back a claim that is granted while it closes", async () => {
    const { scope, synchronization } = startProcess();
    await giveBack(scope, await take(scope, concurrency(1)));
    redis.latency = 50;
    const { signal } = new AbortController();
    const claiming = scope.claim(concurrency(1), { signal });
    await settle();
    const closing = synchronization.close();
    await clock.advance(1_000);
    (await closing).orThrow();
    expect((await claiming).ok).toBe(false);
    expect(claimsOf()).toBe(0);
  });

  it("gives back a task that ends while it closes", async () => {
    const { scope, synchronization } = startProcess();
    const claim = await take(scope, concurrency(1));
    redis.latency = 50;
    const closing = synchronization.close();
    const released = giveBack(scope, claim);
    await clock.advance(1_000);
    (await closing).orThrow();
    await released;
    expect(claimsOf()).toBe(0);
  });

  it("reports that Redis could not be told", async () => {
    const { scope, synchronization, adapter } = startProcess();
    await take(scope, concurrency(1));
    adapter.isDown = true;
    expect(await synchronization.close()).toMatchObject({
      ok: false,
      error: { type: "synchronization-close-failed" },
    });
    expect(clock.pendingTimers).toBe(0);
  });

  it("continues on the local share when only the healthcheck is closed", async () => {
    const healthcheck = createRedisHealthcheck({
      adapter: redis.adapter(),
      clock,
    });
    const scope = createRedisSynchronization({ healthcheck }).scope("vendor");
    await take(scope, concurrency(3));
    (await healthcheck.close()).orThrow();
    expect(scope.snapshot().health).toBe("degraded");
    expect(await takeAll(scope, () => concurrency(3))).toHaveLength(2);
  });
});

const createHealthcheck = () =>
  createRedisHealthcheck({ adapter: redis.adapter(), clock });

describe("options of RedisSynchronization", () => {
  it.each<[string, () => Record<string, unknown>]>([
    ["recheckEvery", () => ({ recheckEvery: 0 })],
    ["outage.startupLocalShare", () => ({ outage: { startupLocalShare: 0 } })],
    ["outage.membership", () => ({ outage: { membership: "live" } })],
    ["healthcheck", () => ({ healthcheck: {} })],
    [
      "staleAfter",
      () => ({ healthcheck: createHealthcheck(), staleAfter: ms(1) }),
    ],
    ["backendTimeout", () => ({ backendTimeout: -1 })],
    ["resampleEvery", () => ({ resampleEvery: ms(1) })],
  ])("rejects a wrong %s at creation", (name, options) => {
    expect(() =>
      createRedisSynchronization({
        adapter: redis.adapter(),
        ...options(),
      }),
    ).toThrow(name);
  });

  it("needs a name for every scope", () => {
    expect(() => startProcess().synchronization.scope("")).toThrow("scope");
  });

  it("forgets scopes that nobody uses", async () => {
    const { synchronization } = startProcess();
    const used: SynchronizationScope[] = [];
    for (let index = 0; index < 500; index++) {
      const scope = synchronization.scope(`tenant-${index}`);
      await giveBack(scope, await take(scope, concurrency(1)));
      used.push(scope);
    }
    await take(item(used, 0), concurrency(1));
    redis.calls.length = 0;
    await clock.advance(10_000);
    expect(redis.names).toEqual(["heartbeat", "hold"]);
  });
});
