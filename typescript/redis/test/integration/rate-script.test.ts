import {
  type ClaimDecision,
  createInMemorySynchronization,
  type Duration,
  type GrantedClaim,
  type SynchronizationClaim,
  type ThroughputRule,
} from "limitful";
import { describe, expect, it } from "vitest";
import { randomFrom } from "../../../main/test/support/random.js";
import { valueOf } from "../../../main/test/support/synchronization-conformance.js";
import { VirtualClock } from "../../../main/test/support/virtual-clock.js";
import { encodeRule } from "../../src/internal/rule-wire.js";
import { RATE } from "../../src/internal/scripts/rate.js";
import { item } from "../support/claims.js";
import { REDIS_URL, useRedis } from "../support/real-redis.js";

const ms = (value: number) => value as Duration;
const { signal } = new AbortController();

type ThroughputClaim = Extract<
  SynchronizationClaim,
  Readonly<{ type: "throughput" }>
>;

const LEASE = "45000";

const rulesKey = (prefix: string) => `{${prefix}}:rate:rules`;

const waitOf = (decision: ClaimDecision): number => {
  if (decision.type === "granted") return 0;
  const { retry } = decision;
  return retry.type === "after" ? Math.ceil(retry.delay - 1e-6) : -1;
};

/** That the script and the in-memory limit granted this many. */
const each = (count: number) => ({ script: count, memory: count });

describe.skipIf(REDIS_URL === undefined)("the throughput script", () => {
  const redis = useRedis();

  // The time travels in an extra key, so that Redis compiles the script once.
  const source = RATE.source.replace(
    "redis.call('TIME')",
    () => "{ string.match(KEYS[4], '(%d+):(%d+)$') }",
  );

  /** Runs the real script, with the server clock replaced by `clock`. */
  const scriptAt = (clock: VirtualClock, prefix: string) => {
    const keys = ["", ":log", ":rules"].map((end) => `{${prefix}}:rate${end}`);
    return async (operation: string, ...rest: (string | number)[]) => {
      const now = clock.now();
      const time = `{${prefix}}:${Math.floor(now / 1_000)}:${(now % 1_000) * 1_000}`;
      return (await redis.client.eval(source, {
        keys: [...keys, time],
        arguments: [operation, LEASE, ...rest.map(String)],
      })) as [number, number];
    };
  };

  const rules: Record<string, ThroughputRule> = {
    fixed: { limit: 5, per: ms(100), strategy: { type: "fixed-window" } },
    sliding: { limit: 5, per: ms(100), strategy: { type: "sliding-window" } },
    token: {
      limit: 5,
      per: ms(100),
      strategy: { type: "token-bucket", capacity: 7, initialTokens: 3 },
    },
    "smooth with spacing": {
      limit: 5,
      per: ms(100),
      strategy: { type: "sliding-window" },
      smooth: true,
      minimumStartSpacing: ms(25),
    },
    "smooth in fractions of a millisecond": {
      limit: 700,
      per: ms(1_000),
      strategy: { type: "token-bucket", capacity: 9 },
      smooth: true,
    },
    "smooth and faster than timers": {
      limit: 30,
      per: ms(10),
      strategy: { type: "sliding-window" },
      smooth: true,
    },
    "refill quota": {
      limit: 5,
      per: ms(100),
      strategy: { type: "fixed-window" },
      quota: {
        type: "refill",
        capacity: 8,
        initialCredits: 4,
        credits: 3,
        every: ms(130),
      },
    },
    "reset quota": {
      limit: 5,
      per: ms(100),
      strategy: { type: "token-bucket", capacity: 5 },
      quota: { type: "reset", capacity: 12, credits: 9, every: ms(270) },
    },
    "manual quota": {
      limit: 5,
      per: ms(100),
      strategy: { type: "sliding-window" },
      quota: { type: "manual", capacity: 60, initialCredits: 50 },
    },
  };
  const all = Object.entries(rules);

  type Controller = { id: string; rule: ThroughputRule; epoch: number };

  /** Applies the same random history to the script and to the in-memory limit. */
  const compare = async (
    seed: number,
    controllers: readonly Controller[],
    /** Changes a controller, and returns the ID of one that is gone. */
    change?: (step: number) => string | undefined,
    /** Older starts are not given back. */
    refundWithin = Infinity,
  ) => {
    const random = randomFrom(seed);
    const clock = new VirtualClock();
    const run = scriptAt(clock, redis.prefix());
    const model = createInMemorySynchronization({ clock }).scope("model");
    let granted: Readonly<{ claim: GrantedClaim; at: number }>[] = [];
    // Sent without waiting for each reply. Redis keeps their order.
    const replies: Promise<unknown>[] = [];
    const expectations: unknown[] = [];
    for (let step = 0; step < 120; step++) {
      const gone = change?.(step);
      if (gone !== undefined) {
        model.forgetRule(gone);
        replies.push(run("forget", gone));
        expectations.push(expect.anything());
      }
      granted = granted.filter(({ at }) => clock.now() - at < refundWithin);
      if (step >= controllers.length && random(8) === 0 && granted.length > 0) {
        const index = random(3) === 0 ? random(granted.length) : -1;
        const { claim } = item(granted.splice(index, 1), 0);
        const { cost, identity } = claim.request as ThroughputClaim;
        replies.push(run("refund", identity.reservation, cost));
        expectations.push(expect.anything());
        await model.release(claim, { signal });
      } else {
        // At first, each of them joins.
        const { epoch, id, rule } = controllers[
          step < controllers.length ? step : random(controllers.length)
        ] as Controller;
        // More than some rule allows at once is the subject of another test.
        const cost = 1 + random(3);
        const request: SynchronizationClaim = {
          type: "throughput",
          identity: { controllerId: id, jobId: "j", reservation: step },
          cost,
          rule,
          epoch,
        };
        const expected = valueOf(await model.claim(request, { signal }));
        const label = `seed ${seed}, step ${step}, cost ${cost}`;
        replies.push(
          run("claim", id, epoch, encodeRule(rule), step, cost).then(
            (reply) => [label, ...reply],
          ),
        );
        expectations.push([
          label,
          expected.type === "granted" ? 1 : 0,
          waitOf(expected),
        ]);
        if (expected.type === "granted") {
          granted.push({ claim: expected.claim, at: clock.now() });
        }
      }
      // In memory, starts of the same millisecond are not told apart. So none
      // of them is made in the one in which a rule begins.
      const atLeast =
        change === undefined && step >= controllers.length ? 0 : 1;
      clock.skip(atLeast + (random(3) === 0 ? random(90) : random(12)));
    }
    expect(await Promise.all(replies)).toEqual(expectations);
  };

  const fixed = rules["fixed"] as ThroughputRule;
  const sliding = rules["sliding"] as ThroughputRule;

  // SP-029, RDS-022
  it.each(all)("decides like the in-memory limit: %s", async (_, rule) => {
    for (const seed of [1, 2, 3]) {
      await compare(seed, [{ id: "a", rule, epoch: 1 }]);
    }
  });

  // SP-015, SP-029: a start needs the consent of every rule
  it("decides like the in-memory limit under two different rules", async () => {
    for (const [index, [, rule]] of all.entries()) {
      for (const [, other] of all.slice(index + 1)) {
        await compare(index + 1, [
          { id: "a", rule, epoch: 1 },
          { id: "b", rule: other, epoch: 1 },
          { id: "c", rule, epoch: 1 },
        ]);
      }
    }
  });

  // SP-015
  it.each([
    ["fixed-window", [100]],
    // Only this one knows the exact time of every start in memory too.
    ["sliding-window", [60, 100, 250]],
    ["token-bucket", [100]],
  ] as const)(
    "follows changing rules like the in-memory limit: %s",
    async (type, periods) => {
      const family = Object.values(rules).filter(
        ({ strategy }) => strategy.type === type,
      );
      for (const seed of [4, 5, 6, 7, 8, 9]) {
        const random = randomFrom(seed * 31);
        const controllers = ["a", "b", "c"].map((id) => ({
          id,
          rule: family[0] as ThroughputRule,
          epoch: 1,
        }));
        await compare(
          seed,
          controllers,
          (step) => {
            if (step % 9 !== 8) return undefined;
            const base = family[random(family.length)] as ThroughputRule;
            const changed = controllers[random(3)] as Controller;
            const per = ms(periods[random(periods.length)] as number);
            changed.rule = { ...base, per, limit: 3 + random(6) };
            changed.epoch++;
            if (random(3) > 0) return undefined;
            // Another controller takes the place of this one.
            const { id } = changed;
            changed.id = `${id}${step}`;
            return id;
            // A longer period makes the in-memory limit count a start again that
            // was given back after it had expired. The script does not.
          },
          periods.length > 1 ? Math.min(...periods) : undefined,
        );
      }
    },
  );

  // SP-015, SP-029: starts of long ago are kept merged, in memory and in Redis.
  // Those of earlier fixed windows are one start in memory at once.
  it.each([
    ["a sliding window becomes a bucket", "sliding-window", "a", 100, 100, 300],
    ["a fixed window becomes a bucket", "fixed-window", "a", 100, 100, 300],
    [
      "a sliding window becomes a slower bucket",
      "sliding-window",
      "a",
      50,
      20,
      300,
    ],
    ["a bucket joins a sliding window", "sliding-window", "b", 100, 100, 300],
    ["a bucket joins a fixed window", "fixed-window", "b", 100, 100, 300],
    ["a fixed window soon becomes a bucket", "fixed-window", "a", 100, 100, 5],
    ["a bucket soon joins a fixed window", "fixed-window", "b", 100, 100, 5],
    [
      "a sliding window soon becomes a slower bucket",
      "sliding-window",
      "a",
      50,
      20,
      5,
    ],
  ] as const)(
    "decides like the in-memory limit after steady traffic: %s",
    async (_, type, changing, limit, capacity, seconds) => {
      const random = randomFrom(11);
      const clock = new VirtualClock();
      const run = scriptAt(clock, redis.prefix());
      const model = createInMemorySynchronization({ clock }).scope("model");
      let claims = 0;
      const both = async (
        id: string,
        epoch: number,
        rule: ThroughputRule,
        cost: number,
      ) => {
        const reservation = claims++;
        const expected = valueOf(
          await model.claim(
            {
              type: "throughput",
              identity: { controllerId: id, jobId: "j", reservation },
              cost,
              rule,
              epoch,
            },
            { signal },
          ),
        );
        return {
          script: await run(
            "claim",
            id,
            epoch,
            encodeRule(rule),
            reservation,
            cost,
          ),
          memory: [expected.type === "granted" ? 1 : 0, waitOf(expected)],
        };
      };
      const before: ThroughputRule = {
        limit: 100,
        per: ms(1_000),
        strategy: { type },
      };
      // 300 are far more than either side keeps one by one.
      for (let second = 0; second < seconds; second++) {
        const { script, memory } = await both("a", 1, before, 100);
        expect([script, memory]).toEqual([
          [1, 0],
          [1, 0],
        ]);
        clock.skip(1_000);
      }
      const bucket: ThroughputRule = {
        limit,
        per: ms(1_000),
        strategy: { type: "token-bucket", capacity },
      };
      const epoch = changing === "a" ? 2 : 1;
      const first = await both(changing, epoch, bucket, 1);
      expect(first.memory).toEqual([0, Math.ceil(1_000 / limit)]);
      expect(first.script).toEqual(first.memory);
      // The controller that stays with the old rule goes on as well.
      for (let step = 0; step < 60; step++) {
        clock.skip(1 + random(120));
        const isOld = changing === "b" && random(2) === 0;
        const { script, memory } = await both(
          isOld ? "a" : changing,
          isOld ? 1 : epoch,
          isOld ? before : bucket,
          1 + random(30),
        );
        expect(script, `step ${step}`).toEqual(memory);
      }
    },
  );

  /** A rule of 100 starts per second with this strategy. */
  const hundredPerSecond = (
    type: ThroughputRule["strategy"]["type"],
  ): ThroughputRule => ({
    limit: 100,
    per: ms(1_000),
    strategy: type === "token-bucket" ? { type, capacity: 100 } : { type },
  });

  // SP-015, SP-029: a new bucket may begin with less than in memory, never more
  it.each([
    ["sliding windows", ["sliding-window"]],
    ["fixed, then sliding windows", ["fixed-window", "sliding-window"]],
    ["a bucket, then sliding windows", ["token-bucket", "sliding-window"]],
  ] as const)(
    "gives a new bucket no more than memory after light traffic: %s",
    async (_, types) => {
      const clock = new VirtualClock();
      const run = scriptAt(clock, redis.prefix());
      const model = createInMemorySynchronization({ clock }).scope("model");
      let reservation = 0;
      /** Whether the script and the in-memory limit grant, and their waits. */
      const both = async (
        epoch: number,
        rule: ThroughputRule,
        cost: number,
      ) => {
        reservation++;
        const identity = { controllerId: "a", jobId: "j", reservation };
        const request = { type: "throughput", cost, rule, epoch } as const;
        const decision = valueOf(
          await model.claim({ ...request, identity }, { signal }),
        );
        return {
          script: await run(
            "claim",
            "a",
            epoch,
            encodeRule(rule),
            reservation,
            cost,
          ),
          memory: [decision.type === "granted" ? 1 : 0, waitOf(decision)],
        };
      };
      for (const [index, type] of types.entries()) {
        for (let second = 0; second < 5; second++) {
          await both(index + 1, hundredPerSecond(type), 50);
          clock.skip(1_000);
        }
      }
      const bucket: ThroughputRule = {
        ...hundredPerSecond("token-bucket"),
        strategy: { type: "token-bucket", capacity: 80 },
      };
      const first = await both(types.length + 1, bucket, 1);
      expect(first.script[0]).toBeLessThanOrEqual(first.memory[0] ?? 0);
      expect(first.script[1]).toBeLessThanOrEqual(10);
      // One refill later, nothing of the earlier starts is left.
      clock.skip(800);
      const later = await both(types.length + 1, bucket, 80);
      expect([later.script, later.memory]).toEqual([
        [1, 0],
        [1, 0],
      ]);
    },
  );

  // SP-015, SP-029: a quota is spent, whoever comes and goes on the scope
  it.each([
    ["closes, and another joins", "forget"],
    ["has a rule without it for a while", "update"],
  ] as const)(
    "keeps what was spent of a quota when its controller %s",
    async (_, way) => {
      const clock = new VirtualClock();
      const prefix = redis.prefix();
      const run = scriptAt(clock, prefix);
      const model = createInMemorySynchronization({ clock }).scope("model");
      const online: ThroughputRule = { ...sliding, limit: 100 };
      const batch: ThroughputRule = {
        ...online,
        quota: {
          type: "reset",
          capacity: 10,
          credits: 10,
          every: ms(86_400_000),
        },
      };
      let reservation = 0;
      /** What both grant of `count` claims. */
      const grantedOf = async (
        count: number,
        id: string,
        epoch: number,
        rule: ThroughputRule,
      ) => {
        const granted = { script: 0, memory: 0 };
        for (let i = 0; i < count; i++) {
          reservation++;
          const [isGranted] = await run(
            "claim",
            id,
            epoch,
            encodeRule(rule),
            reservation,
            1,
          );
          granted.script += isGranted;
          const identity = { controllerId: id, jobId: "j", reservation };
          const request = { type: "throughput", cost: 1, rule, epoch } as const;
          const decision = valueOf(
            await model.claim({ ...request, identity }, { signal }),
          );
          granted.memory += decision.type === "granted" ? 1 : 0;
        }
        return granted;
      };
      const leave = async (): Promise<string> => {
        if (way === "update") {
          expect(await grantedOf(1, "batch", 2, online)).toEqual(each(1));
          return "batch";
        }
        model.forgetRule("batch");
        await run("forget", "batch");
        return "batch-2";
      };

      expect(await grantedOf(1, "online", 1, online)).toEqual(each(1));
      clock.skip(100);
      expect(await grantedOf(12, "batch", 1, batch)).toEqual(each(10));
      const next = await leave();
      clock.skip(2_000);
      // The state lasts until the quota is whole again.
      const ttl = await redis.client.pTTL(`{${prefix}}:rate`);
      expect(ttl).toBeGreaterThan(86_000_000);
      expect(ttl).toBeLessThanOrEqual(86_400_001);
      expect(await grantedOf(12, next, 3, batch)).toEqual(each(0));
      clock.skip(86_400_000);
      expect(await grantedOf(12, next, 3, batch)).toEqual(each(10));
    },
  );

  // SP-015: the same for a process that died, and then the quota is not kept
  it("keeps what was spent of a quota when its process dies", async () => {
    const clock = new VirtualClock();
    const prefix = redis.prefix();
    const run = scriptAt(clock, prefix);
    const online = encodeRule({ ...sliding, limit: 100 });
    const batch = encodeRule({
      ...sliding,
      limit: 100,
      quota: {
        type: "refill",
        capacity: 3,
        initialCredits: 3,
        credits: 1,
        every: ms(100_000),
      },
    });
    const keptQuotas = async () =>
      (await redis.client.hKeys(`{${prefix}}:rate`)).filter((field) =>
        field.startsWith("quota|"),
      );
    await run("claim", "online", 1, online, "0", 1);
    for (const id of ["1", "2", "3"]) {
      await run("claim", "dead", 1, batch, id, 1);
    }
    // Its lease ends while the other process goes on.
    for (let i = 0; i < 2; i++) {
      clock.skip(40_000);
      await run("touch", "online", 1, online);
    }
    expect(await keptQuotas()).toHaveLength(1);
    expect(await run("claim", "next", 1, batch, "4", 1)).toEqual([0, 20_000]);
    await run("forget", "next");
    // Once it is whole, there is nothing left to keep.
    clock.skip(300_000);
    await run("touch", "online", 1, online);
    expect(await keptQuotas()).toEqual([]);
  });

  // A time in microseconds overflows, and no number made of it decides anything
  it.each([
    ["fixed window", { ...fixed, per: ms(1e306) }],
    ["sliding window", { ...sliding, per: ms(1e306) }],
    [
      "token bucket",
      {
        limit: 5,
        per: ms(Number.MAX_VALUE),
        strategy: { type: "token-bucket", capacity: 5 },
      },
    ],
    ["spacing", { ...sliding, minimumStartSpacing: ms(1e306) }],
    [
      "refill quota",
      {
        ...sliding,
        quota: {
          type: "refill",
          capacity: 5,
          initialCredits: 5,
          credits: 5,
          every: ms(1e306),
        },
      },
    ],
  ] as const satisfies [string, ThroughputRule][])(
    "stays closed with a duration too long to count: %s",
    async (name, rule) => {
      // A real server time. At time 0, the script would be before its first start.
      const clock = new VirtualClock(1_800_000_000_000);
      const run = scriptAt(clock, redis.prefix());
      const wire = encodeRule(rule);
      const burst = name === "spacing" ? 1 : 5;
      for (let i = 0; i < burst; i++) {
        expect(await run("claim", "a", 1, wire, i, 1)).toEqual([1, 0]);
      }
      // A year later.
      clock.skip(31_536_000_000);
      const [granted, wait] = await run("claim", "a", 1, wire, "next", 1);
      expect(granted).toBe(0);
      expect(wait).toBeGreaterThan(31_536_000_000);
      expect(Number.isSafeInteger(wait)).toBe(true);
    },
  );

  const bucket: ThroughputRule = {
    limit: 10,
    per: ms(1_000),
    strategy: { type: "token-bucket", capacity: 10 },
  };
  const tenPer = (
    type: "fixed-window" | "sliding-window",
    per: number,
  ): ThroughputRule => ({ limit: 10, per: ms(per), strategy: { type } });

  /** A new ID each time, because a repeated claim is granted at no cost. */
  let claims = 0;

  /** Claims single credits under one rule until the script denies. */
  const claimAll = async (
    run: ReturnType<typeof scriptAt>,
    epoch: number,
    rule: ThroughputRule,
  ): Promise<number> => {
    for (let granted = 0; ; granted++) {
      const id = `${claims++}`;
      const [isGranted] = await run(
        "claim",
        "a",
        epoch,
        encodeRule(rule),
        id,
        1,
      );
      if (isGranted !== 1) return granted;
    }
  };

  // INV-4 for time
  it.each([
    [
      "sliding",
      tenPer("sliding-window", 100),
      150,
      tenPer("sliding-window", 1_000),
    ],
    ["fixed", tenPer("fixed-window", 100), 150, tenPer("fixed-window", 1_000)],
    [
      "sliding to fixed",
      tenPer("sliding-window", 100),
      150,
      tenPer("fixed-window", 1_000),
    ],
    [
      "fixed to sliding",
      tenPer("fixed-window", 300),
      350,
      tenPer("sliding-window", 1_000),
    ],
    ["bucket to sliding", bucket, 500, tenPer("sliding-window", 1_000)],
    ["bucket to fixed", bucket, 500, tenPer("fixed-window", 1_000)],
    // Longer than the script keeps the exact time of a start.
    [
      "sliding, much later",
      tenPer("sliding-window", 100),
      30_000,
      tenPer("sliding-window", 60_000),
    ],
  ] as const)(
    "counts starts again that no longer counted: %s",
    async (_, before, wait, after) => {
      const clock = new VirtualClock();
      const run = scriptAt(clock, redis.prefix());
      expect(await claimAll(run, 1, before)).toBe(10);
      clock.skip(wait);
      await run("touch", "a", 1, encodeRule(before));
      expect(await claimAll(run, 2, after)).toBe(0);
      clock.skip(after.per);
      expect(await claimAll(run, 2, after)).toBe(10);
    },
  );

  it("does not count starts longer than a longer period", async () => {
    const clock = new VirtualClock();
    const run = scriptAt(clock, redis.prefix());
    const perSecond = tenPer("sliding-window", 1_000);
    for (let turn = 0; turn < 20; turn++) {
      if (turn > 0) clock.skip(20_000);
      expect(await claimAll(run, 1, perSecond)).toBe(10);
    }
    clock.skip(11_000);
    await run("touch", "a", 1, encodeRule(perSecond));
    // Of the last minute, 30 starts are left: 51, 31 and 11 seconds ago.
    const perMinute = {
      limit: 100,
      per: ms(60_000),
      strategy: { type: "sliding-window" },
    } as const;
    // No more than before the change at once.
    expect(await claimAll(run, 2, perMinute)).toBe(10);
  });

  it("remembers starts through changes in between", async () => {
    const clock = new VirtualClock();
    const run = scriptAt(clock, redis.prefix());
    expect(await claimAll(run, 1, tenPer("sliding-window", 100))).toBe(10);
    clock.skip(150);
    for (const [index, rule] of [
      bucket,
      tenPer("fixed-window", 100),
      tenPer("sliding-window", 100),
    ].entries()) {
      await run("touch", "a", 2 + index, encodeRule(rule));
    }
    expect(await claimAll(run, 9, tenPer("sliding-window", 1_000))).toBe(0);
    clock.skip(1_000);
    expect(await claimAll(run, 9, tenPer("sliding-window", 1_000))).toBe(10);
  });

  // SP-029, RDS-022: a failover to a server whose clock is behind
  it.each([
    ["a little", 30_000],
    ["more than a lease", 60_000],
  ])(
    "grants nothing twice when the server clock steps back %s",
    async (_, step) => {
      const clock = new VirtualClock(10_000_000);
      const prefix = redis.prefix();
      const run = scriptAt(clock, prefix);
      const rule: ThroughputRule = {
        ...tenPer("sliding-window", 100),
        quota: {
          type: "reset",
          capacity: 15,
          credits: 15,
          every: ms(86_400_000),
        },
      };
      expect(await claimAll(run, 1, rule)).toBe(10);
      const behind = new VirtualClock(10_000_000 - step);
      const after = scriptAt(behind, prefix);
      expect(await claimAll(after, 1, rule)).toBe(0);
      // A step within a lease is waited for. After a longer one, time goes on.
      behind.skip(step > 45_000 ? 100 : step + 100);
      expect(await claimAll(after, 1, rule)).toBe(5);
      behind.skip(100);
      expect(await claimAll(after, 1, rule)).toBe(0);
    },
  );

  it("gives a start back only to the quota that it was taken from", async () => {
    // The time stands still while a server clock that stepped back catches up.
    const clock = new VirtualClock();
    const run = scriptAt(clock, redis.prefix());
    const plain = encodeRule(fixed);
    const quota = {
      type: "manual",
      capacity: 9,
      initialCredits: 2,
    } as const;
    const limited = encodeRule({ ...fixed, quota });
    expect(await run("claim", "a", 1, plain, "1", 2)).toEqual([1, 0]);
    await run("touch", "a", 2, limited);
    await run("refund", "1", 2);
    clock.skip(100);
    expect(await run("claim", "a", 2, limited, "2", 2)).toEqual([1, 0]);
    expect(await run("claim", "a", 2, limited, "3", 1)).toEqual([0, -1]);
  });

  const smooth = (limit: number, per: number): ThroughputRule => ({
    limit,
    per: ms(per),
    strategy: { type: "token-bucket", capacity: 100 },
    smooth: true,
  });

  // TC-009: timers fire at whole milliseconds, ideal times lie in between
  it.each([300, 700, 1_500])("paces %d starts per second", async (limit) => {
    const clock = new VirtualClock();
    const run = scriptAt(clock, redis.prefix());
    const wire = encodeRule(smooth(limit, 1_000));
    const end = clock.now() + 500;
    let starts = 0;
    while (clock.now() < end) {
      const [granted, wait] = await run("claim", "a", 1, wire, starts, 1);
      starts += granted;
      if (granted === 0) clock.skip(Math.max(1, wait));
    }
    expect(starts).toBeGreaterThanOrEqual(limit / 2 - 2);
    // One more at the very start, and what one timer step allows.
    expect(starts).toBeLessThanOrEqual(limit / 2 + limit / 1_000 + 1);
  });

  // TC-009
  it("catches up less than one millisecond", async () => {
    const clock = new VirtualClock();
    const run = scriptAt(clock, redis.prefix());
    const wire = encodeRule(smooth(100, 1_000));
    let id = 0;
    const claim = () => run("claim", "a", 1, wire, id++, 1);
    expect(await claim()).toEqual([1, 0]);
    clock.skip(10.75);
    expect(await claim()).toEqual([1, 0]);
    clock.skip(9);
    expect(await claim()).toEqual([0, 1]);
    clock.skip(0.25);
    expect(await claim()).toEqual([1, 0]);
    // Two milliseconds late, so the next one is due ten after this one.
    clock.skip(12);
    expect(await claim()).toEqual([1, 0]);
    clock.skip(9);
    expect(await claim()).toEqual([0, 1]);
    clock.skip(1);
    expect(await claim()).toEqual([1, 0]);
  });

  // INV-4 for time, with every start ever made on record
  it("never exceeds a sliding window that changes lead to", async () => {
    for (let seed = 1; seed <= 20; seed++) {
      const random = randomFrom(seed);
      const clock = new VirtualClock();
      const run = scriptAt(clock, redis.prefix());
      const starts: number[] = [];
      let rule = tenPer("sliding-window", 1_000);
      for (let epoch = 1; epoch <= 40; epoch++) {
        for (let turn = random(4); turn >= 0; turn--) {
          for (let left = random(4); left > 0; left--) {
            const id = `${epoch}/${turn}/${left}`;
            const [isGranted] = await run(
              "claim",
              "a",
              epoch,
              encodeRule(rule),
              id,
              1,
            );
            if (isGranted !== 1) continue;
            const now = clock.now();
            starts.push(now);
            if (rule.strategy.type !== "sliding-window") continue;
            const inWindow = starts.filter((at) => at > now - rule.per);
            expect(inWindow.length, `seed ${seed}`).toBeLessThanOrEqual(
              rule.limit,
            );
          }
          clock.skip(random(5) === 0 ? random(15_000) : random(250));
        }
        const per = [100, 400, 1_000, 30_000][random(4)] as number;
        const next = [
          tenPer("sliding-window", per),
          tenPer("sliding-window", per),
          tenPer("fixed-window", per),
          { ...bucket, per: ms(per) },
        ][random(4)] as ThroughputRule;
        rule = { ...next, limit: 3 + random(6) };
      }
    }
  });

  // SP-015: a heartbeat can reach a Redis that has lost its data before a claim
  it("ignores a rule that was replaced before the first start", async () => {
    const clock = new VirtualClock();
    const run = scriptAt(clock, redis.prefix());
    await run("touch", "a", 1, encodeRule({ ...sliding, limit: 1 }));
    expect(await claimAll(run, 2, sliding)).toBe(5);
  });

  // SP-015
  it("forgets the rule of a dead controller when its lease ends", async () => {
    const clock = new VirtualClock();
    const run = scriptAt(clock, redis.prefix());
    const strict = encodeRule({ ...sliding, limit: 1 });
    const loose = encodeRule(sliding);
    expect(await run("claim", "dead", 9, strict, "1", 1)).toEqual([1, 0]);
    expect(await run("claim", "live", 1, loose, "2", 1)).toEqual([0, 100]);
    clock.skip(40_000);
    await run("touch", "live", 1, loose);
    expect(await run("claim", "live", 1, loose, "3", 1)).toEqual([1, 0]);
    expect(await run("claim", "live", 1, loose, "4", 1)).toEqual([0, 100]);
    clock.skip(20_000);
    await run("touch", "live", 1, loose);
    clock.skip(100);
    expect(await run("claim", "live", 1, loose, "5", 5)).toEqual([1, 0]);
  });

  // Groups come and go, each with an ID of its own.
  it("keeps no rule of controllers that are gone", async () => {
    const clock = new VirtualClock();
    const prefix = redis.prefix();
    const run = scriptAt(clock, prefix);
    const loose = encodeRule(sliding);
    const many = Array.from({ length: 300 }, (_, index) => `group/${index}`);
    await Promise.all(many.map((id) => run("claim", id, 1, loose, id, 1)));
    await run("forget", ...many.slice(0, 200));
    expect(await redis.client.hLen(rulesKey(prefix))).toBe(100);
    // The process of the others has crashed.
    clock.skip(60_000);
    await run("claim", "live", 1, loose, "last", 1);
    expect(await redis.client.hKeys(rulesKey(prefix))).toEqual(["live"]);
  });

  it("does not return to an older rule for a call that was overtaken", async () => {
    const clock = new VirtualClock();
    const run = scriptAt(clock, redis.prefix());
    const strict = encodeRule({ ...sliding, limit: 1 });
    await run("claim", "a", 2, strict, "1", 1);
    await run("claim", "b", 1, encodeRule(sliding), "2", 1);
    await run("claim", "a", 1, encodeRule(sliding), "2", 1);
    clock.skip(100);
    expect(await run("claim", "b", 1, encodeRule(sliding), "3", 1)).toEqual([
      1, 0,
    ]);
    expect(await run("claim", "b", 1, encodeRule(sliding), "4", 1)).toEqual([
      0, 100,
    ]);
  });

  it("starts a job that costs more than another rule allows at once", async () => {
    const quota = {
      type: "refill",
      capacity: 2,
      initialCredits: 2,
      credits: 1,
      every: ms(100),
    } as const;
    for (const rule of [
      { ...sliding, limit: 2 },
      { ...fixed, limit: 2 },
      { ...sliding, limit: 2, strategy: { type: "token-bucket", capacity: 2 } },
      { ...sliding, quota },
    ] satisfies ThroughputRule[]) {
      const clock = new VirtualClock();
      const run = scriptAt(clock, redis.prefix());
      await run("claim", "a", 1, encodeRule(rule), "1", 1);
      const claim = async (id: string) =>
        run("claim", "b", 1, encodeRule({ ...sliding, limit: 9 }), id, 6);
      const [, wait] = await claim("2");
      expect(wait).toBeGreaterThan(0);
      clock.skip(wait);
      expect(await claim("3")).toEqual([1, 0]);
      // It is paid for with time: six credits at the speed of the rule.
      const [, pause] = await run("claim", "a", 1, encodeRule(rule), "4", 1);
      expect(pause).toBeGreaterThanOrEqual(6 * 50);
    }
  });
});
