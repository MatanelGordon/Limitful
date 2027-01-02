import { describe, expect, it } from "vitest";
import {
  milliseconds,
  type Quota,
  type ThroughputStrategy,
} from "../src/index.js";
import { ThroughputMeter } from "../src/internal/throughput/meter.js";
import { SpendRate } from "../src/internal/throughput/spend-rate.js";
import { randomFrom } from "./support/random.js";

const meterOf = (strategy: ThroughputStrategy, limit = 2) =>
  new ThroughputMeter({ limit, per: milliseconds(1_000), strategy }, 0);

const quotaOf = (capacity: number): Quota => ({
  type: "reset",
  capacity,
  credits: capacity,
  every: milliseconds(1_000),
});

/** The clock reading of a real process, where doubles are coarse. */
const EPOCH = 1_800_000_000_000;

describe("refunding a start that did not happen", () => {
  it("gives back that start, not the newest one", () => {
    const meter = meterOf({ type: "sliding-window" });
    meter.spend(1, 0);
    meter.spend(1, 500);
    meter.refund(1, 0);
    expect(meter.available(999)).toBe(1);
    meter.spend(1, 1_000);
    expect(meter.eligibleAt(1, 1_000)).toBe(1_500);
  });

  it("gives back all of it if an update came between two at the same time", () => {
    const old = meterOf({ type: "sliding-window" }, 3);
    old.spend(2, 0);
    // What the higher limit adds is held back, in between the two starts.
    const meter = old.replaceRule({ ...old.rule, limit: 8 }, 0);
    meter.spend(1, 0);
    meter.refund(2, 0);
    expect(meter.available(0)).toBe(2);
    expect(meter.available(999)).toBe(2);
    expect(meter.available(1_000)).toBe(8);
  });

  it.each<ThroughputStrategy>([
    { type: "sliding-window" },
    { type: "fixed-window" },
    { type: "token-bucket", capacity: 2 },
  ])("gives back nothing that has expired: $type", (strategy) => {
    const meter = meterOf(strategy);
    meter.spend(2, 0);
    meter.spend(2, 1_500);
    const before = meter.available(1_500);
    meter.refund(2, 0);
    expect(meter.available(1_500)).toBe(before);
  });

  it("restores a fresh start completely", () => {
    for (const strategy of [
      { type: "sliding-window" },
      { type: "fixed-window" },
      { type: "token-bucket", capacity: 2 },
    ] as const) {
      const meter = meterOf(strategy);
      meter.spend(1, 10);
      meter.spend(1, 10);
      meter.refund(1, 10);
      expect(meter.available(10)).toBe(1);
    }
  });
});

describe("a copy to try starts on", () => {
  it.each<ThroughputStrategy>([
    { type: "sliding-window" },
    { type: "fixed-window" },
    { type: "token-bucket", capacity: 3 },
  ])("is independent and agrees with the original: $type", (strategy) => {
    const meter = meterOf(strategy, 3);
    meter.spend(1, 0);
    meter.spend(1, 300);
    const copy = meter.clone(300);
    const twin = meterOf(strategy, 3);
    twin.spend(1, 0);
    twin.spend(1, 300);
    for (const at of [300, 1_000, 1_300, 2_300]) {
      expect(copy.eligibleAt(1, at)).toBe(twin.eligibleAt(1, at));
      copy.spend(1, at);
      twin.spend(1, at);
      expect(copy.available(at)).toBe(twin.available(at));
    }
    expect(meter.available(300)).toBe(1);
  });
});

it("tells held credits from spent ones at any time", () => {
  const meter = meterOf({ type: "sliding-window" }, 2);
  meter.spend(2, 0);
  const next = meter.replaceRule({ ...meter.rule, limit: 4 }, 400);
  expect(next.available(400)).toBe(0);
  expect(next.available(1_000)).toBe(2);
  next.spend(2, 1_000);
  const last = next.replaceRule({ ...next.rule, limit: 6 }, 1_200);
  // Two that are held since 400, two that were spent at 1000 and two new ones.
  expect([1_200, 1_400, 2_000, 2_200].map((at) => last.available(at))).toEqual([
    0, 2, 4, 6,
  ]);
});

describe("refunding when the allowance was full in between", () => {
  const bucket = { type: "token-bucket", capacity: 2 } as const;

  it("keeps tokens lost that would have overflowed", () => {
    const meter = meterOf(bucket);
    meter.spend(1, 0);
    meter.spend(1, 400);
    meter.spend(1, 600);
    meter.refund(1, 0);
    // Without the first start: full at 400, and two starts since then.
    expect(meter.eligibleAt(1, 600)).toBe(900);
  });

  it("keeps quota credits lost that would have overflowed", () => {
    const quota: Quota = {
      type: "refill",
      capacity: 2,
      initialCredits: 2,
      credits: 1,
      every: milliseconds(1_000),
    };
    const meter = new ThroughputMeter(
      { limit: 9, per: milliseconds(1), strategy: bucket, quota },
      0,
    );
    meter.spend(1, 0);
    meter.spend(1, 1_100);
    meter.refund(1, 0);
    expect(meter.quota?.balance(1_100)).toBe(1);
  });

  it("gives nothing back for a start that is confirmed", () => {
    const meter = meterOf(bucket);
    meter.spend(1, 0);
    meter.spend(1, 1);
    meter.confirm(1, 0);
    meter.refund(1, 0);
    expect(meter.available(1)).toBe(0);
    meter.refund(1, 1);
    expect(meter.available(1)).toBe(1);
  });

  it("keeps the starts that an unchanged rule still has to refund", () => {
    const quota: Quota = {
      type: "manual",
      capacity: 5,
      initialCredits: 5,
    };
    const rule = {
      limit: 2,
      per: milliseconds(1_000),
      strategy: bucket,
      quota,
    };
    const old = new ThroughputMeter(rule, 0);
    old.spend(2, 0);
    const meter = old.replaceRule({ ...rule, quota: { ...quota } }, 10);
    meter.refund(2, 0);
    expect(meter.available(10)).toBe(2);
    expect(meter.quota?.balance(10)).toBe(5);
  });

  it("gives back no start of the old bucket as one of the new bucket", () => {
    const old = meterOf({ type: "token-bucket", capacity: 9 });
    old.spend(1, 0);
    // The eight that are left do not fit, so the first start cost it nothing.
    const meter = old.replaceRule({ ...old.rule, strategy: bucket }, 0);
    meter.spend(2, 0);
    meter.refund(1, 0);
    expect(meter.available(0)).toBe(0);
    meter.spend(1, 500);
    meter.refund(1, 500);
    expect(meter.available(500)).toBe(1);
  });

  it("gives a smaller quota back no credits that it did not take", () => {
    const rule = { limit: 99, per: milliseconds(1_000), strategy: bucket };
    const old = new ThroughputMeter(
      { ...rule, strategy: { ...bucket, capacity: 50 }, quota: quotaOf(10) },
      0,
    );
    old.spend(3, 0);
    // Seven are left, and the new quota holds five. So the three cost it nothing.
    const meter = old.replaceRule({ ...old.rule, quota: quotaOf(5) }, 0);
    meter.spend(4, 0);
    meter.refund(3, 0);
    expect(meter.quota?.balance(0)).toBe(1);
    // Its own later starts can be refunded as before.
    meter.spend(1, 10);
    meter.refund(1, 10);
    expect(meter.quota?.balance(10)).toBe(1);
  });

  it("gives a first quota back no credits that it did not take", () => {
    const old = meterOf(bucket, 99);
    old.spend(1, 0);
    const meter = old.replaceRule({ ...old.rule, quota: quotaOf(5) }, 0);
    meter.spend(4, 0);
    meter.refund(1, 0);
    expect(meter.quota?.balance(0)).toBe(1);
  });

  // Both rules stay in force in a scope, and share the same starts.
  it("gives a branch back nothing that only the original has taken", () => {
    const old = new ThroughputMeter(
      {
        limit: 1,
        per: milliseconds(1_000),
        strategy: { type: "token-bucket", capacity: 9 },
        quota: quotaOf(9),
      },
      0,
    );
    old.spend(3, 0);
    const spacing = { minimumStartSpacing: milliseconds(1) };
    const branch = old.branch({ ...old.rule, ...spacing }, 0);
    branch.spend(2, 0);
    branch.refund(3, 0);
    expect(branch.available(0)).toBe(4);
    expect(branch.quota?.balance(0)).toBe(4);
  });

  it("does not count a start that never was after a change to a window", () => {
    const old = meterOf(bucket);
    old.spend(1, 0);
    old.spend(1, 100);
    old.refund(1, 100);
    const meter = old.replaceRule(
      { ...old.rule, limit: 3, strategy: { type: "sliding-window" } },
      1_000,
    );
    // The one start that happened counts, at the time of the last one known.
    expect(meter.available(1_099)).toBe(2);
    expect(meter.available(1_100)).toBe(3);
  });

  // A model that forgets refunded starts and plays the rest from the beginning
  it.each<[string, ThroughputStrategy, Quota?]>([
    ["sliding window", { type: "sliding-window" }],
    ["fixed window", { type: "fixed-window" }],
    ["token bucket", { type: "token-bucket", capacity: 5 }],
    [
      "refilling quota",
      { type: "token-bucket", capacity: 5 },
      {
        type: "refill",
        capacity: 4,
        initialCredits: 2,
        credits: 1,
        every: milliseconds(150),
      },
    ],
    [
      "resetting quota",
      { type: "token-bucket", capacity: 5 },
      {
        type: "reset",
        capacity: 4,
        credits: 3,
        every: milliseconds(700),
      },
    ],
  ])("acts as if the start never was: %s", (_, strategy, quota) => {
    const rule = { limit: 4, per: milliseconds(1_000), strategy, quota };
    for (let seed = 1; seed <= 300; seed++) {
      const random = randomFrom(seed);
      const meter = new ThroughputMeter(rule, 0);
      let spends: { at: number; cost: number; isOpen: boolean }[] = [];
      let now = 0;
      for (let step = 0; step < 40; step++) {
        now += random(4) === 0 ? random(900) : random(120);
        const model = new ThroughputMeter(rule, 0);
        for (const { at, cost } of spends) model.spend(cost, at);
        for (const cost of [1, 2, 3]) {
          const expected = Math.max(now, model.eligibleAt(cost, now));
          const actual = Math.max(now, meter.eligibleAt(cost, now));
          expect(actual, `seed ${seed}, step ${step}`).toBeCloseTo(expected, 5);
        }
        const open = spends.filter((it) => it.isOpen);
        const one = open[random(Math.max(1, open.length))];
        const action = random(4);
        const cost = 1 + random(2);
        if (one !== undefined && action === 0) {
          meter.refund(one.cost, one.at);
          spends = spends.filter((it) => it !== one);
        } else if (one !== undefined && action === 1) {
          meter.confirm(one.cost, one.at);
          one.isOpen = false;
        } else if (meter.eligibleAt(cost, now) <= now) {
          meter.spend(cost, now);
          spends.push({ at: now, cost, isOpen: true });
        }
      }
    }
  });

  it("remembers a bounded number of starts", () => {
    const meter = meterOf({ type: "token-bucket", capacity: 5_000 }, 1);
    for (let at = 0; at < 3_000; at++) meter.spend(1, at);
    meter.refund(1, 0);
    expect(meter.available(3_000)).toBe(2_003);
    meter.refund(1, 2_999);
    expect(meter.available(3_000)).toBe(2_004);
  });
});

const smooth = (limit: number) =>
  new ThroughputMeter(
    {
      limit,
      per: milliseconds(1_000),
      strategy: { type: "token-bucket", capacity: 100 },
      smooth: true,
    },
    0,
  );

describe("smooth pacing of a meter", () => {
  it("goes into no debt for starts that were decided elsewhere", () => {
    const meter = smooth(10);
    for (let turn = 0; turn < 5; turn++) meter.spend(1, 20);
    expect(meter.eligibleAt(1, 20)).toBe(120);
  });

  it("counts the distance to the last start by the limit as it is now", () => {
    const meter = smooth(10);
    meter.spend(2, 0);
    meter.setLimit(100, 10);
    expect(meter.eligibleAt(1, 10)).toBe(20);
    meter.setLimit(1, 15);
    expect(meter.eligibleAt(1, 15)).toBe(2_000);
  });

  it.each([10, 700, 10_000])(
    "is fresh once a new meter of %d per second allows no more",
    (limit) => {
      const meter = smooth(limit);
      meter.spend(1, 0);
      const freshAt = meter.freshAt(0);
      const fresh = smooth(limit);
      meter.spend(1, freshAt);
      fresh.spend(1, freshAt);
      expect(fresh.eligibleAt(1, freshAt)).toBeGreaterThanOrEqual(
        meter.eligibleAt(1, freshAt),
      );
    },
  );
});

it("spends a whole bucket at one instant, whatever the clock reads", () => {
  const meter = new ThroughputMeter(
    {
      limit: 6,
      per: milliseconds(1_000),
      strategy: { type: "token-bucket", capacity: 6 },
    },
    EPOCH,
  );
  const now = EPOCH + 86_400_123.4567;
  for (let turn = 0; turn < 6; turn++) {
    expect(meter.eligibleAt(1, now)).toBeLessThanOrEqual(now);
    meter.spend(1, now);
  }
  expect(meter.eligibleAt(1, now)).toBeGreaterThan(now + 166);
  expect(meter.available(now)).toBe(0);
});

const spent = (credits: number) => ({ credits, jobs: credits, owed: 0 });

describe("measuring the spend rate", () => {
  it("counts the last period, and averages over a longer gap", () => {
    const rate = new SpendRate();
    const counted = (credits: number, now: number) =>
      rate.sample(spent(credits), 1_000, 10, now).counted;
    rate.resume(spent(100), 1_000, 0);
    expect(counted(104, 500)).toBe(4);
    expect(counted(110, 1_000)).toBe(10);
    // Since 500, six credits. Since 1000, none.
    expect(counted(110, 1_500)).toBe(6);
    expect(counted(130, 5_500)).toBe(5);
    expect(counted(130, 60_000)).toBe(0);
  });
});
