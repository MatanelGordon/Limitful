import { describe, expect, it } from "vitest";
import {
  milliseconds,
  seconds,
  type ThroughputStrategy,
} from "../src/index.js";
import { randomFrom } from "./support/random.js";
import { item } from "./support/tasks.js";
import {
  FIXED,
  setupThroughput as setup,
  SLIDING,
} from "./support/throughput.js";
import { settle } from "./support/virtual-clock.js";

describe("update", () => {
  // TC-017 is Blocked in the matrix. This pins our choice: no retroactive credit.
  it("raises the limit without a burst", async () => {
    const { clock, controller, submit, times } = setup();
    submit(8);
    await clock.advance(400);
    await controller
      .update({ limit: 4, per: seconds(1), strategy: SLIDING })
      .orThrow();
    expect(controller.snapshot()).toMatchObject({
      limit: 4,
      generation: 2,
      availableCredits: 0,
    });
    await clock.advance(1_000);
    // The old credits return on time. Only the added ones start from the change.
    expect(times()).toEqual([0, 0, 1_000, 1_000, 1_400, 1_400]);
  });

  // TC-018 is Blocked in the matrix. This pins our choice: clamp, never revoke or evict.
  it("lowers limits without dropping queued jobs", async () => {
    const { clock, controller, submit } = setup({
      limit: 10,
      quota: { type: "manual", capacity: 10, initialCredits: 8 },
    });
    submit(12);
    expect(controller.snapshot()).toMatchObject({
      queued: 4,
      quota: { balance: 0 },
    });
    await controller
      .update({
        limit: 1,
        per: seconds(1),
        strategy: SLIDING,
        quota: { type: "manual", capacity: 5, initialCredits: 5 },
        maxQueued: 1,
      })
      .orThrow();
    expect(controller.snapshot()).toMatchObject({
      queued: 4,
      quota: { balance: 0, capacity: 5 },
    });
    await controller.adjustQuota({ type: "set", credits: 5 }).orThrow();
    await clock.advance(4_000);
    expect(controller.snapshot().queued).toBe(0);
  });

  it("counts earlier starts against a lower limit", async () => {
    const { clock, controller, submit, times } = setup({ limit: 10 });
    submit(4);
    await controller
      .update({ limit: 3, per: seconds(1), strategy: FIXED })
      .orThrow();
    submit(1);
    await clock.advance(1_000);
    expect(times()).toEqual([0, 0, 0, 0, 1_000]);
  });

  it("keeps stored tokens, up to the new capacity", async () => {
    const { controller } = setup({
      strategy: { type: "token-bucket", capacity: 8, initialTokens: 5 },
    });
    const resize = (capacity: number) =>
      controller
        .update({
          limit: 2,
          per: seconds(1),
          strategy: { type: "token-bucket", capacity },
        })
        .orThrow();
    await resize(20);
    expect(controller.snapshot().availableCredits).toBe(5);
    await resize(3);
    expect(controller.snapshot().availableCredits).toBe(3);
  });

  it("changes nothing when it refuses", async () => {
    const { controller, run } = setup({ limit: 3 });
    void run(item(0), { cost: 3 });
    void run(item(1), { cost: 3 });
    const rule = { limit: 2, per: seconds(1), strategy: SLIDING };
    await settle();
    const before = controller.snapshot();
    const errors = [
      await controller.update({ ...rule, expectedGeneration: 7 }),
      await controller.update({ ...rule, limit: 0 }),
      await controller.update({ ...rule, maxQueued: 0 }),
      await controller.update(rule),
    ].map((it) => (it.ok ? undefined : it.error));
    expect(errors).toEqual([
      { type: "generation-mismatch", expected: 7, actual: 1 },
      { type: "invalid-update", reason: expect.stringContaining("limit") },
      { type: "invalid-update", reason: expect.stringContaining("maxQueued") },
      { type: "queued-cost-too-high", cost: 3, maxCost: 2 },
    ]);
    expect(controller.snapshot()).toEqual(before);
    await controller.close({ mode: "cancel-pending" }).orThrow();
    expect(await controller.update(rule)).toMatchObject({
      error: { type: "controller-closed" },
    });
  });
});

const inFirst = (ms: number, times: readonly number[]): number =>
  times.filter((at) => at < ms).length;

describe("an update with a longer period or another strategy", () => {
  const TEN = { limit: 10, maxQueued: 10_000 } as const;
  const BUCKET = { type: "token-bucket", capacity: 10 } as const;

  it.each([
    ["sliding-window", SLIDING, 100, 150, SLIDING],
    ["fixed-window", FIXED, 100, 150, FIXED],
    ["sliding-window to fixed-window", SLIDING, 100, 150, FIXED],
    ["fixed-window to sliding-window", FIXED, 300, 350, SLIDING],
    ["token-bucket to sliding-window", BUCKET, 1_000, 500, SLIDING],
    ["token-bucket to fixed-window", BUCKET, 1_000, 500, FIXED],
  ] as const)(
    "counts the starts that no longer counted: %s",
    async (_, strategy, per, updateAt, next) => {
      const { clock, controller, submit, times } = setup({
        ...TEN,
        strategy,
        per: milliseconds(per),
      });
      submit(10);
      await clock.advance(updateAt);
      await controller
        .update({ limit: 10, per: seconds(1), strategy: next })
        .orThrow();
      submit(10);
      await clock.advance(2_000);
      expect(inFirst(1_000, times())).toBe(10);
      expect(times()).toHaveLength(20);
    },
  );

  // A bucket of 10 with 10 a second never lets more than 20 through in a second
  it.each([
    ["sliding-window", SLIDING],
    ["fixed-window", FIXED],
  ] as const)(
    "fills a new bucket with what a %s leaves",
    async (_, strategy) => {
      const { clock, controller, submit, times } = setup({
        ...TEN,
        strategy,
        per: milliseconds(100),
      });
      submit(10);
      await clock.advance(150);
      await controller
        .update({ limit: 10, per: seconds(1), strategy: BUCKET })
        .orThrow();
      // Ten tokens were spent at 0, and one and a half have come back.
      expect(controller.snapshot().availableCredits).toBe(1);
      submit(30);
      await clock.advance(3_000);
      expect(inFirst(1_000, times())).toBe(19);
      expect(inFirst(151, times())).toBe(11);
    },
  );

  it("gives a new bucket all its tokens if nothing was started", async () => {
    const { clock, controller } = setup(TEN);
    await clock.advance(150);
    await controller
      .update({ limit: 10, per: seconds(1), strategy: BUCKET })
      .orThrow();
    expect(controller.snapshot().availableCredits).toBe(10);
  });

  it("remembers starts through an update in between", async () => {
    const { clock, controller, submit, times } = setup({
      ...TEN,
      per: milliseconds(100),
    });
    submit(10);
    await clock.advance(150);
    for (const strategy of [BUCKET, FIXED, SLIDING]) {
      await controller
        .update({ limit: 10, per: milliseconds(100), strategy })
        .orThrow();
    }
    await controller
      .update({ limit: 10, per: seconds(1), strategy: SLIDING })
      .orThrow();
    submit(10);
    await clock.advance(2_000);
    expect(inFirst(1_000, times())).toBe(10);
    expect(times()).toHaveLength(20);
  });

  it.each([SLIDING, FIXED])(
    "holds nothing back for starts that never happened: $type",
    async (strategy) => {
      const { clock, controller, submit } = setup({
        ...TEN,
        strategy,
        per: milliseconds(100),
      });
      for (let turn = 0; turn < 3; turn++) {
        submit(1);
        await clock.advance(200);
      }
      await controller
        .update({ limit: 10, per: seconds(1), strategy })
        .orThrow();
      expect(controller.snapshot().availableCredits).toBe(7);
    },
  );

  it("recovers after one period, whatever it has forgotten", async () => {
    const { clock, controller, submit } = setup({
      ...TEN,
      per: milliseconds(10),
    });
    for (let turn = 0; turn < 500; turn++) {
      submit(1);
      await clock.advance(20);
    }
    await controller
      .update({ limit: 400, per: seconds(10), strategy: SLIDING })
      .orThrow();
    expect(controller.snapshot().availableCredits).toBe(0);
    await clock.advance(10_000);
    expect(controller.snapshot().availableCredits).toBe(400);
  });

  // INV-4 for time, with every start ever made on record
  it("never exceeds a sliding window that updates lead to", async () => {
    for (let seed = 1; seed <= 60; seed++) {
      const random = randomFrom(seed);
      const pick = <T>(from: readonly [T, ...T[]]): T =>
        from[random(from.length)] ?? from[0];
      const { clock, controller, run, starts } = setup({
        limit: 5,
        maxQueued: 10_000,
      });
      let rule: { limit: number; per: number; strategy: ThroughputStrategy } = {
        limit: 5,
        per: 1_000,
        strategy: SLIDING,
      };
      let seen = 0;
      const check = (): void => {
        for (; seen < starts.length; seen++) {
          if (rule.strategy.type !== "sliding-window") continue;
          const at = starts[seen]?.[1] ?? 0;
          const inWindow = starts
            .slice(0, seen + 1)
            .filter(([, other]) => other > at - rule.per).length;
          expect(inWindow, `seed ${seed}`).toBeLessThanOrEqual(rule.limit);
        }
      };
      for (let turn = 0; turn < 60; turn++) {
        for (let id = random(4); id > 0; id--) void run(item(turn));
        await clock.advance(random(250));
        check();
        if (random(4) > 0) continue;
        rule = {
          limit: 3 + random(6),
          per: pick([100, 400, 1_000, 3_000]),
          strategy: pick<ThroughputStrategy>([SLIDING, SLIDING, FIXED, BUCKET]),
        };
        const before = starts.length;
        await controller
          .update({ ...rule, per: milliseconds(rule.per) })
          .orThrow();
        await settle();
        expect(seen).toBe(before);
        check();
      }
    }
  });
});

describe("two updates inside one fixed window", () => {
  it("count its starts against a lower limit", async () => {
    const { clock, controller, submit, times } = setup({
      limit: 10,
      strategy: FIXED,
    });
    await clock.advance(950);
    submit(5);
    // The window of 100 that holds these starts began at 900.
    for (const limit of [20, 6]) {
      await controller
        .update({ limit, per: milliseconds(100), strategy: FIXED })
        .orThrow();
    }
    expect(controller.snapshot().availableCredits).toBe(1);
    submit(10);
    await clock.advance(100);
    expect(times().filter((at) => at < 1_000)).toHaveLength(6);
    // Nothing of it is left in the next window.
    expect(times().filter((at) => at >= 1_000)).toHaveLength(6);
  });
});

describe("an update of the pacing", () => {
  const strategy = { type: "token-bucket", capacity: 10 } as const;
  const SLOW = { limit: 1, per: seconds(3_600), smooth: true, strategy };
  const FAST = { limit: 10, per: seconds(1), strategy };

  it.each([
    ["starts at once if the new rule has none", false, [0, 20, 20, 20]],
    ["counts from the last start under the new rule", true, [0, 100, 200, 300]],
  ])("%s", async (_, smooth, expected) => {
    const { clock, controller, submit, times } = setup(SLOW);
    submit(1);
    await clock.advance(20);
    await controller.update({ ...FAST, smooth }).orThrow();
    submit(3);
    await clock.advance(1_000);
    expect(times()).toEqual(expected);
  });

  it("counts the cost of a start that was not paced", async () => {
    const { clock, controller, submit, times } = setup(FAST);
    submit(1, 4);
    await clock.advance(20);
    await controller.update({ ...FAST, smooth: true }).orThrow();
    submit(1);
    await clock.advance(1_000);
    expect(times()).toEqual([0, 400]);
  });
});

const toBucket = (capacity: number) =>
  ({ type: "token-bucket", capacity }) as const;

describe("a bucket that follows another strategy", () => {
  // TC-017 is Blocked in the matrix. This pins our choice: no retroactive credit.
  // Credits that a raise holds back are not starts, also once they are merged.
  it("still limits after many raises of a sliding window", async () => {
    const { clock, controller, submit, times } = setup({ limit: 10 });
    for (let limit = 11; limit <= 150; limit++) {
      await clock.advance(1);
      await controller
        .update({ limit, per: seconds(1), strategy: SLIDING })
        .orThrow();
    }
    await clock.advance(5_000);
    await controller
      .update({ limit: 2, per: seconds(1), strategy: toBucket(2) })
      .orThrow();
    submit(500);
    await settle();
    expect(times()).toHaveLength(2);
    expect(controller.snapshot()).toMatchObject({
      availableCredits: 0,
      queued: 498,
    });
  });
});

describe("repeated updates", () => {
  /** The most starts within one second, at no more than 3 a second. */
  const rules: [string, ThroughputStrategy, number][] = [
    ["sliding-window", SLIDING, 3],
    ["fixed-window", FIXED, 6],
    ["token-bucket", { type: "token-bucket", capacity: 2 }, 5],
  ];

  it.each(rules)("never hold up a %s", async (_, strategy, mostPerSecond) => {
    const { clock, controller, submit, times } = setup({ strategy });
    submit(40);
    for (let turn = 0; turn < 12; turn++) {
      await clock.advance(300);
      await controller
        .update({ limit: 2 + (turn % 2), per: seconds(1), strategy })
        .orThrow();
    }
    await clock.advance(400);
    expect(times().length).toBeGreaterThanOrEqual(7);
    for (const from of times()) {
      const inSecond = times().filter((at) => at >= from && at < from + 1_000);
      expect(inSecond.length).toBeLessThanOrEqual(mostPerSecond);
    }
  });

  it("keep the rhythm of a quota", async () => {
    const quota = {
      type: "reset",
      capacity: 1,
      credits: 1,
      every: seconds(1),
    } as const;
    const rule = { limit: 100, per: seconds(1), strategy: SLIDING, quota };
    const { clock, controller, submit, times } = setup(rule);
    submit(4);
    for (let turn = 0; turn < 10; turn++) {
      await clock.advance(300);
      await controller.update(rule).orThrow();
    }
    expect(times()).toEqual([0, 1_000, 2_000, 3_000]);
  });
});
