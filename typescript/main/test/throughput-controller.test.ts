import { describe, expect, it } from "vitest";
import {
  type Clock,
  createThroughputController,
  milliseconds,
  seconds,
  startWithin,
  type ThroughputControllerOptions,
} from "../src/index.js";
import { item, type Item, ManualTask, recordEvents } from "./support/tasks.js";
import {
  FIXED,
  setupThroughput as setup,
  SLIDING,
} from "./support/throughput.js";
import { settle, VirtualClock } from "./support/virtual-clock.js";

describe("strategies", () => {
  // TC-001: windows are back to back, so two of them can meet at a boundary
  it("counts starts in fixed windows", async () => {
    const { clock, submit, times } = setup({ strategy: FIXED });
    await clock.advance(900);
    submit(5);
    await clock.advance(2_000);
    expect(times()).toEqual([900, 900, 1_000, 1_000, 2_000]);
  });

  // TC-002: no window of length `per` ever holds more than `limit`
  it("counts starts in a sliding window", async () => {
    const { clock, submit, times } = setup();
    await clock.advance(900);
    submit(5);
    await clock.advance(2_000);
    expect(times()).toEqual([900, 900, 1_900, 1_900, 2_900]);
  });

  // TC-003: a bucket allows a burst, then refills evenly
  it("spends and refills tokens", async () => {
    const { clock, submit, times } = setup({
      strategy: { type: "token-bucket", capacity: 3 },
    });
    submit(6);
    await clock.advance(1_500);
    expect(times()).toEqual([0, 0, 0, 500, 1_000, 1_500]);
  });

  it("starts a bucket with its initial tokens", async () => {
    const { clock, controller, submit, times } = setup({
      strategy: { type: "token-bucket", capacity: 3, initialTokens: 0 },
    });
    expect(controller.snapshot().availableCredits).toBe(0);
    submit(2);
    await clock.advance(1_000);
    expect(times()).toEqual([500, 1_000]);
    await clock.advance(60_000);
    expect(controller.snapshot().availableCredits).toBe(3);
  });

  // TC-004: there is no default strategy
  it("requires a strategy", () => {
    const incomplete = { limit: 1, per: seconds(1) };
    expect(() => createThroughputController(incomplete as never)).toThrow(
      /strategy is required/,
    );
  });

  // INV-4 for time: the sliding limit holds for any pattern of arrivals
  it("never exceeds the sliding limit under irregular load", async () => {
    const { clock, run, starts } = setup({ limit: 7, maxQueued: 10_000 });
    let seed = 3;
    const random = (below: number): number => {
      seed = (seed * 1_103_515_245 + 12_345) % 2_147_483_648;
      return seed % below;
    };
    const costs = new Map<number, number>();
    for (let id = 0; id < 400; id++) {
      const cost = 1 + random(4);
      costs.set(id, cost);
      void run(item(id), { cost });
      if (random(3) === 0) await clock.advance(random(400));
    }
    await clock.advance(1_000_000);
    expect(starts).toHaveLength(400);
    for (const [, from] of starts) {
      const spent = starts
        .filter(([, at]) => at >= from && at < from + 1_000)
        .reduce((sum, [id]) => sum + (costs.get(id) as number), 0);
      expect(spent).toBeLessThanOrEqual(7);
    }
  });
});

describe("cost", () => {
  // TC-005: cost defaults to one and is fixed at submission
  it("spends one credit by default and the given cost otherwise", async () => {
    const { clock, controller, run, times } = setup({ limit: 4 });
    void run(item(0), { cost: 3 });
    void run(item(1));
    void run(item(2), { cost: 4 });
    void run(item(3));
    expect(controller.snapshot()).toMatchObject({
      spentCredits: 4,
      availableCredits: 0,
    });
    await clock.advance(2_000);
    expect(times()).toEqual([0, 0, 1_000, 2_000]);
  });

  // TC-006: nothing that happens after the start gives credits back
  it("never refunds a job that started", async () => {
    const clock = new VirtualClock(0);
    const controller = createThroughputController({
      limit: 3,
      per: seconds(1),
      strategy: SLIDING,
      clock,
    });
    const task = new ManualTask();
    const run = controller.wrap(task.run);
    const abort = new AbortController();
    const calls = [
      run(item(1)),
      run(item(2)),
      run(item(3), { signal: abort.signal }),
    ];
    task.succeed(1);
    task.fail(2, new Error("boom"));
    abort.abort();
    await Promise.all(calls);
    expect(controller.canStartNow()).toBe(false);
    expect(controller.snapshot().spentCredits).toBe(3);
  });

  // TC-007, JO-006, JO-023: unusable costs fail at submission
  // TC-008, JO-007: so does a cost that could never start
  it.each([0, -1, 1.5, Number.NaN, Infinity, 2 ** 53, 3])(
    "refuses a cost of %d",
    async (cost) => {
      const { controller, run } = setup();
      expect(await run(item(1), { cost })).toMatchObject({
        error: {
          type: "invalid-call-options",
          reason: expect.stringContaining("cost"),
        },
      });
      expect(controller.snapshot()).toMatchObject({
        queued: 0,
        spentCredits: 0,
      });
      expect(controller.canStartNow({ cost })).toBe(false);
    },
  );

  it("allows a cost up to the bucket's capacity and the quota's", async () => {
    const bucket = setup({ strategy: { type: "token-bucket", capacity: 9 } });
    expect((await bucket.run(item(1), { cost: 9 })).ok).toBe(true);
    const quota = setup({
      limit: 9,
      quota: { type: "manual", capacity: 4, initialCredits: 4 },
    });
    expect((await quota.run(item(1), { cost: 5 })).ok).toBe(false);
    expect((await quota.run(item(1), { cost: 4 })).ok).toBe(true);
  });

  // TC-014, TC-015: a job that never starts spends nothing
  it("spends nothing for cancelled and expired jobs", async () => {
    const { clock, controller, run, starts } = setup({
      limit: 2,
      queueWaitTimeout: milliseconds(10),
    });
    const abort = new AbortController();
    void run(item(0));
    const cancelled = run(item(1), { cost: 2, signal: abort.signal });
    const expired = run(item(2), { cost: 2 });
    abort.abort();
    await clock.advance(10);
    expect((await cancelled).ok || (await expired).ok).toBe(false);
    // The second credit of this window is still there.
    expect(controller.canStartNow()).toBe(true);
    expect(controller.snapshot()).toMatchObject({
      spentCredits: 1,
      availableCredits: 1,
    });
    expect(starts).toEqual([[0, 0]]);
  });

  // TC-016: a cheap or urgent job does not overtake the limit
  it("keeps the order when the first job has to wait for its cost", async () => {
    const { clock, run, starts } = setup({ limit: 3 });
    void run(item(0), { cost: 2 });
    void run(item(1), { cost: 3, priority: 5 });
    void run(item(2));
    await clock.advance(5_000);
    expect(starts).toEqual([
      [0, 0],
      [1, 1_000],
      [2, 2_000],
    ]);
  });
});

describe("pacing and spacing", () => {
  // TC-011: spacing applies in addition to the strategy
  it("keeps a minimum distance between starts", async () => {
    const { clock, submit, times } = setup({
      limit: 3,
      minimumStartSpacing: milliseconds(200),
    });
    submit(5);
    await clock.advance(5_000);
    expect(times()).toEqual([0, 200, 400, 1_000, 1_200]);
  });

  // TC-009 is Blocked in the matrix. This pins our choice: cost counts for pacing.
  it("spreads credits evenly over the period when smooth", async () => {
    const { clock, run, times } = setup({ limit: 10, smooth: true });
    void run(item(0), { cost: 3 });
    void run(item(1));
    void run(item(2));
    await clock.advance(5_000);
    expect(times()).toEqual([0, 300, 400]);
  });

  // TC-010 is Blocked in the matrix. This pins our choice: a late timer is not caught up.
  it("does not catch up after a blocked event loop", async () => {
    const { clock, submit, times } = setup({ limit: 10, smooth: true });
    submit(4);
    await settle();
    clock.skip(550);
    await clock.advance(1_000);
    expect(times()).toEqual([0, 550, 650, 750]);
  });
});

const fast = (limit: number) => ({
  limit,
  smooth: true,
  strategy: { type: "token-bucket", capacity: 10_000 } as const,
  maxQueued: 30_000,
});
/** No start may come earlier than one timer step before its ideal time. */
const expectEven = (times: readonly number[], limit: number): void => {
  const perStart = 1_000 / limit;
  let earliest = -Infinity;
  for (const at of times) {
    expect(at).toBeGreaterThan(earliest - 0.001);
    earliest = Math.max(earliest, at - 1) + perStart;
  }
};

// TC-009, TC-010: timers fire at whole milliseconds, ideal times lie in between
describe("smooth pacing faster than timers", () => {
  it.each([300, 500, 700, 1_000, 1_500, 10_000])(
    "starts %d per second",
    async (limit) => {
      const { clock, submit, times } = setup(fast(limit));
      submit(2 * limit + 100);
      await clock.advance(1_999);
      expect(times().length).toBeGreaterThanOrEqual(2 * limit - 1);
      // One more at the very start, and what one timer step allows.
      expect(times().length).toBeLessThanOrEqual(2 * limit + limit / 1_000 + 1);
      expectEven(times(), limit);
    },
  );

  it("keeps up if every timer is late by more than that", async () => {
    const { clock, submit, times } = setup(fast(10_000));
    submit(3_000);
    for (let turn = 0; turn < 100; turn++) {
      await settle();
      clock.skip(2.5);
      await clock.advance(0);
    }
    // Each time the ten of one timer step, and mostly one that is due at once.
    expect(times().length).toBeGreaterThanOrEqual(101 * 10);
    expect(times().length).toBeLessThanOrEqual(101 * 11);
    expectEven(times(), 10_000);
  });

  it("does not catch up after a blocked event loop", async () => {
    const { clock, submit, times } = setup(fast(10_000));
    submit(3_000);
    await settle();
    clock.skip(200);
    await clock.advance(0);
    const inBurst = times().filter((at) => at === 200).length;
    expect(inBurst).toBeGreaterThanOrEqual(10);
    expect(inBurst).toBeLessThanOrEqual(11);
    await clock.advance(10);
    const later = times().filter((at) => at > 200).length;
    expect(Math.abs(later - 100)).toBeLessThanOrEqual(1);
  });
});

describe("quota", () => {
  const wide = { limit: 1_000 } as const;

  // TC-012: refills add up to the capacity, also over a long time
  it("refills without exceeding the capacity", async () => {
    const { clock, controller, submit, times } = setup({
      ...wide,
      quota: {
        type: "refill",
        capacity: 3,
        initialCredits: 1,
        credits: 2,
        every: milliseconds(100),
      },
    });
    submit(6);
    await clock.advance(300);
    expect(times()).toEqual([0, 100, 100, 200, 200, 300]);
    await clock.advance(1_000_000);
    expect(controller.snapshot().quota).toEqual({ balance: 3, capacity: 3 });
  });

  // TC-013: a reset replaces the balance
  it("discards unused credits at a reset", async () => {
    const { clock, controller, submit, times } = setup({
      ...wide,
      quota: {
        type: "reset",
        capacity: 10,
        credits: 2,
        every: milliseconds(100),
      },
    });
    await clock.advance(350);
    expect(controller.snapshot().quota?.balance).toBe(2);
    submit(5);
    await clock.advance(200);
    expect(times()).toEqual([350, 350, 400, 400, 500]);
  });

  it("changes a manual quota only through adjustQuota", async () => {
    const { clock, controller, submit, times } = setup({
      ...wide,
      quota: { type: "manual", capacity: 5, initialCredits: 1 },
    });
    const { events } = recordEvents(controller);
    submit(3);
    await clock.advance(1_000);
    expect(times()).toEqual([0]);
    expect(controller.snapshot().nextStartIn).toBeUndefined();
    expect(controller.estimateStart()).toEqual({ type: "unknown" });

    await controller.adjustQuota({ type: "add", credits: 99 }).orThrow();
    await settle();
    expect(times()).toEqual([0, 1_000, 1_000]);
    expect(events.find((it) => it.type === "quota-adjusted")).toMatchObject({
      previousBalance: 0,
      balance: 5,
    });
    expect(
      await controller.adjustQuota({ type: "subtract", credits: 4 }),
    ).toMatchObject({ error: { type: "insufficient-credits", balance: 3 } });
    await controller.adjustQuota({ type: "subtract", credits: 3 }).orThrow();
    expect(controller.canStartNow()).toBe(false);
    await controller.adjustQuota({ type: "set", credits: 2 }).orThrow();
    expect(controller.snapshot().quota?.balance).toBe(2);
  });

  it("explains an adjustment it cannot make", async () => {
    const { controller } = setup();
    const add = { type: "add", credits: 1 } as const;
    expect(await controller.adjustQuota(add)).toMatchObject({
      error: { type: "no-quota" },
    });
    const limited = setup({
      quota: { type: "manual", capacity: 5, initialCredits: 1 },
    }).controller;
    for (const wrong of [
      { type: "add", credits: -1 },
      { type: "add", credits: 0.5 },
      { type: "double", credits: 1 },
    ]) {
      expect(await limited.adjustQuota(wrong as never)).toMatchObject({
        error: { type: "invalid-adjustment" },
      });
    }
    await limited.close().orThrow();
    expect(await limited.adjustQuota(add)).toMatchObject({
      error: { type: "controller-closed" },
    });
  });
});

/** 600 calls that may all start, of which the first 256 have. */
async function setupPaused(options: Partial<ThroughputControllerOptions>) {
  const quota = { type: "manual", capacity: 1_000, initialCredits: 0 };
  const all = setup({
    limit: 1_000,
    quota: quota as never,
    ...options,
  });
  const abort = new AbortController();
  for (let id = 0; id < 600; id++) {
    void all.run(item(id), { signal: abort.signal });
  }
  const credits = () =>
    all.controller.adjustQuota({ type: "set", credits: 1_000 });
  return { ...all, abort, credits };
}

/** A clock whose `setTimer` can be made to throw once. */
function setupFailing() {
  const clock = new VirtualClock(0);
  let fails: ((delay: number) => boolean) | undefined;
  const failing: Clock = {
    now: () => clock.now(),
    setTimer: (callback, delay) => {
      if (fails?.(delay)) {
        fails = undefined;
        throw new Error("clock");
      }
      return clock.setTimer(callback, delay);
    },
  };
  const failOnce = (when: (delay: number) => boolean): void => {
    fails = when;
  };
  return { clock, failing, failOnce };
}

describe("scheduling", () => {
  // TC-019: one timer, whatever the queue holds
  it("arms at most one timer", () => {
    const { clock, run } = setup({ queueWaitTimeout: seconds(30) });
    for (let id = 0; id < 100; id++) {
      void run(item(id), { startDeadline: startWithin(seconds(60 + id)) });
    }
    expect(clock.pendingTimers).toBe(1);
  });

  it("owns no timer while idle", async () => {
    const { clock, submit } = setup();
    submit(2);
    await settle();
    expect(clock.pendingTimers).toBe(0);
  });

  it("lets other work in between the batches of a large backlog", async () => {
    const { clock, controller } = setup({
      limit: 1_000,
      quota: { type: "manual", capacity: 1_000, initialCredits: 0 },
    });
    const started = (): number => controller.snapshot().totals.started;
    const run = controller.wrap((_: Item) => 1);
    for (let id = 0; id < 600; id++) void run(item(id));
    const seen: number[] = [];
    clock.setTimer(() => seen.push(started()), 0);
    void controller.adjustQuota({ type: "set", credits: 1_000 });
    await settle();
    // A new call does not jump ahead of the pause either.
    void run(item(600));
    expect(started()).toBe(256);
    await clock.advance(0);
    expect(seen[0]).toBe(256);
    expect(started()).toBe(601);
  });

  it("leaves no timer behind when it closes during the pause", async () => {
    const { clock, controller, credits } = await setupPaused({});
    void credits();
    await settle();
    expect(controller.snapshot().totals.started).toBe(256);
    await controller.close({ mode: "cancel-pending" }).orThrow();
    expect(controller.snapshot().totals.started).toBe(256);
    expect(clock.pendingTimers).toBe(0);
  });

  it("does not pause for jobs that have left", async () => {
    const { abort, controller, credits, run, starts } = await setupPaused({});
    void credits();
    await settle();
    abort.abort();
    expect(controller.canStartNow()).toBe(true);
    const call = run(item(999), {
      startDeadline: startWithin(milliseconds(0)),
    });
    expect((await call).ok).toBe(true);
    expect(starts).toHaveLength(257);
  });

  it("goes on without the pause if the clock fails to set it", async () => {
    const { clock, failing, failOnce } = setupFailing();
    const { controller, credits, starts } = await setupPaused({
      clock: failing,
    });
    failOnce(() => true);
    await credits().orThrow();
    expect(controller.snapshot().totals.started).toBeGreaterThan(256);
    await clock.advance(0);
    expect(controller.snapshot().totals.started).toBe(600);
    expect(starts).toHaveLength(600);
  });

  it("runs every job that started, also if the clock fails in a timer", async () => {
    const { clock, failing, failOnce } = setupFailing();
    const { controller, starts, submit } = setup({
      limit: 100,
      clock: failing,
    });
    submit(250);
    // Starting the second hundred is fine. Waiting for the third fails.
    failOnce((delay) => delay === 1_000);
    await expect(clock.advance(1_000)).rejects.toThrow("clock");
    expect(controller.snapshot().totals.started).toBe(200);
    expect(starts).toHaveLength(200);
    submit(1);
    await clock.advance(1_000);
    expect(starts).toHaveLength(251);
  });

  // TC-020: user code may call back in
  it("lets tasks and listeners call back in", async () => {
    const { clock, controller } = setup();
    const seen: number[] = [];
    controller.subscribe((event) => {
      if (event.type === "credits-spent") {
        seen.push(controller.snapshot().availableCredits);
      }
    });
    const run = controller.wrap((_: Item) => controller.estimateStart().type);
    const calls = [1, 2, 3].map((id) => run(item(id)).orThrow());
    await clock.advance(1_000);
    expect(await Promise.all(calls)).toEqual(["now", "at", "now"]);
    expect(seen).toEqual([1, 0, 1]);
  });

  // TC-021: a drain keeps to the limit
  it("drains at the configured rate", async () => {
    const { clock, controller, submit, times } = setup();
    submit(4);
    const closed = controller.close();
    await clock.advance(1_000);
    await closed.orThrow();
    expect(times()).toEqual([0, 0, 1_000, 1_000]);
  });

  // TC-022: cancel-pending spends nothing for queued jobs
  it("cancels queued jobs without spending their credits", async () => {
    const { clock, controller, run } = setup();
    const calls = [1, 2, 3, 4].map((id) => run(item(id)));
    await settle();
    await controller.close({ mode: "cancel-pending" }).orThrow();
    const results = await Promise.all(calls);
    expect(results.map((it) => it.ok)).toEqual([true, true, false, false]);
    expect(controller.snapshot().spentCredits).toBe(2);
    expect(clock.pendingTimers).toBe(0);
  });

  // TC-023: this controller does not limit concurrency
  it("lets slow tasks pile up", async () => {
    const clock = new VirtualClock(0);
    const controller = createThroughputController({
      limit: 2,
      per: seconds(1),
      strategy: FIXED,
      clock,
    });
    const task = new ManualTask();
    const run = controller.wrap(task.run);
    for (let id = 0; id < 6; id++) void run(item(id));
    await clock.advance(2_000);
    expect(task.peak).toBe(6);
  });

  // TC-024: a closed controller arms nothing
  it("arms no timer for a call after close", async () => {
    const { clock, controller, run } = setup();
    await controller.close().orThrow();
    expect(await run(item(1))).toMatchObject({
      error: { type: "controller-closed" },
    });
    expect(clock.pendingTimers).toBe(0);
  });
});

describe("limits under irregular load", () => {
  let seed = 11;
  const random = (below: number): number => {
    seed = (seed * 1_103_515_245 + 12_345) % 2_147_483_648;
    return seed % below;
  };

  // Each rule with the most credits it may spend in [from, to)
  it.each<
    [
      string,
      Partial<ThroughputControllerOptions>,
      (from: number, to: number) => number,
    ]
  >([
    [
      "a fixed window",
      { strategy: FIXED },
      (from, to) =>
        7 * (Math.floor((to - 1) / 1_000) - Math.floor(from / 1_000) + 1),
    ],
    [
      "a token bucket",
      { strategy: { type: "token-bucket", capacity: 9 } },
      (from, to) => 9 + (7 * (to - from)) / 1_000 + 0.01,
    ],
    [
      "smooth pacing",
      { smooth: true },
      (from, to) => 4 + (7 * (to - from)) / 1_000 + 0.01,
    ],
    [
      "a refilling quota",
      {
        quota: {
          type: "refill",
          capacity: 5,
          initialCredits: 0,
          credits: 2,
          every: milliseconds(500),
        },
      },
      (from, to) => 5 + 2 * (Math.floor(to / 500) - Math.floor(from / 500) + 1),
    ],
  ])("holds for %s", async (_, options, allowed) => {
    const clock = new VirtualClock(0);
    // Every reading is a little later than the one before, as in real life.
    const drifting: Clock = {
      now: () => {
        clock.skip(0.001);
        return clock.now();
      },
      setTimer: (callback, delay) => clock.setTimer(callback, delay),
    };
    const { controller } = setup({
      limit: 7,
      maxQueued: 10_000,
      ...options,
      clock: drifting,
    });
    const spends: [number, number][] = [];
    controller.subscribe((event) => {
      if (event.type === "credits-spent") {
        spends.push([event.occurredAt, event.cost]);
      }
    });
    const run = controller.wrap((_input: Item) => 1);
    for (let id = 0; id < 200; id++) {
      void run(item(id), { cost: 1 + random(4) });
      if (random(3) === 0) await clock.advance(random(400));
    }
    await clock.advance(1_000_000);
    expect(spends).toHaveLength(200);
    for (const [from] of spends) {
      for (const length of [100, 1_000, 2_500]) {
        const spent = spends
          .filter(([at]) => at >= from && at < from + length)
          .reduce((sum, [, cost]) => sum + cost, 0);
        expect(spent).toBeLessThanOrEqual(allowed(from, from + length));
      }
    }
  });
});

describe("configuration and events", () => {
  it.each<[string, Partial<ThroughputControllerOptions>]>([
    ["limit", { limit: 0 }],
    ["per", { per: seconds(0) }],
    ["per", { per: milliseconds(0.0001) }],
    ["strategy.capacity", { strategy: { type: "token-bucket", capacity: 0 } }],
    [
      "strategy.initialTokens",
      { strategy: { type: "token-bucket", capacity: 1, initialTokens: 2 } },
    ],
    ["minimumStartSpacing", { minimumStartSpacing: -1 as never }],
    ["smooth", { smooth: 1 as never }],
    ["quota.type", { quota: { type: "daily", capacity: 1 } as never }],
    [
      "quota.initialCredits",
      { quota: { type: "manual", capacity: 1, initialCredits: 2 } },
    ],
    [
      "quota.every",
      {
        quota: { type: "reset", capacity: 1, credits: 1, every: 0 as never },
      },
    ],
    [
      "quota.credits",
      {
        quota: {
          type: "refill",
          capacity: 1,
          initialCredits: 0,
          credits: 2,
          every: seconds(1),
        },
      },
    ],
  ])("rejects an invalid %s", (name, options) => {
    expect(() => setup(options)).toThrow(name);
  });

  it("keeps its own copy of the rule", () => {
    const strategy = { type: "token-bucket", capacity: 2 } as const;
    const options = { limit: 2, per: seconds(1), strategy };
    const controller = createThroughputController(options);
    (options as { limit: number }).limit = 99;
    expect(controller.snapshot().limit).toBe(2);
    expect(Object.isFrozen(controller.snapshot().strategy)).toBe(true);
  });

  it("announces credits, waiting and updates", async () => {
    const { clock, controller, run } = setup({ limit: 1 });
    const { types, events } = recordEvents(controller);
    void run(item(0));
    void run(item(1));
    await controller
      .update({ limit: 1, per: seconds(2), strategy: SLIDING })
      .orThrow();
    await clock.advance(0);
    expect(types()).toEqual([
      "job-started",
      "credits-spent",
      "job-queued",
      "eligibility-delayed",
      "configuration-updated",
      "eligibility-delayed",
      "job-finished",
    ]);
    const waits = events.flatMap((it) =>
      it.type === "eligibility-delayed" ? [it.waitMs] : [],
    );
    expect(waits).toEqual([1_000, 2_000]);
  });
});
