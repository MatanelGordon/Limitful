import { describe, expect, it, vi } from "vitest";
import {
  milliseconds,
  seconds,
  startWithin,
  type ThroughputStrategy,
} from "../src/index.js";
import { ThroughputMeter } from "../src/internal/throughput/meter.js";
import { item } from "./support/tasks.js";
import {
  FIXED,
  setupThroughput as setup,
  SLIDING,
} from "./support/throughput.js";

describe("estimates and deadlines", () => {
  // JO-016: the estimate is what then happens
  it.each<ThroughputStrategy>([
    SLIDING,
    FIXED,
    { type: "token-bucket", capacity: 2 },
  ])("predicts the start under $type", async (strategy) => {
    const { clock, controller, run, starts } = setup({ strategy });
    await clock.advance(300);
    for (let id = 0; id < 5; id++) {
      const estimate = controller.estimateStart();
      const expected =
        estimate.type === "at" ? clock.now() + estimate.startsIn : clock.now();
      if (estimate.type === "at") expect(estimate.basis).toBe("computed");
      void run(item(id));
      const check = starts.length;
      await clock.advance(7);
      if (starts.length > check) expect(starts.at(-1)?.[1]).toBe(expected);
      else {
        await clock.advance(expected - clock.now());
        expect(starts.at(-1)).toEqual([id, expected]);
      }
    }
  });

  it("takes cost and priority into account", () => {
    const { controller, run } = setup();
    void run(item(0), { cost: 2 });
    void run(item(1), { cost: 2 });
    expect(controller.estimateStart()).toMatchObject({ startsIn: 2_000 });
    expect(controller.estimateStart({ priority: 1 })).toMatchObject({
      startsIn: 1_000,
    });
  });

  // JO-018: an impossible deadline is refused at once, a possible one is not
  it("refuses only deadlines it can prove impossible", async () => {
    const { clock, controller, run } = setup({ limit: 1 });
    void run(item(0));
    void run(item(1));
    expect(
      await run(item(2), { startDeadline: startWithin(milliseconds(2_000)) }),
    ).toMatchObject({ error: { type: "deadline-unreachable" } });
    expect(controller.snapshot().queued).toBe(1);
    const possible = run(item(3), {
      startDeadline: startWithin(milliseconds(2_001)),
    });
    await clock.advance(2_000);
    expect((await possible).ok).toBe(true);
  });
});

describe("estimates count what is ahead", () => {
  it("leaves out jobs that expire first", async () => {
    const { clock, controller, run, starts } = setup({ limit: 1 });
    void run(item(0));
    void run(item(1), { startDeadline: startWithin(milliseconds(1_500)) });
    void run(item(2), { priority: 5 });
    expect(controller.estimateStart()).toMatchObject({ startsIn: 2_000 });
    const call = run(item(3), {
      startDeadline: startWithin(milliseconds(2_500)),
    });
    await clock.advance(5_000);
    expect((await call).ok).toBe(true);
    expect(starts).toEqual([
      [0, 0],
      [2, 1_000],
      [3, 2_000],
    ]);
  });

  it("includes the fair turn of an older job", async () => {
    const { clock, controller, run, starts } = setup({ limit: 1 });
    void run(item(0));
    void run(item(1), { priority: -5 });
    for (let id = 2; id < 9; id++) void run(item(id));
    const estimate = controller.estimateStart();
    void run(item(9));
    await clock.advance(20_000);
    const startedAt = starts.find(([id]) => id === 9)?.[1];
    expect(estimate).toMatchObject({ type: "at", startsIn: startedAt });
  });

  // D-115: beyond a bounded look ahead nothing is proven, so the call is accepted
  it("looks at a bounded number of queued jobs", async () => {
    const { clock, controller, run } = setup({
      limit: 1,
      maxQueued: 100_000,
      strategy: FIXED,
    });
    for (let id = 0; id < 5_000; id++) void run(item(id));
    const asked = vi.spyOn(ThroughputMeter.prototype, "eligibleAt");
    try {
      expect(controller.estimateStart()).toEqual({ type: "unknown" });
      expect(asked.mock.calls.length).toBeLessThan(1_100);
      asked.mockClear();
      const far = run(item(1), { startDeadline: startWithin(seconds(3_000)) });
      expect(asked.mock.calls.length).toBeLessThan(1_100);
      // What can be proven early still is.
      expect(
        await run(item(2), { startDeadline: startWithin(seconds(1_000)) }),
      ).toMatchObject({ error: { type: "deadline-unreachable" } });
      expect(controller.snapshot().queued).toBe(5_000);
      await clock.advance(3_000_000);
      expect(await far).toMatchObject({ error: { type: "timed-out" } });
    } finally {
      asked.mockRestore();
    }
  });

  // D-115: what is out of reach stays so until a job ahead leaves or the rule changes
  it("does not look ahead again for every call behind a long queue", async () => {
    const { clock, controller, run, submit } = setup({
      limit: 1,
      maxQueued: 100_000,
      strategy: FIXED,
    });
    const startDeadline = startWithin(seconds(50_000));
    submit(2_000);
    const asked = vi.spyOn(ThroughputMeter.prototype, "eligibleAt");
    /** How often the meter was asked about the start of a job. */
    const steps = (act: () => void): number => {
      asked.mockClear();
      act();
      return asked.mock.calls.length;
    };
    try {
      const submitAll = (): void => {
        for (let id = 0; id < 100; id++) {
          void run(item(id), { startDeadline, priority: -(id % 3) });
        }
      };
      const estimate = (): void => {
        expect(controller.estimateStart()).toEqual({ type: "unknown" });
      };
      // One look ahead, and a few questions for each call.
      expect(steps(submitAll)).toBeLessThan(1_700);
      expect(steps(submitAll)).toBeLessThan(700);
      expect(steps(estimate)).toBeLessThan(5);
      // A higher priority has fewer jobs ahead, so that is a new question.
      expect(controller.estimateStart({ priority: 1 })).toMatchObject({
        type: "at",
      });
      // What can be proven still is.
      expect(
        await run(item(1), { startDeadline: startWithin(seconds(1_000)) }),
      ).toMatchObject({ error: { type: "deadline-unreachable" } });
      await clock.advance(1_000);
      expect(steps(estimate)).toBeGreaterThan(1_000);
      await controller
        .update({ limit: 2, per: seconds(1), strategy: FIXED })
        .orThrow();
      expect(steps(estimate)).toBeGreaterThan(1_000);
    } finally {
      asked.mockRestore();
    }
  });

  it("knows the start again once enough jobs have left", async () => {
    const { clock, controller, submit } = setup({
      limit: 1,
      maxQueued: 100_000,
    });
    submit(1_030);
    expect(controller.estimateStart()).toEqual({ type: "unknown" });
    await clock.advance(10_000);
    expect(controller.estimateStart()).toMatchObject({ startsIn: 1_020_000 });
  });

  it("knows the start of the last job that fits in a queue of the default size", () => {
    const { controller, submit } = setup({ limit: 1 });
    submit(1_024);
    expect(controller.estimateStart()).toMatchObject({ startsIn: 1_024_000 });
  });

  it("changes nothing by looking ahead", async () => {
    const { clock, controller, submit, times } = setup({ limit: 3 });
    submit(1);
    await clock.advance(400);
    submit(7);
    for (let turn = 0; turn < 3; turn++) {
      expect(controller.estimateStart()).toMatchObject({ startsIn: 2_000 });
    }
    await clock.advance(5_000);
    expect(times()).toEqual([0, 400, 400, 1_000, 1_400, 1_400, 2_000, 2_400]);
  });

  it("is unknown without a place in the queue", () => {
    const full = setup({ limit: 1, maxQueued: 1 });
    full.submit(2);
    expect(full.controller.estimateStart()).toEqual({ type: "unknown" });
    const waiting = setup({
      limit: 1,
      maxQueued: 1,
      overflow: { type: "wait", maxWaiting: 3 },
    });
    waiting.submit(3);
    expect(waiting.controller.estimateStart()).toEqual({ type: "unknown" });
  });

  // JO-018: a start at 333.3 ms really happens at 334, when this call has expired
  it("does not count on a start that a late timer can prevent", async () => {
    const bucket = { type: "token-bucket", capacity: 1 } as const;
    const { clock, controller, run, times } = setup({
      limit: 3,
      strategy: bucket,
    });
    void run(item(0));
    void run(item(1), { startDeadline: startWithin(milliseconds(334)) });
    expect(controller.estimateStart()).toEqual({ type: "unknown" });
    const call = run(item(2), {
      startDeadline: startWithin(milliseconds(400)),
    });
    await clock.advance(1_000);
    expect((await call).ok).toBe(true);
    expect(times()).toEqual([0, 334]);
  });

  it("refuses a deadline behind a call that a late timer cannot expire", async () => {
    const { run } = setup({
      limit: 3,
      strategy: { type: "token-bucket", capacity: 1 },
    });
    void run(item(0));
    void run(item(1), { startDeadline: startWithin(milliseconds(335)) });
    const call = run(item(2), {
      startDeadline: startWithin(milliseconds(600)),
    });
    expect(await call).toMatchObject({
      error: { type: "deadline-unreachable" },
    });
  });

  // JO-018, D-115: only time can make a deadline provably unreachable
  it("does not refuse a deadline that a quota change could meet", async () => {
    const { clock, controller, run } = setup({
      quota: { type: "manual", capacity: 5, initialCredits: 0 },
    });
    const call = run(item(1), { startDeadline: startWithin(seconds(10)) });
    await clock.advance(1_000);
    await controller.adjustQuota({ type: "add", credits: 1 }).orThrow();
    expect((await call).ok).toBe(true);
  });
});
