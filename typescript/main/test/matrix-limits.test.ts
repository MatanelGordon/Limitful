import { describe, expect, it } from "vitest";
import {
  createGroupedRateController,
  createThroughputController,
  milliseconds,
  minutes,
  seconds,
  startWithin,
  type ThroughputControllerOptions,
} from "../src/index.js";
import { manualPolicy, set, throughputSetup } from "./support/adaptive.js";
import { item, type Item, ManualTask, recordEvents } from "./support/tasks.js";
import { settle, VirtualClock } from "./support/virtual-clock.js";

/** Rows of docs/testing.md about limits that no other test proved in full. */

function setup(options: Partial<ThroughputControllerOptions> = {}) {
  const clock = new VirtualClock(0);
  const controller = createThroughputController({
    limit: 1,
    per: seconds(1),
    strategy: { type: "sliding-window" },
    clock,
    ...options,
  });
  const starts: [id: number, at: number][] = [];
  const run = controller.wrap(({ id }: Item) => {
    starts.push([id, clock.now()]);
    return id;
  });
  return { clock, controller, run, starts, ...recordEvents(controller) };
}

describe("throughput: cost", () => {
  // TC-005, JO-005: a later change of the same options object counts for nothing
  it("is read once, when the call is made", async () => {
    const { clock, controller, run, starts } = setup({ limit: 3 });
    let reads = 0;
    const options = {
      get cost() {
        return ++reads === 1 ? 2 : 3;
      },
    };
    void run(item(1), { cost: 3 });
    void run(item(2), options);
    void run(item(3));
    await clock.advance(1_000);
    expect(reads).toBe(1);
    // Two credits and one fit into the second window. Three and one would not.
    expect(starts).toEqual([
      [1, 0],
      [2, 1_000],
      [3, 1_000],
    ]);
    expect(controller.snapshot().spentCredits).toBe(6);
  });
});

describe("throughput: calls that leave", () => {
  // TC-014: the credit is there and the timer is late, but the caller is first
  it("spends nothing on a call that leaves as its credit returns", async () => {
    const { clock, controller, run, starts } = setup();
    void run(item(1));
    const abort = new AbortController();
    const call = run(item(2), { signal: abort.signal });
    clock.skip(1_000);
    abort.abort();
    await clock.advance(5_000);
    expect(await call).toMatchObject({
      error: { type: "cancelled", stage: "queued", reason: "caller" },
    });
    expect(starts).toEqual([[1, 0]]);
    expect(controller.snapshot()).toMatchObject({
      spentCredits: 1,
      availableCredits: 1,
      totals: { started: 1, cancelled: 1 },
    });
  });

  // TC-014: once started, a job keeps its credit and has one outcome
  it("spends once on a call that leaves as it starts", async () => {
    const { clock, controller, events } = setup();
    const abort = new AbortController();
    let starts = 0;
    const run = controller.wrap((_: Item) => {
      starts++;
      abort.abort();
      return "ignored";
    });
    const result = await run(item(1), { signal: abort.signal });
    await clock.advance(5_000);
    expect(result).toMatchObject({
      error: { type: "cancelled", stage: "executing" },
    });
    expect(starts).toBe(1);
    expect(controller.snapshot()).toMatchObject({
      spentCredits: 1,
      totals: { started: 1, succeeded: 0, cancelled: 1 },
    });
    expect(events.filter((it) => it.type === "job-finished")).toHaveLength(1);
  });

  // TC-015
  it("never starts a call whose queue wait expired", async () => {
    const { clock, controller, run, starts } = setup({
      queueWaitTimeout: milliseconds(500),
    });
    void run(item(1));
    const late = run(item(2));
    await clock.advance(600_000);
    expect(await late).toMatchObject({
      error: { type: "timed-out", stage: "queue-wait" },
    });
    expect(starts).toEqual([[1, 0]]);
    expect(controller.snapshot().spentCredits).toBe(1);
    // Its credit went to nobody, so the next call gets it at once.
    await run(item(3)).orThrow();
    expect(starts.at(-1)).toEqual([3, 600_000]);
  });
});

/** Ten calls. The even ones are important if `isRanked`. */
const startRanked = async (
  isRanked: boolean,
  options: Partial<ThroughputControllerOptions>,
) => {
  const { clock, run, starts } = setup({ limit: 3, ...options });
  for (let id = 1; id <= 10; id++) {
    void run(item(id), isRanked && id % 2 === 0 ? { priority: 5 } : {});
  }
  await clock.advance(60_000);
  return {
    ids: starts.map(([id]) => id),
    times: starts.map(([, at]) => at),
  };
};

describe("throughput: priority", () => {
  // TC-016: another order, at the same moments
  it.each<[string, number, Partial<ThroughputControllerOptions>]>([
    ["the limit", 10, {}],
    ["smooth pacing", 10, { smooth: true }],
    ["spacing", 10, { minimumStartSpacing: milliseconds(450) }],
    [
      "a quota",
      5,
      { quota: { type: "manual", capacity: 5, initialCredits: 5 } },
    ],
  ])("does not pass %s", async (_, count, options) => {
    const ranked = await startRanked(true, options);
    const plain = await startRanked(false, options);
    expect(ranked.times).toEqual(plain.times);
    expect(ranked.times).toHaveLength(count);
    expect(ranked.ids).not.toEqual(plain.ids);
  });

  // TC-016
  it("does not protect a call from its signal or its deadline", async () => {
    const { clock, run, starts } = setup();
    void run(item(1));
    const abort = new AbortController();
    const calls = [
      run(item(2), { priority: 9, signal: abort.signal }),
      run(item(3), {
        priority: 9,
        startDeadline: startWithin(milliseconds(900)),
      }),
    ];
    abort.abort();
    await clock.advance(60_000);
    expect(starts).toEqual([[1, 0]]);
    for (const call of calls) expect((await call).ok).toBe(false);
  });
});

describe("throughput: closing", () => {
  // TC-021
  it("keeps spacing and quota while it drains", async () => {
    const { clock, controller, run, starts } = setup({
      limit: 100,
      minimumStartSpacing: milliseconds(200),
      quota: {
        type: "refill",
        capacity: 2,
        initialCredits: 2,
        credits: 1,
        every: seconds(1),
      },
    });
    for (let id = 1; id <= 4; id++) void run(item(id));
    let isClosed = false;
    void controller.close({ mode: "drain" }).then(() => (isClosed = true));
    expect(await run(item(5))).toMatchObject({
      error: { type: "controller-closed" },
    });
    await clock.advance(1_999);
    expect(isClosed).toBe(false);
    await clock.advance(1);
    expect(isClosed).toBe(true);
    expect(starts).toEqual([
      [1, 0],
      [2, 200],
      [3, 1_000],
      [4, 2_000],
    ]);
  });

  // TC-022
  it("announces every queued job that cancel-pending cancels", async () => {
    const clock = new VirtualClock(0);
    const controller = createThroughputController({
      limit: 1,
      per: minutes(1),
      strategy: { type: "fixed-window" },
      gracefulShutdownPeriod: seconds(9),
      clock,
    });
    const { events } = recordEvents(controller);
    const task = new ManualTask();
    const run = controller.wrap(task.run);
    const started = run(item(1), { id: "a" });
    for (const id of ["b", "c", "d"]) void run(item(2), { id });
    const closing = controller.close({ mode: "cancel-pending" });
    const cancelled = events.flatMap((it) =>
      it.type === "job-finished" && it.outcome === "cancelled"
        ? [[it.jobId, it.error]]
        : [],
    );
    expect(cancelled).toEqual(
      ["b", "c", "d"].map((jobId) => [
        jobId,
        { type: "cancelled", stage: "queued", reason: "shutdown", jobId },
      ]),
    );
    task.succeed(1);
    expect(await started.orThrow()).toBe("done 1");
    await closing.orThrow();
    expect(task.started).toEqual([1]);
    expect(controller.snapshot().spentCredits).toBe(1);
  });

  // OB-001: the events only this controller has
  it("describes credits, waits, quota and updates in its events", async () => {
    const { clock, controller, events, run } = setup({
      limit: 5,
      quota: { type: "manual", capacity: 9, initialCredits: 9 },
    });
    void run(item(1), { id: "a", cost: 4 });
    void run(item(2), { id: "b", cost: 2 });
    await settle();
    await controller.adjustQuota({ type: "subtract", credits: 1 }).orThrow();
    await controller
      .update({
        limit: 6,
        per: seconds(1),
        strategy: { type: "sliding-window" },
        quota: { type: "manual", capacity: 9, initialCredits: 0 },
      })
      .orThrow();
    await clock.advance(1_000);
    const own = events.filter(
      (it) => !it.type.startsWith("job-") && !it.type.startsWith("slot-"),
    );
    const common = { controllerId: controller.id, occurredAt: 0 };
    expect(own).toEqual([
      { ...common, type: "credits-spent", jobId: "a", cost: 4 },
      { ...common, type: "eligibility-delayed", waitMs: 1_000 },
      { ...common, type: "quota-adjusted", balance: 4, previousBalance: 5 },
      {
        ...common,
        type: "configuration-updated",
        generation: 2,
        previousGeneration: 1,
      },
      {
        ...common,
        type: "credits-spent",
        occurredAt: 1_000,
        jobId: "b",
        cost: 2,
      },
    ]);
  });
});

describe("groups", () => {
  const groups = { a: { concurrency: 3 }, b: { concurrency: 3 } };
  const grouped = () => {
    const controller = createGroupedRateController({
      groups,
      groupBy: ({ id }: Item) => (id < 10 ? "a" : id < 20 ? "b" : "late"),
      globalConcurrency: 1,
      clock: new VirtualClock(0),
    } as never);
    const task = new ManualTask();
    return { controller, run: controller.wrap(task.run), task };
  };

  // GRC-007: taking turns between the groups would start 11 before 2 and 3
  it("serve the longest wait first, also if one group has most of it", async () => {
    const { run, task } = grouped();
    const order = [1, 2, 3, 11, 4, 12, 13, 5];
    for (const id of order) void run(item(id));
    for (let turn = 1; turn < order.length; turn++) {
      task.succeedAll();
      await settle();
    }
    expect(task.started).toEqual(order);
    expect(task.peak).toBe(1);
  });

  // GRC-012: nor does a group join by being added to the same object
  it("cannot be added later", async () => {
    const { controller, run } = grouped();
    Object.assign(groups, { late: { concurrency: 1 } });
    expect(await run(item(20))).toMatchObject({
      error: { type: "unmatched-group", group: "late" },
    });
    expect(Object.keys(controller.snapshot().groups)).toEqual(["a", "b"]);
  });
});

describe("adaptive throughput", () => {
  // AC-026: three times the credits, and still one start per 100 ms
  it("never starts closer together than the minimum spacing", async () => {
    const control = manualPolicy(
      { nominal: 5, enterAfter: seconds(1), overclockFor: minutes(5) },
      set(30),
    );
    const { clock, effective, load, starts } = throughputSetup(control.policy, {
      minimumStartSpacing: milliseconds(100),
    });
    load(200);
    await clock.advance(5_000);
    expect(effective()).toBe(30);
    const gaps = starts.slice(1).map((at, index) => at - (starts[index] ?? 0));
    expect(Math.min(...gaps)).toBe(100);
    expect(starts.filter((at) => at >= 4_000 && at < 5_000)).toHaveLength(10);
  });

  // AC-025
  it("drains at the nominal rate after an overclock", async () => {
    const control = manualPolicy(
      { nominal: 5, enterAfter: seconds(1), overclockFor: minutes(5) },
      set(30),
    );
    const { adaptations, clock, controller, effective, load, startsBetween } =
      throughputSetup(control.policy);
    load(200);
    await clock.advance(4_500);
    expect(effective()).toBe(30);
    const evaluations = control.samples.length;
    void controller.close();
    expect(effective()).toBe(5);
    expect(adaptations().at(-1)).toMatchObject({ reason: "closing" });
    await clock.advance(6_500);
    expect(startsBetween(6_000, 7_000)).toBe(5);
    expect(startsBetween(9_000, 10_000)).toBe(5);
    expect(effective()).toBe(5);
    expect(control.samples).toHaveLength(evaluations);
  });
});
