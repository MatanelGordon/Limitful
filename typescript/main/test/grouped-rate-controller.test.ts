import { describe, expect, it } from "vitest";
import {
  createGroupedRateController,
  type GroupDefinition,
  type GroupedRateControllerOptions,
  milliseconds,
  startWithin,
} from "../src/index.js";
import { ManualTask, recordEvents } from "./support/tasks.js";
import { settle, VirtualClock } from "./support/virtual-clock.js";

type Request = Readonly<{ id: number; tier: string }>;
const premium = (id: number): Request => ({ id, tier: "premium" });
const free = (id: number): Request => ({ id, tier: "free" });

type Groups = Readonly<Record<"premium" | "free", GroupDefinition>>;
const GROUPS: Groups = {
  premium: { concurrency: 2 },
  free: { concurrency: 1 },
};
type Options = GroupedRateControllerOptions<Request, Groups>;

function setup(options: Partial<Options> = {}) {
  const clock = new VirtualClock();
  const controller = createGroupedRateController({
    groups: GROUPS,
    groupBy: ({ tier }: Request) => tier as "premium" | "free",
    clock,
    ...options,
  });
  const task = new ManualTask();
  return { clock, controller, task, run: controller.wrap(task.run) };
}

describe("limits", () => {
  // GRC-001, GRC-004, GRC-009: each group is held to its own limit, also alone
  // GRC-003: without a global limit, groups add up
  it("limits each group separately", async () => {
    const { controller, run, task } = setup();
    for (const id of [1, 2, 3]) void run(free(id));
    expect(task.started).toEqual([1]);
    for (const id of [4, 5, 6]) void run(premium(id));
    expect(task.started).toEqual([1, 4, 5]);
    // GRC-010
    expect(controller.snapshot()).toMatchObject({
      inFlight: 3,
      queued: 3,
      globalConcurrency: undefined,
      groups: {
        premium: { concurrency: 2, inFlight: 2, queued: 1 },
        free: { concurrency: 1, inFlight: 1, queued: 2 },
      },
    });
    task.succeed(1);
    await settle();
    expect(task.started).toEqual([1, 4, 5, 2]);
  });

  // GRC-002: the global limit holds even if every group has room
  it("limits all groups together", async () => {
    const { run, task } = setup({ globalConcurrency: 2 });
    for (const id of [1, 2]) void run(premium(id));
    for (const id of [3, 4]) void run(free(id));
    for (let turn = 0; turn < 4; turn++) {
      expect(task.running).toBeLessThanOrEqual(2);
      task.succeedAll();
      await settle();
    }
    expect(task.peak).toBe(2);
    expect(task.started).toHaveLength(4);
  });

  // GRC-007: the longest wait goes first, whatever its group
  it("gives a shared slot to the call that waited longest", async () => {
    const { run, task } = setup({ globalConcurrency: 1 });
    void run(premium(1));
    void run(free(2));
    void run(premium(3));
    void run(free(4));
    for (let turn = 0; turn < 3; turn++) {
      task.succeedAll();
      await settle();
    }
    expect(task.started).toEqual([1, 2, 3, 4]);
  });

  it("lets priority decide between groups", async () => {
    const { run, task } = setup({ globalConcurrency: 1 });
    void run(premium(1));
    void run(free(2));
    void run(premium(3), { priority: 1 });
    task.succeed(1);
    await settle();
    expect(task.started).toEqual([1, 3]);
  });

  // GRC-008: a full group does not hold up the others
  it("skips a full group", async () => {
    const { run, task } = setup({ globalConcurrency: 2 });
    void run(free(1));
    void run(premium(2));
    void run(free(3));
    void run(premium(4));
    task.succeed(2);
    await settle();
    expect(task.started).toEqual([1, 2, 4]);
    void run(premium(5));
    task.succeed(1);
    await settle();
    expect(task.started).toEqual([1, 2, 4, 3]);
  });

  // JO-011 across groups: the fair turn must not get lost to the other group
  it("does not starve a low priority behind a busy group", async () => {
    const { clock, controller } = setup({
      groups: { premium: { concurrency: 1 }, free: { concurrency: 1 } },
    });
    const started: number[] = [];
    const run = controller.wrap(
      ({ id }: Request) =>
        new Promise<void>((resolve) => {
          started.push(id);
          clock.setTimer(resolve, 10);
        }),
    );
    void run(free(0));
    await clock.advance(5);
    void run(premium(0));
    void run(free(-1), { priority: -5 });
    for (let id = 1; id <= 60; id++) {
      void run(free(id), { priority: 5 });
      void run(premium(100 + id), { priority: 5 });
    }
    await clock.advance(200);
    expect(started).toContain(-1);
  });

  // JO-011 with three groups: one that is full for long must not take every fair turn
  it.each([undefined, 3])(
    "does not starve a low priority among three groups, globally %s",
    async (globalConcurrency) => {
      const clock = new VirtualClock();
      const one = { concurrency: 1 };
      const controller = createGroupedRateController({
        groups: { slow: one, busy: one, other: one },
        groupBy: ({ tier }: Request) => tier as "slow",
        globalConcurrency,
        clock,
      });
      const started: number[] = [];
      const run = controller.wrap(
        ({ id, tier }: Request) =>
          new Promise<void>((resolve) => {
            started.push(id);
            const time = { slow: 1e9, busy: 10, other: 70 }[tier] ?? 0;
            clock.setTimer(resolve, time);
          }),
      );
      void run({ id: 1, tier: "slow" });
      void run({ id: 2, tier: "slow" });
      void run({ id: 100, tier: "busy" });
      void run({ id: 101, tier: "busy" }, { priority: -5 });
      await clock.advance(5);
      for (let id = 0; id < 400; id++) {
        void run({ id: 1_000 + id, tier: "busy" }, { priority: 5 });
        void run({ id: 2_000 + id, tier: "other" });
      }
      await clock.advance(1_000);
      const ofBusy = started.filter(
        (id) => id === 100 || id === 101 || (id >= 1_000 && id < 2_000),
      );
      expect(ofBusy).toHaveLength(101);
      expect(ofBusy.indexOf(101)).toBeGreaterThan(0);
      expect(ofBusy.indexOf(101)).toBeLessThanOrEqual(16);
    },
  );

  it("still prefers priority in many full groups", async () => {
    const clock = new VirtualClock();
    const names = Array.from({ length: 40 }, (_, index) => `g${index}`);
    const controller = createGroupedRateController({
      groups: Object.fromEntries(
        names.map((name) => [name, { concurrency: 1 }]),
      ),
      groupBy: ({ tier }: Request) => tier,
      clock,
    });
    const started: boolean[] = [];
    const run = controller.wrap(
      ({ id }: Request) =>
        new Promise<void>((resolve) => {
          started.push(id === 1);
          clock.setTimer(resolve, 10);
        }),
    );
    for (const tier of names) {
      for (let turn = 0; turn < 20; turn++) void run({ id: 0, tier });
      for (let turn = 0; turn < 20; turn++) {
        void run({ id: 1, tier }, { priority: 3 });
      }
    }
    await clock.advance(150);
    const urgent = started.slice(names.length).filter(Boolean).length;
    expect(urgent / (started.length - names.length)).toBeGreaterThan(0.7);
  });

  it("starts at once in a free group right after a job of it ended", async () => {
    const { controller, run, task } = setup();
    void run(free(1));
    void run(free(2));
    const ending = run(premium(3));
    task.succeed(3);
    await ending;
    expect(controller.canStartNow({ group: "premium" })).toBe(true);
    void run(premium(4), { startDeadline: startWithin(milliseconds(0)) });
    expect(task.started).toEqual([1, 3, 4]);
  });

  it("gives every group its own queue", async () => {
    const { clock, run } = setup({
      groups: {
        premium: { concurrency: 1, maxQueued: 1 },
        free: {
          concurrency: 1,
          maxQueued: 1,
          queueWaitTimeout: milliseconds(10),
        },
      },
    });
    for (const id of [1, 2]) void run(premium(id));
    void run(free(3));
    const late = run(free(4));
    expect(await run(premium(5))).toMatchObject({
      error: { type: "queue-full" },
    });
    await clock.advance(10);
    expect(await late).toMatchObject({ error: { stage: "queue-wait" } });
  });
});

describe("routing", () => {
  const stray: Request = { id: 9, tier: "toString" };

  // GRC-006: D-061's "throw" is an error value here
  it("rejects a call that matches no group", async () => {
    const { controller, run, task } = setup();
    const { events } = recordEvents(controller);
    expect(await run(stray, { id: "x" })).toMatchObject({
      error: { type: "unmatched-group", jobId: "x", group: "toString" },
    });
    expect(events).toMatchObject([
      { type: "job-rejected", reason: "unmatched-group", jobId: "x" },
    ]);
    expect(task.started).toEqual([]);
  });

  // GRC-005
  it("sends it to the fallback group if there is one", async () => {
    const { controller, run } = setup({
      unmatched: { type: "use-group", group: "free" },
    });
    void run(stray);
    expect(controller.snapshot().groups.free.inFlight).toBe(1);
  });

  it("reports a selector that throws, and runs it once per call", async () => {
    let calls = 0;
    const { run, task } = setup({
      groupBy: ({ tier }) => {
        calls++;
        if (tier === "bad") throw new Error("no tier");
        return tier as "free";
      },
    });
    expect(await run({ id: 1, tier: "bad" })).toMatchObject({
      error: { type: "group-resolution-failed", cause: new Error("no tier") },
    });
    calls = 0;
    const results = run.map([free(1), free(2), { id: 3, tier: "bad" }]);
    for (let turn = 0; turn < 3; turn++) {
      task.succeedAll();
      await settle();
    }
    expect((await Promise.all(results)).map((it) => it.ok)).toEqual([
      true,
      true,
      false,
    ]);
    expect(calls).toBe(3);
  });

  it("keeps duplicate keys of different groups apart", () => {
    const { controller, task } = setup();
    const run = controller.wrap(task.run, { shareJobBy: () => "same" });
    void run(premium(1));
    void run(free(2));
    void run(free(3));
    expect(task.started).toEqual([1, 2]);
  });
});

describe("queries, lifecycle and configuration", () => {
  it("answers for one group", () => {
    const { controller, run } = setup();
    void run(free(1));
    expect(controller.canStartNow({ group: "free" })).toBe(false);
    expect(controller.canStartNow({ group: "premium" })).toBe(true);
    expect(controller.estimateStart({ group: "premium" }).type).toBe("now");
    expect(controller.estimateStart({ group: "free" }).type).toBe("unknown");
    expect(controller.canStartNow({ group: "gold" as never })).toBe(false);
  });

  // GRC-010: events name the group
  it("names the group in events", () => {
    const { controller, run } = setup();
    const { events } = recordEvents(controller);
    void run(free(1));
    expect(events).toMatchObject([
      { type: "job-started", group: "free" },
      { type: "slot-acquired", group: "free", inFlight: 1 },
    ]);
  });

  // GRC-011: closing applies to every group
  it.each(["drain", "cancel-pending"] as const)(
    "closes every group with %s",
    async (mode) => {
      const { controller, run, task } = setup({
        gracefulShutdownPeriod: milliseconds(100),
      });
      for (const id of [1, 2]) void run(free(id));
      for (const id of [3, 4, 5]) void run(premium(id));
      const closed = controller.close({ mode });
      for (let turn = 0; turn < 3; turn++) {
        task.succeedAll();
        await settle();
      }
      await closed.orThrow();
      expect([...task.started].sort((a, b) => a - b)).toEqual(
        mode === "drain" ? [1, 2, 3, 4, 5] : [1, 3, 4],
      );
    },
  );

  // GRC-012: later changes to the definitions have no effect
  it("copies the definitions", () => {
    const groups = { only: { concurrency: 1 } };
    const controller = createGroupedRateController({
      groups,
      groupBy: (_: Request) => "only",
    });
    groups.only.concurrency = 9;
    expect(controller.snapshot().groups.only.concurrency).toBe(1);
    expect(Object.isFrozen(controller.snapshot().groups)).toBe(true);
  });

  it.each<[RegExp, object]>([
    [/at least one group/, { groups: {} }],
    [/groups\.a\.concurrency/, { groups: { a: {} } }],
    [
      /groups\.a\.maxQueued/,
      { groups: { a: { concurrency: 1, maxQueued: 0 } } },
    ],
    [/globalConcurrency/, { globalConcurrency: 0 }],
    [/unmatched\.group/, { unmatched: { type: "use-group", group: "x" } }],
    [/unmatched\.type/, { unmatched: { type: "drop" } }],
    [/groupBy/, { groupBy: "tier" }],
  ])("rejects an invalid configuration: %s", (message, options) => {
    expect(() => setup(options)).toThrow(message);
  });

  it("warns about a limit that can never be reached", () => {
    const { controller } = setup({ globalConcurrency: 1 });
    expect(controller.warnings).toMatchObject([
      {
        code: "group-limit-above-global",
        message: expect.stringContaining("premium"),
      },
    ]);
  });
});
