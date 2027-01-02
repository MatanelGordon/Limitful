import { describe, expect, it } from "vitest";
import {
  createAdaptivePolicy,
  createDefaultOverclockPolicy,
  createGroupedRateController,
  createRateController,
  createThroughputController,
  milliseconds,
  minutes,
  type OutcomeClass,
  seconds,
  type ThroughputControllerOptions,
} from "../src/index.js";
import {
  KEEP,
  manualPolicy,
  NOMINAL,
  rateSetup,
  set,
  throughputSetup,
} from "./support/adaptive.js";
import { item } from "./support/tasks.js";
import { settle } from "./support/virtual-clock.js";

const as = (type: OutcomeClass["type"]) => (): OutcomeClass => ({ type });

const within = (ms: number) => ({
  startDeadline: { type: "within", duration: milliseconds(ms) } as const,
});

const createWith = (nominal: number | undefined, minimum: number) =>
  createRateController({
    concurrency: 10,
    adaptive: createAdaptivePolicy({
      nominal,
      minimum,
      initialState: {},
      decide: (state) => ({ state, proposal: KEEP }),
      check: ({ ceiling }) => [{ code: "mine", message: `${ceiling}` }],
    }),
  });

const grouped = (top: object, group: object) => () =>
  createGroupedRateController({
    groupBy: () => "a" as const,
    groups: { a: { concurrency: 2, ...group } },
    ...top,
  });

describe("throughput", () => {
  // AC-011, AC-017, AC-026
  it("moves the limit within the ceiling and saves nothing up", async () => {
    const control = manualPolicy(
      { nominal: 10, enterAfter: seconds(1), overclockFor: minutes(5) },
      set(30),
    );
    const { clock, effective, load, startsBetween } = throughputSetup(
      control.policy,
    );
    load(35);
    await clock.advance(1_999);
    expect(startsBetween(0, 1_000)).toBe(10);
    expect(startsBetween(1_000, 2_000)).toBe(10);
    await clock.advance(20_001);
    expect(effective()).toBe(30);
    // A long time with unused capacity does not add to what may start at once.
    load(500);
    await clock.advance(999);
    expect(startsBetween(22_000, 23_000)).toBe(30);
    control.propose = () => NOMINAL;
    await clock.advance(3_000);
    expect(startsBetween(24_000, 25_000)).toBe(10);
  });

  // AC-026
  it("never mints quota or passes minimum spacing", async () => {
    const control = manualPolicy(
      { nominal: 10, enterAfter: seconds(1) },
      set(30),
    );
    const { clock, controller, effective, load, starts } = throughputSetup(
      control.policy,
      { quota: { type: "manual", capacity: 25, initialCredits: 25 } },
    );
    load(100);
    await clock.advance(30_000);
    expect(effective()).toBe(30);
    expect(starts).toHaveLength(25);
    expect(controller.snapshot().quota?.balance).toBe(0);
    // Work waits for the quota, so more throughput would not help.
    expect(control.samples.at(-1)).toMatchObject({
      isSaturated: false,
      used: 0,
      queued: 75,
    });
  });

  it("keeps the burst size of a token bucket", async () => {
    const { policy } = manualPolicy({}, set(1));
    const { clock, controller, load, starts } = throughputSetup(policy, {
      limit: 10,
      strategy: { type: "token-bucket", capacity: 5 },
    });
    load(1);
    await clock.advance(1_000);
    expect(controller.snapshot()).toMatchObject({
      limit: 10,
      effectiveLimit: 1,
      availableCredits: 5,
    });
    load(7);
    await clock.advance(3_000);
    expect(starts).toEqual([
      0, 1_000, 1_000, 1_000, 1_000, 1_000, 2_000, 3_000,
    ]);
  });

  it("starts a job that costs more than a lowered limit", async () => {
    const { policy } = manualPolicy({ nominal: 5 });
    const { clock, load, starts } = throughputSetup(policy);
    load(2, 30);
    await clock.advance(1_000);
    expect(starts).toEqual([0, 1_000]);
  });

  it("refuses a deadline only if the ceiling could not meet it either", async () => {
    const { policy } = manualPolicy({ nominal: 1 });
    const { controller, load, run } = throughputSetup(policy);
    load(20);
    expect(controller.estimateStart()).toMatchObject({ startsIn: 20_000 });
    void run(item(0), within(500));
    expect(controller.snapshot().queued).toBe(20);
    load(20);
    expect(await run(item(0), within(500))).toMatchObject({
      error: { type: "deadline-unreachable" },
    });
  });

  // JO-018: a job ahead that the lowered limit lets expire leaves its credit
  it("does not refuse a deadline behind a job that cannot start now", async () => {
    let wanted = 1;
    const control = manualPolicy({
      every: milliseconds(200),
      enterAfter: milliseconds(1),
    });
    control.propose = () => set(wanted);
    const { clock, load, run, starts } = throughputSetup(control.policy, {
      limit: 2,
    });
    load(1);
    await clock.advance(1_200);
    load(1);
    await settle();
    void run(item(1), within(100));
    wanted = 2;
    const call = run(item(2), within(900));
    await clock.advance(3_000);
    expect(await call).toMatchObject({ ok: true });
    expect(starts).toEqual([0, 1_200, 1_600]);
  });

  // JO-018: the same, if the limit is lowered only after the deadline is set
  it("does not count on a job ahead that the limit may be lowered for", async () => {
    let wanted = 2;
    const control = manualPolicy({
      every: milliseconds(200),
      enterAfter: milliseconds(1),
    });
    control.propose = () => set(wanted);
    const { clock, load, run, starts } = throughputSetup(control.policy, {
      limit: 2,
    });
    load(1);
    await clock.advance(500);
    load(1);
    await settle();
    void run(item(1), within(600));
    const call = run(item(2), within(900));
    wanted = 1;
    await clock.advance(400);
    wanted = 2;
    await clock.advance(1_000);
    expect(await call).toMatchObject({ ok: true });
    expect(starts).toEqual([0, 500, 1_300]);
  });

  // JO-018: when jobs ahead may expire, costs must not be packed in one order only
  it("does not refuse a deadline behind costs that a fair turn packs better", async () => {
    const { clock, controller, run, starts } = throughputSetup(
      manualPolicy().policy,
      { limit: 10, strategy: { type: "fixed-window" } },
    );
    const submit = (cost: number, priority = 0) =>
      void run(item(cost), { cost, priority });
    submit(10);
    // Seven starts from the queue make the next turn go to the oldest job.
    for (const cost of [1, 1, 1, 1, 1, 1, 4]) submit(cost);
    await clock.advance(1_000);
    submit(3);
    submit(6, 1);
    submit(6, 1);
    const last = run(item(0), { cost: 4, ...within(2_500) });
    expect(controller.snapshot().queued).toBe(4);
    await clock.advance(2_000);
    expect(await last).toMatchObject({ ok: true });
    expect(starts.slice(8)).toEqual([2_000, 2_000, 3_000, 3_000]);
  });

  it("does not count work that waits for a stricter quota", async () => {
    const { policy, samples } = manualPolicy({ every: milliseconds(500) });
    const { clock, load } = throughputSetup(policy, {
      quota: {
        type: "refill",
        capacity: 30,
        initialCredits: 30,
        credits: 30,
        every: seconds(5),
      },
    });
    load(100);
    await clock.advance(500);
    expect(samples[0]).toMatchObject({ isSaturated: false, used: 30 });
  });

  it("enforces a lowered limit under a new rule", async () => {
    const control = manualPolicy({}, set(5));
    const { clock, controller, load, startsBetween } = throughputSetup(
      control.policy,
    );
    load(1);
    await clock.advance(1_000);
    control.propose = () => KEEP;
    const strategy = { type: "sliding-window" } as const;
    await controller.update({ limit: 60, per: seconds(1), strategy }).orThrow();
    load(100);
    await clock.advance(5_000);
    expect(startsBetween(1_000, 2_000)).toBe(5);
    expect(startsBetween(4_000, 5_000)).toBe(5);
  });

  it("keeps its place when the rule is replaced", async () => {
    const control = manualPolicy({ nominal: 20 }, set(5));
    const { adaptations, clock, controller, load, starts } = throughputSetup(
      control.policy,
    );
    const strategy = { type: "sliding-window" } as const;
    load(3);
    await clock.advance(1_000);
    control.propose = () => KEEP;
    await controller.update({ limit: 60, per: seconds(1), strategy }).orThrow();
    expect(controller.snapshot()).toMatchObject({
      limit: 60,
      effectiveLimit: 5,
      availableCredits: 5,
    });
    await controller.update({ limit: 4, per: seconds(1), strategy }).orThrow();
    expect(controller.snapshot()).toMatchObject({
      effectiveLimit: 4,
      adaptive: { nominal: 4, phase: "nominal" },
    });
    expect(adaptations().at(-1)).toMatchObject({ reason: "limit-updated" });
    // Nominal follows the ceiling until it is the policy's own again.
    await controller.update({ limit: 40, per: seconds(1), strategy }).orThrow();
    expect(controller.snapshot().effectiveLimit).toBe(20);
    load(50);
    await clock.advance(0);
    expect(starts.length).toBeLessThanOrEqual(3 + 20);
  });
});

describe("the default overclock policy", () => {
  // AC-014
  it.each<[string, Partial<ThroughputControllerOptions>]>([
    ["smooth", { smooth: true }],
    ["small bucket", { strategy: { type: "token-bucket", capacity: 2 } }],
  ])(
    "does not take short bursts that each sample sees for demand: %s",
    async (_, options) => {
      const { clock, effective, load } = throughputSetup(
        createDefaultOverclockPolicy({ nominal: 10 }),
        options,
      );
      load(3);
      await clock.advance(950);
      for (let turn = 0; turn < 20; turn++) {
        load(3);
        await clock.advance(1_000);
      }
      expect(effective()).toBe(10);
      load(1_000);
      await clock.advance(12_000);
      expect(effective()).toBe(30);
    },
  );

  // AC-018
  it("says nothing while it cools down", async () => {
    const { adaptations, clock, effective, load } = rateSetup(
      createDefaultOverclockPolicy({ nominal: 20 }),
    );
    load(200);
    await clock.advance(142_000);
    expect(effective()).toBe(30);
    const reasons = adaptations().map((it) => it.reason);
    const waits = Array.from({ length: 10 }, () => "not-sustained");
    expect(reasons).toEqual([
      ...waits,
      "sustained-demand",
      "overclock-expired",
      ...waits,
      "sustained-demand",
    ]);
  });

  // AC-013, AC-014
  it("goes to the ceiling after lasting demand and back when it falls", async () => {
    const { adaptations, clock, effective, load, task } = rateSetup(
      createDefaultOverclockPolicy({ nominal: 20 }),
    );
    load(60);
    expect(task.running).toBe(20);
    await clock.advance(10_999);
    expect(effective()).toBe(20);
    await clock.advance(1);
    expect(task.running).toBe(30);
    // 16 running tasks are 80 percent of nominal, which is still not low.
    for (let id = 1; id <= 44; id++) {
      task.succeed(id);
      await settle();
    }
    expect(task.running).toBe(16);
    await clock.advance(10_000);
    expect(effective()).toBe(30);
    task.succeed(45);
    await clock.advance(5_000);
    expect(effective()).toBe(30);
    await clock.advance(1_000);
    expect(effective()).toBe(20);
    expect(adaptations().at(-1)).toMatchObject({ reason: "demand-fell" });
  });

  // AC-002, AC-003
  it.each(["throttled", "overloaded"] as const)(
    "gives the overclock up after a %s outcome",
    async (type) => {
      const { adaptations, clock, effective, load, task } = rateSetup(
        createDefaultOverclockPolicy({
          nominal: 20,
          enterAfter: seconds(1),
          classify: as(type),
        }),
      );
      load(100);
      await clock.advance(2_000);
      expect(effective()).toBe(30);
      task.succeed(1);
      await clock.advance(1_000);
      expect(effective()).toBe(20);
      expect(adaptations().at(-1)).toMatchObject({
        reason: `downstream-${type}`,
      });
    },
  );

  it("treats safety pressure as a veto", async () => {
    let value = 0.8;
    const { adaptations, clock, effective, load } = rateSetup(
      createDefaultOverclockPolicy({
        nominal: 20,
        enterAfter: seconds(1),
        cooldown: seconds(1),
        safety: () => ({ type: "value", value, isFresh: true }),
      }),
    );
    load(100);
    await clock.advance(10_000);
    expect(effective()).toBe(20);
    value = 0.79;
    await clock.advance(2_000);
    expect(effective()).toBe(30);
    value = 1;
    await clock.advance(1_000);
    expect(effective()).toBe(20);
    expect(adaptations().at(-1)).toMatchObject({ reason: "safety-pressure" });
  });

  it.each([
    { type: "sliding-window" },
    { type: "fixed-window" },
    { type: "token-bucket", capacity: 10 },
  ] as const)("finds lasting demand with a $type", async (strategy) => {
    const { clock, effective, load } = throughputSetup(
      createDefaultOverclockPolicy({ nominal: 20 }),
      { strategy },
    );
    load(5_000);
    await clock.advance(10_000);
    expect(effective()).toBe(20);
    await clock.advance(1_000);
    expect(effective()).toBe(30);
  });

  it("finds lasting demand when jobs never fill the limit exactly", async () => {
    const { clock, effective, load } = throughputSetup(
      createDefaultOverclockPolicy({ nominal: 10 }),
      { strategy: { type: "fixed-window" } },
    );
    load(200, 6);
    await clock.advance(12_000);
    expect(effective()).toBe(30);
  });

  it("finds lasting demand when starts take several batches", async () => {
    const { clock, effective, load } = throughputSetup(
      createDefaultOverclockPolicy({ nominal: 1_000 }),
      { limit: 1_500, strategy: { type: "fixed-window" } },
    );
    load(40_000);
    await clock.advance(12_000);
    expect(effective()).toBe(1_500);
  });

  it("stays at nominal when nominal is enough", async () => {
    const { adaptations, clock, load } = throughputSetup(
      createDefaultOverclockPolicy({ nominal: 20 }),
    );
    for (let turn = 0; turn < 60; turn++) {
      load(20);
      await clock.advance(1_000);
    }
    expect(adaptations()).toEqual([]);
  });
});

describe("configuration", () => {
  // D-266
  it.each([30, 45])(
    "warns when a nominal of %i leaves no room to overclock",
    async (nominal) => {
      const seen: unknown[] = [];
      const { clock, controller, load, task } = rateSetup(
        createDefaultOverclockPolicy({ nominal }),
        { onWarning: (warning) => seen.push(warning.code) },
      );
      expect(controller.warnings.map((it) => it.code)).toEqual([
        "no-room-to-overclock",
      ]);
      expect(seen).toEqual(["no-room-to-overclock"]);
      load(100);
      await clock.advance(60_000);
      expect(task.peak).toBe(30);
    },
  );

  // D-266
  it("collects the warnings of a policy's own check", () => {
    expect(createWith(undefined, 1).warnings).toEqual([
      { code: "mine", message: "10" },
    ]);
    const codes = createWith(11, 12).warnings.map((it) => it.code);
    expect(codes).toEqual([
      "nominal-above-ceiling",
      "minimum-above-nominal",
      "mine",
    ]);
  });

  it("has no warning for a sensible setup", () => {
    const { controller } = throughputSetup(
      createDefaultOverclockPolicy({ nominal: 20 }),
    );
    expect(controller.warnings).toEqual([]);
  });

  it.each<[string, () => unknown]>([
    ["nominal", () => createDefaultOverclockPolicy({ nominal: 0 })],
    ["nominal", () => createDefaultOverclockPolicy({} as never)],
    [
      "exitAfter",
      () => createDefaultOverclockPolicy({ nominal: 1, exitAfter: 0 as never }),
    ],
    [
      "enterAfter",
      () =>
        createDefaultOverclockPolicy({ nominal: 1, enterAfter: -1 as never }),
    ],
    [
      "classify",
      () => createDefaultOverclockPolicy({ nominal: 1, classify: {} as never }),
    ],
    [
      "safety",
      () => createDefaultOverclockPolicy({ nominal: 1, safety: 1 as never }),
    ],
    ["decide", () => createAdaptivePolicy({ initialState: {} } as never)],
    ["minimum", () => manualPolicy({ minimum: 1.5 })],
    ["every", () => manualPolicy({ every: 0 as never })],
    [
      "adaptive",
      () => createRateController({ concurrency: 1, adaptive: {} as never }),
    ],
    ...[null, false, 0].flatMap((adaptive): [string, () => unknown][] => [
      [
        "adaptive",
        () => createRateController({ concurrency: 1, adaptive } as never),
      ],
      [
        "adaptive",
        () =>
          createThroughputController({
            limit: 1,
            per: seconds(1),
            strategy: { type: "sliding-window" },
            adaptive,
          } as never),
      ],
    ]),
  ])("refuses an invalid %s", (name, create) => {
    expect(create).toThrow(name);
  });

  it("is refused by grouped controllers instead of being ignored", () => {
    const adaptive = createDefaultOverclockPolicy({ nominal: 1 });
    expect(grouped({ adaptive }, {})).toThrow("adaptive");
    expect(grouped({}, { adaptive })).toThrow("groups.a.adaptive");
  });
});

it("paces the next start by the limit as it is now", async () => {
  const control = manualPolicy({ every: seconds(2) });
  const { clock, load, starts } = throughputSetup(control.policy, {
    limit: 3_600,
    per: minutes(60),
    strategy: { type: "token-bucket", capacity: 100 },
    smooth: true,
  });
  control.propose = ({ now }) => (now < 4_000 ? set(1) : NOMINAL);
  load(10);
  await clock.advance(6_000);
  // From 2 s on one start per hour, and from 4 s on one per second again.
  expect(starts).toEqual([0, 1_000, 2_000, 4_000, 5_000, 6_000]);
});
