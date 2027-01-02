import { describe, expect, it } from "vitest";
import {
  createDefaultOverclockPolicy,
  minutes,
  seconds,
  type ThroughputStrategy,
} from "../src/index.js";
import {
  KEEP,
  manualPolicy,
  NOMINAL,
  set,
  throughputSetup,
} from "./support/adaptive.js";

const sliding = { type: "sliding-window" } as const;
const fixed = { type: "fixed-window" } as const;
const bucket = { type: "token-bucket", capacity: 10 } as const;

const PERIODS = [
  ["minute", minutes(1)],
  ["hour", minutes(1 * 60)],
] as const;

const within = (length: number) => ({
  startDeadline: { type: "within", duration: seconds(length) } as const,
});

/** Every strategy that counts windows, with a long period. */
const WINDOWS = PERIODS.flatMap(([name, per]) =>
  [sliding, fixed].map((strategy) => ({ name, per, strategy })),
);

const codesOf = (strategy: ThroughputStrategy, overclockFor = minutes(1)) =>
  throughputSetup(createDefaultOverclockPolicy({ nominal: 20, overclockFor }), {
    per: minutes(1),
    strategy,
  }).controller.warnings.map((it) => it.code);

describe("a raise", () => {
  // AC-017, AC-026
  it.each(WINDOWS)(
    "adds nothing to the running $name of a $strategy.type",
    async ({ per, strategy }) => {
      const control = manualPolicy(
        { nominal: 10, every: minutes(0.1), overclockFor: minutes(10 * 60) },
        set(30),
      );
      const { clock, effective, load, startsBetween } = throughputSetup(
        control.policy,
        { per, strategy },
      );
      load(1_000);
      await clock.advance(per / 2);
      expect(effective()).toBe(30);
      expect(startsBetween(0, per)).toBe(10);
      await clock.advance(per / 2 - 1);
      expect(startsBetween(0, per)).toBe(10);
      await clock.advance(per * 2);
      // Once a whole period has passed, all of it counts.
      expect(startsBetween(per * 2, per * 3)).toBe(30);
    },
  );

  // AC-010, AC-016
  it.each(WINDOWS)(
    "gives the credits of nominal back at once per $name of a $strategy.type",
    async ({ per, strategy }) => {
      const control = manualPolicy(
        { nominal: 20, enterAfter: seconds(1), overclockFor: minutes(600) },
        set(5),
      );
      const { clock, controller, load, starts } = throughputSetup(
        control.policy,
        { per, strategy },
      );
      load(3);
      await clock.advance(1_000);
      expect(controller.snapshot().availableCredits).toBe(2);
      load(100);
      control.propose = () => NOMINAL;
      await clock.advance(1_000);
      expect(starts).toHaveLength(20);
      // Above nominal nothing is given back, also in one step from below it.
      control.propose = () => set(5);
      await clock.advance(1_000);
      control.propose = () => set(30);
      await clock.advance(2_000);
      expect(controller.snapshot()).toMatchObject({
        effectiveLimit: 30,
        availableCredits: 0,
      });
      expect(starts).toHaveLength(20);
    },
  );

  it("holds back only the part above nominal", async () => {
    const control = manualPolicy(
      { nominal: 20, enterAfter: seconds(1) },
      set(5),
    );
    const { clock, controller, load } = throughputSetup(control.policy, {
      per: minutes(10),
    });
    load(3);
    await clock.advance(1_000);
    control.propose = () => set(30);
    await clock.advance(2_000);
    expect(controller.snapshot()).toMatchObject({
      effectiveLimit: 30,
      availableCredits: 17,
    });
  });

  // JO-018
  it("does not refuse a deadline that a job above the limit can meet", async () => {
    const { policy } = manualPolicy({ nominal: 5 });
    const { clock, load, run, starts } = throughputSetup(policy);
    load(1);
    await clock.advance(500);
    // It starts once nothing else counts, at 1000. A raise would hold it back.
    const call = run({ id: 0 }, { cost: 30, ...within(0.6) });
    await clock.advance(500);
    expect(await call).toMatchObject({ ok: true });
    expect(starts).toEqual([0, 1_000]);
  });
});

describe("the time box", () => {
  // AC-015
  it("ends before a job that could start at the same moment", async () => {
    const { policy } = manualPolicy(
      { nominal: 10, enterAfter: seconds(10), overclockFor: seconds(49) },
      set(20),
    );
    const { adaptations, clock, load, starts } = throughputSetup(policy, {
      limit: 20,
      per: minutes(1),
      strategy: fixed,
    });
    load(100);
    await clock.advance(60_000);
    expect(starts.filter((at) => at === 60_000)).toHaveLength(10);
    const changes = adaptations().filter(
      (it) => it.type === "capacity-changed",
    );
    expect(changes.map((it) => [it.occurredAt, it.reason])).toEqual([
      [11_000, "custom"],
      [60_000, "overclock-expired"],
    ]);
  });

  // AC-015
  it("holds for starts although its own timer is late", async () => {
    const { policy } = manualPolicy(
      { nominal: 2, enterAfter: seconds(1), overclockFor: seconds(5) },
      set(3),
    );
    const { clock, controller, effective } = throughputSetup(policy, {
      limit: 3,
    });
    const run = controller.wrap(() => 1);
    for (let id = 0; id < 20; id++) void run({});
    await clock.advance(2_000);
    expect(effective()).toBe(3);
    clock.skip(5_000);
    void run({});
    expect(effective()).toBe(2);
    expect(controller.snapshot().adaptive?.phase).toBe("cooling-down");
    void controller.close({ mode: "cancel-pending" });
  });

  // AC-015
  it("lets a backlog through at the normal rate if it is no longer than the period", async () => {
    const { clock, load, startsBetween } = throughputSetup(
      createDefaultOverclockPolicy({ nominal: 10 }),
      { limit: 20, per: minutes(1) },
    );
    load(2_000);
    await clock.advance(20 * 60_000);
    for (let minute = 0; minute < 20; minute++) {
      const from = minute * 60_000;
      expect(startsBetween(from, from + 60_000)).toBe(10);
    }
  });

  // D-266
  it("is reported if it is too short to start more work", () => {
    expect(codesOf(sliding)).toEqual(["overclock-too-short"]);
    expect(codesOf(fixed)).toEqual(["overclock-too-short"]);
    expect(codesOf(sliding, minutes(2))).toEqual([]);
    // A bucket refills faster from the first moment on.
    expect(codesOf(bucket)).toEqual([]);
    const { policy } = manualPolicy({ nominal: 10 });
    const own = throughputSetup(policy, { per: minutes(1 * 60) }).controller;
    expect(own.warnings.map((it) => it.code)).toEqual(["overclock-too-short"]);
    const { policy: lowering } = manualPolicy();
    const calm = throughputSetup(lowering, { per: minutes(1 * 60) }).controller;
    expect(calm.warnings).toEqual([]);
  });
});

describe("demand over a long period", () => {
  it.each(PERIODS)(
    "is not low before a whole %s was seen",
    async (_name, per) => {
      const { adaptations, clock, effective, load } = throughputSetup(
        createDefaultOverclockPolicy({
          nominal: 600,
          every: seconds(per / 60_000),
          enterAfter: seconds(per / 6_000),
          overclockFor: minutes(2 * 60),
        }),
        { limit: 1_200, per, strategy: bucket },
      );
      const step = async (jobs: number, steps: number) => {
        for (let turn = 0; turn < steps; turn++) {
          load(jobs);
          await clock.advance(per / 60);
        }
      };
      // Half of nominal first, so that the last period looks calm, then 110 percent.
      await step(5, 90);
      expect(adaptations()).toEqual([]);
      await step(11, 80);
      expect(effective()).toBe(1_200);
      // It is low once it was low for most of a period.
      await step(5, 60);
      expect(effective()).toBe(600);
      expect(adaptations().at(-1)).toMatchObject({ reason: "demand-fell" });
    },
  );

  it("says when `used` does not cover a whole period yet", async () => {
    const control = manualPolicy({ nominal: 10, every: seconds(20) });
    const { clock, load } = throughputSetup(control.policy, {
      per: minutes(1),
    });
    load(100);
    await clock.advance(80_000);
    control.propose = () => set(30);
    await clock.advance(40_000);
    control.propose = () => KEEP;
    await clock.advance(60_000);
    const warm = control.samples
      .filter((it) => !it.isWarmingUp)
      .map((it) => it.now / 1_000);
    // A period after work arrived, and a period after the raise at 120 seconds.
    expect(warm).toEqual([60, 80, 100, 120, 180]);
  });
});

describe("work that is queued after an idle time", () => {
  // AC-014
  it("is seen although nothing starts for a long time", async () => {
    const { adaptations, clock, effective, load, starts } = throughputSetup(
      createDefaultOverclockPolicy({ nominal: 10, overclockFor: minutes(5) }),
      { limit: 20, per: minutes(1) },
    );
    load(10);
    await clock.advance(2_000);
    expect(starts).toHaveLength(10);
    expect(clock.pendingTimers).toBe(0);
    load(50);
    await clock.advance(11_000);
    expect(effective()).toBe(20);
    expect(adaptations().at(-1)).toMatchObject({ occurredAt: 13_000 });
  });
});
