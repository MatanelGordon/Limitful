import { describe, expect, it } from "vitest";
import {
  type AdaptivePolicyState,
  createAdaptivePolicy,
  createRateController,
  milliseconds,
  seconds,
} from "../src/index.js";
import {
  KEEP,
  manualPolicy,
  NOMINAL,
  rateSetup,
  set,
} from "./support/adaptive.js";

import { settle, VirtualClock } from "./support/virtual-clock.js";

const overclocking = () =>
  manualPolicy({ nominal: 2, enterAfter: seconds(1) }, set(3));

describe("without a policy", () => {
  // AC-001
  it("never changes the limit and adds no timer", async () => {
    const { adaptations, clock, controller, load } = rateSetup(undefined);
    load(100);
    expect(clock.pendingTimers).toBe(0);
    await clock.advance(600_000);
    expect(adaptations()).toEqual([]);
    expect(controller.snapshot()).toMatchObject({
      concurrency: 30,
      effectiveConcurrency: 30,
      inFlight: 30,
    });
    expect(controller.snapshot().adaptive).toBeUndefined();
  });
});

describe("bounds", () => {
  // AC-011, AC-012
  it("clamps every proposal to the envelope", async () => {
    const control = manualPolicy(
      { nominal: 20, minimum: 5, enterAfter: seconds(1) },
      set(1_000),
    );
    const { adaptations, clock, effective, load, task } = rateSetup(
      control.policy,
    );
    load(200);
    await clock.advance(2_000);
    expect(effective()).toBe(30);
    expect(adaptations().at(-1)).toMatchObject({
      effectiveCapacity: 30,
      proposedCapacity: 1_000,
    });
    await clock.advance(1_000);
    expect(adaptations().at(-1)).toMatchObject({
      type: "adaptation-rejected",
      reason: "above-ceiling",
    });
    for (const low of [-7, 0, 4.9]) {
      control.propose = () => set(low);
      await clock.advance(1_000);
      expect(effective()).toBe(5);
    }
    expect(adaptations().at(-1)).toMatchObject({
      type: "adaptation-rejected",
      reason: "below-minimum",
      proposedCapacity: 4.9,
    });
    expect(task.peak).toBe(30);
  });

  // AC-012, AC-026
  it("keeps running tasks when capacity falls below them", async () => {
    const control = manualPolicy({}, set(3));
    const { clock, controller, load, task } = rateSetup(control.policy, {
      concurrency: 10,
    });
    load(12);
    await clock.advance(1_000);
    expect(controller.snapshot()).toMatchObject({
      inFlight: 10,
      effectiveConcurrency: 3,
    });
    for (let id = 1; id <= 7; id++) task.succeed(id);
    await settle();
    expect(task.running).toBe(3);
    expect(task.started).toHaveLength(10);
    task.succeed(8);
    await settle();
    expect(task.started).toHaveLength(11);
  });

  // AC-013
  it("does not overclock just because there is room above nominal", async () => {
    const { policy } = manualPolicy({ nominal: 20 });
    const { clock, effective, load, task } = rateSetup(policy);
    load(100);
    await clock.advance(600_000);
    expect(effective()).toBe(20);
    expect(task.peak).toBe(20);
  });

  it("lets a plain function lower capacity, but never raise it", async () => {
    let capacity = 7;
    const { clock, effective, load } = rateSetup((state, sample) => ({
      state: { ...state, last: sample.now },
      proposal: set(capacity),
    }));
    load(50);
    await clock.advance(1_000);
    expect(effective()).toBe(7);
    capacity = 99;
    await clock.advance(20_000);
    expect(effective()).toBe(30);
  });
});

describe("raising capacity", () => {
  // AC-014
  it("needs demand that lasts, not one busy sample", async () => {
    const control = manualPolicy({ nominal: 20, enterAfter: seconds(3) });
    const { adaptations, clock, effective, load } = rateSetup(control.policy);
    load(100);
    for (const proposal of [set(30), set(30), set(30), KEEP, set(30)]) {
      control.propose = () => proposal;
      await clock.advance(1_000);
      expect(effective()).toBe(20);
    }
    expect(new Set(adaptations().map((it) => it.reason))).toEqual(
      new Set(["not-sustained"]),
    );
    await clock.advance(3_000);
    expect(effective()).toBe(30);
  });

  it("needs two samples even if they are further apart than enterAfter", async () => {
    const { policy } = manualPolicy(
      { nominal: 20, every: seconds(5), enterAfter: milliseconds(1) },
      set(30),
    );
    const { clock, effective, load } = rateSetup(policy);
    load(100);
    await clock.advance(5_000);
    expect(effective()).toBe(20);
    await clock.advance(5_000);
    expect(effective()).toBe(30);
  });

  it("does not count demand from before an idle time", async () => {
    const { policy } = manualPolicy(
      { nominal: 20, enterAfter: seconds(2) },
      set(30),
    );
    const { clock, effective, finishAll, load } = rateSetup(policy);
    load(1);
    await finishAll();
    await clock.advance(60_000);
    load(30);
    await clock.advance(2_999);
    expect(effective()).toBe(20);
    await clock.advance(1);
    expect(effective()).toBe(30);
  });

  // AC-015
  it("ends an overclock on time, also between samples and without work", async () => {
    const { policy } = manualPolicy(
      {
        nominal: 20,
        enterAfter: seconds(1),
        overclockFor: milliseconds(2_500),
      },
      set(30),
    );
    const { adaptations, clock, controller, effective, finishAll, load } =
      rateSetup(policy);
    load(25);
    await clock.advance(2_000);
    await finishAll();
    expect(controller.snapshot()).toMatchObject({
      inFlight: 0,
      adaptive: { phase: "overclocked", overclockEndsIn: 2_500 },
    });
    await clock.advance(2_499);
    expect(effective()).toBe(30);
    await clock.advance(1);
    expect(effective()).toBe(20);
    expect(adaptations().at(-1)).toMatchObject({ reason: "overclock-expired" });
    await clock.advance(1_000);
    expect(clock.pendingTimers).toBe(0);
  });

  it("waits for the cooldown and then for demand that lasts", async () => {
    const { policy } = manualPolicy(
      {
        nominal: 20,
        enterAfter: seconds(2),
        overclockFor: seconds(5),
        cooldown: seconds(10),
      },
      set(30),
    );
    const { adaptations, clock, controller, load } = rateSetup(policy);
    load(200);
    await clock.advance(30_000);
    const changes = adaptations().flatMap((it) =>
      it.type === "capacity-changed"
        ? [[it.occurredAt, it.effectiveCapacity]]
        : [],
    );
    expect(changes).toEqual([
      [3_000, 30],
      [8_000, 20],
      [20_000, 30],
      [25_000, 20],
    ]);
    expect(controller.snapshot().adaptive).toMatchObject({
      phase: "cooling-down",
      cooldownEndsIn: 5_000,
    });
    expect(adaptations().map((it) => it.reason)).toContain("cooling-down");
  });

  it("rounds a raise up, so that a small one is not lost", async () => {
    const control = manualPolicy({ nominal: 20, enterAfter: seconds(1) });
    const { clock, effective, load } = rateSetup(control.policy);
    load(200);
    const reach = async (capacity: number) => {
      control.propose = () => set(capacity);
      await clock.advance(2_000);
      return effective();
    };
    expect(await reach(5)).toBe(5);
    expect(await reach(5 * 1.1)).toBe(6);
    expect(await reach(10)).toBe(10);
    // 11.000000000000002
    expect(await reach(10 * 1.1)).toBe(11);
    expect(await reach(10.9)).toBe(10);
    // Asking for the same again changes nothing.
    expect(await reach(29.5)).toBe(30);
    expect(await reach(29.5)).toBe(30);
    expect(await reach(30.5)).toBe(30);
  });

  it("recovers to nominal during a cooldown, but no further", async () => {
    const control = manualPolicy(
      { nominal: 20, enterAfter: seconds(1) },
      set(30),
    );
    const { clock, effective, load } = rateSetup(control.policy);
    load(200);
    await clock.advance(2_000);
    control.propose = () => set(5);
    await clock.advance(1_000);
    expect(effective()).toBe(5);
    control.propose = () => set(30);
    await clock.advance(2_000);
    expect(effective()).toBe(20);
    await clock.advance(20_000);
    expect(effective()).toBe(20);
  });
});

describe("observing", () => {
  // AC-018
  it("announces each change and each rejection with its reason", async () => {
    const control = manualPolicy(
      { nominal: 20, enterAfter: seconds(1) },
      set(25),
    );
    const { adaptations, clock, controller, load } = rateSetup(control.policy);
    load(100);
    await clock.advance(2_000);
    control.propose = () => NOMINAL;
    await clock.advance(3_000);
    expect(adaptations()).toEqual([
      {
        type: "adaptation-rejected",
        controllerId: controller.id,
        occurredAt: 1_000,
        effectiveCapacity: 20,
        proposedCapacity: 25,
        reason: "not-sustained",
      },
      {
        type: "capacity-changed",
        controllerId: controller.id,
        occurredAt: 2_000,
        previousCapacity: 20,
        effectiveCapacity: 25,
        nominalCapacity: 20,
        proposedCapacity: 25,
        phase: "overclocked",
        reason: "custom",
      },
      {
        type: "capacity-changed",
        controllerId: controller.id,
        occurredAt: 3_000,
        previousCapacity: 25,
        effectiveCapacity: 20,
        nominalCapacity: 20,
        phase: "cooling-down",
        reason: "custom",
      },
    ]);
  });

  // AC-022
  it("passes one immutable sample and the state it got back", async () => {
    const states: AdaptivePolicyState[] = [];
    const policy = createAdaptivePolicy({
      initialState: { seen: 0 },
      decide: (previous, sample) => {
        states.push(previous);
        expect(Object.isFrozen(sample)).toBe(true);
        expect(Object.isFrozen(sample.outcomes)).toBe(true);
        expect(Object.isFrozen(sample.safety)).toBe(true);
        return { state: { seen: previous.seen + 1 }, proposal: KEEP };
      },
    });
    // State belongs to a controller, not to the policy.
    const first = rateSetup(policy);
    const second = rateSetup(policy);
    for (const { clock, load } of [first, second]) {
      load(1);
      await clock.advance(2_000);
    }
    expect(states).toEqual([
      { seen: 0 },
      { seen: 1 },
      { seen: 0 },
      { seen: 1 },
    ]);
  });

  it("describes the load in the sample", async () => {
    const { policy, samples } = manualPolicy({ nominal: 20, minimum: 2 });
    const { clock, load } = rateSetup(policy, {
      maxQueued: 3,
      overflow: { type: "wait", maxWaiting: 10 },
    });
    load(25);
    await clock.advance(1_000);
    expect(samples[0]).toEqual({
      now: 1_000,
      elapsedMs: 1_000,
      ceiling: 30,
      nominal: 20,
      minimum: 2,
      effective: 20,
      phase: "nominal",
      used: 20,
      isWarmingUp: false,
      queued: 5,
      isSaturated: true,
      outcome: { type: "ignore" },
      outcomes: {
        success: 0,
        throttled: 0,
        overloaded: 0,
        "transient-failure": 0,
      },
      safety: { type: "none" },
    });
  });

  // AC-023
  it("lets a policy and a classifier read the controller", async () => {
    const seen: unknown[] = [];
    const control = manualPolicy({
      classify: () => {
        seen.push(controller.snapshot().inFlight);
        return { type: "success" };
      },
    });
    const { clock, controller, load, task } = rateSetup(control.policy);
    control.propose = () => {
      seen.push(controller.canStartNow(), controller.snapshot().inFlight);
      return KEEP;
    };
    load(2);
    task.succeed(1);
    await clock.advance(1_000);
    expect(seen).toEqual([1, true, 1]);
  });

  // AC-024
  it("evaluates once per interval, however many jobs there are", async () => {
    const { policy, samples } = manualPolicy({ every: seconds(2) });
    const { clock, finishAll, load } = rateSetup(policy);
    for (let turn = 0; turn < 8; turn++) {
      load(25);
      await finishAll();
      await clock.advance(500);
    }
    expect(samples.map((it) => it.now)).toEqual([2_000, 4_000]);
  });
});

describe("lifecycle", () => {
  // AC-025
  it.each(["drain", "cancel-pending"] as const)(
    "ends an overclock when a %s begins",
    async (mode) => {
      const { policy, samples } = overclocking();
      const { adaptations, clock, controller, effective, load, task } =
        rateSetup(policy, { concurrency: 3 });
      load(6);
      await clock.advance(2_000);
      expect(task.running).toBe(3);
      const closed = controller.close({ mode });
      expect(effective()).toBe(2);
      expect(adaptations().at(-1)).toMatchObject({
        type: "capacity-changed",
        reason: "closing",
      });
      expect(clock.pendingTimers).toBe(0);
      const evaluations = samples.length;
      while (task.running > 0) {
        task.succeedAll();
        await settle();
        expect(task.running).toBeLessThanOrEqual(2);
      }
      await closed.orThrow();
      await clock.advance(60_000);
      expect(samples).toHaveLength(evaluations);
      expect(task.started).toHaveLength(mode === "drain" ? 6 : 3);
    },
  );

  // AC-025
  it("ignores the proposal of a policy that closes the controller", async () => {
    const control = overclocking();
    const { clock, controller, effective, load } = rateSetup(control.policy, {
      concurrency: 3,
    });
    load(6);
    await clock.advance(1_000);
    control.propose = () => {
      void controller.close();
      return set(3);
    };
    await clock.advance(1_000);
    expect(effective()).toBe(2);
    expect(clock.pendingTimers).toBe(0);
  });

  it("keeps a lowered capacity while draining", async () => {
    const { policy } = manualPolicy({}, set(1));
    const { clock, controller, effective, load } = rateSetup(policy);
    load(5);
    await clock.advance(1_000);
    void controller.close();
    expect(effective()).toBe(1);
  });

  it("samples only while there is something to adapt", async () => {
    const { policy, samples } = manualPolicy();
    const { clock, finishAll, load } = rateSetup(policy);
    expect(clock.pendingTimers).toBe(0);
    load(1);
    await finishAll();
    await clock.advance(60_000);
    expect(samples).toHaveLength(1);
    expect(clock.pendingTimers).toBe(0);
    load(1);
    await clock.advance(1_000);
    expect(samples.at(-1)).toMatchObject({ now: 61_000, elapsedMs: 1_000 });
  });

  it("keeps sampling an idle controller until capacity is back to nominal", async () => {
    const control = manualPolicy({}, set(1));
    const { clock, effective, finishAll, load } = rateSetup(control.policy);
    load(1);
    await clock.advance(1_000);
    await finishAll();
    await clock.advance(5_000);
    expect(effective()).toBe(1);
    control.propose = () => NOMINAL;
    await clock.advance(1_000);
    expect(effective()).toBe(30);
    expect(clock.pendingTimers).toBe(0);
  });

  it("goes on after a clock that failed once", async () => {
    const { policy, samples } = manualPolicy(
      { nominal: 2, enterAfter: seconds(1), overclockFor: seconds(5) },
      set(3),
    );
    const { clock, effective, load } = rateSetup(policy, { concurrency: 3 });
    load(6);
    await clock.advance(2_000);
    const now = clock.now.bind(clock);
    clock.now = () => {
      clock.now = now;
      throw new Error("no time");
    };
    await expect(clock.advance(1_000)).rejects.toThrow("no time");
    await clock.advance(9_000);
    expect(samples).toHaveLength(2);
    load(1);
    expect(effective()).toBe(2);
    await clock.advance(1_000);
    expect(samples).toHaveLength(3);
  });

  it("uses only background timers", async () => {
    const clock = new VirtualClock(0);
    const kinds: unknown[] = [];
    const { policy } = manualPolicy();
    const controller = createRateController({
      concurrency: 1,
      adaptive: policy,
      clock: {
        now: () => clock.now(),
        setTimer: (callback, delay, options) => {
          kinds.push(options?.background);
          return clock.setTimer(callback, delay);
        },
      },
    });
    void controller.wrap(() => new Promise(() => {}))({});
    await clock.advance(3_000);
    expect(kinds).toEqual([true, true, true, true]);
  });
});
