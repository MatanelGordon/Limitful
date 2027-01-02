import { describe, expect, it } from "vitest";
import {
  type AdaptiveOutcome,
  milliseconds,
  type OutcomeClass,
  seconds,
} from "../src/index.js";
import { KEEP, manualPolicy, rateSetup, set } from "./support/adaptive.js";
import { item } from "./support/tasks.js";
import { settle } from "./support/virtual-clock.js";

const as = (type: OutcomeClass["type"]) => (): OutcomeClass => ({ type });

const later = async () => Promise.reject(new Error("down"));

/** Halves capacity when the dependency pushes back. */
const halving = (classify?: (outcome: AdaptiveOutcome) => OutcomeClass) => {
  const control = manualPolicy({ classify });
  control.propose = ({ effective, outcome }) =>
    outcome.type === "throttled" || outcome.type === "overloaded"
      ? set(effective / 2)
      : KEEP;
  return control;
};

const overclocked = async (
  settings: Parameters<typeof manualPolicy>[0] = {},
) => {
  const control = manualPolicy(
    {
      nominal: 20,
      enterAfter: seconds(1),
      ...settings,
    },
    set(30),
  );
  const subject = rateSetup(control.policy);
  subject.load(100);
  await subject.clock.advance(2_000);
  expect(subject.effective()).toBe(30);
  return { ...subject, control };
};

describe("outcomes", () => {
  // AC-002, AC-003
  it.each(["throttled", "overloaded"] as const)(
    "lets a policy reduce capacity after %s outcomes",
    async (type) => {
      const { policy, samples } = halving(as(type));
      const { clock, effective, load, task } = rateSetup(policy);
      load(30);
      task.succeed(1);
      await clock.advance(1_000);
      expect(samples[0]?.outcome).toEqual({ type });
      expect(effective()).toBe(15);
      await clock.advance(1_000);
      expect(effective()).toBe(15);
    },
  );

  // AC-004, AC-006
  it.each(["caller-error", "ignore", "cancelled"] as const)(
    "leaves %s outcomes out of every sample",
    async (type) => {
      const { policy, samples } = halving(as(type));
      const { clock, effective, load, task } = rateSetup(policy);
      load(20);
      for (let id = 1; id <= 10; id++) task.fail(id, new Error("bad input"));
      await clock.advance(1_000);
      expect(samples[0]?.outcome).toEqual({ type: "ignore" });
      expect(Object.values(samples[0]?.outcomes ?? {})).toEqual([0, 0, 0, 0]);
      expect(effective()).toBe(30);
    },
  );

  // AC-005, AC-007
  it("counts unclassified failures as transient, which changes nothing", async () => {
    const { policy, samples } = halving();
    const { clock, effective, load, task } = rateSetup(policy);
    load(20);
    for (let id = 1; id <= 9; id++) task.fail(id, new Error("down"));
    task.succeed(10);
    await clock.advance(1_000);
    expect(samples[0]).toMatchObject({
      outcome: { type: "transient-failure" },
      outcomes: { "transient-failure": 9, success: 1 },
    });
    expect(effective()).toBe(30);
  });

  // AC-008
  it("never classifies a cancelled task or one that did not start", async () => {
    const seen: AdaptiveOutcome[] = [];
    const { policy, samples } = halving((outcome) => {
      seen.push(outcome);
      return { type: "throttled" };
    });
    const { clock, controller, effective, run } = rateSetup(policy, {
      concurrency: 1,
      maxQueued: 1,
    });
    const abort = new AbortController();
    void run(item(1), { signal: abort.signal });
    void run(item(2), { signal: abort.signal });
    expect((await run(item(3))).ok).toBe(false);
    abort.abort();
    await clock.advance(1_000);
    expect(controller.snapshot().totals).toMatchObject({
      cancelled: 2,
      rejected: 1,
    });
    expect(seen).toEqual([]);
    expect(samples[0]?.outcome).toEqual({ type: "ignore" });
    expect(effective()).toBe(1);
  });

  it("classifies an execution timeout and a returned error", async () => {
    const seen: AdaptiveOutcome[] = [];
    const { policy } = manualPolicy({
      classify: (outcome) => {
        seen.push(outcome);
        return { type: "overloaded" };
      },
    });
    const { clock, controller, run } = rateSetup(policy, {
      executionTimeout: milliseconds(10),
    });
    const refuse = controller.wrapResult((_: object) => ({
      ok: false as const,
      error: { type: "http", status: 503 },
    }));
    await refuse({});
    void run(item(1));
    await clock.advance(10);
    expect(seen).toMatchObject([
      { error: { type: "task-failed", cause: { status: 503 } } },
      { error: { type: "timed-out", stage: "execution" } },
    ]);
  });

  // AC-009
  it("gives the caller its own outcome whatever the class is", async () => {
    const { policy } = halving(as("throttled"));
    const { run, task } = rateSetup(policy);
    const value = run(item(1));
    const failure = run(item(2));
    const cause = new Error("429");
    task.succeed(1, "kept");
    task.fail(2, cause);
    expect(await value).toMatchObject({ ok: true, value: "kept" });
    expect(await failure).toMatchObject({
      error: { type: "task-threw", cause },
    });
  });

  it("reports the strongest class of a sample", async () => {
    const classes = ["success", "overloaded", "throttled", "success"] as const;
    let calls = 0;
    const { policy, samples } = manualPolicy({
      classify: () => ({ type: classes[calls++] ?? "ignore" }),
    });
    const { clock, load, task } = rateSetup(policy);
    load(5);
    for (const id of [1, 2, 3, 4]) task.succeed(id);
    await clock.advance(2_000);
    expect(samples.map((it) => it.outcome.type)).toEqual([
      "throttled",
      "ignore",
    ]);
    expect(samples[0]?.outcomes).toMatchObject({ success: 2, overloaded: 1 });
  });
});

describe("failing policies and signals", () => {
  // AC-010
  it("returns to nominal when the policy throws", async () => {
    const { adaptations, clock, control, effective } = await overclocked();
    const error = new Error("bug");
    control.propose = () => {
      throw error;
    };
    await clock.advance(1_000);
    expect(effective()).toBe(20);
    expect(adaptations().at(-1)).toMatchObject({
      type: "capacity-changed",
      reason: "policy-threw",
      phase: "cooling-down",
      error,
    });
    await clock.advance(1_000);
    expect(adaptations().at(-1)).toMatchObject({
      type: "adaptation-rejected",
      reason: "policy-threw",
      error,
    });
  });

  // AC-010
  it.each<[string, () => OutcomeClass]>([
    [
      "throws",
      () => {
        throw new Error("bug");
      },
    ],
    ["returns an unknown class", () => ({ type: "fine" }) as never],
    ["returns nothing", () => undefined as never],
  ])("returns to nominal at once when the classifier %s", async (_, broken) => {
    const { adaptations, clock, effective, task } = await overclocked({
      classify: broken,
    });
    task.succeed(1);
    await settle();
    expect(effective()).toBe(20);
    expect(adaptations().at(-1)).toMatchObject({
      type: "capacity-changed",
      reason: "classifier-threw",
      error: expect.any(Error),
    });
    await clock.advance(1_000);
    expect(adaptations().at(-1)).toMatchObject({
      type: "adaptation-rejected",
      reason: "classifier-threw",
      proposedCapacity: 30,
    });
  });

  // AC-010, AC-016: nominal has to be safe without any signal
  it("lifts a lowered capacity to nominal at once after a failure", async () => {
    let isFresh = true;
    const control = manualPolicy(
      {
        nominal: 20,
        classify: () => {
          throw new Error("bug");
        },
        safety: () => ({ type: "value", value: 0.5, isFresh }),
      },
      set(2),
    );
    const { clock, effective, load, task } = rateSetup(control.policy);
    load(40);
    await clock.advance(1_000);
    expect(effective()).toBe(2);
    task.succeed(1);
    await settle();
    expect(effective()).toBe(20);
    await clock.advance(2_000);
    expect(effective()).toBe(2);
    isFresh = false;
    await clock.advance(1_000);
    expect(effective()).toBe(20);
  });

  // AC-010
  it("refuses functions that return a promise, also one that rejects", async () => {
    // A rejection that nobody handles makes the whole test run fail.
    const reasons: unknown[] = [];
    for (const policy of [
      later as never,
      manualPolicy({ classify: later as never }, set(5)).policy,
      manualPolicy({ safety: later as never }, set(5)).policy,
    ]) {
      const { adaptations, clock, load, task } = rateSetup(policy);
      load(1);
      task.succeed(1);
      await clock.advance(1_000);
      reasons.push(adaptations()[0]?.reason);
    }
    expect(reasons).toEqual([
      "invalid-proposal",
      "classifier-threw",
      "invalid-safety-signal",
    ]);
  });

  // AC-010, AC-016
  it.each<unknown>([
    undefined,
    { type: "set", capacity: Number.NaN, reason: "custom" },
    { type: "set", capacity: Infinity, reason: "custom" },
    { type: "set", capacity: "30", reason: "custom" },
    { type: "boost", reason: "custom" },
    { type: "keep", reason: `user ${Math.PI}` },
    Promise.resolve(KEEP),
  ])("returns to nominal for an invalid proposal", async (proposal) => {
    const { adaptations, clock, control, effective } = await overclocked();
    control.propose = () => proposal;
    await clock.advance(1_000);
    expect(effective()).toBe(20);
    expect(adaptations().at(-1)).toMatchObject({ reason: "invalid-proposal" });
  });

  // AC-016
  it.each<[string, unknown, string]>([
    [
      "stale",
      { type: "value", value: 0, isFresh: false },
      "stale-safety-signal",
    ],
    ["empty", { type: "empty" }, "stale-safety-signal"],
    [
      "out of range",
      { type: "value", value: 7, isFresh: true },
      "invalid-safety-signal",
    ],
    [
      "not a number",
      { type: "value", value: Number.NaN, isFresh: true },
      "invalid-safety-signal",
    ],
    ["without freshness", { type: "value", value: 0 }, "invalid-safety-signal"],
    ["missing", undefined, "invalid-safety-signal"],
  ])(
    "returns to nominal when the safety reading is %s",
    async (_, bad, reason) => {
      let reading: unknown = { type: "value", value: 0.1, isFresh: true };
      const { adaptations, clock, controller, effective } = await overclocked({
        safety: () => reading as never,
      });
      reading = bad;
      await clock.advance(1_000);
      expect(effective()).toBe(20);
      expect(adaptations().at(-1)).toMatchObject({ reason });
      expect(controller.snapshot().adaptive).toMatchObject({
        reason,
        phase: "cooling-down",
      });
      // The same policy keeps asking, and keeps being refused.
      await clock.advance(120_000);
      expect(effective()).toBe(20);
    },
  );

  it("reports what a safety source throws", async () => {
    const error = new Error("closed");
    const { policy } = manualPolicy({
      safety: () => {
        throw error;
      },
    });
    const { adaptations, clock, load } = rateSetup(policy);
    load(1);
    await clock.advance(1_000);
    expect(adaptations()).toMatchObject([
      { type: "adaptation-rejected", reason: "invalid-safety-signal", error },
    ]);
  });

  it("never fails or loses a job", async () => {
    const control = manualPolicy();
    control.propose = () => {
      throw new Error("bug");
    };
    const { clock, controller, finishAll, load } = rateSetup(control.policy, {
      concurrency: 2,
    });
    load(6);
    for (let turn = 0; turn < 3; turn++) {
      await clock.advance(1_000);
      await finishAll();
    }
    expect(controller.snapshot().totals.succeeded).toBe(6);
  });
});
