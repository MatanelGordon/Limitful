import { describe, expect, it } from "vitest";
import {
  createProbe,
  createRateController,
  exponentialBackoffPolicy,
  LimitfulException,
  milliseconds,
  seconds,
} from "../src/index.js";
import { setupProbe as setup } from "./support/reads.js";
import { settle, VirtualClock } from "./support/virtual-clock.js";

const SECOND = 1_000;

describe("retry", () => {
  // D-249, D-263
  it("tries three times, 100 ms apart, before a refresh fails", async () => {
    const { clock, events, fail, probe, read, types } = setup();
    const refreshed = probe.refresh();
    await settle();
    await fail();
    await clock.advance(99);
    expect(read.calls).toBe(1);
    await clock.advance(1);
    expect(read.calls).toBe(2);
    await fail();
    await clock.advance(100);
    await fail();
    expect(types()).toEqual([
      "attempt-failed",
      "attempt-failed",
      "attempt-failed",
      "refresh-failed",
    ]);
    expect(events[0]).toMatchObject({ attempt: 1, nextDelay: 100 });
    expect(events[2]).toMatchObject({ attempt: 3, nextDelay: undefined });
    const error = {
      type: "retry-exhausted",
      reason: "no-attempts-left",
      attempts: 3,
    };
    expect(events[3]).toMatchObject({ error, occurredAt: 200 });
    expect(await refreshed).toMatchObject({ ok: false, error });
  });

  it("recovers within a refresh without reporting a failed one", async () => {
    const { clock, fail, probe, succeed, types } = setup();
    await settle();
    await fail();
    await clock.advance(100);
    await succeed(1);
    expect(types()).toEqual(["attempt-failed", "initialized"]);
    expect(probe.snapshot().lastFailure).toBeUndefined();
  });

  // D-264
  it("makes one attempt per refresh until a read succeeds", async () => {
    const { clock, fail, read, succeed } = setup({ attempts: 2 });
    await settle();
    await fail();
    await clock.advance(100);
    await fail();
    for (let round = 0; round < 3; round++) {
      const before = read.calls;
      await clock.advance(SECOND);
      await fail();
      await clock.advance(500);
      expect(read.calls).toBe(before + 1);
      await clock.advance(500);
      await fail();
      expect(read.calls).toBe(before + 2);
    }
    await clock.advance(SECOND);
    await succeed(1);
    await clock.advance(SECOND);
    await fail();
    const before = read.calls;
    await clock.advance(100);
    expect(read.calls).toBe(before + 1);
  });

  // D-264
  it("slows down to maxEvery while the source stays down", async () => {
    const { clock, fail, read, succeed } = setup({
      attempts: 1,
      maxEvery: seconds(3),
    });
    const nextComesAfter = async (ms: number): Promise<void> => {
      const before = read.calls;
      await clock.advance(ms - 1);
      expect(read.calls).toBe(before);
      await clock.advance(1);
      expect(read.calls).toBe(before + 1);
    };
    await settle();
    for (const wait of [1, 2, 3, 3]) {
      await fail();
      await nextComesAfter(wait * SECOND);
    }
    await succeed(1);
    await nextComesAfter(SECOND);
  });

  // D-250
  it("lets the caller decide with classify and backoff", async () => {
    const { clock, fail, probe, read } = setup({
      backoff: exponentialBackoffPolicy({
        base: milliseconds(10),
        max: milliseconds(20),
      }),
      classify: ({ type }, { attempt }) => ({
        type:
          type === "task-threw" && attempt < 2
            ? "transient-failure"
            : "caller-error",
      }),
    });
    const refreshed = probe.refresh();
    await settle();
    await fail();
    await clock.advance(10);
    expect(read.calls).toBe(2);
    await fail();
    expect(await refreshed).toMatchObject({
      error: { type: "retry-exhausted", reason: "not-retryable" },
    });
  });

  it("fails the refresh when classify throws, and goes on", async () => {
    const cause = new Error("bug");
    const { clock, events, fail, read } = setup({
      classify: () => {
        throw cause;
      },
    });
    await settle();
    await fail();
    expect(events).toMatchObject([
      { type: "attempt-failed", attempt: 1, nextDelay: undefined },
      { type: "refresh-failed", error: { type: "retry-policy-threw", cause } },
    ]);
    await clock.advance(SECOND);
    expect(read.calls).toBe(2);
  });

  // ER-004, ER-005
  it("treats a synchronous throw like a rejection", async () => {
    const cause = new Error("sync");
    const probe = createProbe(
      (): number => {
        throw cause;
      },
      { every: seconds(1), clock: new VirtualClock(0), attempts: 1 },
    );
    expect(await probe.refresh()).toMatchObject({
      error: { errors: [{ type: "task-threw", cause }] },
    });
  });

  // ER-001, ER-002, ER-005
  it("rejects only for a caller who unwraps the result", async () => {
    const cause = new Error("down");
    const { fail, probe, read } = setup({ attempts: 1 });
    const refreshed = probe.refresh();
    await settle();
    await fail(cause);
    const result = await refreshed;
    expect(result.ok).toBe(false);
    expect(() => result.orThrow()).toThrow(LimitfulException);
    await expect(refreshed.orThrow()).rejects.toMatchObject({
      error: { errors: [{ cause }] },
    });
    expect(read.calls).toBe(1);
  });

  // D-250
  it("takes the result of a controlled function apart", async () => {
    const clock = new VirtualClock(0);
    const controller = createRateController({ concurrency: 1, clock });
    let value = 1;
    const load = controller.wrap(async (_: object) => value++);
    const probe = createProbe(({ signal }) => load({}, { signal }), {
      every: seconds(1),
      clock,
    });
    expect(await probe.refresh().orThrow()).toBe(1);
    await controller.close();
    // A closed controller is not worth another attempt.
    expect(await probe.refresh()).toMatchObject({
      ok: false,
      error: { type: "controller-closed" },
    });
  });
});

describe("timeouts", () => {
  // PB-009
  it("aborts a refresh after one interval by default", async () => {
    const { clock, events, fail, probe, read, types } = setup();
    const refreshed = probe.refresh();
    await settle();
    await clock.advance(SECOND - 1);
    expect(read.signals[0]?.aborted).toBe(false);
    await clock.advance(1);
    expect(read.signals[0]?.aborted).toBe(true);
    expect(read.signals[0]?.reason).toBeInstanceOf(LimitfulException);
    const error = { type: "timed-out", stage: "refresh", errors: [] };
    expect(await refreshed).toMatchObject({ ok: false, error });
    expect(types()).toEqual(["refresh-failed"]);
    expect(events[0]).toMatchObject({ error });
    await fail(new Error("aborted"));
    expect(types()).toEqual(["refresh-failed"]);
  });

  // D-264
  it("bounds all attempts and waits of one refresh together", async () => {
    const { clock, fail, probe, read } = setup({
      timeout: milliseconds(150),
      delay: milliseconds(100),
    });
    const refreshed = probe.refresh();
    await settle();
    await fail();
    await clock.advance(100);
    await fail();
    await clock.advance(50);
    expect(await refreshed).toMatchObject({
      error: {
        type: "timed-out",
        errors: [{ type: "task-threw" }, { type: "task-threw" }],
      },
    });
    expect(read.calls).toBe(2);
  });

  // D-264
  it("bounds each attempt and tries again", async () => {
    const { clock, events, fail, probe, read, succeed } = setup({
      attemptTimeout: milliseconds(200),
    });
    const refreshed = probe.refresh();
    await settle();
    await clock.advance(200);
    expect(read.signals[0]?.aborted).toBe(true);
    await fail(new Error("aborted"));
    expect(events).toMatchObject([
      {
        type: "attempt-failed",
        error: { type: "timed-out", stage: "attempt" },
        nextDelay: 100,
      },
    ]);
    await clock.advance(100);
    expect(read.signals[1]?.aborted).toBe(false);
    await succeed(1);
    expect(await refreshed.orThrow()).toBe(1);
    expect(clock.pendingTimers).toBe(1);
  });

  it("does not retry a timed-out attempt if classify says so", async () => {
    const { clock, fail, probe } = setup({
      attemptTimeout: milliseconds(200),
      classify: () => ({ type: "ignore" }),
    });
    const refreshed = probe.refresh();
    await settle();
    await clock.advance(200);
    await fail();
    expect(await refreshed).toMatchObject({
      error: { type: "timed-out", stage: "attempt" },
    });
  });

  // PB-007
  it("never overlaps a read that ignores its signal", async () => {
    const { clock, probe, read, succeed, types } = setup({
      attemptTimeout: milliseconds(200),
    });
    await settle();
    await clock.advance(5 * SECOND);
    expect(read.calls).toBe(1);
    // The probe keeps saying that it gets no value.
    expect(
      types().filter((type) => type === "refresh-failed").length,
    ).toBeGreaterThan(1);
    const refreshed = probe.refresh();
    await settle();
    // A late value of an abandoned read is not used.
    await succeed(1);
    expect(probe.current()).toEqual({ type: "empty" });
    expect(read.calls).toBe(2);
    expect(read.peak).toBe(1);
    await succeed(2);
    expect(await refreshed.orThrow()).toBe(2);
  });

  it("settles a manual refresh even if the source hangs for good", async () => {
    const { clock, probe } = setup();
    await settle();
    const refreshed = probe.refresh();
    await clock.advance(2 * SECOND);
    expect(await refreshed).toMatchObject({ error: { type: "timed-out" } });
  });
});
