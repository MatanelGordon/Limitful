import { describe, expect, it, vi } from "vitest";
import {
  type Clock,
  type ClockTimerOptions,
  createProbe,
  milliseconds,
  seconds,
} from "../src/index.js";
import { ManualRead, setupProbe as setup } from "./support/reads.js";
import { recordEvents } from "./support/tasks.js";
import { settle, VirtualClock } from "./support/virtual-clock.js";

const SECOND = 1_000;

describe("the value", () => {
  // PB-001
  it("is absent before the first successful refresh", async () => {
    const { fail, probe } = setup({ attempts: 1 });
    const empty = {
      state: "running",
      current: { type: "empty" },
      history: [],
      lastFailure: undefined,
    };
    expect(probe.current()).toEqual({ type: "empty" });
    expect(probe.snapshot()).toMatchObject({
      ...empty,
      lastAttemptAt: undefined,
    });
    await settle();
    expect(probe.snapshot()).toMatchObject({ ...empty, isRefreshing: true });
    await fail();
    expect(probe.current()).toEqual({ type: "empty" });
  });

  // PB-002
  it("is read at once, after the creator has the probe", async () => {
    const { probe, read } = setup();
    expect(read.calls).toBe(0);
    await settle();
    expect(read.calls).toBe(1);
    expect(probe.snapshot().lastAttemptAt).toBe(0);
  });

  // PB-003
  it("is published with its times and clears the last failure", async () => {
    const { clock, fail, probe, succeed } = setup({ attempts: 1 });
    await settle();
    await fail();
    expect(probe.snapshot().lastFailure).toMatchObject({ failedAt: 0 });
    await clock.advance(SECOND);
    clock.skip(5);
    await succeed(7);
    expect(probe.current()).toEqual({
      type: "value",
      value: 7,
      isFresh: true,
      sampledAt: SECOND + 5,
      generation: 1,
    });
    expect(probe.snapshot()).toMatchObject({
      lastAttemptAt: SECOND,
      lastFailure: undefined,
      isRefreshing: false,
    });
  });

  // PB-004, PB-005
  it("survives failed refreshes and staleness", async () => {
    const { clock, fail, probe, succeed } = setup({ attempts: 1 });
    await settle();
    await succeed(7);
    const cause = new Error("down");
    for (let round = 1; round <= 4; round++) {
      await clock.advance(SECOND);
      await fail(cause);
    }
    expect(probe.current()).toEqual({
      type: "value",
      value: 7,
      isFresh: false,
      sampledAt: 0,
      generation: 1,
    });
    expect(probe.snapshot()).toMatchObject({
      lastAttemptAt: 4 * SECOND,
      lastFailure: {
        failedAt: 4 * SECOND,
        error: {
          type: "retry-exhausted",
          errors: [{ type: "task-threw", cause }],
        },
      },
    });
  });

  // PB-006, D-264
  it("stays fresh for three intervals unless told otherwise", async () => {
    for (const freshFor of [undefined, seconds(2)]) {
      const { clock, probe, succeed } = setup({ freshFor });
      const limit = freshFor ?? 3 * SECOND;
      const isFresh = () => {
        const current = probe.current();
        return current.type === "value" && current.isFresh;
      };
      await settle();
      await succeed(1);
      clock.skip(limit - 1);
      expect(isFresh()).toBe(true);
      clock.skip(1);
      expect(isFresh()).toBe(false);
    }
  });

  // PB-010
  it("is never seen half published", async () => {
    const { clock, probe, succeed } = setup();
    await settle();
    await succeed(1);
    const before = probe.snapshot();
    const seen: unknown[] = [];
    probe.subscribe((event) => {
      if (event.type !== "updated") return;
      const { current, history, lastAttemptAt } = probe.snapshot();
      seen.push({ current, history, lastAttemptAt });
    });
    await clock.advance(SECOND);
    await succeed(2);
    const sample = { value: 2, sampledAt: SECOND, generation: 2 };
    expect(seen).toEqual([
      {
        current: { type: "value", ...sample, isFresh: true },
        history: [sample],
        lastAttemptAt: SECOND,
      },
    ]);
    expect(before.current).toMatchObject({ value: 1, generation: 1 });
    expect(before.history).toHaveLength(1);
    expect(Object.isFrozen(before)).toBe(true);
    expect(Object.isFrozen(before.history)).toBe(true);
  });

  // PB-011
  it("can be looked at from inside the read function", async () => {
    const seen: unknown[] = [];
    const clock = new VirtualClock(0);
    const probe = createProbe(
      () => {
        seen.push(probe.current(), probe.snapshot().isRefreshing);
        return seen.length;
      },
      { every: seconds(1), clock },
    );
    await settle();
    expect(seen).toEqual([{ type: "empty" }, true]);
    expect(probe.current()).toMatchObject({ value: 2 });
  });

  // useSyncExternalStore of React reads again and again and compares by identity.
  it("is the same object until something changes", async () => {
    const { clock, fail, probe, succeed } = setup({ attempts: 1 });
    const readTwice = () => {
      const current = probe.current();
      const snapshot = probe.snapshot();
      expect(probe.current()).toBe(current);
      expect(probe.snapshot()).toBe(snapshot);
      expect(snapshot.current).toBe(current);
      return { current, snapshot };
    };
    const created = readTwice();
    await settle();
    const reading = readTwice();
    expect(reading.current).toBe(created.current);
    expect(reading.snapshot).not.toBe(created.snapshot);
    await succeed(1);
    const first = readTwice();
    clock.skip(500);
    expect(readTwice()).toEqual(first);
    expect(readTwice().snapshot).toBe(first.snapshot);
    await clock.advance(SECOND);
    await fail();
    const failed = readTwice();
    expect(failed.current).toBe(first.current);
    expect(failed.snapshot).not.toBe(first.snapshot);
    clock.skip(5 * SECOND);
    const stale = readTwice();
    expect(stale.current).toMatchObject({ value: 1, isFresh: false });
  });

  // A computer that sleeps may stop the monotonic clock.
  it("is not fresh if wall time says that it is old", async () => {
    const wall = vi.spyOn(Date, "now").mockReturnValue(1_000);
    try {
      const probe = createProbe(() => 1, { every: seconds(60) });
      await settle();
      wall.mockReturnValue(1_000 + 180 * SECOND - 1);
      expect(probe.current()).toMatchObject({ isFresh: true });
      wall.mockReturnValue(1_000 + 180 * SECOND);
      expect(probe.current()).toMatchObject({ isFresh: false });
      await probe.close();
    } finally {
      wall.mockRestore();
    }
  });

  // PB-012, PB-013
  it("keeps as many values as historyCapacity says, one by default", async () => {
    for (const historyCapacity of [undefined, 3]) {
      const { clock, probe, succeed } = setup({ historyCapacity });
      await settle();
      for (let value = 1; value <= 5; value++) {
        await succeed(value);
        await clock.advance(SECOND);
      }
      expect(probe.snapshot().history.map((it) => it.value)).toEqual(
        historyCapacity === undefined ? [5] : [3, 4, 5],
      );
    }
  });
});

describe("the schedule", () => {
  // PB-007, D-169
  it("waits one interval after a read has ended, and never overlaps", async () => {
    const { clock, read, succeed } = setup({ timeout: seconds(60) });
    await settle();
    await clock.advance(5 * SECOND);
    expect(read.calls).toBe(1);
    await succeed(1);
    await clock.advance(SECOND - 1);
    expect(read.calls).toBe(1);
    await clock.advance(1);
    expect(read.calls).toBe(2);
    expect(read.peak).toBe(1);
  });

  // PB-008
  it("makes one later refresh out of everything that came due meanwhile", async () => {
    const { clock, probe, read, succeed } = setup({ timeout: seconds(60) });
    await settle();
    const first = probe.refresh();
    const second = probe.refresh();
    await clock.advance(10 * SECOND);
    expect(read.calls).toBe(1);
    await succeed(1);
    expect(read.calls).toBe(2);
    await succeed(2);
    expect(await first.orThrow()).toBe(2);
    expect(await second.orThrow()).toBe(2);
    expect(read.calls).toBe(2);
    await clock.advance(SECOND);
    expect(read.calls).toBe(3);
  });

  it("replays nothing after the event loop was blocked", async () => {
    const { clock, read, succeed } = setup();
    await settle();
    await succeed(1);
    clock.skip(60 * SECOND);
    await clock.advance(0);
    expect(read.calls).toBe(2);
    await succeed(2);
    await clock.advance(SECOND - 1);
    expect(read.calls).toBe(2);
  });

  it("restarts the interval after a manual refresh", async () => {
    const { clock, probe, read, succeed } = setup();
    await settle();
    await succeed(1);
    await clock.advance(900);
    const refreshed = probe.refresh();
    await settle();
    await succeed(2);
    expect(await refreshed.orThrow()).toBe(2);
    await clock.advance(999);
    expect(read.calls).toBe(2);
    await clock.advance(1);
    expect(read.calls).toBe(3);
  });

  it("gives the first refresh to a caller who asks right after creation", async () => {
    const { probe, read, succeed } = setup();
    const refreshed = probe.refresh();
    await settle();
    await succeed(1);
    expect((await refreshed).orThrow()).toBe(1);
    expect(read.calls).toBe(1);
  });

  // D-264
  it("uses background timers only, and at most one at a time", async () => {
    const clock = new VirtualClock(0);
    const given: (ClockTimerOptions | undefined)[] = [];
    const recording: Clock = {
      now: () => clock.now(),
      setTimer: (callback, delay, options) => {
        given.push(options);
        return clock.setTimer(callback, delay);
      },
    };
    const { fail, succeed } = setup({
      clock: recording,
      attemptTimeout: milliseconds(500),
    });
    await settle();
    await fail();
    expect(clock.pendingTimers).toBe(1);
    await clock.advance(100);
    await succeed(1);
    expect(clock.pendingTimers).toBe(1);
    expect(given.length).toBeGreaterThan(1);
    expect(given.every((it) => it?.background === true)).toBe(true);
  });

  it("adds jitter on top of the interval", async () => {
    let random = 0.5;
    const { clock, read, succeed } = setup({
      jitter: 0.2,
      random: () => random,
    });
    await settle();
    await succeed(1);
    await clock.advance(1_099);
    expect(read.calls).toBe(1);
    await clock.advance(1);
    expect(read.calls).toBe(2);
    random = 0;
    await succeed(2);
    await clock.advance(1_000);
    expect(read.calls).toBe(3);
  });

  it("goes on without jitter when the random source is broken", async () => {
    const broken = new Error("random");
    for (const random of [
      () => NaN,
      () => {
        throw broken;
      },
    ]) {
      const errors: unknown[] = [];
      const { clock, read, succeed } = setup({
        jitter: 0.5,
        random,
        onListenerError: (error) => errors.push(error),
      });
      await settle();
      await succeed(1);
      expect(errors).toHaveLength(1);
      await clock.advance(SECOND - 1);
      expect(read.calls).toBe(1);
      await clock.advance(1);
      expect(read.calls).toBe(2);
    }
  });

  // PB-016
  it("applies a new interval from the last refresh on", async () => {
    const { clock, probe, read, succeed } = setup({ every: seconds(10) });
    await settle();
    await succeed(1);
    await clock.advance(SECOND);
    await probe.update({ every: seconds(3) }).orThrow();
    await clock.advance(2 * SECOND - 1);
    expect(read.calls).toBe(1);
    await clock.advance(1);
    expect(read.calls).toBe(2);
    await succeed(2);
    await clock.advance(2 * SECOND);
    await probe.update({ every: seconds(1) }).orThrow();
    await clock.advance(0);
    expect(read.calls).toBe(3);
  });

  it("lets the default freshness and timeout follow a new interval", async () => {
    const { clock, probe, read, succeed, types } = setup({
      every: seconds(10),
      attempts: 1,
    });
    await settle();
    await succeed(1);
    await probe.update({ every: seconds(20) }).orThrow();
    await clock.advance(20 * SECOND);
    await clock.advance(19 * SECOND);
    expect(read.signals[1]?.aborted).toBe(false);
    expect(probe.current()).toMatchObject({ isFresh: true });
    await clock.advance(SECOND);
    expect(read.signals[1]?.aborted).toBe(true);
    await clock.advance(20 * SECOND);
    expect(probe.current()).toMatchObject({ isFresh: false });
    expect(types().filter((type) => type === "stale")).toHaveLength(1);
  });

  it("refuses an interval that does not work, and keeps the old one", async () => {
    const { clock, probe, read, succeed } = setup({ maxEvery: seconds(5) });
    await settle();
    await succeed(1);
    for (const every of [0, NaN, 6 * SECOND]) {
      expect(await probe.update({ every: every as never })).toMatchObject({
        ok: false,
        error: { type: "invalid-update" },
      });
    }
    await clock.advance(SECOND);
    expect(read.calls).toBe(2);
  });
});

describe("events", () => {
  // D-264
  it("announces the first value, later values, staleness and the end", async () => {
    const { clock, events, fail, probe, succeed, types } = setup({
      attempts: 1,
    });
    await settle();
    await succeed(1);
    await clock.advance(SECOND);
    await succeed(1);
    for (let round = 0; round < 4; round++) {
      await clock.advance(SECOND);
      await fail();
    }
    await probe.close().orThrow();
    const failed = ["attempt-failed", "refresh-failed"];
    expect(types()).toEqual([
      "initialized",
      "updated",
      ...failed,
      ...failed,
      "stale",
      ...failed,
      ...failed,
      "closed",
    ]);
    expect(events[0]).toMatchObject({ value: 1, generation: 1, sampledAt: 0 });
    expect(events[1]).toMatchObject({ value: 1, generation: 2 });
    expect(events.find((it) => it.type === "stale")).toMatchObject({
      generation: 2,
      sampledAt: SECOND,
      occurredAt: 4 * SECOND,
    });
  });

  it("does not let a throwing listener disturb the probe", async () => {
    const errors: unknown[] = [];
    const { clock, probe, read, succeed, types } = setup({
      onListenerError: (error) => errors.push(error),
    });
    const bug = new Error("listener");
    const unsubscribe = probe.subscribe(() => {
      throw bug;
    });
    await settle();
    await succeed(1);
    expect(errors).toEqual([bug]);
    unsubscribe();
    await clock.advance(SECOND);
    await succeed(2);
    expect(errors).toHaveLength(1);
    expect(read.calls).toBe(2);
    expect(types()).toEqual(["initialized", "updated"]);
  });

  it("keeps the order when a listener refreshes or closes", async () => {
    const clock = new VirtualClock(0);
    const read = new ManualRead();
    const probe = createProbe(read.run, { every: seconds(1), clock });
    probe.subscribe((event) => {
      if (event.type === "initialized") void probe.refresh();
      if (event.type === "updated") void probe.close();
    });
    const { types } = recordEvents(probe);
    await settle();
    read.succeed(1);
    await settle();
    expect(read.calls).toBe(2);
    read.succeed(2);
    await settle();
    expect(types()).toEqual(["initialized", "updated", "closed"]);
    expect(clock.pendingTimers).toBe(0);
  });

  it("stops when a listener closes the probe between two attempts", async () => {
    const { clock, fail, probe, read, types } = setup();
    probe.subscribe((event) => {
      if (event.type === "attempt-failed") void probe.close();
    });
    const refreshed = probe.refresh();
    await settle();
    await fail();
    expect(await refreshed).toMatchObject({
      error: { type: "cancelled", reason: "shutdown" },
    });
    await clock.advance(5 * SECOND);
    expect(read.calls).toBe(1);
    expect(types()).toEqual(["attempt-failed", "closed"]);
  });
});

describe("close", () => {
  // D-264
  it("aborts the running read and waits until it has ended", async () => {
    const { clock, fail, probe, read, types } = setup();
    const running = probe.refresh();
    await settle();
    const following = probe.refresh();
    let closed = false;
    const closing = probe.close();
    void closing.then(() => (closed = true));
    await settle();
    expect(read.signals[0]?.aborted).toBe(true);
    expect(await running).toMatchObject({
      error: { type: "cancelled", stage: "executing", reason: "shutdown" },
    });
    expect(await following).toMatchObject({
      error: { type: "cancelled", stage: "queued", reason: "shutdown" },
    });
    expect(closed).toBe(false);
    expect(clock.pendingTimers).toBe(0);
    expect(probe.snapshot().state).toBe("cancelling");
    await fail();
    expect(await closing).toMatchObject({ ok: true });
    expect(probe.snapshot().state).toBe("closed");
    expect(types()).toEqual(["closed"]);
  });

  it("lets a caller stop waiting for a read that hangs", async () => {
    const { probe } = setup();
    await settle();
    const stop = new AbortController();
    const closing = probe.close({ signal: stop.signal });
    stop.abort();
    expect(await closing).toMatchObject({ error: { type: "close-cancelled" } });
  });

  it("ignores a value that arrives after closing", async () => {
    const { probe, succeed, types } = setup();
    await settle();
    void probe.close();
    await succeed(1);
    expect(probe.current()).toEqual({ type: "empty" });
    expect(types()).toEqual(["closed"]);
  });

  it("keeps the last value and refuses more work", async () => {
    const { clock, probe, read, succeed } = setup();
    await settle();
    await succeed(1);
    await probe.close().orThrow();
    await probe.close().orThrow();
    expect(clock.pendingTimers).toBe(0);
    expect(await probe.refresh()).toMatchObject({
      error: { type: "controller-closed" },
    });
    expect(await probe.update({ every: seconds(2) })).toMatchObject({
      error: { type: "controller-closed" },
    });
    await clock.advance(10 * SECOND);
    expect(read.calls).toBe(1);
    expect(probe.current()).toMatchObject({ value: 1, isFresh: false });
  });

  // Also in the few microtasks between the wait for an attempt and its start.
  it("aborts a read that was just about to start", async () => {
    const reads = new Set<number>();
    for (let turns = 40; turns < 80; turns++) {
      const { clock, fail, probe, read } = setup();
      await settle();
      await fail();
      clock.skip(100);
      // Settles for 50 turns and then fires the timer of the second attempt.
      const firing = clock.advance(0);
      for (let turn = 0; turn < turns; turn++) await Promise.resolve();
      void probe.close();
      await firing;
      reads.add(read.calls);
      if (read.calls > 1) {
        expect(read.signals[1]?.aborted).toBe(true);
        await fail();
      }
      expect(probe.snapshot().state).toBe("closed");
    }
    expect(reads).toEqual(new Set([1, 2]));
  });

  it("closes before the first read without reading", async () => {
    const { probe, read, types } = setup();
    const refreshed = probe.refresh();
    await probe.close().orThrow();
    await settle();
    expect(read.calls).toBe(0);
    expect((await refreshed).ok).toBe(false);
    expect(types()).toEqual(["closed"]);
  });
});

const build = (options: object) => () =>
  createProbe(() => 1, {
    every: seconds(1),
    clock: new VirtualClock(),
    ...options,
  });

describe("configuration", () => {
  // PB-014
  it("refuses values that cannot work", () => {
    for (const [options, message] of [
      [{ every: 0 }, /every must be a duration above zero/],
      [{ every: undefined }, /every must be a duration above zero/],
      [{ historyCapacity: 0 }, /historyCapacity must be a whole number/],
      [{ freshFor: -1 }, /freshFor must be/],
      [{ timeout: 0 }, /timeout must be/],
      [{ attemptTimeout: 0 }, /attemptTimeout must be/],
      [{ attemptTimeout: 2_000 }, /attemptTimeout must not be longer/],
      [{ maxEvery: 500 }, /maxEvery must not be shorter/],
      [{ jitter: 2 }, /jitter must be a number from 0 to 1/],
      [{ attempts: 0 }, /attempts must be a whole number/],
      [{ delay: 1, backoff: () => 1 }, /either delay or backoff/],
      [{ onListenerError: 1 }, /onListenerError must be a function/],
      [
        { clock: undefined, scheduler: {} },
        /scheduler must come from createProbeScheduler/,
      ],
    ] as const) {
      expect(build(options)).toThrow(message);
    }
    expect(() =>
      createProbe(undefined as never, { every: seconds(1) }),
    ).toThrow(/read function must be a function/);
  });

  it("says so when the options are missing", async () => {
    for (const options of [undefined, null, 5, []]) {
      expect(() => createProbe(() => 1, options as never)).toThrow(
        /options must be an object with at least `every`/,
      );
    }
    const { probe } = setup();
    expect(await probe.update(undefined as never)).toMatchObject({
      error: { type: "invalid-update" },
    });
  });

  it("refuses a listener and close options that cannot work", () => {
    const { probe } = setup();
    expect(() => probe.subscribe(undefined as never)).toThrow(
      /listener must be a function/,
    );
    expect(() => probe.close(null as never)).toThrow(
      /close options must be an object/,
    );
    expect(probe.snapshot().state).toBe("running");
  });
});
