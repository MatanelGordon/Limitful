import { describe, expect, it } from "vitest";
import {
  createProbe,
  createProbeScheduler,
  milliseconds,
  type ProbeOptions,
  type ProbeSchedulerOptions,
  seconds,
} from "../src/index.js";
import { ManualRead } from "./support/reads.js";
import { recordEvents } from "./support/tasks.js";
import { settle, VirtualClock } from "./support/virtual-clock.js";

const SECOND = 1_000;

function setup(options: ProbeSchedulerOptions = {}) {
  const clock = new VirtualClock(0);
  const scheduler = createProbeScheduler({ clock, ...options });
  const add = (probeOptions: Partial<ProbeOptions> = {}) => {
    const read = new ManualRead();
    const probe = createProbe(read.run, {
      every: seconds(1),
      scheduler,
      ...probeOptions,
    });
    return { probe, read };
  };
  return { add, clock, scheduler };
}

// PB-015
it("shares one timer between probes that stay independent", async () => {
  const { add, clock } = setup();
  const a = add({ every: seconds(1), freshFor: seconds(1) });
  const b = add({ every: seconds(5) });
  await settle();
  a.read.succeed(1);
  b.read.succeed(2);
  await settle();
  expect(clock.pendingTimers).toBe(1);
  await clock.advance(SECOND);
  expect(a.probe.current()).toMatchObject({ value: 1, isFresh: false });
  expect(b.probe.current()).toMatchObject({ value: 2, isFresh: true });
  a.read.fail(new Error("down"));
  await settle();
  expect(a.probe.snapshot().isRefreshing).toBe(true);
  expect(b.probe.snapshot()).toMatchObject({ isRefreshing: false });
  await a.probe.close({ signal: AbortSignal.abort() });
  await clock.advance(4 * SECOND);
  expect(b.read.calls).toBe(2);
});

// PB-016
it("wakes for the earliest due probe, not on a common grid", async () => {
  const { clock, scheduler } = setup();
  const at = new Map<string, number[]>();
  const quick = (name: string, options: Partial<ProbeOptions>) => {
    at.set(name, []);
    return createProbe(
      () => {
        at.get(name)?.push(clock.now());
        return 1;
      },
      { every: seconds(1), scheduler, freshFor: seconds(999), ...options },
    );
  };
  quick("prime", { every: milliseconds(700) });
  quick("jittered", {
    every: milliseconds(1_000),
    jitter: 0.1,
    random: () => 0.5,
  });
  const changed = quick("changed", { every: seconds(60) });
  await clock.advance(1_500);
  await changed.update({ every: milliseconds(1_600) });
  await clock.advance(700);
  expect(at.get("prime")).toEqual([0, 700, 1_400, 2_100]);
  expect(at.get("jittered")).toEqual([0, 1_050, 2_100]);
  expect(at.get("changed")).toEqual([0, 1_600]);
  expect(clock.pendingTimers).toBe(1);
});

// PB-017
it("starts every due probe at once without a cap", async () => {
  const { add, clock } = setup();
  const probes = Array.from({ length: 20 }, () =>
    add({ timeout: seconds(60) }),
  );
  await settle();
  expect(probes.every(({ read }) => read.running === 1)).toBe(true);
  await clock.advance(10 * SECOND);
  expect(probes.every(({ read }) => read.calls === 1)).toBe(true);
});

describe("with maxConcurrentRefreshes", () => {
  // PB-018
  it("keeps due probes waiting and reads each of them once", async () => {
    const { add, clock } = setup({ maxConcurrentRefreshes: 2 });
    const a = add();
    const b = add();
    const c = add();
    await settle();
    expect([a, b, c].map((it) => it.read.calls)).toEqual([1, 1, 0]);
    const { types } = recordEvents(c.probe);
    a.read.succeed(1);
    await settle();
    expect(c.read.calls).toBe(1);
    // `a` comes due several times while the others hold both places.
    c.read.succeed(1);
    await settle();
    expect(types()).toEqual(["initialized"]);
    const d = add({ timeout: seconds(60) });
    await settle();
    expect(d.read.calls).toBe(1);
    await clock.advance(900);
    b.read.succeed(1);
    await settle();
    const e = add({ timeout: seconds(60) });
    await settle();
    expect(e.read.calls).toBe(1);
    await clock.advance(5 * SECOND);
    expect(a.read.calls).toBe(1);
    expect(a.probe.snapshot().lastFailure).toMatchObject({
      error: { type: "timed-out", stage: "queue-wait" },
    });
    d.read.succeed(1);
    await settle();
    expect(a.read.calls).toBe(2);
    a.read.succeed(2);
    await settle();
    expect(a.read.calls).toBe(2);
  });

  // D-264: `timeout` bounds the whole refresh, also the wait for a place
  it("reports that no place came free, and reads as soon as one does", async () => {
    const { add, clock } = setup({ maxConcurrentRefreshes: 1 });
    const hung = add({ timeout: seconds(60) });
    const b = add({ maxEvery: seconds(60) });
    const c = add({ timeout: seconds(60) });
    const { events, types } = recordEvents(b.probe);
    const refreshed = b.probe.refresh();
    await clock.advance(SECOND);
    const error = { type: "timed-out", stage: "queue-wait" };
    expect(await refreshed).toMatchObject({ ok: false, error });
    expect(events).toMatchObject([{ type: "refresh-failed", error }]);
    await clock.advance(2 * SECOND);
    expect(types()).toEqual(Array(3).fill("refresh-failed"));
    expect(b.read.calls).toBe(0);
    // It kept its turn before `c`, and its source is not seen as down.
    hung.read.succeed(1);
    await settle();
    expect([b.read.calls, c.read.calls]).toEqual([1, 0]);
    b.read.fail();
    await settle();
    expect(events.at(-1)).toMatchObject({
      type: "attempt-failed",
      nextDelay: 100,
    });
  });

  it("does not blame the source for time lost in line", async () => {
    const { add, clock } = setup({ maxConcurrentRefreshes: 1 });
    const a = add({ timeout: seconds(60) });
    const b = add({ maxEvery: seconds(60) });
    await clock.advance(900);
    a.read.succeed(1);
    await settle();
    expect(b.read.calls).toBe(1);
    await clock.advance(100);
    expect(b.read.signals[0]?.aborted).toBe(true);
    expect(b.probe.snapshot().lastFailure).toMatchObject({
      error: { type: "timed-out", stage: "refresh" },
    });
    await a.probe.close();
    b.read.fail();
    await clock.advance(SECOND);
    expect(b.read.calls).toBe(2);
    b.read.fail();
    await clock.advance(100);
    // All attempts again.
    expect(b.read.calls).toBe(3);
  });

  it("leaves the line when a wait ends while the scheduler drains", async () => {
    const { add, clock, scheduler } = setup({ maxConcurrentRefreshes: 1 });
    const hung = add();
    const b = add();
    await settle();
    const refreshed = b.probe.refresh();
    const closing = scheduler.close();
    await clock.advance(SECOND);
    expect(await refreshed).toMatchObject({ error: { stage: "queue-wait" } });
    expect(b.probe.snapshot().state).toBe("closed");
    hung.read.succeed(1);
    await closing.orThrow();
    expect(b.read.calls).toBe(0);
    expect(clock.pendingTimers).toBe(0);
  });

  it("frees the place while a probe waits for its next attempt", async () => {
    const { add, clock } = setup({ maxConcurrentRefreshes: 1 });
    const a = add({ timeout: seconds(60) });
    const b = add({ timeout: seconds(60) });
    const c = add({ timeout: seconds(60) });
    await settle();
    a.read.fail();
    await settle();
    expect(b.read.calls).toBe(1);
    await clock.advance(100);
    expect(a.read.calls).toBe(1);
    b.read.succeed(1);
    await settle();
    // The second attempt of `a` goes before the first of `c`.
    expect([a.read.calls, c.read.calls]).toEqual([2, 0]);
    a.read.succeed(1);
    await settle();
    expect(c.read.calls).toBe(1);
  });

  it("gives the place on when a waiting attempt is aborted", async () => {
    const { add, clock } = setup({ maxConcurrentRefreshes: 1 });
    const a = add({ timeout: milliseconds(300) });
    const b = add({ timeout: seconds(60) });
    await settle();
    a.read.fail();
    await clock.advance(300);
    expect(a.probe.snapshot().lastFailure).toMatchObject({
      error: { type: "timed-out" },
    });
    b.read.succeed(1);
    await settle();
    const c = add();
    await settle();
    expect(c.read.calls).toBe(1);
  });

  it("gives the place on when the probe closes just as it gets one", async () => {
    const { add, clock, scheduler } = setup({ maxConcurrentRefreshes: 2 });
    const a = add();
    const x = add();
    await settle();
    a.read.fail();
    await settle();
    const y = add();
    await clock.advance(100);
    const closesA = new ManualRead();
    createProbe(
      (context) => {
        void a.probe.close();
        return closesA.run(context);
      },
      { every: seconds(1), scheduler },
    );
    x.read.succeed(1);
    y.read.succeed(1);
    await settle();
    expect([a.read.calls, closesA.calls]).toEqual([1, 1]);
    expect(a.probe.snapshot().state).toBe("closed");
    const c = add();
    await settle();
    expect(c.read.calls).toBe(1);
  });

  it("holds the place until an abandoned read has really ended", async () => {
    const { add, clock } = setup({ maxConcurrentRefreshes: 1 });
    const a = add({ attempts: 1 });
    const b = add();
    await clock.advance(SECOND);
    expect(a.read.signals[0]?.aborted).toBe(true);
    expect(b.read.calls).toBe(0);
    a.read.fail();
    await settle();
    expect(b.read.calls).toBe(1);
  });

  it("forgets a probe that closes while it waits", async () => {
    const { add } = setup({ maxConcurrentRefreshes: 1 });
    const a = add();
    const b = add();
    await settle();
    const refreshed = b.probe.refresh();
    await b.probe.close().orThrow();
    expect(await refreshed).toMatchObject({
      error: { type: "cancelled", stage: "queued" },
    });
    a.read.succeed(1);
    await settle();
    expect(b.read.calls).toBe(0);
  });
});

describe("close", () => {
  it("cancels every probe with cancel-pending", async () => {
    const { add, clock, scheduler } = setup();
    const a = add();
    const b = add();
    await settle();
    b.read.succeed(1);
    await settle();
    const closing = scheduler.close({ mode: "cancel-pending" });
    expect(a.read.signals[0]?.aborted).toBe(true);
    a.read.fail();
    await closing.orThrow();
    expect(a.probe.snapshot().state).toBe("closed");
    expect(b.probe.snapshot().state).toBe("closed");
    expect(clock.pendingTimers).toBe(0);
    expect(() => add()).toThrow(/scheduler is closed/);
  });

  it("finishes running and requested refreshes when it drains", async () => {
    const { add, clock, scheduler } = setup({ maxConcurrentRefreshes: 1 });
    const a = add();
    const b = add();
    const c = add();
    await settle();
    const requested = a.probe.refresh();
    const waiting = b.probe.refresh();
    const closing = scheduler.close();
    expect(await a.probe.refresh()).toMatchObject({
      error: { type: "controller-closed" },
    });
    a.read.fail();
    await clock.advance(100);
    // `b` was already waiting for a place, `a` still has attempts.
    b.read.succeed(2);
    await settle();
    a.read.succeed(1);
    await settle();
    a.read.succeed(3);
    expect(await waiting.orThrow()).toBe(2);
    expect(await requested.orThrow()).toBe(3);
    await closing.orThrow();
    // Nobody asked for the refresh that `c` was due for.
    expect(c.read.calls).toBe(0);
    expect(clock.pendingTimers).toBe(0);
  });

  it("escalates a drain to cancel-pending", async () => {
    const { add, scheduler } = setup();
    const a = add();
    await settle();
    const draining = scheduler.close();
    await settle();
    expect(a.read.signals[0]?.aborted).toBe(false);
    void scheduler.close({ mode: "cancel-pending" });
    expect(a.read.signals[0]?.aborted).toBe(true);
    a.read.fail();
    expect((await draining).ok).toBe(true);
  });

  it("does not wait for probes that are closed already", async () => {
    const { add, scheduler } = setup();
    const a = add();
    await a.probe.close().orThrow();
    await scheduler.close().orThrow();
  });
});

// PB-014
it("refuses a configuration that cannot work", () => {
  expect(() => createProbeScheduler({ maxConcurrentRefreshes: 0 })).toThrow(
    /maxConcurrentRefreshes must be a whole number/,
  );
  expect(() =>
    createProbeScheduler({ maxConcurrentRefreshes: Infinity }),
  ).not.toThrow();
  const { add } = setup();
  expect(() => add({ clock: new VirtualClock() })).toThrow(
    /clock belongs to the scheduler/,
  );
});
