import { describe, expect, it } from "vitest";
import { milliseconds, seconds } from "../src/index.js";
import { setupScheduler } from "./support/reads.js";
import { recordEvents } from "./support/tasks.js";
import { settle } from "./support/virtual-clock.js";

const SECOND = 1_000;
const MINUTE = seconds(60);

/** Probes that share one place. */
const setup = () => setupScheduler({ maxConcurrentRefreshes: 1 });

describe("the line for a place", () => {
  // PB-018, D-177
  it("has no shortcut for a probe whose read hung", async () => {
    const { add, clock } = setup();
    const hung = add();
    const b = add({ timeout: MINUTE });
    const c = add({ timeout: MINUTE });
    const calls = () => [hung, b, c].map(({ read }) => read.calls);
    await clock.advance(2_500);
    expect(hung.probe.snapshot().isRefreshing).toBe(true);
    hung.read.fail();
    await settle();
    expect(calls()).toEqual([1, 1, 0]);
    // It waits for its turn, also when its refresh runs out of time meanwhile.
    await clock.advance(SECOND);
    const d = add({ timeout: MINUTE });
    await settle();
    b.read.succeed(1);
    await settle();
    expect(calls()).toEqual([1, 1, 1]);
    c.read.succeed(1);
    await settle();
    expect(calls()).toEqual([2, 1, 1]);
    hung.read.succeed(1);
    await settle();
    expect(d.read.calls).toBe(1);
  });

  // PB-003
  it("shows a waiting probe as refreshing", async () => {
    const { add, clock } = setup();
    const a = add({ every: MINUTE });
    const b = add({ every: MINUTE });
    await settle();
    expect(b.probe.snapshot()).toMatchObject({
      isRefreshing: true,
      lastAttemptAt: undefined,
    });
    await clock.advance(SECOND);
    a.read.succeed(1);
    await settle();
    expect(a.probe.snapshot().isRefreshing).toBe(false);
    b.read.succeed(1);
    await settle();
    expect(b.probe.snapshot().isRefreshing).toBe(false);
  });
});

/** True if the next refresh makes more than one attempt, so the source counts as up. */
async function triesAgain(
  { clock }: ReturnType<typeof setup>,
  { probe, read }: ReturnType<ReturnType<typeof setup>["add"]>,
): Promise<boolean> {
  void probe.refresh();
  await settle();
  const { calls } = read;
  read.fail();
  await clock.advance(100);
  return read.calls > calls;
}

describe("a refresh that runs out of time", () => {
  it("counts as a failure of the source if it hardly waited", async () => {
    const all = setup();
    const { add, clock } = all;
    const a = add({ every: MINUTE });
    const b = add({ every: MINUTE, timeout: seconds(1) });
    await clock.advance(1);
    a.read.succeed(1);
    await clock.advance(999);
    expect(b.probe.snapshot().lastFailure).toMatchObject({
      error: { type: "timed-out", stage: "refresh" },
    });
    b.read.fail();
    await settle();
    expect(await triesAgain(all, b)).toBe(false);
  });

  it("is not held against the source if a later attempt waited", async () => {
    const all = setup();
    const { add, clock } = all;
    const b = add({ every: MINUTE, timeout: seconds(1) });
    const a = add({ every: MINUTE });
    await settle();
    b.read.fail();
    await clock.advance(SECOND);
    expect(b.probe.snapshot().lastFailure).toMatchObject({
      error: { type: "timed-out", stage: "refresh", errors: [{}] },
    });
    a.read.succeed(1);
    await settle();
    expect(await triesAgain(all, b)).toBe(true);
  });

  it("counts the time in which its last read still hung", async () => {
    const all = setup();
    const { add, clock } = all;
    const a = add({ every: MINUTE, timeout: seconds(1) });
    const b = add({ every: MINUTE });
    await clock.advance(SECOND);
    const refreshed = a.probe.refresh();
    await clock.advance(900);
    a.read.fail();
    await clock.advance(100);
    expect(b.read.calls).toBe(1);
    // 900 ms of the source, and 100 ms in line.
    expect(await refreshed).toMatchObject({
      error: { type: "timed-out", stage: "refresh" },
    });
    b.read.succeed(1);
    await settle();
    expect(a.read.calls).toBe(2);
    a.read.fail();
    await clock.advance(100);
    expect(a.read.calls).toBe(2);
  });
});

describe("a wait that goes on", () => {
  it("is reported at most once per interval", async () => {
    const { add, clock } = setup();
    const hung = add({ timeout: MINUTE });
    const b = add({ timeout: milliseconds(100) });
    const { events, types } = recordEvents(b.probe);
    await clock.advance(5 * SECOND);
    expect(types()).toEqual(Array(5).fill("refresh-failed"));
    expect(events.map((it) => it.occurredAt)).toEqual([
      100, 1_100, 2_100, 3_100, 4_100,
    ]);
    // A caller still gets an answer in time.
    const refreshed = b.probe.refresh();
    await clock.advance(100);
    expect(await refreshed).toMatchObject({
      error: { type: "timed-out", stage: "queue-wait" },
    });
    hung.read.succeed(1);
    await settle();
    expect(b.read.calls).toBe(1);
  });

  it("does not hide the last error of the source", async () => {
    const { add, clock } = setup();
    const b = add({ attempts: 1 });
    add({ timeout: MINUTE });
    const { events } = recordEvents(b.probe);
    await settle();
    b.read.fail();
    await clock.advance(3 * SECOND);
    expect(events.at(-1)).toMatchObject({
      type: "refresh-failed",
      error: { stage: "queue-wait" },
    });
    expect(b.probe.snapshot().lastFailure).toMatchObject({
      failedAt: 0,
      error: { type: "retry-exhausted" },
    });
  });
});
