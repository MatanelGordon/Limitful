import { describe, expect, it } from "vitest";
import {
  type Clock,
  createInMemorySynchronization,
  createRateController,
  createThroughputController,
  milliseconds,
} from "../src/index.js";
import { item, ManualTask, recordEvents } from "./support/tasks.js";
import { settle, VirtualClock } from "./support/virtual-clock.js";

const ENDED_IN_BETWEEN = [
  "job-queued",
  "job-started",
  "slot-acquired",
  "job-finished",
  "slot-released",
];

/** A controller whose only slot is taken by call 1, with call 2 in the queue. */
function setupSlot(
  options: Partial<Parameters<typeof createRateController>[0]> = {},
) {
  const controller = createRateController({ concurrency: 1, ...options });
  const task = new ManualTask();
  const run = controller.wrap(task.run);
  const abort = new AbortController();
  const first = run(item(1), { id: "1" });
  const { events } = recordEvents(controller);
  const second = run(item(2), { id: "2", signal: abort.signal });
  /** Ends call 1 and calls `work` after call 2 has its turn and before its task is called. */
  const inBetween = async (work: () => void): Promise<void> => {
    const user = (async () => {
      await first;
      // The freed slot is given away in the microtask after the result.
      await Promise.resolve();
      work();
    })();
    task.succeed(1);
    await user;
    await settle();
  };
  const eventsOfSecond = () =>
    events.flatMap((it) => ("jobId" in it && it.jobId === "2" ? it.type : []));
  return {
    abort,
    controller,
    eventsOfSecond,
    inBetween,
    run,
    second,
    task,
  };
}

/** A controller without credits, with calls 1 to 3 in the queue. */
function setupCredits(clock: Clock = new VirtualClock()) {
  const controller = createThroughputController({
    limit: 10,
    per: milliseconds(1000),
    strategy: { type: "sliding-window" },
    quota: { type: "manual", capacity: 10, initialCredits: 0 },
    executionTimeout: milliseconds(50),
    clock,
  });
  const task = new ManualTask();
  const run = controller.wrap(task.run);
  const abort = new AbortController();
  const { types } = recordEvents(controller);
  const calls = [1, 2, 3].map((id) => run(item(id), { signal: abort.signal }));
  return { abort, calls, controller, run, task, types };
}

// JO-039, QA-012: a call that waited has its turn first, and its task is called a
// microtask later. A call that ends in between counts as started.
describe("a call that ends between its turn and its task", () => {
  it("is cancelled as running, and gives its slot back once", async () => {
    const setup = setupSlot();
    const { controller, run, task } = setup;
    await setup.inBetween(() => setup.abort.abort());
    expect(await setup.second).toMatchObject({
      error: { type: "cancelled", stage: "executing", reason: "caller" },
    });
    expect(task.started).toEqual([1]);
    expect(setup.eventsOfSecond()).toEqual(ENDED_IN_BETWEEN);
    expect(controller.snapshot()).toMatchObject({
      inFlight: 0,
      queued: 0,
      totals: { accepted: 2, started: 2, succeeded: 1, cancelled: 1 },
    });
    // The slot is free again, and only one is.
    void run(item(3));
    void run(item(4));
    expect(task.started).toEqual([1, 3]);
  });

  it("is cancelled as running by a close that cancels", async () => {
    const setup = setupSlot();
    const { controller, task } = setup;
    let closed: PromiseLike<unknown> | undefined;
    await setup.inBetween(() => {
      closed = controller.close({ mode: "cancel-pending" });
    });
    expect(await setup.second).toMatchObject({
      error: { type: "cancelled", stage: "executing", reason: "shutdown" },
    });
    expect(await closed).toMatchObject({ ok: true });
    expect(task.started).toEqual([1]);
    expect(setup.eventsOfSecond()).toEqual(ENDED_IN_BETWEEN);
    expect(controller.snapshot()).toMatchObject({
      state: "closed",
      inFlight: 0,
      totals: { started: 2, cancelled: 1 },
    });
  });

  it("is still called if the controller only drains", async () => {
    const setup = setupSlot();
    const { controller, task } = setup;
    await setup.inBetween(() => void controller.close({ mode: "drain" }));
    expect(task.started).toEqual([1, 2]);
    task.succeed(2);
    expect(await setup.second).toMatchObject({ ok: true });
  });

  it("gives a shared slot back to the scope", async () => {
    const { scope } = createInMemorySynchronization();
    const synchronization = scope("shared");
    const controller = createRateController({
      concurrency: 1,
      synchronization,
    });
    const other = createRateController({ concurrency: 1, synchronization });
    const task = new ManualTask();
    const abort = new AbortController();
    void controller.wrap(task.run)(item(1));
    await settle();
    const second = controller.wrap(task.run)(item(2), { signal: abort.signal });
    // With a scope, the answer to its claim decides when a call has its turn.
    controller.subscribe((event) => {
      if (event.type === "job-started") queueMicrotask(() => abort.abort());
    });
    task.succeed(1);
    await settle();
    expect(await second).toMatchObject({
      error: { type: "cancelled", stage: "executing" },
    });
    expect(controller.snapshot()).toMatchObject({ inFlight: 0, queued: 0 });
    void other.wrap(task.run)(item(3));
    await settle();
    expect(task.started).toEqual([1, 3]);
  });

  // TC-006, TC-014
  it("keeps the credits it spent", async () => {
    const { abort, calls, controller, task, types } = setupCredits();
    void controller.adjustQuota({ type: "set", credits: 3 });
    abort.abort();
    for (const call of calls) {
      expect(await call).toMatchObject({
        error: { type: "cancelled", stage: "executing" },
      });
    }
    await settle();
    expect(task.started).toEqual([]);
    expect(types().filter((it) => it === "credits-spent")).toHaveLength(3);
    expect(controller.snapshot()).toMatchObject({
      inFlight: 0,
      spentCredits: 3,
      quota: { balance: 0 },
      totals: { started: 3, cancelled: 3 },
    });
  });

  // QA-014: only code that blocks for longer than the timeout can cause this
  it("can time out as running", async () => {
    const clock = new VirtualClock();
    const { calls, controller, run, task } = setupCredits(clock);
    void controller.adjustQuota({ type: "set", credits: 3 });
    clock.skip(50);
    void run(item(4));
    for (const call of calls) {
      expect(await call).toMatchObject({
        error: { type: "timed-out", stage: "execution" },
      });
    }
    await settle();
    expect(task.started).toEqual([]);
    expect(controller.snapshot()).toMatchObject({
      spentCredits: 3,
      totals: { started: 3, timedOut: 3 },
    });
  });

  it("is not called if a listener ends it at its turn, also without a wait", async () => {
    const controller = createRateController({ concurrency: 1 });
    const task = new ManualTask();
    const abort = new AbortController();
    controller.subscribe((event) => {
      if (event.type === "job-started") abort.abort();
    });
    const call = controller.wrap(task.run)(item(1), { signal: abort.signal });
    expect(await call).toMatchObject({
      error: { type: "cancelled", stage: "executing" },
    });
    expect(task.started).toEqual([]);
    expect(controller.snapshot()).toMatchObject({
      inFlight: 0,
      totals: { started: 1, cancelled: 1 },
    });
  });
});

describe("the time between a turn and its task", () => {
  // JO-039
  it("is one microtask for a call that waited, and none for one that did not", async () => {
    const { calls, controller, run, task } = setupCredits();
    void controller.adjustQuota({ type: "set", credits: 4 });
    expect(controller.snapshot().totals.started).toBe(3);
    expect(task.started).toEqual([]);
    void run(item(4));
    expect(task.started).toEqual([4]);
    await Promise.resolve();
    expect(task.started).toEqual([4, 1, 2, 3]);
    task.succeedAll();
    await Promise.all(calls);
  });
});
