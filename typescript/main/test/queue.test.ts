import { describe, expect, it } from "vitest";
import {
  createRateController,
  milliseconds,
  type Overflow,
  type RateControllerOptions,
  startWithin,
} from "../src/index.js";
import { item, ManualTask, recordEvents } from "./support/tasks.js";
import { settle, VirtualClock } from "./support/virtual-clock.js";

const wait = (maxWaiting: number | "unbounded", timeout?: number): Overflow =>
  timeout === undefined
    ? { type: "wait", maxWaiting }
    : {
        type: "wait",
        maxWaiting,
        preAdmissionTimeout: milliseconds(timeout),
      };

function setup(options: Partial<RateControllerOptions> = {}) {
  const clock = new VirtualClock();
  const controller = createRateController({
    concurrency: 1,
    clock,
    ...options,
  });
  const task = new ManualTask();
  return { clock, controller, task, run: controller.wrap(task.run) };
}

describe("queue and admission", () => {
  // QA-001: submissions below capacity are accepted
  // QA-002: a full queue refuses at once
  // QA-003: rejecting is the default
  // QA-010: depth never exceeds the maximum
  // QA-011: the newcomer is refused, never the oldest
  it("rejects the newcomer when the queue is full", async () => {
    const { controller, run, task } = setup({ maxQueued: 2 });
    const kept = [1, 2, 3].map((id) => run(item(id)));
    expect(controller.snapshot().queued).toBe(2);
    expect(await run(item(4), { id: "d" })).toMatchObject({
      ok: false,
      error: { type: "queue-full", jobId: "d" },
    });
    for (const id of [1, 2, 3]) {
      task.succeed(id);
      await settle();
    }
    expect((await Promise.all(kept)).map((it) => it.ok)).toEqual([
      true,
      true,
      true,
    ]);
    expect(task.started).toEqual([1, 2, 3]);
  });

  // QA-022: the default bound is 1024
  it("queues 1,024 calls by default and rejects the next", async () => {
    const { controller, run } = setup();
    for (let id = 0; id <= 1_024; id++) void run(item(id));
    expect(controller.snapshot().queued).toBe(1_024);
    expect(await run(item(-1))).toMatchObject({
      error: { type: "queue-full" },
    });
  });

  // QA-004: a waiting caller enters when room frees
  // QA-005: a full waiting room refuses the newcomer
  // ER-003: the two refusals are distinguishable
  it("lets a bounded number of callers wait for room", async () => {
    const { controller, run, task } = setup({
      maxQueued: 1,
      overflow: wait(1),
    });
    void run(item(1));
    void run(item(2));
    const waiting = run(item(3));
    expect(controller.snapshot()).toMatchObject({
      queued: 1,
      waitingForQueue: 1,
    });
    expect(await run(item(4))).toMatchObject({
      error: { type: "waiting-room-full" },
    });
    for (const id of [1, 2, 3]) {
      task.succeed(id);
      await settle();
    }
    expect((await waiting).ok).toBe(true);
    expect(controller.snapshot().waitingForQueue).toBe(0);
  });

  // QA-020: unbounded waiting is explicit and reports that the memory bound is gone
  it("warns about unbounded waiting", async () => {
    const warnings: string[] = [];
    const { controller, run } = setup({
      maxQueued: 1,
      overflow: wait("unbounded"),
      onWarning: (warning) => warnings.push(warning.code),
    });
    for (let id = 0; id < 5_000; id++) void run(item(id));
    expect(controller.snapshot().waitingForQueue).toBe(4_998);
    expect(warnings).toEqual(["unbounded-waiting"]);
    expect(controller.warnings[0]?.message).toContain("overflow.maxWaiting");
    expect(setup().controller.warnings).toEqual([]);
  });

  // QA-007: cancelling while waiting for room removes the request for good
  it("removes a cancelled caller from the waiting room", async () => {
    const { controller, run, task } = setup({
      maxQueued: 1,
      overflow: wait(5),
    });
    const abort = new AbortController();
    void run(item(1));
    void run(item(2));
    const waiting = run(item(3), { signal: abort.signal });
    abort.abort();
    expect(await waiting).toMatchObject({
      error: { type: "cancelled", stage: "pre-admission", reason: "caller" },
    });
    expect(controller.snapshot().waitingForQueue).toBe(0);
    for (const id of [1, 2]) {
      task.succeed(id);
      await settle();
    }
    expect(task.started).toEqual([1, 2]);
  });

  // QA-007
  it("does not queue a waiting caller whose signal has aborted", async () => {
    const { controller, run, task } = setup({
      maxQueued: 1,
      overflow: wait(5),
    });
    const { events } = recordEvents(controller);
    const [first, second] = [new AbortController(), new AbortController()];
    // Makes room, and looks at the queue, before the controller hears of it.
    second.signal.addEventListener("abort", () => {
      first.abort();
      void run(item(4), { id: "4" });
    });
    void run(item(1), { id: "1" });
    void run(item(2), { id: "2", signal: first.signal });
    const waiting = run(item(3), { id: "3", signal: second.signal });
    second.abort();
    expect(await waiting).toMatchObject({
      error: { type: "cancelled", stage: "pre-admission", reason: "caller" },
    });
    expect(
      events.flatMap((it) => (it.type === "job-queued" ? it.jobId : [])),
    ).toEqual(["2", "4"]);
    task.succeed(1);
    await settle();
    expect(task.started).toEqual([1, 4]);
  });

  // QA-008: an expired queue wait removes the job for good
  // QA-012, JO-021: every job ends exactly once
  it("times out a queued job exactly at its deadline", async () => {
    const { clock, controller, run, task } = setup({
      queueWaitTimeout: milliseconds(100),
    });
    const { events } = recordEvents(controller);
    void run(item(1));
    const queued = run(item(2), { id: "b" });
    await clock.advance(99);
    expect(controller.snapshot().queued).toBe(1);
    await clock.advance(1);
    expect(await queued).toMatchObject({
      error: { type: "timed-out", stage: "queue-wait", jobId: "b" },
    });
    task.succeed(1);
    await settle();
    expect(task.started).toEqual([1]);
    expect(
      events.filter((it) => it.type === "job-finished" && it.jobId === "b"),
    ).toHaveLength(1);
    expect(clock.pendingTimers).toBe(0);
  });

  // QA-009: a cancelled queued job never runs
  // JO-012: priority does not change that
  it("never starts a cancelled queued job", async () => {
    const { controller, run, task } = setup();
    const abort = new AbortController();
    void run(item(1));
    const cancelled = run(item(2), { signal: abort.signal, priority: 5 });
    void run(item(3));
    abort.abort();
    expect(await cancelled).toMatchObject({
      error: { type: "cancelled", stage: "queued" },
    });
    expect(controller.snapshot().queued).toBe(1);
    task.succeed(1);
    await settle();
    expect(task.started).toEqual([1, 3]);
  });

  it("refuses a call whose signal is already aborted", async () => {
    const { run, task } = setup();
    expect(await run(item(1), { signal: AbortSignal.abort() })).toMatchObject({
      error: { type: "cancelled", stage: "pre-admission" },
    });
    expect(task.started).toEqual([]);
  });

  // QA-013: the wait for room has its own timeout
  it("times out a caller that waits for room", async () => {
    const { clock, run } = setup({ maxQueued: 1, overflow: wait(5, 50) });
    void run(item(1));
    void run(item(2));
    const waiting = run(item(3));
    await clock.advance(50);
    expect(await waiting).toMatchObject({
      error: { type: "timed-out", stage: "pre-admission" },
    });
  });

  // QA-014: an execution timeout aborts the task's signal and releases the caller
  // INV-4: the slot stays taken until the task really ends
  it("keeps the slot of a timed-out task until it ends", async () => {
    const { clock, controller, run, task } = setup({
      executionTimeout: milliseconds(30),
    });
    const first = run(item(1));
    void run(item(2));
    await clock.advance(29);
    expect(task.contexts.get(1)?.signal.aborted).toBe(false);
    await clock.advance(1);
    expect(await first).toMatchObject({
      error: { type: "timed-out", stage: "execution" },
    });
    expect(task.contexts.get(1)?.signal.aborted).toBe(true);
    expect(controller.snapshot().inFlight).toBe(1);
    expect(task.started).toEqual([1]);

    task.succeed(1);
    await settle();
    expect(task.started).toEqual([1, 2]);
  });

  // QA-023: without an execution timeout work runs as long as it needs
  it("never times out running work by default", async () => {
    const { clock, run, task } = setup();
    const call = run(item(1));
    await clock.advance(1_000_000_000);
    task.succeed(1);
    expect((await call).ok).toBe(true);
  });

  // QA-015: each timeout stage counts only its own stage
  it("applies the three timeouts independently", async () => {
    const { clock, run, task } = setup({
      maxQueued: 1,
      overflow: wait(5, 10),
      queueWaitTimeout: milliseconds(100),
      executionTimeout: milliseconds(1_000),
    });
    void run(item(1));
    void run(item(2));
    const third = run(item(3));
    await clock.advance(9);
    task.succeed(1);
    await settle();
    // Third entered the queue at 9 ms. Only its queue wait counts from here.
    await clock.advance(99);
    task.succeed(2);
    await settle();
    expect(task.started).toEqual([1, 2, 3]);
    await clock.advance(999);
    task.succeed(3);
    expect((await third).ok).toBe(true);
  });

  // QA-017: a timeout and a free slot at the same moment give one outcome
  it("never starts an expired job when its timer is late", async () => {
    const { clock, run, task } = setup({ queueWaitTimeout: milliseconds(10) });
    void run(item(1));
    const expired = run(item(2));
    await settle();
    clock.skip(10);
    task.succeed(1);
    await settle();
    expect(await expired).toMatchObject({ error: { type: "timed-out" } });
    expect(task.started).toEqual([1]);
  });

  // QA-021 as changed by D-248: cancelling a running call releases the caller at
  // once, aborts the task's signal, and discards the task's later result
  it("aborts a running task when its caller cancels", async () => {
    const { controller, run, task } = setup();
    const abort = new AbortController();
    const reason = new Error("user left");
    const call = run(item(1), { signal: abort.signal });
    void run(item(2));
    await settle();
    abort.abort(reason);
    expect(await call).toMatchObject({
      error: { type: "cancelled", stage: "executing", reason: "caller" },
    });
    const signal = task.contexts.get(1)?.signal;
    expect(signal?.aborted).toBe(true);
    expect(signal?.reason).toBe(reason);
    expect(controller.snapshot()).toMatchObject({ inFlight: 1, queued: 1 });

    task.succeed(1);
    await settle();
    expect(task.started).toEqual([1, 2]);
    expect(controller.snapshot().totals).toMatchObject({
      cancelled: 1,
      succeeded: 0,
    });
  });

  it("stops listening to the caller's signal once the call is over", async () => {
    const { run, task } = setup();
    const abort = new AbortController();
    let listeners = 0;
    const { addEventListener, removeEventListener } = abort.signal;
    abort.signal.addEventListener = (...args: unknown[]) => {
      listeners++;
      addEventListener.apply(abort.signal, args as never);
    };
    abort.signal.removeEventListener = (...args: unknown[]) => {
      listeners--;
      removeEventListener.apply(abort.signal, args as never);
    };
    const call = run(item(1), { signal: abort.signal });
    expect(listeners).toBe(1);
    task.succeed(1);
    await call;
    expect(listeners).toBe(0);
  });

  it("accepts a call in the moment after a slot frees, even with a full queue", async () => {
    const { run, task } = setup({ maxQueued: 1 });
    const first = run(item(1));
    void run(item(2));
    task.succeed(1);
    await first;
    const late = run(item(3));
    await settle();
    task.succeed(2);
    await settle();
    task.succeed(3);
    expect((await late).ok).toBe(true);
  });

  // JO-020: a start deadline expires in the queue
  // JO-019: a rate controller accepts it, because it cannot compute the wait
  it("expires a start deadline in the queue", async () => {
    const { clock, controller, run, task } = setup({
      queueWaitTimeout: milliseconds(500),
    });
    void run(item(1));
    const call = run(item(2), { startDeadline: startWithin(milliseconds(20)) });
    expect(controller.snapshot().queued).toBe(1);
    await clock.advance(20);
    expect(await call).toMatchObject({
      error: { type: "timed-out", stage: "queue-wait" },
    });
    task.succeed(1);
    await settle();
    expect(task.started).toEqual([1]);
  });

  it("counts a start deadline from submission, also in the waiting room", async () => {
    const { clock, run, task } = setup({ maxQueued: 1, overflow: wait(5) });
    void run(item(1));
    void run(item(2));
    const call = run(item(3), { startDeadline: startWithin(milliseconds(20)) });
    await clock.advance(15);
    task.succeed(1);
    await settle();
    await clock.advance(5);
    expect(await call).toMatchObject({
      error: { type: "timed-out", stage: "queue-wait" },
    });
  });

  it("refuses a deadline of zero unless the call can start now", async () => {
    const { run } = setup();
    const now = { startDeadline: startWithin(milliseconds(0)) };
    void run(item(1), now);
    expect(await run(item(2), now)).toMatchObject({
      error: { type: "deadline-unreachable" },
    });
  });
});
