import { describe, expect, it } from "vitest";
import {
  createDeferredRetryQueue,
  createRateController,
  type DeferredRetryQueueOptions,
  milliseconds,
  type TaskThrewError,
} from "../src/index.js";
import { item, type Item, ManualTask, recordEvents } from "./support/tasks.js";
import { settle, VirtualClock } from "./support/virtual-clock.js";

function setup(
  options: DeferredRetryQueueOptions<Item, string, TaskThrewError> = {},
) {
  const clock = new VirtualClock(0);
  const task = new ManualTask();
  const queue = createDeferredRetryQueue(task.run, { clock, ...options });
  const submit = (id: number) => queue.submit(item(id)).orThrow();
  const fail = async (id: number): Promise<void> => {
    task.fail(id, new Error("boom"));
    await settle();
  };
  return { clock, fail, queue, submit, task };
}

describe("jobs", () => {
  // RD-015: submit returns at once, the result comes later
  // D-256: through the handle, the callback and an event
  it("accepts a job at once and reports its result three ways", async () => {
    const finished: unknown[] = [];
    const { clock, fail, queue, submit, task } = setup({
      onFinished: (outcome) => finished.push(outcome),
    });
    const { events, types } = recordEvents(queue);
    const job = await submit(1);
    expect(job.status).toBe("running");
    await fail(1);
    expect(job.status).toBe("waiting");
    expect(queue.snapshot()).toMatchObject({ running: 0, waiting: 1 });
    await clock.advance(100);
    task.succeed(1);
    expect(await job.done.orThrow()).toBe("done 1");
    await settle();
    expect(job.status).toBe("succeeded");
    const outcome = {
      jobId: job.id,
      input: item(1),
      attempts: 2,
      result: { ok: true, value: "done 1" },
    };
    expect(finished).toMatchObject([outcome]);
    expect(types()).toEqual(["attempt-failed", "retry-finished"]);
    expect(events[1]).toMatchObject({ outcome });
    // Listening late misses nothing.
    expect((await job.done).ok).toBe(true);
    expect(queue.snapshot()).toMatchObject({
      running: 0,
      waiting: 0,
      totals: { accepted: 1, attempts: 2, succeeded: 1 },
    });
  });

  // RD-016, D-257: the failed outcome is delivered, nothing is stored
  it("reports a job that used all its attempts", async () => {
    const { clock, fail, submit } = setup({ attempts: 2 });
    const job = await submit(1);
    await fail(1);
    await clock.advance(100);
    await fail(1);
    expect(await job.done).toMatchObject({
      error: { type: "retry-exhausted", attempts: 2 },
    });
    expect(job.status).toBe("failed");
  });

  // D-257
  it("rejects at once when full, and counts unfinished jobs only", async () => {
    const { clock, fail, queue, submit, task } = setup({ maxQueued: 2 });
    await submit(1);
    await submit(2);
    expect(await queue.submit(item(3), { id: "x" })).toMatchObject({
      error: { type: "queue-full", jobId: "x" },
    });
    await fail(1);
    expect((await queue.submit(item(3))).ok).toBe(false);
    task.succeed(2);
    await settle();
    expect((await queue.submit(item(3))).ok).toBe(true);
    await clock.advance(100);
    expect(task.started).toEqual([1, 2, 3, 1]);
    expect(queue.snapshot().totals.rejected).toBe(2);
  });

  it("waits for all retries with one timer", async () => {
    const { clock, fail, submit } = setup({
      backoff: ({ input }) => milliseconds(input.id * 10),
    });
    for (let id = 1; id <= 20; id++) await submit(id);
    for (let id = 1; id <= 20; id++) await fail(id);
    expect(clock.pendingTimers).toBe(1);
  });

  it("cancels one job through its signal", async () => {
    const { clock, fail, queue, task } = setup();
    const abort = new AbortController();
    const job = await queue.submit(item(1), { signal: abort.signal }).orThrow();
    await fail(1);
    abort.abort();
    expect(await job.done).toMatchObject({
      error: { type: "cancelled", reason: "caller" },
    });
    expect(job.status).toBe("cancelled");
    await clock.advance(1_000);
    expect(task.started).toEqual([1]);
    expect(clock.pendingTimers).toBe(0);
  });

  it("lets a controller limit how many attempts run", async () => {
    const clock = new VirtualClock(0);
    const controller = createRateController({ concurrency: 2, clock });
    const task = new ManualTask();
    const queue = createDeferredRetryQueue(controller.wrap(task.run), {
      clock,
    });
    for (let id = 0; id < 5; id++) await queue.submit(item(id)).orThrow();
    const closed = queue.close();
    for (let turn = 0; turn < 3; turn++) {
      task.succeedAll();
      await settle();
    }
    await closed.orThrow();
    expect(task.peak).toBe(2);
  });

  it("is not affected by callbacks that throw", async () => {
    const errors: unknown[] = [];
    const { queue, submit, task } = setup({
      onFinished: () => {
        throw new Error("callback");
      },
      onListenerError: (error) => errors.push(error),
    });
    await submit(1);
    task.succeed(1);
    await queue.close().orThrow();
    expect(errors).toEqual([new Error("callback")]);
  });
});

describe("closing", () => {
  it("drains every job and its retries", async () => {
    const order: string[] = [];
    const { clock, fail, queue, submit, task } = setup({
      onFinished: ({ jobId }) => order.push(jobId),
    });
    const job = await submit(1);
    await fail(1);
    const closed = queue.close().then(() => order.push("closed"));
    expect(await queue.submit(item(2))).toMatchObject({
      error: { type: "controller-closed" },
    });
    await clock.advance(100);
    task.succeed(1);
    await closed;
    expect(order).toEqual([job.id, "closed"]);
    expect(queue.snapshot().state).toBe("closed");
    expect(clock.pendingTimers).toBe(0);
  });

  it("cancels waiting and running jobs, and waits until tasks really end", async () => {
    const { clock, fail, queue, submit, task } = setup();
    const waiting = await submit(1);
    await fail(1);
    const running = await submit(2);
    const closed = queue.close({ mode: "cancel-pending" });
    for (const job of [waiting, running]) {
      expect(await job.done).toMatchObject({
        error: { type: "cancelled", reason: "shutdown" },
      });
    }
    expect(task.contexts.get(2)?.signal.aborted).toBe(true);
    await settle();
    expect(queue.snapshot().state).toBe("cancelling");
    await fail(2);
    await closed.orThrow();
    expect(clock.pendingTimers).toBe(0);
  });

  it("gives running attempts a grace period, but no new attempt", async () => {
    const { clock, fail, queue, submit, task } = setup({
      gracefulShutdownPeriod: milliseconds(50),
    });
    const jobs = [await submit(1), await submit(2), await submit(3)];
    const closed = queue.close({ mode: "cancel-pending" });
    task.succeed(1);
    await fail(2);
    expect((await jobs[0]?.done)?.ok).toBe(true);
    expect(await jobs[1]?.done).toMatchObject({ error: { type: "cancelled" } });
    expect(task.contexts.get(3)?.signal.aborted).toBe(false);
    await clock.advance(50);
    expect(task.contexts.get(3)?.signal.aborted).toBe(true);
    task.succeed(3);
    await closed.orThrow();
    expect(task.started).toEqual([1, 2, 3]);
  });

  it("turns a drain into a cancellation when its period ends", async () => {
    const { clock, fail, queue, submit } = setup({
      gracefulShutdownPeriod: milliseconds(50),
    });
    const job = await submit(1);
    await fail(1);
    const closed = queue.close();
    await clock.advance(50);
    expect(await job.done).toMatchObject({ error: { type: "cancelled" } });
    await closed.orThrow();
  });
});

describe("options", () => {
  it.each([{ priority: 1 }, { signal: 5 }, { cost: 1 }])(
    "refuses %o",
    async (options) => {
      const { queue } = setup();
      expect(await queue.submit(item(1), options as never)).toMatchObject({
        error: { type: "invalid-call-options" },
      });
    },
  );

  it.each<[RegExp, object]>([
    [/maxQueued/, { maxQueued: 0 }],
    [/onFinished/, { onFinished: 1 }],
    [/gracefulShutdownPeriod/, { gracefulShutdownPeriod: -1 }],
    [/attempts/, { attempts: 0 }],
  ])("rejects an invalid configuration: %s", (message, options) => {
    expect(() => setup(options)).toThrow(message);
  });
});
