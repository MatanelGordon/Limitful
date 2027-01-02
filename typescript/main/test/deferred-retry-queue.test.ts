import { describe, expect, it } from "vitest";
import {
  createDeferredRetryQueue,
  createRateController,
  type DeferredRetryQueueOptions,
  milliseconds,
  type TaskThrewError,
  withRetry,
} from "../src/index.js";
import { item, type Item, ManualTask, recordEvents } from "./support/tasks.js";
import { settle, VirtualClock } from "./support/virtual-clock.js";

/** A clock whose `now()` throws when a test wants it to. */
class BreakableClock extends VirtualClock {
  /** How many more calls of `now()` work. */
  failAfter = Infinity;

  override now(): number {
    if (this.failAfter-- <= 0) throw new Error("clock");
    return super.now();
  }

  /** Runs something with a broken clock, which works again afterwards. */
  async break<T>(run: () => Promise<T>): Promise<T> {
    this.failAfter = 0;
    try {
      return await run();
    } finally {
      this.failAfter = Infinity;
    }
  }
}

type Options = DeferredRetryQueueOptions<Item, string, TaskThrewError>;

function setup(options: Options = {}) {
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

function setupBreakable(options: Options = {}) {
  const clock = new BreakableClock(0);
  return { ...setup({ ...options, clock }), clock };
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
    const finished: unknown[] = [];
    const { clock, fail, queue, submit } = setup({
      attempts: 2,
      onFinished: (outcome) => finished.push(outcome),
    });
    const { events } = recordEvents(queue);
    const job = await submit(1);
    await fail(1);
    await clock.advance(100);
    await fail(1);
    expect(await job.done).toMatchObject({
      error: { type: "retry-exhausted", attempts: 2 },
    });
    expect(job.status).toBe("failed");
    const outcome = {
      jobId: job.id,
      input: item(1),
      attempts: 2,
      result: { ok: false, error: { type: "retry-exhausted", attempts: 2 } },
    };
    expect(events.filter((it) => it.type === "retry-finished")).toMatchObject([
      { outcome },
    ]);
    expect(finished).toMatchObject([outcome]);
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

  // D-256, D-257: a job that is reported is no longer in the queue
  it("has room and a true snapshot while it reports a job", async () => {
    const seen: unknown[] = [];
    const look = (name: string): void => {
      const { running, totals } = queue.snapshot();
      seen.push([name, running, totals.succeeded]);
    };
    const { queue, submit, task } = setup({
      maxQueued: 1,
      onFinished: ({ input }) => {
        look("onFinished");
        if (input.id === 1) accepted.push(queue.submit(item(2)));
      },
    });
    const accepted: ReturnType<typeof queue.submit>[] = [];
    queue.subscribe(({ type }) => look(type));
    await submit(1);
    task.succeed(1);
    await settle();
    expect(seen).toEqual([
      ["onFinished", 0, 1],
      ["retry-finished", 1, 1],
    ]);
    expect((await accepted[0])?.ok).toBe(true);
    expect(task.started).toEqual([1, 2]);
  });

  it("can be closed from onFinished, after every report", async () => {
    const order: string[] = [];
    const { queue, submit, task } = setup({
      onFinished: () => {
        void queue.close().then(() => order.push("closed"));
        order.push(`finished while ${queue.snapshot().state}`);
      },
    });
    queue.subscribe(({ type }) =>
      order.push(`${type} while ${queue.snapshot().state}`),
    );
    await submit(1);
    task.succeed(1);
    await settle();
    expect(order).toEqual([
      "finished while draining",
      "retry-finished while draining",
      "closed",
    ]);
  });

  it("does not strand a job or close() if the clock throws", async () => {
    for (const breaksWhile of ["running", "waiting"]) {
      const { clock, fail, queue, submit } = setupBreakable();
      const job = await submit(1);
      if (breaksWhile === "waiting") await fail(1);
      await clock.break(() =>
        breaksWhile === "running" ? fail(1) : clock.advance(100),
      );
      expect(job.status).toBe("failed");
      expect(await job.done).toMatchObject({
        error: { type: "retry-policy-threw", cause: new Error("clock") },
      });
      await queue.close().orThrow();
    }
  });

  it("does not strand several waiting jobs if the clock throws in the timer", async () => {
    const { clock, fail, queue, submit } = setupBreakable();
    const jobs = [await submit(1), await submit(2), await submit(3)];
    for (const id of [1, 2, 3]) await fail(id);
    await clock.break(() => clock.advance(100));
    for (const job of jobs) {
      expect(await job.done).toMatchObject({
        error: { type: "retry-policy-threw", cause: new Error("clock") },
      });
    }
    expect(clock.pendingTimers).toBe(0);
    await queue.close().orThrow();
  });

  it("keeps the other waits if the clock throws while one is added", async () => {
    const { clock, fail, submit, task } = setupBreakable();
    const [first, second] = [await submit(1), await submit(2)];
    await fail(1);
    clock.skip(-50);
    // The next wait would end sooner, so the timer has to be set again.
    clock.failAfter = 2;
    await fail(2);
    clock.failAfter = Infinity;
    expect(await second.done).toMatchObject({
      error: { type: "retry-policy-threw" },
    });
    await clock.advance(150);
    expect(task.started).toEqual([1, 2, 1]);
    task.succeed(1);
    expect((await first.done).ok).toBe(true);
  });

  it("is not affected by a subscriber that throws", async () => {
    const errors: unknown[] = [];
    const { clock, fail, queue, submit, task } = setup({
      onListenerError: (error) => errors.push(error),
    });
    queue.subscribe(({ type }) => {
      throw new Error(type);
    });
    const { types } = recordEvents(queue);
    const job = await submit(1);
    await fail(1);
    await clock.advance(100);
    task.succeed(1);
    expect((await job.done).ok).toBe(true);
    await queue.close().orThrow();
    expect(types()).toEqual(["attempt-failed", "retry-finished"]);
    expect(errors).toEqual(types().map((type) => new Error(type)));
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
    const { events } = recordEvents(queue);
    const closed = queue.close({ mode: "cancel-pending" });
    task.succeed(1);
    await fail(2);
    // No retry is announced, because none will come.
    expect(events.find(({ type }) => type === "attempt-failed")).toMatchObject({
      nextDelay: undefined,
    });
    expect((await jobs[0]?.done)?.ok).toBe(true);
    expect(await jobs[1]?.done).toMatchObject({ error: { type: "cancelled" } });
    expect(task.contexts.get(3)?.signal.aborted).toBe(false);
    await clock.advance(50);
    expect(task.contexts.get(3)?.signal.aborted).toBe(true);
    task.succeed(3);
    await closed.orThrow();
    expect(task.started).toEqual([1, 2, 3]);
  });

  // D-248: what is queued in the controller has not started, so it gets no period
  describe.each(["directly", "through a retry", "with shared jobs"])(
    "a controlled function, %s",
    (how) => {
      const setupControlled = () => {
        const clock = new VirtualClock(0);
        const controller = createRateController({ concurrency: 1, clock });
        const task = new ManualTask();
        const run = controller.wrap(
          task.run,
          how === "with shared jobs"
            ? { shareJobBy: ({ id }) => String(id) }
            : {},
        );
        const queue = createDeferredRetryQueue(
          how === "through a retry" ? withRetry(run, { clock }) : run,
          { clock, gracefulShutdownPeriod: milliseconds(50) },
        );
        const submit = (id: number) => queue.submit(item(id)).orThrow();
        return { clock, queue, submit, task };
      };

      it.each([false, true])(
        "cancels queued attempts at once (after a drain: %s)",
        async (drainsFirst) => {
          const { queue, submit, task } = setupControlled();
          const [running, queued] = [await submit(1), await submit(2)];
          if (drainsFirst) void queue.close();
          const closed = queue.close({ mode: "cancel-pending" });
          expect(await queued.done).toMatchObject({
            error: { type: "cancelled", stage: "queued", reason: "shutdown" },
          });
          expect(running.status).toBe("running");
          task.succeed(1);
          expect((await running.done).ok).toBe(true);
          await closed.orThrow();
          expect(task.started).toEqual([1]);
        },
      );

      it("cancels a retry that is queued or waits", async () => {
        const { clock, queue, submit, task } = setupControlled();
        const [retried, blocking] = [await submit(1), await submit(2)];
        task.fail(1, new Error("boom"));
        await clock.advance(100);
        expect(task.started).toEqual([1, 2]);
        const closed = queue.close({ mode: "cancel-pending" });
        expect(await retried.done).toMatchObject({
          error: { type: "cancelled", reason: "shutdown" },
        });
        task.fail(2, new Error("boom"));
        expect(await blocking.done).toMatchObject({
          error: { type: "cancelled", reason: "shutdown" },
        });
        await closed.orThrow();
        expect(task.started).toEqual([1, 2]);
        expect(clock.pendingTimers).toBe(0);
      });
    },
  );

  it("lets a job go on that shares one that runs already", async () => {
    const clock = new VirtualClock(0);
    const controller = createRateController({ concurrency: 1, clock });
    const task = new ManualTask();
    const queue = createDeferredRetryQueue(
      controller.wrap(task.run, { shareJobBy: ({ id }) => String(id) }),
      { clock, gracefulShutdownPeriod: milliseconds(50) },
    );
    const jobs = [
      await queue.submit(item(1)).orThrow(),
      await queue.submit(item(1)).orThrow(),
    ];
    const closed = queue.close({ mode: "cancel-pending" });
    task.succeed(1);
    for (const job of jobs) expect((await job.done).ok).toBe(true);
    await closed.orThrow();
  });

  it.each(["drain", "cancel-pending"] as const)(
    "closes as without a period if the clock throws (%s)",
    async (mode) => {
      const errors: unknown[] = [];
      const { clock, queue, submit, task } = setupBreakable({
        gracefulShutdownPeriod: milliseconds(50),
        onListenerError: (error) => errors.push(error),
      });
      const job = await submit(1);
      const closed = await clock.break(() =>
        Promise.resolve({ pending: queue.close({ mode }) }),
      );
      expect(errors).toEqual([new Error("clock")]);
      expect(task.contexts.get(1)?.signal.aborted).toBe(mode !== "drain");
      await clock.advance(1_000);
      expect(queue.snapshot().state).not.toBe("closed");
      task.succeed(1);
      expect((await job.done).ok).toBe(mode === "drain");
      await closed.pending.orThrow();
      expect(clock.pendingTimers).toBe(0);
    },
  );

  it("stops running jobs if the clock throws when the period ends", async () => {
    const { clock, queue, submit, task } = setupBreakable({
      gracefulShutdownPeriod: milliseconds(50),
    });
    const job = await submit(1);
    const closed = queue.close({ mode: "cancel-pending" });
    await clock.break(() => clock.advance(50));
    expect(await job.done).toMatchObject({
      error: { type: "cancelled", reason: "shutdown" },
    });
    task.succeed(1);
    await closed.orThrow();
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

  it("gives no retry to a job whose failure makes a listener close", async () => {
    const { clock, fail, queue, submit, task } = setup({
      gracefulShutdownPeriod: milliseconds(500),
    });
    queue.subscribe(({ type }) => {
      if (type === "attempt-failed")
        void queue.close({ mode: "cancel-pending" });
    });
    const job = await submit(1);
    await fail(1);
    expect(await job.done).toMatchObject({
      error: { type: "cancelled", reason: "shutdown" },
    });
    await clock.advance(1_000);
    expect(task.started).toEqual([1]);
  });

  it("cancels the rest when a drain is escalated", async () => {
    const { fail, queue, submit, task } = setup();
    const waiting = await submit(1);
    await fail(1);
    const running = await submit(2);
    const drained = queue.close();
    await settle();
    expect(waiting.status).toBe("waiting");
    const cancelled = queue.close({ mode: "cancel-pending" });
    for (const job of [waiting, running]) {
      expect(await job.done).toMatchObject({
        error: { type: "cancelled", reason: "shutdown" },
      });
    }
    task.succeed(2);
    await drained.orThrow();
    await cancelled.orThrow();
    expect(queue.snapshot().state).toBe("closed");
  });

  it("lets a caller stop waiting for the close", async () => {
    const { queue, submit, task } = setup();
    const job = await submit(1);
    const abort = new AbortController();
    const closed = queue.close({ signal: abort.signal });
    abort.abort();
    expect(await closed).toMatchObject({ error: { type: "close-cancelled" } });
    expect(queue.snapshot().state).toBe("draining");
    task.succeed(1);
    expect((await job.done).ok).toBe(true);
    await queue.close().orThrow();
  });

  it("cancels jobs that wait, queue and run in a controller", async () => {
    const clock = new VirtualClock(0);
    const controller = createRateController({ concurrency: 1, clock });
    const task = new ManualTask();
    const queue = createDeferredRetryQueue(controller.wrap(task.run), {
      clock,
    });
    const submit = (id: number) => queue.submit(item(id)).orThrow();
    const jobs = [await submit(1), await submit(2), await submit(3)];
    task.fail(1, new Error("boom"));
    await settle();
    expect(jobs.map(({ status }) => status)).toEqual([
      "waiting",
      "running",
      "running",
    ]);
    const closed = queue.close({ mode: "cancel-pending" });
    for (const [index, stage] of [
      "executing",
      "executing",
      "queued",
    ].entries()) {
      expect(await jobs[index]?.done).toMatchObject({
        error: { type: "cancelled", stage, reason: "shutdown" },
      });
    }
    expect(task.started).toEqual([1, 2]);
    // The controller owns the cancelled task, and waits for it.
    await closed.orThrow();
    expect(controller.snapshot().inFlight).toBe(1);
    const controllerClosed = controller.close();
    task.succeed(2);
    await controllerClosed.orThrow();
    expect(queue.snapshot().totals.cancelled).toBe(3);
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
