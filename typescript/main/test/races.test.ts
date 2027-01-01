import { describe, expect, it } from "vitest";
import {
  type ConfigurationWarning,
  createRateController,
  milliseconds,
  type RateControllerOptions,
  startWithin,
} from "../src/index.js";
import { item, type Item, ManualTask, recordEvents } from "./support/tasks.js";
import { settle, VirtualClock } from "./support/virtual-clock.js";

function setup(options: Partial<RateControllerOptions> = {}) {
  const clock = new VirtualClock();
  const controller = createRateController({
    concurrency: 1,
    clock,
    ...options,
  });
  const task = new ManualTask();
  const share = () =>
    controller.wrap(task.run, { shareJobBy: ({ id }: Item) => String(id) });
  return { clock, controller, task, share, run: controller.wrap(task.run) };
}

describe("closing with callers that wait for room", () => {
  // LC-002, LC-003: none of them may start after the close
  it.each(["drain", "cancel-pending"] as const)(
    "cancels every one of them on %s",
    async (mode) => {
      const { controller, run, task } = setup({
        maxQueued: 1,
        overflow: { type: "wait", maxWaiting: 5 },
      });
      const calls = [1, 2, 3, 4, 5].map((id) => run(item(id)));
      const closed = controller.close({ mode });
      expect(controller.snapshot().waitingForQueue).toBe(0);
      for (const waiting of calls.slice(2)) {
        expect(await waiting).toMatchObject({
          error: {
            type: "cancelled",
            stage: "pre-admission",
            reason: "shutdown",
          },
        });
      }
      for (let turn = 0; turn < 3; turn++) {
        task.succeedAll();
        await settle();
      }
      await closed.orThrow();
      expect(task.started).toEqual(mode === "drain" ? [1, 2] : [1]);
    },
  );

  // LC-004: refusal is the same in both modes
  it.each(["drain", "cancel-pending"] as const)(
    "refuses new calls and maps on %s",
    async (mode) => {
      const { controller, run, task } = setup();
      void run(item(1));
      void controller.close({ mode });
      const late = [run(item(2)), ...run.map([item(3), item(4)])];
      for (const call of late) {
        expect(await call).toMatchObject({
          error: { type: "controller-closed" },
        });
      }
      expect(controller.snapshot().totals.rejected).toBe(3);
      task.succeed(1);
    },
  );

  it("cancels the unsubmitted items of a map at once", async () => {
    const { controller, run, task } = setup();
    const calls = run.map(Array.from({ length: 30 }, (_, id) => item(id)));
    expect(controller.snapshot().queued).toBe(16);
    void controller.close();
    expect(await calls.at(-1)).toMatchObject({
      error: { type: "cancelled", reason: "shutdown" },
    });
    for (let turn = 0; turn < 20; turn++) {
      task.succeedAll();
      await settle();
    }
    await controller.close().orThrow();
    expect(task.started).toHaveLength(17);
  });
});

describe("an aborted job never starts", () => {
  // QA-009, QA-017: the slot is free, but the signal of the next jobs is aborted
  it.each(["plain", "shared"] as const)(
    "%s jobs, aborted right after a slot freed",
    async (kind) => {
      const { controller, run, share, task } = setup();
      const shared = share();
      const call = kind === "plain" ? run : shared;
      const abort = new AbortController();
      const first = run(item(1));
      const calls = [2, 3, 4].map((id) =>
        call(item(id), { signal: abort.signal }),
      );
      task.succeed(1);
      await first;
      abort.abort();
      await settle();
      expect(task.started).toEqual([1]);
      for (const it of calls) {
        expect(await it).toMatchObject({
          error: { type: "cancelled", stage: "queued" },
        });
      }
      expect(controller.canStartNow()).toBe(true);
    },
  );

  it.each(["plain", "shared"] as const)(
    "%s jobs, when another abort listener submits work",
    async (kind) => {
      const { run, share, task } = setup();
      const call = kind === "plain" ? run : share();
      const abort = new AbortController();
      const first = run(item(1));
      abort.signal.addEventListener("abort", () => void run(item(9)));
      void call(item(2), { signal: abort.signal });
      task.succeed(1);
      await first;
      abort.abort();
      await settle();
      expect(task.started).toEqual([1, 9]);
    },
  );

  it("also when aborted from an event listener", async () => {
    const { controller, run, task } = setup();
    const abort = new AbortController();
    controller.subscribe(({ type }) => {
      if (type === "job-finished") abort.abort();
    });
    void run(item(1));
    void run(item(2), { signal: abort.signal });
    void run(item(3), { signal: abort.signal });
    task.succeed(1);
    await settle();
    expect(task.started).toEqual([1]);
  });
});

describe("shared jobs", () => {
  it("count against the queue share of a map", async () => {
    const { controller, run, share, task } = setup({ maxQueued: 100 });
    const calls = share().map(Array.from({ length: 200 }, (_, id) => item(id)));
    expect(controller.snapshot().queued).toBe(16);
    void run(item(900));
    expect(controller.snapshot().queued).toBe(17);
    for (let turn = 0; turn < 250; turn++) {
      task.succeedAll();
      await settle();
    }
    expect((await Promise.all(calls)).every((it) => it.ok)).toBe(true);
  });

  // JO-020: a deadline of zero is met by an immediate start
  it("start at once with a deadline of zero right after a call ended", async () => {
    const { controller, run, share, task } = setup({
      executionTimeout: milliseconds(50),
    });
    const first = run(item(1));
    task.succeed(1);
    await first;
    const { types } = recordEvents(controller);
    const call = share()(item(2), {
      startDeadline: startWithin(milliseconds(0)),
    });
    task.succeed(2);
    expect((await call).ok).toBe(true);
    await settle();
    expect(types()).toEqual([
      "job-started",
      "slot-acquired",
      "job-finished",
      "slot-released",
    ]);
    expect(controller.snapshot().totals).toMatchObject({
      accepted: 2,
      started: 2,
      succeeded: 2,
      cancelled: 0,
    });
  });

  it("take a slot that is free but not yet offered to the queue", async () => {
    const { run, share, task } = setup({ concurrency: 2 });
    const ending = [run(item(1)), run(item(2))];
    void run(item(3));
    task.succeed(1);
    task.succeed(2);
    await Promise.all(ending);
    void share()(item(4), { startDeadline: startWithin(milliseconds(0)) });
    expect(task.started).toEqual([1, 2, 3, 4]);
  });

  it("count an expired deadline as a timeout", async () => {
    const { clock, controller, run, share } = setup();
    void run(item(1));
    const { events } = recordEvents(controller);
    const call = share()(item(2), {
      startDeadline: startWithin(milliseconds(10)),
    });
    await clock.advance(10);
    expect(await call).toMatchObject({
      error: { type: "timed-out", stage: "queue-wait" },
    });
    expect(controller.snapshot().totals).toMatchObject({
      timedOut: 1,
      cancelled: 0,
    });
    expect(events.at(-1)).toMatchObject({
      type: "job-finished",
      outcome: "timed-out",
    });
  });

  // JO-032: library outcomes reach every caller too
  it("give one queue-wait timeout to every caller", async () => {
    const { clock, run, share } = setup({ queueWaitTimeout: milliseconds(10) });
    void run(item(1));
    const shared = share();
    const calls = [shared(item(2)), shared(item(2))];
    await clock.advance(10);
    for (const call of calls) {
      expect(await call).toMatchObject({
        error: { type: "timed-out", stage: "queue-wait" },
      });
    }
  });
});

describe("unusable input", () => {
  // JO-005: an unusable signal leaves nothing behind
  it.each([null, new AbortController(), "stop"])(
    "refuses %s as a signal",
    async (signal) => {
      const { controller, run, share, task } = setup();
      const shared = share();
      const options = { signal } as never;
      for (const call of [run, shared]) {
        expect(await call(item(1), options)).toMatchObject({
          error: {
            type: "invalid-call-options",
            reason: expect.stringContaining("signal"),
          },
        });
        expect(await call.map([item(1)], options)[0]).toMatchObject({
          error: { type: "invalid-call-options" },
        });
      }
      expect(controller.snapshot().inFlight).toBe(0);
      const good = shared(item(1));
      task.succeed(1);
      expect((await good).ok).toBe(true);
    },
  );

  // JO-005
  it("refuses an unusable start deadline", async () => {
    const { run } = setup();
    for (const startDeadline of [null, 5, { type: "at" }, { type: "within" }]) {
      expect(await run(item(1), { startDeadline } as never)).toMatchObject({
        error: { type: "invalid-call-options" },
      });
    }
  });

  // JO-023
  it("treats priorities outside the range as the nearest bound", async () => {
    const { run, task } = setup();
    void run(item(1));
    void run(item(2), { priority: -5 });
    void run(item(3), { priority: -99 });
    void run(item(4), { priority: 5 });
    void run(item(5), { priority: 99 });
    for (let turn = 0; turn < 4; turn++) {
      task.succeedAll();
      await settle();
    }
    expect(task.started).toEqual([1, 4, 5, 2, 3]);
  });
});

describe("hooks and clocks that misbehave", () => {
  // OB-002
  it("reports a listener whose promise rejects", async () => {
    const errors: unknown[] = [];
    const { controller, run, task } = setup({
      onListenerError: (error) => errors.push(error),
    });
    const boom = new Error("telemetry down");
    controller.subscribe(async () => {
      await Promise.resolve();
      throw boom;
    });
    const call = run(item(1));
    task.succeed(1);
    expect((await call).ok).toBe(true);
    await settle();
    expect(new Set(errors)).toEqual(new Set([boom]));
  });

  it("passes only the warning to onWarning", () => {
    const received: unknown[][] = [];
    setup({
      overflow: { type: "wait", maxWaiting: "unbounded" },
      onWarning: (...all: [ConfigurationWarning]) => received.push(all),
    });
    expect(received).toEqual([
      [expect.objectContaining({ code: "unbounded-waiting" })],
    ]);
  });

  it.each([1, 2, 3, 4, 5])(
    "recovers from a clock that throws on read %d",
    async (read) => {
      const clock = new VirtualClock();
      let healthyReads = Infinity;
      const { controller, run, task } = setup({
        clock: {
          now: () => {
            if (healthyReads-- > 0) return clock.now();
            healthyReads = Infinity;
            throw new Error("clock");
          },
          setTimer: (callback, delay) => clock.setTimer(callback, delay),
        },
      });
      void run(item(1));
      void run(item(2));
      healthyReads = read - 1;
      try {
        void run(item(3));
      } catch (error) {
        expect(error).toEqual(new Error("clock"));
      }
      healthyReads = Infinity;
      const closed = controller.close();
      for (let turn = 0; turn < 3; turn++) {
        task.succeedAll();
        await settle();
      }
      await closed.orThrow();
      expect(task.started.slice(0, 2)).toEqual([1, 2]);
    },
  );
});

// QA-012, JO-021: whatever happens to a job, it is counted and announced once
it("adds up over mixed outcomes", async () => {
  const { clock, controller, run, share, task } = setup({
    concurrency: 2,
    maxQueued: 8,
    queueWaitTimeout: milliseconds(70),
    executionTimeout: milliseconds(40),
    overflow: { type: "wait", maxWaiting: 2 },
  });
  const { events } = recordEvents(controller);
  const shared = share();
  const calls: Promise<unknown>[] = [];
  for (let id = 0; id < 60; id++) {
    const abort = new AbortController();
    const call = id % 3 === 0 ? shared : run;
    calls.push(
      call(item(id % 3 === 0 ? id % 9 : id + 100), {
        signal: abort.signal,
        ...(id % 5 === 0
          ? { startDeadline: startWithin(milliseconds(id % 4)) }
          : {}),
      }),
    );
    if (id % 7 === 0) abort.abort();
    if (id % 4 === 0) task.succeedAll();
    await clock.advance(id % 11);
  }
  await clock.advance(1_000);
  task.succeedAll();
  await Promise.all(calls);
  await controller.close().orThrow();
  const { totals } = controller.snapshot();
  const count = (type: string) =>
    events.filter((it) => it.type === type).length;
  const finished =
    totals.succeeded + totals.failed + totals.cancelled + totals.timedOut;
  expect(count("job-finished")).toBe(finished);
  expect(count("job-rejected")).toBe(totals.rejected);
  expect(count("job-started")).toBe(totals.started);
  const open = new Set<string>();
  for (const event of events) {
    if (event.type === "job-finished" || event.type === "job-rejected") {
      expect(open.has(event.jobId)).toBe(false);
      open.add(event.jobId);
    }
    if (event.type === "job-started") expect(open.has(event.jobId)).toBe(false);
  }
  expect(clock.pendingTimers).toBe(0);
});
