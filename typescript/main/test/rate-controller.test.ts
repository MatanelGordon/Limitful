import { describe, expect, it } from "vitest";
import {
  createRateController,
  LimitfulException,
  type RateControllerEvent,
  type RateControllerOptions,
  seconds,
} from "../src/index.js";
import { item, type Item, ManualTask, recordEvents } from "./support/tasks.js";
import { settle, VirtualClock } from "./support/virtual-clock.js";

function setup(options: Partial<RateControllerOptions> = {}) {
  const clock = new VirtualClock();
  const controller = createRateController({
    concurrency: 2,
    clock,
    ...options,
  });
  const task = new ManualTask();
  const run = controller.wrap(task.run);
  return { clock, controller, task, run };
}

describe("RateController", () => {
  // RC-001: at most `concurrency` jobs execute at once
  // RC-005: a finished job admits the next one
  it("runs at most `concurrency` tasks and admits the next on completion", async () => {
    const { run, task } = setup({ concurrency: 2 });
    const calls = [1, 2, 3, 4].map((id) => run(item(id)));
    await settle();
    expect(task.started).toEqual([1, 2]);

    task.succeed(1);
    await settle();
    expect(task.started).toEqual([1, 2, 3]);

    task.succeedAll();
    await settle();
    task.succeedAll();
    expect((await Promise.all(calls)).every((it) => it.ok)).toBe(true);
    expect(task.peak).toBe(2);
  });

  // RC-002: a thousand simultaneous jobs all complete under the ceiling
  // RC-010: starts are not spaced out in time
  it("completes a burst of 1,000 jobs without any time passing", async () => {
    const { clock, controller } = setup({ concurrency: 7 });
    let running = 0;
    let peak = 0;
    const run = controller.wrap(async ({ id }: Item) => {
      peak = Math.max(peak, ++running);
      await Promise.resolve();
      running--;
      return id;
    });
    const before = clock.now();
    const results = await Promise.all(
      Array.from({ length: 1_000 }, (_, id) => run({ id }).orThrow()),
    );
    expect(results).toEqual(Array.from({ length: 1_000 }, (_, id) => id));
    expect(peak).toBe(7);
    expect(clock.now()).toBe(before);
    expect(clock.pendingTimers).toBe(0);
  });

  // RC-013: a concurrency of one serializes execution in submission order
  it("serializes work with a concurrency of one", async () => {
    const { controller } = setup({ concurrency: 1 });
    const log: string[] = [];
    const run = controller.wrap(async ({ id }: Item) => {
      log.push(`start ${id}`);
      await Promise.resolve();
      log.push(`end ${id}`);
    });
    await Promise.all([1, 2, 3].map((id) => run({ id })));
    expect(log).toEqual([
      "start 1",
      "end 1",
      "start 2",
      "end 2",
      "start 3",
      "end 3",
    ]);
  });

  // RC-006: a failure reaches its own caller only
  // RC-007: a failure does not stop the queue or sibling jobs
  // RC-008: a failure is announced
  // RC-009: a failed job runs once
  // ER-004, ER-005: the failure is a task-threw error that keeps its cause
  it("isolates a throwing task and never repeats it", async () => {
    const { controller } = setup({ concurrency: 1 });
    const { events } = recordEvents(controller);
    const cause = new Error("boom");
    const started: number[] = [];
    const run = controller.wrap(({ id }: Item) => {
      started.push(id);
      if (id === 1) throw cause;
      return id === 2 ? Promise.reject(cause) : id;
    });
    const [sync, rejected, fine] = await Promise.all(
      [1, 2, 3].map((id) => run({ id }, { id: `job-${id}` })),
    );
    expect(sync).toMatchObject({
      ok: false,
      error: { type: "task-threw", jobId: "job-1", cause },
    });
    expect(rejected).toMatchObject({ ok: false, error: { cause } });
    expect(fine).toMatchObject({ ok: true, value: 3 });
    expect(started).toEqual([1, 2, 3]);
    expect(
      events.filter((it) => it.type === "job-finished").map((it) => it.outcome),
    ).toEqual(["failed", "failed", "succeeded"]);
  });

  // RC-011, OB-004, JO-027: a snapshot matches what is observed
  // OB-005: a snapshot taken earlier does not change
  it("reports consistent, immutable snapshots", async () => {
    const { controller, run, task } = setup({
      concurrency: 1,
      maxQueued: 1,
      overflow: { type: "wait", maxWaiting: 5 },
    });
    const calls = [1, 2, 3].map((id) => run(item(id)));
    const busy = controller.snapshot();
    expect(busy).toEqual({
      state: "running",
      concurrency: 1,
      effectiveConcurrency: 1,
      inFlight: 1,
      queued: 1,
      waitingForQueue: 1,
      totals: {
        accepted: 2,
        started: 1,
        succeeded: 0,
        failed: 0,
        rejected: 0,
        cancelled: 0,
        timedOut: 0,
      },
      synchronization: { type: "none" },
    });
    for (const id of [1, 2, 3]) {
      await settle();
      task.succeed(id);
    }
    await Promise.all(calls);
    await settle();
    expect(controller.snapshot()).toMatchObject({
      inFlight: 0,
      queued: 0,
      waitingForQueue: 0,
      totals: { accepted: 3, started: 3, succeeded: 3 },
    });
    expect(busy.inFlight).toBe(1);
    expect(Object.isFrozen(busy) && Object.isFrozen(busy.totals)).toBe(true);
  });

  // RC-012: wrapping keeps the input and output, including data that has an `ok` field
  it("passes input and output through unchanged", async () => {
    const { controller } = setup();
    const response = { ok: false, requestId: "r1" };
    const seen: unknown[] = [];
    const run = controller.wrap((input: Item) => {
      seen.push(input);
      return response;
    });
    const input = item(1);
    expect(await run(input).orThrow()).toBe(response);
    expect(seen[0]).toBe(input);
  });

  // RC-014: a call after closing starts is refused
  it("refuses calls after close", async () => {
    const { controller, run, task } = setup();
    await controller.close().orThrow();
    expect(await run(item(1), { id: "late" })).toMatchObject({
      ok: false,
      error: { type: "controller-closed", jobId: "late" },
    });
    expect(task.started).toEqual([]);
  });

  // RC-015: invalid configuration throws at creation and names the option
  it.each<[string, RateControllerOptions]>([
    ["concurrency", { concurrency: 0 }],
    ["concurrency", { concurrency: 1.5 }],
    ["concurrency", { concurrency: Infinity }],
    ["concurrency", { concurrency: Number.NaN }],
    ["maxQueued", { concurrency: 1, maxQueued: 0 }],
    [
      "overflow.maxWaiting",
      { concurrency: 1, overflow: { type: "wait", maxWaiting: 0 } },
    ],
    [
      "overflow.type",
      { concurrency: 1, overflow: { type: "drop-oldest" } as never },
    ],
    ["queueWaitTimeout", { concurrency: 1, queueWaitTimeout: seconds(0) }],
    ["executionTimeout", { concurrency: 1, executionTimeout: -1 as never }],
    [
      "gracefulShutdownPeriod",
      { concurrency: 1, gracefulShutdownPeriod: Infinity as never },
    ],
    ["clock.now", { concurrency: 1, clock: {} as never }],
    ["onListenerError", { concurrency: 1, onListenerError: 1 as never }],
    ["onWarning", { concurrency: 1, onWarning: 1 as never }],
  ])("rejects an invalid %s", (name, options) => {
    expect(() => createRateController(options)).toThrow(name);
  });

  it("rejects a task that is not a function", () => {
    const { controller } = setup();
    expect(() => controller.wrap(Promise.resolve() as never)).toThrow(
      /must be a function/,
    );
  });

  // Technical: several wrapped functions share one budget
  it("shares its limit between wrapped functions", async () => {
    const { controller, task } = setup({ concurrency: 1 });
    const read = controller.wrap(task.run, { name: "read" });
    const write = controller.wrap(task.run, { name: "write" });
    const { events } = recordEvents(controller);
    void read(item(1));
    void write(item(2));
    await settle();
    expect(task.started).toEqual([1]);
    task.succeed(1);
    await settle();
    expect(task.started).toEqual([1, 2]);
    const names = events
      .filter((it) => it.type === "job-started")
      .map((it) => it.taskName);
    expect(names).toEqual(["read", "write"]);
  });

  it("reports slots as they are taken and released", async () => {
    const { controller, run, task } = setup({ concurrency: 1 });
    const { events } = recordEvents<RateControllerEvent>(controller);
    void run(item(1), { id: "a" });
    task.succeed(1);
    await settle();
    expect(events.map((it) => it.type)).toEqual([
      "job-started",
      "slot-acquired",
      "job-finished",
      "slot-released",
    ]);
    expect(events[1]).toMatchObject({ jobId: "a", inFlight: 1 });
    expect(events[3]).toMatchObject({ jobId: "a", inFlight: 0 });
  });

  it("identifies itself in its events", async () => {
    const { controller, run, task } = setup();
    const { events } = recordEvents(controller);
    void run(item(1));
    task.succeed(1);
    await settle();
    expect(controller.kind).toBe("rate-controller");
    expect(controller.id).toMatch(/^rate-/);
    expect(events.every((it) => it.controllerId === controller.id)).toBe(true);
  });
});

describe("results and promises", () => {
  // ER-001: expected failures fulfill the promise
  // ER-002: throwing needs an explicit orThrow()
  it("fulfills with a failure and throws only through orThrow", async () => {
    const { controller } = setup();
    const cause = new Error("boom");
    let executions = 0;
    const run = controller.wrap((_: Item) => {
      executions++;
      throw cause;
    });
    const pending = run(item(1));
    const result = await pending;
    if (result.ok) throw new Error("expected a failure");

    expect(() => result.orThrow()).toThrow(LimitfulException);
    const error = await pending.orThrow().catch((it: unknown) => it);
    expect(error).toBeInstanceOf(LimitfulException);
    expect((error as LimitfulException).error).toBe(result.error);
    expect((error as LimitfulException).cause).toBe(cause);
    expect(await pending).toBe(result);
    expect(executions).toBe(1);
  });

  it("returns a native promise and leaves Promise.prototype alone", async () => {
    const { controller } = setup();
    const pending = controller.wrap((_: Item) => 1)(item(1));
    expect(pending).toBeInstanceOf(Promise);
    expect("orThrow" in Promise.prototype).toBe(false);
    expect(Object.keys(pending)).toEqual([]);
    expect("orThrow" in pending.then((it) => it)).toBe(false);
    await pending;
  });

  // D-258: an error returned by the task is kept apart from library errors
  it("envelopes an error that a wrapResult task returns", async () => {
    const { controller } = setup();
    const missing = { type: "queue-full", id: "42" } as const;
    const find = controller.wrapResult(({ id }: Item) =>
      id === 1
        ? ({ ok: true, value: "found" } as const)
        : ({ ok: false, error: missing } as const),
    );
    expect(await find(item(1)).orThrow()).toBe("found");
    const result = await find(item(2));
    expect(result).toMatchObject({ ok: false, error: { type: "task-failed" } });
    if (!result.ok && result.error.type === "task-failed") {
      expect(result.error.cause).toBe(missing);
    }
  });

  it("accepts a LimitfulResult from an inner controlled function", async () => {
    const inner = setup().controller.wrap(({ id }: Item) => id * 2);
    const outer = setup().controller.wrapResult(inner);
    expect(await outer(item(21)).orThrow()).toBe(42);
  });

  it.each([undefined, null, 1, {}, { ok: true }, { ok: false }, { ok: 1 }])(
    "fails a wrapResult task that returns %j",
    async (returned) => {
      const { controller } = setup();
      const run = controller.wrapResult((_: Item) => returned as never);
      expect(await run(item(1))).toMatchObject({
        ok: false,
        error: { type: "task-threw", cause: expect.any(TypeError) },
      });
    },
  );
});
