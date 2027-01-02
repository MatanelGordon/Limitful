import { describe, expect, it } from "vitest";
import {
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
  return { clock, controller, task, run: controller.wrap(task.run) };
}

/** Ends running tasks one by one until nothing starts any more. */
async function runAll(task: ManualTask): Promise<number[]> {
  let seen = -1;
  while (seen !== task.started.length) {
    seen = task.started.length;
    await settle();
    task.succeedAll();
    await settle();
  }
  return task.started;
}

describe("call options", () => {
  // JO-001, JO-002: options are optional, each on its own
  it.each([
    undefined,
    {},
    { id: "x" },
    { priority: 1 },
    { signal: new AbortController().signal },
    { startDeadline: startWithin(milliseconds(5)) },
  ])("accepts %j", async (options) => {
    const { run, task } = setup();
    const call = run(item(1), options);
    task.succeed(1);
    expect((await call).ok).toBe(true);
  });

  // JO-003: a supplied id is a label, not a deduplication key
  // JO-004: a missing id is generated and can still be correlated
  it("labels events and the task context with the call's id", async () => {
    const { controller, run, task } = setup({ concurrency: 3 });
    const { events } = recordEvents(controller);
    void run(item(1), { id: "same" });
    void run(item(2), { id: "same" });
    void run(item(3));
    await settle();
    expect(task.started).toEqual([1, 2, 3]);
    const ids = events
      .filter((it) => it.type === "job-started")
      .map((it) => it.jobId);
    expect(ids.slice(0, 2)).toEqual(["same", "same"]);
    expect(ids[2]).toBe(task.contexts.get(3)?.jobId);
    expect(ids[2]).toMatch(/^job-/);
  });

  // JO-008: a rate controller refuses a cost instead of ignoring it
  // JO-006 in part: unusable values fail at submission
  it.each<[string, object]>([
    ["cost", { cost: 1 }],
    ["priority", { priority: 1.5 }],
    ["priority", { priority: Number.NaN }],
    ["id", { id: "" }],
    ["id", { id: 7 }],
    ["startDeadline", { startDeadline: 5 }],
    ["startDeadline", { startDeadline: { type: "within", duration: -1 } }],
  ])("refuses an unusable %s", async (name, options) => {
    const { controller, run, task } = setup();
    const result = await run(item(1), options);
    expect(result).toMatchObject({
      error: {
        type: "invalid-call-options",
        reason: expect.stringContaining(name),
      },
    });
    expect(task.started).toEqual([]);
    expect(controller.snapshot().totals.rejected).toBe(1);
  });

  // JO-005: options are read once, at submission
  it("reads options once", async () => {
    const { run, task } = setup();
    let reads = 0;
    const options = {
      get priority() {
        reads++;
        return 1;
      },
    };
    void run(item(1));
    void run(item(2), options);
    const atSubmission = reads;
    await runAll(task);
    expect(atSubmission).toBe(1);
    expect(reads).toBe(1);
  });

  // JO-009: priority changes the order only
  // JO-010: equal priorities run in submission order
  it("starts higher priorities first and keeps order within one", async () => {
    const { run, task } = setup();
    void run(item(0));
    void run(item(1), { priority: -1 });
    void run(item(2));
    void run(item(3), { priority: 2 });
    void run(item(4), { priority: 2 });
    void run(item(5), { priority: 99 });
    expect(await runAll(task)).toEqual([0, 5, 3, 4, 2, 1]);
    expect(task.peak).toBe(1);
  });

  // JO-011: a constant stream of high priorities cannot starve a low one
  it("lets the oldest job pass every eighth start", async () => {
    const { run, task } = setup();
    void run(item(0));
    void run(item(1), { priority: -5 });
    for (let id = 2; id < 30; id++) void run(item(id), { priority: 5 });
    expect((await runAll(task)).indexOf(1)).toBeLessThanOrEqual(8);
  });

  // JO-013: canStartNow tells whether capacity is free
  // JO-014: it reserves nothing
  // JO-015, JO-028: asking changes nothing
  it("answers canStartNow without reserving", async () => {
    const { controller, run, task } = setup();
    const before = controller.snapshot();
    expect([controller.canStartNow(), controller.canStartNow()]).toEqual([
      true,
      true,
    ]);
    expect(controller.snapshot()).toEqual(before);
    void run(item(1));
    void run(item(2));
    expect(controller.canStartNow()).toBe(false);
    await settle();
    expect(task.peak).toBe(1);
  });

  it("can start again as soon as an awaited call is over", async () => {
    const { controller, run, task } = setup();
    const call = run(item(1));
    task.succeed(1);
    await call;
    expect(controller.canStartNow()).toBe(true);
    expect(controller.estimateStart()).toEqual({ type: "now" });
  });

  it("cannot start anything that would be refused", async () => {
    const { controller } = setup();
    expect(controller.canStartNow({ priority: 0.5 })).toBe(false);
    expect(controller.estimateStart({ priority: 0.5 })).toEqual({
      type: "unknown",
    });
    await controller.close().orThrow();
    expect(controller.canStartNow()).toBe(false);
    expect(controller.estimateStart()).toEqual({ type: "unknown" });
  });

  // JO-017: a rate controller never invents a start time
  it("admits that it cannot estimate a start", () => {
    const { controller, run } = setup();
    expect(controller.estimateStart()).toEqual({ type: "now" });
    void run(item(1));
    expect(controller.estimateStart()).toEqual({ type: "unknown" });
  });

  // JO-022: an ignored promise follows the same path and causes no unhandled rejection
  it("supports fire and forget", async () => {
    const { controller, run, task } = setup();
    void run(item(1));
    void run(item(2));
    task.fail(1, new Error("nobody listens"));
    await settle();
    expect(task.started).toEqual([1, 2]);
    expect(controller.snapshot().totals.failed).toBe(1);
  });
});

describe("deduplicateBy", () => {
  // JO-029: a duplicate of a queued job is refused
  // JO-030: the key comes from the caller's function, not from the id
  it("refuses a duplicate only while the first is queued", async () => {
    const { controller, task } = setup();
    const run = controller.wrap(task.run, {
      deduplicateBy: (it) => `k${it.id}`,
    });
    void run(item(1), { id: "a" });
    void run(item(2), { id: "b" });
    expect(await run(item(2), { id: "c" })).toMatchObject({
      error: { type: "already-queued", jobId: "c", key: "k2" },
    });
    // The first job is running, not queued, so an equal key may queue again.
    void run(item(1), { id: "d" });
    expect(controller.snapshot().queued).toBe(2);
    task.succeed(1);
    await settle();
    void run(item(2), { id: "e" });
    expect(controller.snapshot().queued).toBe(2);
  });

  it("keeps equal keys of different functions apart", () => {
    const { controller, task } = setup();
    const options = { deduplicateBy: () => "same" };
    const read = controller.wrap(task.run, options);
    const write = controller.wrap(task.run, options);
    void read(item(1));
    void read(item(2));
    void write(item(3));
    expect(controller.snapshot().queued).toBe(2);
  });

  it("refuses a duplicate that was waiting for room", async () => {
    const { controller, task } = setup({
      maxQueued: 2,
      overflow: { type: "wait", maxWaiting: 5 },
    });
    const run = controller.wrap(task.run, {
      deduplicateBy: (it) => String(it.id % 10),
    });
    for (const id of [1, 2, 3]) void run(item(id));
    const equal = [run(item(4)), run(item(14))];
    task.succeed(1);
    await settle();
    expect(controller.snapshot().waitingForQueue).toBe(1);
    task.succeed(2);
    await settle();
    task.succeed(3);
    await settle();
    task.succeedAll();
    // QA-006: which of the two gets the room is not promised.
    const results = await Promise.all(equal);
    expect(results.filter((it) => it.ok)).toHaveLength(1);
    expect(results.find((it) => !it.ok)).toMatchObject({
      error: { type: "already-queued", key: "4" },
    });
  });

  it.each([
    [
      "throws",
      () => {
        throw new Error("no key");
      },
    ],
    ["returns no string", () => 5 as never],
  ])("refuses the call when the selector %s", async (_, deduplicateBy) => {
    const { controller, task } = setup();
    const run = controller.wrap(task.run, { deduplicateBy });
    expect(await run(item(1))).toMatchObject({
      error: {
        type: "invalid-call-options",
        reason: expect.stringContaining("deduplicateBy"),
      },
    });
  });
});

function sharing(options: Partial<RateControllerOptions> = {}) {
  const base = setup(options);
  const run = base.controller.wrap(base.task.run, {
    shareJobBy: (it) => String(it.id),
  });
  return { ...base, run };
}

describe("shareJobBy", () => {
  // JO-031: calls with an equal key share one queue entry, slot and execution
  // JO-032: they share its outcome
  // JO-033: nothing is cached afterwards
  // JO-036: each joining call is announced once, with the shared job's id
  it("shares one queued or running job and its outcome", async () => {
    const { controller, run, task } = sharing();
    const { events } = recordEvents(controller);
    const first = run(item(1), { id: "a" });
    const second = run(item(1), { id: "b" });
    void run(item(2), { id: "c" });
    const queued = run(item(2), { id: "d" });
    expect(controller.snapshot()).toMatchObject({ inFlight: 1, queued: 1 });
    task.succeed(1);
    expect(await first.orThrow()).toBe("done 1");
    expect(await second.orThrow()).toBe("done 1");
    await settle();
    const failure = new Error("shared");
    task.fail(2, failure);
    expect(await queued).toMatchObject({ error: { cause: failure } });
    expect(
      events
        .filter((it) => it.type === "call-coalesced")
        .map((it) => [it.jobId, it.callId]),
    ).toEqual([
      ["a", "b"],
      ["c", "d"],
    ]);

    const again = run(item(1));
    await settle();
    expect(task.started).toEqual([1, 2, 1]);
    task.succeed(1);
    await again;
    expect(controller.snapshot().totals.started).toBe(3);
  });

  // JO-034: one caller leaving does not disturb the others
  it("cancels the job only when every caller has left", async () => {
    const { controller, run, task } = sharing();
    const aborts = [1, 2].map(() => new AbortController());
    void run(item(9));
    const calls = aborts.map(({ signal }, index) =>
      run(item(1), { signal, id: `call-${index}` }),
    );
    aborts[0]?.abort();
    expect(await calls[0]).toMatchObject({
      error: { type: "cancelled", stage: "queued", jobId: "call-0" },
    });
    expect(controller.snapshot().queued).toBe(1);
    aborts[1]?.abort();
    expect(await calls[1]).toMatchObject({ error: { type: "cancelled" } });
    expect(controller.snapshot().queued).toBe(0);
    task.succeed(9);
    await settle();
    expect(task.started).toEqual([9]);
  });

  it("aborts a running job when its last caller leaves, and starts afresh", async () => {
    const { controller, run, task } = sharing({ concurrency: 2 });
    const abort = new AbortController();
    void run(item(1), { signal: abort.signal });
    await settle();
    const first = task.contexts.get(1);
    abort.abort();
    expect(first?.signal.aborted).toBe(true);
    void run(item(1));
    await settle();
    expect(task.started).toEqual([1, 1]);
    expect(controller.snapshot().inFlight).toBe(2);
  });

  // JO-037 as changed by D-252: every caller keeps its own start deadline
  it("lets one caller's deadline expire without ending the job", async () => {
    const { clock, controller, run, task } = sharing();
    void run(item(9));
    const patient = run(item(1), { id: "patient" });
    const hurried = run(item(1), {
      id: "hurried",
      startDeadline: startWithin(milliseconds(10)),
    });
    await clock.advance(10);
    expect(await hurried).toMatchObject({
      error: { type: "timed-out", stage: "queue-wait", jobId: "hurried" },
    });
    expect(controller.snapshot().queued).toBe(1);
    task.succeed(9);
    await settle();
    task.succeed(1);
    expect((await patient).ok).toBe(true);
    expect(clock.pendingTimers).toBe(0);
  });

  it("drops start deadlines once the job has started", async () => {
    const { clock, run, task } = sharing();
    const startDeadline = startWithin(milliseconds(10));
    const calls = [
      run(item(1), { startDeadline }),
      run(item(1), { startDeadline }),
    ];
    await clock.advance(50);
    task.succeed(1);
    expect((await Promise.all(calls)).every((it) => it.ok)).toBe(true);
  });

  // JO-037: priority and cost stay refused
  it("refuses a priority", async () => {
    const { run } = sharing();
    expect(await run(item(1), { priority: 1 })).toMatchObject({
      error: { type: "invalid-call-options" },
    });
  });

  it("does not keep a refused job for the next caller", async () => {
    const { run } = sharing({ maxQueued: 1 });
    void run(item(1));
    void run(item(2));
    for (const id of ["x", "y"]) {
      expect(await run(item(3), { id })).toMatchObject({
        error: { type: "queue-full", jobId: id },
      });
    }
  });

  it("refuses an aborted signal and a closed controller", async () => {
    const { controller, run, task } = sharing();
    void run(item(1));
    expect(await run(item(1), { signal: AbortSignal.abort() })).toMatchObject({
      error: { type: "cancelled", stage: "pre-admission" },
    });
    void controller.close();
    expect(await run(item(1))).toMatchObject({
      error: { type: "controller-closed" },
    });
    task.succeed(1);
  });

  // JO-035: the two policies exclude each other
  it("cannot be combined with deduplicateBy", () => {
    const { controller, task } = setup();
    const both = { deduplicateBy: () => "a", shareJobBy: () => "a" } as never;
    expect(() => controller.wrap(task.run, both)).toThrow(/either/);
  });
});

describe("map", () => {
  // D-259: one promise per item, in input order, none of which rejects
  it("returns one promise per item in order", async () => {
    const { controller } = setup({ concurrency: 3 });
    const cause = new Error("odd");
    const run = controller.wrap(async ({ id }: Item) => {
      if (id % 2 === 1) throw cause;
      return id;
    });
    const promises = run.map([0, 1, 2, 3].map(item));
    expect(promises).toHaveLength(4);
    const results = await Promise.all(promises);
    expect(results.map((it) => (it.ok ? it.value : "failed"))).toEqual([
      0,
      "failed",
      2,
      "failed",
    ]);
    await expect(promises[1]?.orThrow()).rejects.toThrow("task-threw");
  });

  it("accepts any iterable and an empty one", async () => {
    const { controller } = setup();
    const run = controller.wrap(({ id }: Item) => id);
    expect(run.map([])).toEqual([]);
    const ids = new Set([item(4), item(5)]);
    const values = await Promise.all(run.map(ids).map((it) => it.orThrow()));
    expect(values).toEqual([4, 5]);
  });

  // D-259: items wait for room even when single calls are rejected
  it("waits for room although the controller rejects on overflow", async () => {
    const { controller, task, run } = setup({ maxQueued: 2 });
    const all = Promise.all(
      run.map(Array.from({ length: 10 }, (_, id) => item(id))),
    );
    expect(controller.snapshot().queued).toBe(2);
    expect(await run(item(99))).toMatchObject({
      error: { type: "queue-full" },
    });
    await runAll(task);
    expect((await all).every((it) => it.ok)).toBe(true);
    expect(task.started).toEqual([0, 1, 2, 3, 4, 5, 6, 7, 8, 9]);
  });

  it("leaves queue room for other callers", () => {
    const { controller, run } = setup({ maxQueued: 100 });
    void run.map(Array.from({ length: 1_000 }, (_, id) => item(id)));
    expect(controller.snapshot().queued).toBeLessThanOrEqual(16);
  });

  // D-259: cancelling keeps finished results and cancels the rest
  it("cancels unfinished items and keeps finished ones", async () => {
    const { run, task } = setup({ maxQueued: 1 });
    const abort = new AbortController();
    const calls = run.map([0, 1, 2, 3].map(item), { signal: abort.signal });
    await settle();
    task.succeed(0);
    await calls[0];
    await settle();
    abort.abort();
    const results = await Promise.all(calls);
    expect(results.map((it) => (it.ok ? "ok" : it.error))).toMatchObject([
      "ok",
      { type: "cancelled", stage: "executing" },
      { type: "cancelled", stage: "queued" },
      { type: "cancelled", stage: "pre-admission" },
    ]);
    task.succeed(1);
    await settle();
    expect(task.started).toEqual([0, 1]);
  });

  it("cancels items not yet submitted when the controller closes", async () => {
    const { controller, run, task } = setup({ maxQueued: 1 });
    const calls = run.map([0, 1, 2].map(item));
    const closed = controller.close();
    expect(await calls[2]).toMatchObject({
      error: { type: "cancelled", stage: "pre-admission", reason: "shutdown" },
    });
    await runAll(task);
    await closed.orThrow();
    expect((await Promise.all(calls)).map((it) => it.ok)).toEqual([
      true,
      true,
      false,
    ]);
    expect(run.map([item(5)])).toHaveLength(1);
  });

  it("refuses options that belong to a single call", () => {
    const { run } = setup();
    expect(() => run.map([item(1)], { id: "x" } as never)).toThrow(/id/);
  });

  it("applies its priority to every item", async () => {
    const { run, task } = setup();
    void run(item(0));
    void run(item(1));
    void run.map([item(2), item(3)], { priority: 1 });
    expect(await runAll(task)).toEqual([0, 2, 3, 1]);
  });
});
