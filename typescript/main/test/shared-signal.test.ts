import { describe, expect, it } from "vitest";
import {
  createDeferredRetryQueue,
  createRateController,
  milliseconds,
  withRetry,
} from "../src/index.js";
import { setupBatches } from "./support/batches.js";
import { countedSignal } from "./support/counted-signal.js";
import { item, ManualTask } from "./support/tasks.js";
import { settle, VirtualClock } from "./support/virtual-clock.js";

function setupCalls() {
  const controller = createRateController({
    concurrency: 2,
    clock: new VirtualClock(),
  });
  const task = new ManualTask();
  const run = controller.wrap(task.run);
  return {
    source: controller,
    submit: (id: number, signal: AbortSignal) => run(item(id), { signal }),
    finish: async () => {
      task.succeedAll();
      await settle();
    },
    started: () => task.started.length,
  };
}

function setupItems() {
  const { accumulator, batches, submit } = setupBatches({ maxBatchSize: 2 });
  let finished = 0;
  return {
    source: accumulator,
    submit,
    finish: () => batches.finish(finished++),
    started: () => batches.calls.flat().length,
  };
}

describe.each([
  ["a controller", setupCalls],
  ["an accumulator", setupItems],
])("one signal for many calls of %s", (_, setup) => {
  it("has one listener, which leaves with the last call", async () => {
    const { finish, submit } = setup();
    const shared = countedSignal();
    const results = Array.from({ length: 6 }, (_it, id) =>
      submit(id, shared.signal),
    );
    expect(shared.added()).toBe(1);
    await finish();
    expect(shared.removed()).toBe(0);
    await finish();
    await finish();
    expect((await Promise.all(results)).every((it) => it.ok)).toBe(true);
    expect(shared.removed()).toBe(1);

    void submit(7, shared.signal);
    expect(shared.added()).toBe(2);
  });

  // AA-013, AA-025, INV-7
  it("cancels all of them in one change", async () => {
    const { source, started, submit } = setup();
    const shared = countedSignal();
    const other = new AbortController();
    const results = [0, 1, 2, 3, 4].map((id) => submit(id, shared.signal));
    const kept = submit(5, other.signal);
    await settle();
    const queuedAtEvent: number[] = [];
    source.subscribe((event: Readonly<{ type: string }>) => {
      if (event.type === "item-finished" || event.type === "job-finished") {
        queuedAtEvent.push(source.snapshot().queued);
      }
    });
    shared.abort.abort();
    for (const result of await Promise.all(results)) {
      expect(result).toMatchObject({
        error: { type: "cancelled", reason: "caller" },
      });
    }
    expect(queuedAtEvent).toEqual([1, 1, 1, 1, 1]);
    expect(started()).toBe(2);
    expect(shared.removedAfterAbort()).toBe(0);
    other.abort();
    expect((await kept).ok).toBe(false);
  });

  it("copes with a listener that gets there first", async () => {
    const { source, submit } = setup();
    const shared = countedSignal();
    shared.signal.addEventListener("abort", () => {
      void source.close({ mode: "cancel-pending" });
    });
    const results = [0, 1, 2, 3].map((id) => submit(id, shared.signal));
    shared.abort.abort();
    expect((await Promise.all(results)).some((it) => it.ok)).toBe(false);
    expect(shared.removedAfterAbort()).toBe(0);
    expect(source.snapshot().totals.cancelled).toBe(4);
  });
});

/** Six calls that share two jobs, of which one runs. */
const setupSharers = () => {
  const controller = createRateController({
    concurrency: 1,
    clock: new VirtualClock(),
  });
  const task = new ManualTask();
  const run = controller.wrap(task.run, {
    shareJobBy: ({ id }) => String(Math.floor(id / 3)),
  });
  const shared = countedSignal();
  const { signal } = shared;
  return {
    controller,
    results: [0, 1, 2, 3, 4, 5].map((id) => run(item(id), { signal })),
    shared,
    task,
  };
};

describe("one signal for many callers of shared jobs", () => {
  it("has one listener, which leaves with the last caller", async () => {
    const { results, shared, task } = setupSharers();
    expect(shared.added()).toBe(1);
    task.succeed(0);
    await settle();
    expect(shared.removed()).toBe(0);
    task.succeed(3);
    expect((await Promise.all(results)).every((it) => it.ok)).toBe(true);
    expect(shared.removed()).toBe(1);
  });

  // INV-7
  it("cancels every caller, and a job with its last one", async () => {
    const { controller, results, shared, task } = setupSharers();
    shared.abort.abort("enough");
    for (const [id, result] of (await Promise.all(results)).entries()) {
      expect(result).toMatchObject({
        error: {
          type: "cancelled",
          reason: "caller",
          stage: id < 3 ? "executing" : "queued",
        },
      });
    }
    expect(controller.snapshot().totals.cancelled).toBe(2);
    expect(task.started).toEqual([0]);
    expect(shared.removedAfterAbort()).toBe(0);
  });

  it("leaves out callers that are gone once their turn comes", async () => {
    const { controller, results, shared } = setupSharers();
    controller.subscribe((event) => {
      if (event.type === "job-finished") {
        void controller.close({ mode: "cancel-pending" });
      }
    });
    shared.abort.abort();
    expect(
      (await Promise.all(results)).map((it) =>
        it.ok || it.error.type !== "cancelled" ? it : it.error.reason,
      ),
    ).toEqual([
      "caller",
      "caller",
      "caller",
      "shutdown",
      "shutdown",
      "shutdown",
    ]);
    expect(controller.snapshot().totals.cancelled).toBe(2);
  });
});

function setupJobs() {
  const task = new ManualTask();
  const clock = new VirtualClock();
  const queue = createDeferredRetryQueue(task.run, { clock });
  const shared = countedSignal();
  const submit = (id: number) =>
    queue.submit(item(id), { signal: shared.signal }).orThrow();
  return { clock, queue, shared, submit, task };
}

describe("one signal for many jobs of a deferred retry queue", () => {
  it("has one listener, which leaves with the last job", async () => {
    const { clock, shared, submit, task } = setupJobs();
    const jobs = [await submit(1), await submit(2), await submit(3)];
    expect(shared.added()).toBe(1);
    task.succeed(1);
    task.fail(2, new Error("boom"));
    await clock.advance(100);
    task.succeed(2);
    await settle();
    expect(shared.removed()).toBe(0);
    task.succeed(3);
    for (const job of jobs) expect((await job.done).ok).toBe(true);
    await settle();
    expect(shared.removed()).toBe(1);

    await submit(4);
    expect(shared.added()).toBe(2);
  });

  // D-012
  it("cancels jobs that run and wait, and is not searched again", async () => {
    const { clock, queue, shared, submit, task } = setupJobs();
    const jobs = [await submit(1), await submit(2), await submit(3)];
    task.fail(1, new Error("boom"));
    await settle();
    shared.abort.abort();
    jobs.push(await submit(4));
    for (const job of jobs) {
      expect(await job.done).toMatchObject({
        error: { type: "cancelled", reason: "caller" },
      });
    }
    expect(task.started).toEqual([1, 2, 3]);
    expect(shared.added()).toBe(1);
    expect(shared.removedAfterAbort()).toBe(0);
    expect(clock.pendingTimers).toBe(0);
    task.succeedAll();
    await queue.close().orThrow();
    expect(queue.snapshot().totals.cancelled).toBe(4);
  });
});

describe("one signal for many retried calls", () => {
  const SIX = [0, 1, 2, 3, 4, 5].map(item);
  const failAll = async (task: ManualTask) => {
    for (const id of task.started.splice(0)) task.fail(id, new Error("boom"));
    await settle();
  };
  const setupRetries = () => {
    const clock = new VirtualClock();
    const task = new ManualTask();
    return { clock, run: withRetry(task.run, { clock }), task };
  };

  it("has one listener while they run, which leaves with the last call", async () => {
    const { run, task } = setupRetries();
    const shared = countedSignal();
    const results = run.map(SIX, { signal: shared.signal });
    await settle();
    expect(shared.added()).toBe(1);
    for (const { id } of SIX.slice(1)) task.succeed(id);
    await settle();
    expect(shared.removed()).toBe(0);
    task.succeed(0);
    expect((await Promise.all(results)).every((it) => it.ok)).toBe(true);
    expect(shared.removed()).toBe(1);

    void run(item(7), { signal: shared.signal });
    expect(shared.added()).toBe(2);
  });

  it("has one listener while they wait for the next attempt", async () => {
    const { clock, run, task } = setupRetries();
    const shared = countedSignal();
    const results = run.map(SIX, { signal: shared.signal });
    await settle();
    await failAll(task);
    expect(clock.pendingTimers).toBe(6);
    expect(shared.added() - shared.removed()).toBe(1);
    expect(shared.added()).toBeLessThanOrEqual(2);
    await clock.advance(100);
    task.succeedAll();
    expect((await Promise.all(results)).every((it) => it.ok)).toBe(true);
    expect(shared.removed()).toBe(shared.added());
  });

  // D-012
  it("cancels those that run and those that wait", async () => {
    const { clock, run, task } = setupRetries();
    const shared = countedSignal();
    const { signal } = shared;
    const waiting = run.map(SIX, { signal });
    await settle();
    await failAll(task);
    const running = [run(item(6), { signal }), run(item(7), { signal })];
    shared.abort.abort();
    for (const result of await Promise.all([...waiting, ...running])) {
      expect(result).toMatchObject({
        error: { type: "cancelled", reason: "caller", stage: "executing" },
      });
    }
    expect(clock.pendingTimers).toBe(0);
    expect(shared.removedAfterAbort()).toBe(0);
    await clock.advance(1_000);
    expect(task.started).toEqual([6, 7]);
  });

  it("answers all of them although the clock cannot cancel a timer", async () => {
    const clock = new VirtualClock();
    const task = new ManualTask();
    const broken = new Error("no cancel");
    const cancel = (): void => {
      throw broken;
    };
    const run = withRetry(task.run, {
      clock: {
        now: () => clock.now(),
        setTimer: (callback, delay) => {
          clock.setTimer(callback, delay);
          return { cancel };
        },
      },
    });
    const abort = new AbortController();
    const results = run.map(SIX, { signal: abort.signal });
    await settle();
    await failAll(task);
    abort.abort();
    for (const result of await Promise.all(results)) {
      expect(result).toMatchObject({
        error: { type: "retry-policy-threw", cause: broken },
      });
    }
  });

  it("has few listeners while the retries of a `map` wait for queue room", async () => {
    const clock = new VirtualClock();
    const controller = createRateController({
      concurrency: 40,
      maxQueued: 1,
      clock,
    });
    const task = new ManualTask();
    const run = withRetry(controller.wrap(task.run), {
      delay: milliseconds(1),
      clock,
    });
    const shared = countedSignal();
    const items = Array.from({ length: 40 }, (_, id) => item(id));
    const results = run.map(items, { signal: shared.signal });
    await settle();
    const others = new ManualTask();
    await failAll(task);
    const blockers = items
      .concat(item(40))
      .map((it) => controller.wrap(others.run)(it));
    await clock.advance(1);
    expect(task.started).toEqual([]);
    // One of the controller and one of its `map`.
    expect(shared.added() - shared.removed()).toBeLessThanOrEqual(2);
    for (let turn = 0; turn < 10; turn++) {
      others.succeedAll();
      task.succeedAll();
      await settle();
    }
    expect((await Promise.all(blockers)).every((it) => it.ok)).toBe(true);
    expect((await Promise.all(results)).every((it) => it.ok)).toBe(true);
    expect(shared.removed()).toBe(shared.added());
  });
});
