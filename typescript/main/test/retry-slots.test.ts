import { describe, expect, it } from "vitest";
import {
  createAsyncAccumulator,
  createDeferredRetryQueue,
  createDynamicGroupController,
  createGroupedRateController,
  createProbe,
  createProbeScheduler,
  createRateController,
  createThroughputController,
  milliseconds,
  seconds,
  type TaskContext,
  withRetry,
} from "../src/index.js";
import { ManualBatches } from "./support/batches.js";
import { item, type Item, ManualTask } from "./support/tasks.js";
import { settle, VirtualClock } from "./support/virtual-clock.js";

const executionTimeout = milliseconds(50);

type Slots = Readonly<{
  wrap: (
    task: (input: Item, context: TaskContext) => unknown,
  ) => (input: Item) => Promise<unknown>;
  snapshot: () => Readonly<{ inFlight: number; queued: number }>;
  close: () => Promise<unknown>;
}>;

/** One slot, in every kind of controller that has slots. */
const CONTROLLERS: Record<string, (clock: VirtualClock) => Slots> = {
  rate: (clock: VirtualClock) =>
    createRateController({ concurrency: 1, executionTimeout, clock }),
  grouped: (clock: VirtualClock) =>
    createGroupedRateController({
      groups: { all: { concurrency: 1, executionTimeout } },
      groupBy: (_: Item) => "all" as const,
      clock,
    }),
  dynamic: (clock: VirtualClock) =>
    createDynamicGroupController({
      groupBy: (_: Item) => "all",
      configureGroup: () => ({ limit: 1, maxQueued: 9, executionTimeout }),
      idleTimeToLive: seconds(9),
      maxActiveGroups: 1,
      clock,
    }),
};

type Retried = ReturnType<typeof withRetry<Item, string>>;

/** The ways in which a controlled function can call a retried one. */
const WAYS: Record<
  string,
  (retried: Retried) => (input: Item, context: TaskContext) => unknown
> = {
  directly: (retried) => retried,
  "through a function":
    (retried) =>
    (input, { signal }) =>
      retried(input, { signal }),
  "through orThrow":
    (retried) =>
    (input, { signal }) =>
      retried(input, { signal }).orThrow(),
  "with an error of its own":
    (retried) =>
    async (input, { signal }) => {
      const result = await retried(input, { signal });
      if (!result.ok) throw new Error("no answer");
    },
  "through map":
    (retried) =>
    (input, { signal }) =>
      Promise.all(retried.map([input], { signal })),
  "through another retry": (retried) => withRetry(retried),
  "through a retried function": (retried) =>
    withRetry(async (input: Item, { signal }: TaskContext) => {
      const result = await retried(input, { signal });
      if (!result.ok) throw new Error("no answer");
    }),
};

// D-248, D-261, INV-2: a task that ignores its signal keeps the slot until it ends
describe("the slot of a retried function", () => {
  describe.each(Object.entries(CONTROLLERS))("%s", (_kind, create) => {
    it.each(Object.entries(WAYS))(
      "is kept after a timeout, %s",
      async (_way, by) => {
        const clock = new VirtualClock(0);
        const controller = create(clock);
        const task = new ManualTask();
        const run = controller.wrap(by(withRetry(task.run, { clock })));
        const calls = [run(item(1)), run(item(2))];
        await clock.advance(50);
        // The caller hears at once.
        expect(await calls[0]).toMatchObject({ error: { type: "timed-out" } });
        expect(task.contexts.get(1)?.signal.aborted).toBe(true);
        expect(task.started).toEqual([1]);
        expect(controller.snapshot()).toMatchObject({ inFlight: 1, queued: 1 });
        task.succeed(1);
        await settle();
        expect(task.started).toEqual([1, 2]);
        task.succeed(2);
        await controller.close();
        expect(task.peak).toBe(1);
        expect(clock.pendingTimers).toBe(0);
      },
    );
  });

  it("is kept after the caller cancels, also for items of a map", async () => {
    const clock = new VirtualClock(0);
    const controller = createRateController({ concurrency: 1, clock });
    const task = new ManualTask();
    const run = controller.wrapResult(withRetry(task.run, { clock }));
    const abort = new AbortController();
    const mapped = run.map([item(1), item(2)], { signal: abort.signal });
    const other = run(item(3));
    await settle();
    abort.abort();
    for (const result of await Promise.all(mapped)) {
      expect(result).toMatchObject({ error: { type: "cancelled" } });
    }
    await settle();
    expect(task.started).toEqual([1]);
    task.fail(1, new Error("late"));
    await settle();
    expect(task.started).toEqual([1, 3]);
    task.succeed(3);
    expect((await other).ok).toBe(true);
  });

  it("is kept when the function gives up through a signal of its own", async () => {
    const clock = new VirtualClock(0);
    const controller = createRateController({ concurrency: 1, clock });
    const task = new ManualTask();
    const retried = withRetry(task.run, { clock });
    const own = new AbortController();
    const run = controller.wrapResult((input: Item) =>
      retried(input, { signal: own.signal }),
    );
    const call = run(item(1));
    void run(item(2));
    await settle();
    own.abort();
    expect(await call).toMatchObject({
      error: { type: "task-failed", cause: { type: "cancelled" } },
    });
    await settle();
    expect(task.started).toEqual([1]);
    expect(controller.snapshot().inFlight).toBe(1);
  });

  it("is not kept while nothing runs", async () => {
    const clock = new VirtualClock(0);
    const controller = createRateController({ concurrency: 1, clock });
    const task = new ManualTask();
    const run = controller.wrapResult(withRetry(task.run, { clock }));
    const abort = new AbortController();
    void run(item(1), { signal: abort.signal });
    void run(item(2));
    task.fail(1, new Error("boom"));
    await settle();
    abort.abort();
    await settle();
    expect(task.started).toEqual([1, 2]);
  });

  it("keeps a throughput controller open until the task ends", async () => {
    const clock = new VirtualClock(0);
    const controller = createThroughputController({
      limit: 5,
      per: seconds(1),
      strategy: { type: "sliding-window" },
      executionTimeout,
      clock,
    });
    const task = new ManualTask();
    void controller.wrapResult(withRetry(task.run, { clock }))(item(1));
    await clock.advance(50);
    let isClosed = false;
    const closed = controller.close().then(() => (isClosed = true));
    await settle();
    expect(isClosed).toBe(false);
    task.succeed(1);
    await closed;
  });
});

describe("other owners of running work", () => {
  // D-248: with and without a controller
  it.each([false, true])(
    "keeps the slot of a batch (controller: %s)",
    async (isControlled) => {
      const clock = new VirtualClock(0);
      const batches = new ManualBatches();
      const controller = createRateController({ concurrency: 1, clock });
      const accumulator = createAsyncAccumulator(
        withRetry(
          (inputs: readonly Item[], { jobId, signal }: TaskContext) =>
            batches.run(inputs, { batchId: jobId, signal }),
          { clock },
        ),
        {
          maxBatchSize: 1,
          accumulationInterval: milliseconds(10),
          maxConcurrentBatches: isControlled ? 2 : 1,
          batchExecutionTimeout: executionTimeout,
          controller: isControlled ? controller : undefined,
          clock,
        },
      );
      const first = accumulator.submit(item(1));
      const second = accumulator.submit(item(2));
      await clock.advance(50);
      expect(await first).toMatchObject({ error: { type: "timed-out" } });
      expect(batches.calls).toEqual([[1]]);
      await batches.finish(0);
      expect(batches.calls).toEqual([[1], [2]]);
      await batches.finish(1);
      expect((await second).ok).toBe(true);
      expect(batches.peak).toBe(1);
    },
  );

  it("does not close a deferred queue while an inner retry runs", async () => {
    const clock = new VirtualClock(0);
    const task = new ManualTask();
    const queue = createDeferredRetryQueue(withRetry(task.run, { clock }), {
      clock,
    });
    const job = await queue.submit(item(1)).orThrow();
    const closed = queue.close({ mode: "cancel-pending" });
    expect(await job.done).toMatchObject({ error: { type: "cancelled" } });
    await settle();
    expect(queue.snapshot().state).toBe("cancelling");
    task.succeed(1);
    await closed.orThrow();
  });

  it("keeps the place of a probe whose read is a retried function", async () => {
    const clock = new VirtualClock(0);
    const task = new ManualTask();
    const scheduler = createProbeScheduler({
      maxConcurrentRefreshes: 1,
      clock,
    });
    const retried = withRetry(task.run, { clock });
    const probe = (id: number) =>
      createProbe(({ signal }) => retried(item(id), { signal }), {
        every: milliseconds(50),
        scheduler,
      });
    probe(1);
    probe(2);
    await clock.advance(60);
    expect(task.started).toEqual([1]);
    task.succeed(1);
    await settle();
    expect(task.started).toEqual([1, 2]);
    expect(task.peak).toBe(1);
  });
});
