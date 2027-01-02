import { describe, expect, it } from "vitest";
import {
  type AdaptiveOutcome,
  type BatchController,
  createAsyncAccumulator,
  createRateController,
  createThroughputController,
  LimitfulException,
  milliseconds,
  seconds,
  withRetry,
} from "../src/index.js";
import { manualPolicy } from "./support/adaptive.js";
import {
  BOUNDS,
  done,
  type ItemResult,
  ManualBatches,
  setupBatches as setupBySize,
} from "./support/batches.js";
import { item, type Item, recordEvents } from "./support/tasks.js";
import { settle, VirtualClock } from "./support/virtual-clock.js";

type Call = () => Promise<void>;
type Reply = { ok: true } | { ok: false; error: object };

/** A controller of the user's own, which answers what `control` returns. */
const controllerThat = (
  control: (call: Call) => Promise<Reply>,
): BatchController =>
  ({
    wrap: (task: (input: object, context: object) => Promise<void>) => {
      return (input: object, { signal }: { signal: AbortSignal }) =>
        control(() => task(input, { jobId: "job", signal }));
    },
  }) as unknown as BatchController;

const ids = (from: number, to: number): number[] =>
  Array.from({ length: to - from + 1 }, (_, index) => from + index);

// WAA-008, WAA-016: a constant weight of 1 behaves like a size bound
describe.each(BOUNDS)("with a $bound bound", ({ setup: setupBatches }) => {
  describe("with a controller", () => {
    // AA-021, AA-032
    it("asks it before every batch, also for a flush", async () => {
      const clock = new VirtualClock(0);
      const controller = createRateController({ concurrency: 1, clock });
      const { accumulator, batches, submit } = setupBatches({
        controller,
        maxConcurrentBatches: 2,
      });
      for (const id of ids(1, 4)) void submit(id);
      void accumulator.flush();
      await settle();
      expect(batches.calls).toEqual([[1, 2, 3]]);
      expect(accumulator.snapshot()).toMatchObject({
        queued: 1,
        inFlightBatches: 1,
      });
      await batches.finish(0);
      expect(batches.calls[1]).toEqual([4]);
      await batches.finish(1);
      expect(batches.peak).toBe(1);
      await accumulator.close().orThrow();
      expect(controller.snapshot().state).toBe("running");
    });

    // AA-021
    it("works with a throughput controller", async () => {
      const clock = new VirtualClock(0);
      const controller = createThroughputController({
        limit: 1,
        per: seconds(1),
        strategy: { type: "fixed-window" },
        clock,
      });
      const batches = new ManualBatches();
      const accumulator = createAsyncAccumulator(batches.run, {
        maxBatchSize: 1,
        accumulationInterval: milliseconds(100),
        maxConcurrentBatches: 5,
        controller,
        clock,
      });
      void accumulator.submit(item(1));
      void accumulator.submit(item(2));
      await settle();
      expect(batches.calls).toEqual([[1]]);
      await clock.advance(1_000);
      expect(batches.calls).toEqual([[1], [2]]);
    });

    // AA-013: committed to a batch, but not running yet
    it("drops items that leave while the controller holds their batch back", async () => {
      const controller = createRateController({ concurrency: 1 });
      const { batches, submit } = setupBatches({
        controller,
        maxConcurrentBatches: 3,
        maxBatchSize: 2,
      });
      const [one, both] = [new AbortController(), new AbortController()];
      void submit(1);
      void submit(2);
      const third = submit(3, one.signal);
      void submit(4);
      void submit(5, both.signal);
      void submit(6, both.signal);
      one.abort();
      both.abort();
      expect(await third).toMatchObject({
        error: { type: "cancelled", stage: "queued" },
      });
      await batches.finishAll();
      expect(batches.calls).toEqual([[1, 2], [4]]);
      expect(controller.snapshot()).toMatchObject({ inFlight: 0, queued: 0 });
    });

    it("fails the items of a batch the controller refuses", async () => {
      const controller = createRateController({ concurrency: 1 });
      await controller.close().orThrow();
      const { accumulator, batches, submit } = setupBatches({ controller });
      const results = ids(1, 3).map((id) => submit(id));
      expect(await results[0]).toMatchObject({
        error: { type: "batch-failed", cause: { type: "controller-closed" } },
      });
      expect(batches.calls).toEqual([]);
      expect(accumulator.snapshot().inFlightBatches).toBe(0);
    });

    it("keeps the batch slot when the controller gives up on a running batch", async () => {
      const clock = new VirtualClock(0);
      const controller = createRateController({
        concurrency: 5,
        executionTimeout: seconds(1),
        clock,
      });
      const contexts: unknown[] = [];
      const { accumulator, batches, submit } = setupBatches({
        controller,
        maxBatchSize: 1,
        compensate: (context) => void contexts.push(context),
      });
      const result = submit(1);
      void submit(2);
      await clock.advance(1_000);
      expect(await result).toMatchObject({
        error: { type: "batch-failed", cause: { type: "timed-out" } },
      });
      expect(batches.contexts[0]?.signal.aborted).toBe(true);
      expect(batches.calls).toHaveLength(1);
      await batches.finish(0);
      expect(batches.calls).toEqual([[1], [2]]);
      expect(contexts).toMatchObject([{ interruptedBy: "controller" }]);
      expect(accumulator.snapshot().inFlightBatches).toBe(1);
    });

    // D-261 for batches: the batch function may itself be controlled or retried
    it("accepts a batch function that is already wrapped", async () => {
      const clock = new VirtualClock(0);
      let calls = 0;
      const retried = withRetry(
        (inputs: readonly Item[]): ItemResult[] => {
          if (++calls === 1) throw new Error("first");
          return inputs.map(done);
        },
        { clock },
      );
      const accumulator = createAsyncAccumulator(retried, {
        maxBatchSize: 1,
        accumulationInterval: milliseconds(1),
        clock,
      });
      const result = accumulator.submit(item(1));
      await clock.advance(1_000);
      expect(await result.orThrow()).toBe("done 1");

      const exhausted = createAsyncAccumulator(
        withRetry(
          (_: readonly Item[]): ItemResult[] => {
            throw new Error("always");
          },
          { attempts: 1, clock },
        ),
        { maxBatchSize: 1, accumulationInterval: milliseconds(1), clock },
      );
      expect(await exhausted.submit(item(1))).toMatchObject({
        error: {
          type: "batch-failed",
          cause: { type: expect.any(String) as string },
        },
      });
    });
  });
});

describe("what the controller learns about a batch", () => {
  // AA-021
  it("counts a batch that failed as failed", async () => {
    const controller = createRateController({ concurrency: 1 });
    const { events } = recordEvents(controller);
    const { batches, submit } = setupBySize({ controller, maxBatchSize: 1 });
    const cause = new Error("down");
    const results = [submit(1), submit(2), submit(3)];
    await batches.fail(0, cause);
    await batches.finish(1, []);
    await batches.finish(2);
    expect(controller.snapshot().totals).toMatchObject({
      succeeded: 1,
      failed: 2,
    });
    const errors = events.flatMap((event) =>
      event.type === "job-finished" && event.error !== undefined
        ? [event.error]
        : [],
    );
    expect(errors).toMatchObject([
      {
        type: "task-threw",
        cause: { error: { type: "batch-failed", cause }, cause },
      },
      {
        type: "task-threw",
        cause: { error: { type: "batch-contract-violated" } },
      },
    ]);
    expect(await results[0]).toMatchObject({
      error: { type: "batch-failed", cause },
    });
    expect(await results[1]).toMatchObject({
      error: { type: "batch-contract-violated" },
    });
    expect((await results[2])?.ok).toBe(true);
  });

  it("counts a batch with failed items as succeeded", async () => {
    const controller = createRateController({ concurrency: 1 });
    const { batches, submit } = setupBySize({ controller, maxBatchSize: 1 });
    const result = submit(1);
    await batches.finish(0, [
      { ok: false, error: { type: "rejected", id: 1 } },
    ]);
    expect(await result).toMatchObject({ error: { type: "task-failed" } });
    expect(controller.snapshot().totals).toMatchObject({
      succeeded: 1,
      failed: 0,
    });
  });

  it("lets an adaptive policy classify how batches end", async () => {
    const clock = new VirtualClock(0);
    const tooMany = new Error("429");
    const classify = (outcome: AdaptiveOutcome) =>
      outcome.ok
        ? ({ type: "success" } as const)
        : outcome.error.type === "task-threw" &&
            outcome.error.cause instanceof LimitfulException &&
            outcome.error.cause.cause === tooMany
          ? ({ type: "throttled" } as const)
          : ({ type: "transient-failure" } as const);
    const policy = manualPolicy({ classify });
    const controller = createRateController({
      concurrency: 2,
      adaptive: policy.policy,
      clock,
    });
    const { batches, submit } = setupBySize({
      controller,
      maxBatchSize: 1,
      maxConcurrentBatches: 2,
    });
    for (const id of [1, 2, 3, 4]) void submit(id);
    await batches.fail(0, tooMany);
    await batches.fail(1, new Error("reset"));
    await batches.finish(2);
    await clock.advance(1_000);
    expect(policy.samples[0]).toMatchObject({
      outcome: { type: "throttled" },
      outcomes: { success: 1, throttled: 1, "transient-failure": 1 },
    });
    await batches.finishAll();
  });
});

/** One batch runs, and the controller holds the others back. */
const holding = (options: Parameters<typeof setupBySize>[0] = {}) =>
  setupBySize({
    controller: createRateController({ concurrency: 1 }),
    maxBatchSize: 1,
    maxConcurrentBatches: 5,
    maxQueued: 2,
    ...options,
  });

describe("batches the controller holds back", () => {
  // INV-3, QA-001
  it("count toward maxQueued until they start", async () => {
    const { accumulator, batches, submit } = holding();
    const { events } = recordEvents(accumulator);
    const abort = new AbortController();
    void submit(1);
    void submit(2);
    void submit(3, abort.signal);
    expect(await submit(4)).toMatchObject({ error: { type: "queue-full" } });
    expect(accumulator.snapshot()).toMatchObject({
      queued: 2,
      queuedWeight: 2,
      inFlightBatches: 1,
    });
    expect(
      events.flatMap((it) => (it.type === "item-queued" ? it.queueDepth : [])),
    ).toEqual([1, 1, 2]);

    abort.abort();
    void submit(5);
    expect(await submit(6)).toMatchObject({ error: { type: "queue-full" } });
    await batches.finish(0);
    void submit(7);
    await batches.finishAll();
    expect(batches.calls).toEqual([[1], [2], [5], [7]]);
    expect(accumulator.snapshot()).toMatchObject({
      queued: 0,
      queuedWeight: 0,
      inFlightBatches: 0,
    });
  });

  it("make room for waiting callers when they start", async () => {
    const { accumulator, batches, submit } = holding({
      overflow: { type: "wait", maxWaiting: 10 },
    });
    const results = [1, 2, 3, 4, 5].map((id) => submit(id));
    expect(accumulator.snapshot()).toMatchObject({
      queued: 2,
      waitingForQueue: 2,
    });
    await batches.finish(0);
    expect(accumulator.snapshot()).toMatchObject({
      queued: 2,
      waitingForQueue: 1,
    });
    await batches.finishAll();
    expect((await Promise.all(results)).every((it) => it.ok)).toBe(true);
    expect(batches.calls).toEqual([[1], [2], [3], [4], [5]]);
  });

  it("make room when the controller refuses them", async () => {
    const { accumulator, submit } = holding({
      controller: controllerThat(async () => {
        await settle();
        return { ok: false, error: { type: "no" } };
      }),
    });
    const held = [submit(1), submit(2)];
    expect(await submit(3)).toMatchObject({ error: { type: "queue-full" } });
    for (const result of await Promise.all(held)) {
      expect(result).toMatchObject({
        error: { type: "batch-failed", cause: { type: "no" } },
      });
    }
    await settle();
    expect(accumulator.snapshot().queued).toBe(0);
    expect(await submit(4)).toMatchObject({ error: { type: "batch-failed" } });
  });
});

const waiting = (options: Parameters<typeof holding>[0] = {}) => {
  const clock = new VirtualClock(0);
  const all = holding({
    controller: createRateController({ concurrency: 1, clock }),
    maxBatchSize: 2,
    maxConcurrentBatches: 3,
    overflow: { type: "wait", maxWaiting: 10 },
    clock,
    ...options,
  });
  return { ...all, clock };
};

describe("callers that waited for a batch the controller held back", () => {
  // AA-005, D-047
  it("wait for others when they are the first in an empty queue", async () => {
    const { accumulator, batches, clock, submit } = waiting();
    for (const id of ids(1, 5)) void submit(id);
    expect(accumulator.snapshot().waitingForQueue).toBe(1);
    await batches.finish(0);
    void submit(6);
    void submit(7);
    await batches.finish(1);
    await batches.finish(2);
    expect(batches.calls).toEqual([
      [1, 2],
      [3, 4],
      [5, 6],
    ]);
    await clock.advance(100);
    expect(batches.calls[3]).toEqual([7]);
    await batches.finishAll();
    expect(clock.pendingTimers).toBe(0);
  });

  it("wait no longer than the interval", async () => {
    const { batches, clock, submit } = waiting();
    for (const id of ids(1, 5)) void submit(id);
    await batches.finish(0);
    await batches.finish(1);
    await clock.advance(99);
    expect(batches.calls).toHaveLength(2);
    await clock.advance(1);
    expect(batches.calls[2]).toEqual([5]);
  });

  // AA-006, D-046: more callers wait than the queue can hold, so there is a backlog
  it("start at once while others still wait behind them", async () => {
    const { batches, clock, submit } = waiting({
      controller: createRateController({ concurrency: 5 }),
      maxBatchSize: 3,
      maxConcurrentBatches: 5,
    });
    for (const id of ids(1, 6)) void submit(id);
    await clock.advance(100);
    expect(batches.calls.slice(0, 2)).toEqual([
      [1, 2],
      [3, 4],
    ]);
  });

  // AA-028, AA-032, D-131
  it("are sent at once after a flush", async () => {
    const { accumulator, batches, clock, submit } = waiting();
    const triggers: string[] = [];
    accumulator.subscribe((event) => {
      if (event.type === "batch-started") triggers.push(event.trigger);
    });
    for (const id of ids(1, 5)) void submit(id);
    let isFlushed = false;
    const flushed = accumulator.flush().then((result) => {
      isFlushed = result.ok;
    });
    await batches.finish(0);
    await batches.finish(1);
    expect(batches.calls).toEqual([[1, 2], [3, 4], [5]]);
    expect(isFlushed).toBe(false);
    await batches.finish(2);
    await flushed;
    expect(isFlushed).toBe(true);
    expect(triggers).toEqual(["size", "size", "flush"]);
    expect(clock.pendingTimers).toBe(0);
  });

  // AA-018, AA-019
  it.each(["drain", "cancel-pending"] as const)(
    "are cancelled by a close with %s",
    async (mode) => {
      const { accumulator, batches, clock, submit } = waiting();
      const results = ids(1, 5).map((id) => submit(id));
      await settle();
      const closed = accumulator.close({ mode });
      await batches.finishAll();
      await closed.orThrow();
      const isDrained = mode === "drain";
      expect(batches.calls).toEqual(
        isDrained
          ? [
              [1, 2],
              [3, 4],
            ]
          : [[1, 2]],
      );
      expect((await Promise.all(results)).map((it) => it.ok)).toEqual(
        ids(1, 5).map((id) => isDrained && id < 5),
      );
      expect(await results[4]).toMatchObject({
        error: {
          type: "cancelled",
          stage: "pre-admission",
          reason: "shutdown",
        },
      });
      expect(accumulator.snapshot()).toMatchObject({
        state: "closed",
        queued: 0,
        waitingForQueue: 0,
        inFlightBatches: 0,
      });
      expect(clock.pendingTimers).toBe(0);
    },
  );
});

describe("retries around the batch function", () => {
  // D-261
  it("are one job of the controller, which holds its slot during the backoff", async () => {
    const clock = new VirtualClock(0);
    const controller = createRateController({ concurrency: 1, clock });
    let calls = 0;
    const accumulator = createAsyncAccumulator(
      withRetry(
        (inputs: readonly Item[]): ItemResult[] => {
          if (++calls === 1) throw new Error("first");
          return inputs.map(done);
        },
        { clock },
      ),
      {
        maxBatchSize: 1,
        accumulationInterval: milliseconds(1),
        controller,
        clock,
      },
    );
    const result = accumulator.submit(item(1));
    await settle();
    expect(calls).toBe(1);
    expect(controller.snapshot().inFlight).toBe(1);
    await clock.advance(100);
    expect(await result.orThrow()).toBe("done 1");
    expect(controller.snapshot()).toMatchObject({
      inFlight: 0,
      totals: { started: 1, succeeded: 1 },
    });
  });
});

describe("a controller that breaks the contract", () => {
  it("fails a batch it reports done without calling it", async () => {
    const calls: Call[] = [];
    const { accumulator, batches, submit } = setupBySize({
      controller: controllerThat(async (call) => {
        calls.push(call);
        return { ok: true };
      }),
      maxBatchSize: 2,
    });
    const results = [submit(1), submit(2)];
    for (const result of await Promise.all(results)) {
      expect(result).toMatchObject({
        error: {
          type: "batch-failed",
          cause: { message: expect.stringContaining("controller") as string },
        },
      });
    }
    await calls[0]?.();
    expect(batches.calls).toEqual([]);
    expect(accumulator.snapshot()).toMatchObject({
      queued: 0,
      inFlightBatches: 0,
      totals: { failed: 2, batches: 0 },
    });
    expect((await accumulator.close()).ok).toBe(true);
  });

  it("runs a batch once however often it is called", async () => {
    const { accumulator, batches, submit } = setupBySize({
      controller: controllerThat(async (call) => {
        await Promise.all([call(), call()]);
        await call();
        return { ok: true };
      }),
      maxBatchSize: 1,
    });
    const result = submit(1);
    await batches.finish(0);
    expect(batches.calls).toEqual([[1]]);
    expect(await result.orThrow()).toBe("done 1");
    expect(accumulator.snapshot()).toMatchObject({
      inFlightBatches: 0,
      totals: { batches: 1, succeeded: 1 },
    });
  });

  it("keeps the slot if it reports done while the batch runs", async () => {
    const { batches, submit } = setupBySize({
      controller: controllerThat(async (call) => {
        void call();
        await settle();
        return { ok: true };
      }),
      maxBatchSize: 1,
    });
    const result = submit(1);
    void submit(2);
    expect(await result).toMatchObject({ error: { type: "batch-failed" } });
    expect(batches.contexts[0]?.signal.aborted).toBe(true);
    await settle();
    expect(batches.calls).toEqual([[1]]);
    // Nobody handles the promise of the call, so its failure must not go unhandled.
    await batches.fail(0, new Error("late"));
    expect(batches.calls).toEqual([[1], [2]]);
  });
});

const reasonOf = (batches: ManualBatches): unknown =>
  batches.contexts[0]?.signal.reason;

describe("the signal of a batch", () => {
  it.each(["batch-timeout", "shutdown"] as const)(
    "says that it was aborted by a %s",
    async (by) => {
      const clock = new VirtualClock(0);
      const { accumulator, batches, submit } = setupBySize({
        controller: createRateController({ concurrency: 1, clock }),
        batchExecutionTimeout: seconds(1),
        maxBatchSize: 1,
        clock,
      });
      void submit(1);
      await settle();
      if (by === "shutdown") void accumulator.close({ mode: "cancel-pending" });
      else await clock.advance(1_000);
      const { batchId } = batches.contexts[0] ?? {};
      expect(reasonOf(batches)).toBeInstanceOf(LimitfulException);
      expect(reasonOf(batches)).toMatchObject({
        error: { type: "batch-stopped", batchId, by },
      });
      await batches.finish(0);
    },
  );

  it("says that the controller gave up, or why in its own words", async () => {
    const early = setupBySize({
      controller: controllerThat(async (call) => {
        void call();
        await settle();
        return { ok: true };
      }),
      maxBatchSize: 1,
    });
    expect((await early.submit(1)).ok).toBe(false);
    expect(reasonOf(early.batches)).toMatchObject({
      error: { type: "batch-stopped", by: "controller" },
    });

    const clock = new VirtualClock(0);
    const slow = setupBySize({
      controller: createRateController({
        concurrency: 1,
        executionTimeout: seconds(1),
        clock,
      }),
      maxBatchSize: 1,
      clock,
    });
    void slow.submit(1);
    await clock.advance(1_000);
    expect(reasonOf(slow.batches)).toMatchObject({
      error: { type: "timed-out", stage: "execution" },
    });
  });
});
