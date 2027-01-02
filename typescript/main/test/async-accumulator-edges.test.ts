import { describe, expect, it } from "vitest";
import { createAsyncAccumulator, milliseconds, seconds } from "../src/index.js";
import { done, type ItemResult, setupBatches } from "./support/batches.js";
import { type Item, item, recordEvents } from "./support/tasks.js";
import { settle, VirtualClock } from "./support/virtual-clock.js";

describe("starting batches", () => {
  // AA-020: each start used to be nested in the one before it
  it("starts thousands of batches in one change", async () => {
    const clock = new VirtualClock(0);
    const accumulator = createAsyncAccumulator(
      (inputs: readonly Item[]): ItemResult[] => inputs.map(done),
      {
        maxBatchSize: 2,
        maxQueued: 1,
        overflow: { type: "wait", maxWaiting: "unbounded" },
        maxConcurrentBatches: 100_000,
        accumulationInterval: milliseconds(100),
        clock,
      },
    );
    const results = Array.from({ length: 20_000 }, (_, id) =>
      accumulator.submit(item(id)),
    );
    await clock.advance(100);
    expect((await Promise.all(results)).every((it) => it.ok)).toBe(true);
    expect(accumulator.snapshot()).toMatchObject({
      queued: 0,
      waitingForQueue: 0,
      inFlightBatches: 0,
      totals: { succeeded: 20_000 },
    });
  });

  // WAA-004 with D-046: what does not fit does not wait for a window of its own
  it("starts an item that did not fit at once if a slot is free", () => {
    const { batches, clock, submit } = setupBatches({
      maxBatchSize: undefined,
      weight: ({ id }) => id,
      maxBatchWeight: 10,
      maxConcurrentBatches: 2,
    });
    void submit(6);
    void submit(5);
    expect(batches.calls).toEqual([[6], [5]]);
    expect(clock.pendingTimers).toBe(0);
  });
});

describe("callers that wait for room", () => {
  it("are not announced as queued once their signal is aborted", async () => {
    const { accumulator, batches, submit } = setupBatches({
      maxBatchSize: 1,
      maxQueued: 1,
      overflow: { type: "wait", maxWaiting: 5 },
    });
    const { events } = recordEvents(accumulator);
    const [first, second] = [new AbortController(), new AbortController()];
    // Makes room before the accumulator hears about the second signal.
    second.signal.addEventListener("abort", () => first.abort());
    void submit(1);
    void submit(2, first.signal);
    const waiting = submit(3, second.signal);
    void submit(4);
    second.abort();
    expect(await waiting).toMatchObject({
      error: { type: "cancelled", stage: "pre-admission" },
    });
    expect(
      events.flatMap((it) => (it.type === "item-queued" ? it.jobId : [])),
    ).toEqual(["i1", "i2", "i4"]);
    await batches.finishAll();
    expect(batches.calls).toEqual([[1], [4]]);
  });
});

describe("a clock that throws", () => {
  class BrokenClock extends VirtualClock {
    isBroken = false;

    override now(): number {
      if (this.isBroken) throw new Error("no time");
      return super.now();
    }
  }

  function setup() {
    const clock = new BrokenClock(0);
    const errors: unknown[] = [];
    const all = setupBatches({
      clock,
      onListenerError: (error) => errors.push(error),
    });
    return { ...all, clock, errors };
  }

  it("does not cost a caller its result", async () => {
    const { accumulator, batches, clock, errors, submit } = setup();
    const { types } = recordEvents(accumulator);
    const results = [1, 2, 3].map((id) => submit(id));
    clock.isBroken = true;
    await batches.finish(0);
    expect(await Promise.all(results.map((it) => it.orThrow()))).toHaveLength(
      3,
    );
    // Three items and the batch.
    expect(errors).toHaveLength(4);
    clock.isBroken = false;
    expect(types()).not.toContain("item-finished");
    expect(accumulator.snapshot()).toMatchObject({
      inFlightBatches: 0,
      totals: { succeeded: 3 },
    });
    await accumulator.close().orThrow();
  });

  it("fails the batch it prevents from starting", async () => {
    const { accumulator, batches, clock, submit } = setup();
    void submit(1);
    const flushed = accumulator.flush();
    const results = [submit(2), submit(3)];
    clock.isBroken = true;
    await batches.finish(0);
    for (const result of await Promise.all(results)) {
      expect(result).toMatchObject({
        error: { type: "batch-failed", cause: { message: "no time" } },
      });
    }
    clock.isBroken = false;
    expect((await flushed).ok).toBe(true);
    expect(accumulator.snapshot().inFlightBatches).toBe(0);
    await accumulator.close().orThrow();
  });
});

describe("calling back while work is running", () => {
  it("can flush from compensate, which no longer holds a slot", async () => {
    const flushed: boolean[] = [];
    const { accumulator, batches, submit } = setupBatches({
      maxBatchSize: 1,
      compensate: async () => {
        flushed.push((await accumulator.flush()).ok);
      },
    });
    const abort = new AbortController();
    void submit(1, abort.signal);
    void submit(2);
    abort.abort();
    await batches.finishAll();
    expect(flushed).toEqual([true]);
    await accumulator.close().orThrow();
  });
});

describe("idling", () => {
  // AA-005: nothing runs while there is nothing to do
  it("needs no timer, whatever is configured", async () => {
    const { accumulator, batches, clock, submit } = setupBatches({
      queueWaitTimeout: seconds(1),
      itemExecutionTimeout: seconds(1),
      batchExecutionTimeout: seconds(1),
      gracefulShutdownPeriod: seconds(1),
      overflow: {
        type: "wait",
        maxWaiting: 5,
        preAdmissionTimeout: seconds(1),
      },
    });
    expect(clock.pendingTimers).toBe(0);
    void submit(1);
    await clock.advance(100);
    await batches.finish(0);
    expect(clock.pendingTimers).toBe(0);
    await accumulator.flush().orThrow();
    await settle();
    expect(clock.pendingTimers).toBe(0);
  });
});

describe("configuration", () => {
  it.each([
    [
      { executionTimeout: seconds(1) },
      /itemExecutionTimeout.*batchExecutionTimeout/u,
    ],
    [
      { weight: () => 1, maxBatchWeight: 2, overMax: "run-alone" },
      /overMax.*run-alone/u,
    ],
    [{ weight: () => 1, maxBatchWeight: 2, overMax: null }, /overMax/u],
  ])("refuses %j", (options, message) => {
    expect(() => setupBatches(options as object)).toThrow(message);
    expect(() => setupBatches(options as object)).toThrow(TypeError);
  });

  it.each([undefined, null, 5])("refuses %s as options", (options) => {
    expect(() =>
      createAsyncAccumulator((): ItemResult[] => [], options as never),
    ).toThrow(/options.*accumulationInterval/u);
  });
});
