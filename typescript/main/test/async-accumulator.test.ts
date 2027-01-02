import { describe, expect, it } from "vitest";
import {
  createAsyncAccumulator,
  createRateController,
  createThroughputController,
  milliseconds,
  seconds,
  withRetry,
} from "../src/index.js";
import {
  done,
  type ItemResult,
  ManualBatches,
  setupBatches,
} from "./support/batches.js";
import { item, type Item, recordEvents } from "./support/tasks.js";
import { settle, VirtualClock } from "./support/virtual-clock.js";

const ids = (from: number, to: number): number[] =>
  Array.from({ length: to - from + 1 }, (_, index) => from + index);

const setupKeyed = () =>
  setupBatches({
    correlation: {
      type: "keyed",
      inputKey: ({ id }) => `done ${id}`,
      outputKey: (value) => value,
      errorKey: ({ id }) => `done ${id}`,
    },
  });

const warningCodes = (options: Parameters<typeof setupBatches>[0]) =>
  setupBatches(options).accumulator.warnings.map((it) => it.code);

describe("forming batches", () => {
  // AA-001, AA-002, AA-003, AA-020
  it("calls the batch function once for a full batch and answers each caller", async () => {
    const { accumulator, batches, clock, submit } = setupBatches();
    const results = ids(1, 3).map((id) => submit(id));
    expect(batches.calls).toEqual([[1, 2, 3]]);
    expect(clock.pendingTimers).toBe(0);
    await batches.finish(0);
    expect(await Promise.all(results.map((it) => it.orThrow()))).toEqual([
      "done 1",
      "done 2",
      "done 3",
    ]);
    expect(accumulator.snapshot()).toMatchObject({
      queued: 0,
      inFlightBatches: 0,
      totals: { accepted: 3, succeeded: 3, batches: 1 },
    });
  });

  // AA-004, AA-005
  it("starts a partial batch when the window of the first item ends", async () => {
    const { batches, clock, submit } = setupBatches();
    await clock.advance(1_000);
    expect(clock.pendingTimers).toBe(0);
    void submit(1);
    await clock.advance(60);
    void submit(2);
    await clock.advance(39);
    expect(batches.calls).toEqual([]);
    await clock.advance(1);
    expect(batches.calls).toEqual([[1, 2]]);
  });

  // AA-005: the next window is a full one again
  it("opens a new full window after idling", async () => {
    const { batches, clock, submit } = setupBatches();
    void submit(1);
    await clock.advance(100);
    await batches.finish(0);
    await clock.advance(70);
    void submit(2);
    await clock.advance(99);
    expect(batches.calls).toHaveLength(1);
    await clock.advance(1);
    expect(batches.calls).toEqual([[1], [2]]);
  });

  // AA-006, AA-017
  it("starts a backlog without waiting for a window", async () => {
    const { batches, clock, submit } = setupBatches();
    for (const id of ids(1, 8)) void submit(id);
    expect(batches.calls).toEqual([[1, 2, 3]]);
    await batches.finish(0);
    expect(batches.calls[1]).toEqual([4, 5, 6]);
    await batches.finish(1);
    expect(batches.calls[2]).toEqual([7, 8]);
    expect(clock.pendingTimers).toBe(0);
  });

  // AA-007
  it("does not wait for a running batch while another slot is free", async () => {
    const { accumulator, batches, submit } = setupBatches({
      maxConcurrentBatches: 2,
    });
    for (const id of ids(1, 9)) void submit(id);
    expect(batches.calls).toEqual([
      [1, 2, 3],
      [4, 5, 6],
    ]);
    expect(accumulator.snapshot()).toMatchObject({
      queued: 3,
      inFlightBatches: 2,
    });
    await batches.finish(1);
    expect(batches.calls[2]).toEqual([7, 8, 9]);
    await batches.finishAll();
    expect(batches.peak).toBe(2);
  });

  it("closes the window when everyone who opened it has left", async () => {
    const { batches, clock, submit } = setupBatches();
    const abort = new AbortController();
    void submit(1, abort.signal);
    await clock.advance(50);
    abort.abort();
    expect(clock.pendingTimers).toBe(0);
    void submit(2);
    await clock.advance(99);
    expect(batches.calls).toEqual([]);
    await clock.advance(1);
    expect(batches.calls).toEqual([[2]]);
  });
});

describe("results", () => {
  // D-258 applied to items: a domain failure is kept apart from Limitful's own errors
  it("passes an item's own failure on as task-failed", async () => {
    const { batches, submit } = setupBatches({ maxBatchSize: 2 });
    const [first, second] = [submit(1), submit(2)];
    await batches.finish(0, [
      { ok: false, error: { type: "rejected", id: 1 } },
      done(item(2)),
    ]);
    expect(await first).toMatchObject({
      error: { type: "task-failed", cause: { type: "rejected", id: 1 } },
    });
    expect(await second.orThrow()).toBe("done 2");
  });

  // AA-008, AA-009
  it.each([
    ["few", [done(item(1))]],
    ["many", ids(1, 4).map((id) => done(item(id)))],
  ])("fails the batch for too %s results", async (_, returned) => {
    const { batches, submit } = setupBatches();
    const results = ids(1, 3).map((id) => submit(id));
    await batches.finish(0, returned);
    for (const result of await Promise.all(results)) {
      expect(result).toMatchObject({
        error: {
          type: "batch-contract-violated",
          reason: expect.stringContaining("for 3 items") as string,
        },
      });
    }
  });

  it.each([
    ["no array", "nothing"],
    ["an element that is no result", [done(item(1)), "x", done(item(3))]],
  ])("fails the batch for %s", async (_, returned) => {
    const { batches, submit } = setupBatches();
    const results = ids(1, 3).map((id) => submit(id));
    await batches.finish(0, returned as unknown as ItemResult[]);
    expect((await results[0])?.ok).toBe(false);
    expect(await results[2]).toMatchObject({
      error: { type: "batch-contract-violated" },
    });
  });

  // AA-010
  it("gives every item the same error when the batch function throws", async () => {
    const { accumulator, batches, submit } = setupBatches();
    const results = ids(1, 3).map((id) => submit(id));
    const cause = new Error("down");
    await batches.fail(0, cause);
    const errors = (await Promise.all(results)).map((it) =>
      it.ok ? undefined : it.error,
    );
    expect(errors[0]).toMatchObject({ type: "batch-failed", cause });
    expect(new Set(errors).size).toBe(1);
    expect(accumulator.snapshot().totals.failed).toBe(3);
  });

  it("treats a synchronous throw and a throwing key function the same way", async () => {
    const clock = new VirtualClock();
    const broken = createAsyncAccumulator<Item, string, never>(
      () => {
        throw new Error("sync");
      },
      { maxBatchSize: 1, accumulationInterval: milliseconds(1), clock },
    );
    expect(await broken.submit(item(1))).toMatchObject({
      error: { type: "batch-failed", cause: { message: "sync" } },
    });
    const { batches, submit } = setupBatches({
      maxBatchSize: 1,
      correlation: {
        type: "keyed",
        inputKey: () => {
          throw new Error("key");
        },
        outputKey: (value) => value,
      },
    });
    const result = submit(1);
    await batches.finish(0);
    expect(await result).toMatchObject({
      error: { type: "batch-failed", cause: { message: "key" } },
    });
  });

  // AA-023
  it("fails only the inputs without a result in lenient mode", async () => {
    const { batches, submit } = setupBatches({
      correlation: { type: "positional", mismatch: "fail-missing" },
    });
    const results = ids(1, 3).map((id) => submit(id));
    await batches.finish(0, [done(item(1)), done(item(2))]);
    expect((await Promise.all(results)).map((it) => it.ok)).toEqual([
      true,
      true,
      false,
    ]);
    expect(await results[2]).toMatchObject({
      error: { type: "batch-contract-violated" },
    });
  });

  describe("by key", () => {
    // AA-011
    it("matches results in any order, failures too", async () => {
      const { batches, submit } = setupKeyed();
      const results = ids(1, 3).map((id) => submit(id));
      await batches.finish(0, [
        done(item(3)),
        { ok: false, error: { type: "rejected", id: 1 } },
        done(item(2)),
      ]);
      expect(await results[0]).toMatchObject({
        error: { type: "task-failed", cause: { id: 1 } },
      });
      expect(await results[1]?.orThrow()).toBe("done 2");
      expect(await results[2]?.orThrow()).toBe("done 3");
    });

    // AA-022, and the open question of duplicate and unknown keys
    it.each([
      ["missing", [1, 2]],
      ["duplicate", [1, 2, 3, 3]],
      ["unknown", [1, 2, 3, 4]],
    ])("fails the batch for a %s key", async (_, returned) => {
      const { batches, submit } = setupKeyed();
      const results = ids(1, 3).map((id) => submit(id));
      await batches.finish(
        0,
        returned.map((id) => done(item(id))),
      );
      for (const result of await Promise.all(results)) {
        expect(result).toMatchObject({
          error: { type: "batch-contract-violated" },
        });
      }
    });

    it("gives equal inputs the one result they share", async () => {
      const { batches, submit } = setupKeyed();
      const results = [submit(1), submit(1), submit(2)];
      await batches.finish(0, [done(item(2)), done(item(1))]);
      expect(await Promise.all(results.map((it) => it.orThrow()))).toEqual([
        "done 1",
        "done 1",
        "done 2",
      ]);
    });
  });
});

describe("waiting, timeouts and cancellation", () => {
  // AA-012, AA-034
  it("removes an item whose queue wait expired", async () => {
    const { accumulator, batches, clock, submit } = setupBatches({
      maxBatchSize: 1,
      queueWaitTimeout: seconds(1),
    });
    void submit(1);
    const late = submit(2);
    await clock.advance(1_000);
    expect(await late).toMatchObject({
      error: { type: "timed-out", stage: "queue-wait", jobId: "i2" },
    });
    await batches.finishAll();
    expect(batches.calls).toEqual([[1]]);
    expect(accumulator.snapshot().totals.timedOut).toBe(1);
  });

  // INV-7: a blocked event loop must not let an expired item start
  it("does not start an expired item when its timer is late", async () => {
    const { batches, clock, submit } = setupBatches({
      maxBatchSize: 1,
      queueWaitTimeout: seconds(1),
    });
    void submit(1);
    const late = submit(2);
    clock.skip(5_000);
    await batches.finish(0);
    expect((await late).ok).toBe(false);
    expect(batches.calls).toEqual([[1]]);
  });

  // AA-013, AA-034
  it("never runs a cancelled queued item", async () => {
    const { batches, submit } = setupBatches({ maxBatchSize: 2 });
    const abort = new AbortController();
    void submit(1);
    void submit(2);
    const cancelled = submit(3, abort.signal);
    void submit(4);
    void submit(5);
    abort.abort();
    expect(await cancelled).toMatchObject({
      error: { type: "cancelled", stage: "queued", reason: "caller" },
    });
    await batches.finish(0);
    expect(batches.calls[1]).toEqual([4, 5]);
  });

  it("does not let a shared signal start items it is about to cancel", async () => {
    const { batches, submit } = setupBatches({
      maxBatchSize: 1,
      maxQueued: 1,
      overflow: { type: "wait", maxWaiting: 10 },
    });
    const abort = new AbortController();
    void submit(1);
    const rest = ids(2, 5).map((id) => submit(id, abort.signal));
    abort.abort();
    expect((await Promise.all(rest)).every((it) => !it.ok)).toBe(true);
    await batches.finishAll();
    expect(batches.calls).toEqual([[1]]);
  });

  it("refuses an aborted signal and unsupported options", async () => {
    const { accumulator, submit } = setupBatches();
    expect(await submit(1, AbortSignal.abort())).toMatchObject({
      error: { type: "cancelled", stage: "pre-admission" },
    });
    expect(
      await accumulator.submit(item(2), { priority: 1 } as object),
    ).toMatchObject({ error: { type: "invalid-call-options" } });
    expect(accumulator.snapshot().totals).toMatchObject({
      accepted: 0,
      cancelled: 1,
      rejected: 1,
    });
  });

  // QA-001, QA-002 on the accumulator's queue
  it("rejects when the queue is full", async () => {
    const { accumulator, submit } = setupBatches({
      maxBatchSize: 1,
      maxQueued: 1,
    });
    void submit(1);
    void submit(2);
    expect(await submit(3)).toMatchObject({
      error: { type: "queue-full", jobId: "i3" },
    });
    expect(accumulator.snapshot()).toMatchObject({ queued: 1 });
  });

  // AA-015
  it("lets callers wait for room, up to their own timeout", async () => {
    const { accumulator, batches, clock, submit } = setupBatches({
      maxBatchSize: 1,
      maxQueued: 1,
      overflow: {
        type: "wait",
        maxWaiting: 2,
        preAdmissionTimeout: seconds(1),
      },
    });
    void submit(1);
    void submit(2);
    const [third, fourth, fifth] = [submit(3), submit(4), submit(5)];
    expect(await fifth).toMatchObject({ error: { type: "waiting-room-full" } });
    expect(accumulator.snapshot().waitingForQueue).toBe(2);
    await batches.finish(0);
    expect(accumulator.snapshot()).toMatchObject({
      queued: 1,
      waitingForQueue: 1,
    });
    await clock.advance(1_000);
    expect(await fourth).toMatchObject({
      error: { type: "timed-out", stage: "pre-admission" },
    });
    await batches.finishAll();
    expect(await third?.orThrow()).toBe("done 3");
    expect(batches.calls).toEqual([[1], [2], [3]]);
  });

  // AA-014, AA-016
  it("releases everyone at the batch timeout but keeps the slot", async () => {
    const { accumulator, batches, clock, submit } = setupBatches({
      maxBatchSize: 2,
      queueWaitTimeout: milliseconds(500),
      batchExecutionTimeout: seconds(1),
    });
    const results = [submit(1), submit(2)];
    void submit(3);
    await clock.advance(999);
    expect(batches.contexts[0]?.signal.aborted).toBe(false);
    await clock.advance(1);
    for (const result of await Promise.all(results)) {
      expect(result).toMatchObject({
        error: { type: "timed-out", stage: "batch-execution" },
      });
    }
    expect(batches.contexts[0]?.signal.aborted).toBe(true);
    void submit(4);
    expect(batches.calls).toHaveLength(1);
    expect(accumulator.snapshot().inFlightBatches).toBe(1);
    await batches.finish(0);
    expect(batches.calls[1]).toEqual([4]);
  });

  // AA-024, AA-035
  it("releases callers at the item timeout and lets the batch go on", async () => {
    const { accumulator, batches, clock, submit } = setupBatches({
      maxBatchSize: 1,
      itemExecutionTimeout: seconds(1),
    });
    const result = submit(1);
    await clock.advance(1_000);
    expect(await result).toMatchObject({
      error: { type: "timed-out", stage: "execution" },
    });
    expect(batches.contexts[0]?.signal.aborted).toBe(false);
    await batches.finish(0);
    expect(accumulator.snapshot().totals).toMatchObject({
      succeeded: 0,
      timedOut: 1,
    });
    expect(clock.pendingTimers).toBe(0);
  });

  // AA-025, AA-035
  it("releases a caller that cancels and keeps its siblings", async () => {
    const { batches, submit } = setupBatches();
    const abort = new AbortController();
    const results = [submit(1), submit(2, abort.signal), submit(3)];
    abort.abort();
    expect(await results[1]).toMatchObject({
      error: { type: "cancelled", stage: "executing" },
    });
    expect(batches.contexts[0]?.signal.aborted).toBe(false);
    await batches.finish(0);
    expect(await results[0]?.orThrow()).toBe("done 1");
    expect(await results[2]?.orThrow()).toBe("done 3");
  });
});

describe("flush", () => {
  // AA-027, AA-028, AA-033
  it("starts the partial batch at once and waits for its results", async () => {
    const { accumulator, batches, clock, submit } = setupBatches();
    const result = submit(1);
    let flushed = false;
    const flush = accumulator.flush().then((it) => {
      flushed = it.ok;
    });
    expect(batches.calls).toEqual([[1]]);
    expect(clock.pendingTimers).toBe(0);
    await settle();
    expect(flushed).toBe(false);
    await batches.finish(0);
    await flush;
    expect(flushed).toBe(true);
    expect((await result).ok).toBe(true);
    void submit(2);
    await clock.advance(99);
    expect(batches.calls).toHaveLength(1);
  });

  // AA-029
  it("splits a long queue into bounded batches", async () => {
    const { accumulator, batches, submit } = setupBatches();
    for (const id of ids(1, 7)) void submit(id);
    const flush = accumulator.flush();
    await batches.finishAll();
    expect(batches.calls).toEqual([[1, 2, 3], [4, 5, 6], [7]]);
    expect((await flush).ok).toBe(true);
  });

  // AA-030
  it("does nothing when nothing is queued", async () => {
    const { accumulator, batches } = setupBatches();
    expect((await accumulator.flush()).ok).toBe(true);
    expect(batches.calls).toEqual([]);
  });

  // AA-031
  it("lets concurrent flushes share one batch", async () => {
    const { accumulator, batches, submit } = setupBatches();
    void submit(1);
    void submit(2);
    const flushes = [accumulator.flush(), accumulator.flush()];
    expect(batches.calls).toEqual([[1, 2]]);
    await batches.finish(0);
    expect((await Promise.all(flushes)).every((it) => it.ok)).toBe(true);
  });

  it("waits only for what was submitted before it", async () => {
    const { accumulator, batches, submit } = setupBatches({
      maxConcurrentBatches: 2,
    });
    void submit(1);
    const first = accumulator.flush();
    void submit(2);
    const second = accumulator.flush();
    let secondDone = false;
    void second.then(() => (secondDone = true));
    await batches.finish(1);
    expect(secondDone).toBe(false);
    await batches.finish(0);
    expect((await first).ok).toBe(true);
    expect((await second).ok).toBe(true);
  });

  it("can be given up without stopping the batch", async () => {
    const { accumulator, batches, submit } = setupBatches();
    const abort = new AbortController();
    const result = submit(1);
    const flush = accumulator.flush({ signal: abort.signal });
    abort.abort();
    expect(await flush).toMatchObject({ error: { type: "flush-cancelled" } });
    await batches.finish(0);
    expect((await result).ok).toBe(true);
  });
});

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
    expect(batches.calls).toEqual([[1, 2, 3]]);
    expect(accumulator.snapshot()).toMatchObject({
      queued: 1,
      inFlightBatches: 2,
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

describe("closing", () => {
  // AA-018
  it("drains what is queued, including a partial batch", async () => {
    const { accumulator, batches, clock, submit } = setupBatches();
    const results = ids(1, 4).map((id) => submit(id));
    const closed = accumulator.close();
    expect(await submit(9)).toMatchObject({
      error: { type: "controller-closed" },
    });
    await batches.finish(0);
    expect(batches.calls[1]).toEqual([4]);
    expect(accumulator.snapshot().state).toBe("draining");
    await batches.finish(1);
    await closed.orThrow();
    expect((await Promise.all(results)).every((it) => it.ok)).toBe(true);
    expect(accumulator.snapshot().state).toBe("closed");
    expect(clock.pendingTimers).toBe(0);
    expect((await accumulator.close()).ok).toBe(true);
    expect((await accumulator.flush()).ok).toBe(true);
  });

  // AA-019, AA-036
  it("cancels queued items and running batches", async () => {
    const { accumulator, batches, submit } = setupBatches({ maxBatchSize: 1 });
    const [running, queued] = [submit(1), submit(2)];
    const closed = accumulator.close({ mode: "cancel-pending" });
    expect(await running).toMatchObject({
      error: { type: "cancelled", stage: "executing", reason: "shutdown" },
    });
    expect(await queued).toMatchObject({
      error: { type: "cancelled", stage: "queued", reason: "shutdown" },
    });
    expect(batches.contexts[0]?.signal.aborted).toBe(true);
    await settle();
    expect(accumulator.snapshot().state).toBe("cancelling");
    await batches.finish(0);
    await closed.orThrow();
    expect(batches.calls).toEqual([[1]]);
  });

  // D-248
  it("gives running batches the graceful shutdown period", async () => {
    const { accumulator, batches, clock, submit } = setupBatches({
      maxBatchSize: 1,
      gracefulShutdownPeriod: seconds(1),
    });
    const [running, queued] = [submit(1), submit(2)];
    const closed = accumulator.close({ mode: "cancel-pending" });
    expect((await queued).ok).toBe(false);
    await clock.advance(999);
    expect(batches.contexts[0]?.signal.aborted).toBe(false);
    await clock.advance(1);
    expect(batches.contexts[0]?.signal.aborted).toBe(true);
    expect((await running).ok).toBe(false);
    await batches.finish(0);
    await closed.orThrow();
  });

  // D-248: a drain that takes too long turns into a cancellation
  it("cancels what is left when the period of a drain ends", async () => {
    const { accumulator, batches, clock, submit } = setupBatches({
      maxBatchSize: 1,
      gracefulShutdownPeriod: seconds(1),
    });
    const results = [submit(1), submit(2)];
    const closed = accumulator.close();
    await clock.advance(1_000);
    expect((await Promise.all(results)).map((it) => it.ok)).toEqual([
      false,
      false,
    ]);
    await batches.finish(0);
    await closed.orThrow();
    expect(clock.pendingTimers).toBe(0);
  });

  it("cancels callers that wait for room, and can escalate a drain", async () => {
    const { accumulator, batches, submit } = setupBatches({
      maxBatchSize: 1,
      maxQueued: 1,
      overflow: { type: "wait", maxWaiting: 5 },
    });
    void submit(1);
    const queued = submit(2);
    const waiting = submit(3);
    const closed = accumulator.close();
    expect(await waiting).toMatchObject({
      error: { type: "cancelled", stage: "pre-admission", reason: "shutdown" },
    });
    void accumulator.close({ mode: "cancel-pending" });
    expect((await queued).ok).toBe(false);
    await batches.finish(0);
    await closed.orThrow();
  });

  it("takes batches back that the controller has not started", async () => {
    const controller = createRateController({ concurrency: 1 });
    const { accumulator, batches, submit } = setupBatches({
      controller,
      maxBatchSize: 1,
      maxConcurrentBatches: 2,
    });
    void submit(1);
    const held = submit(2);
    const closed = accumulator.close({ mode: "cancel-pending" });
    expect(await held).toMatchObject({
      error: { type: "cancelled", stage: "queued" },
    });
    await batches.finish(0);
    await closed.orThrow();
    expect(batches.calls).toEqual([[1]]);
  });
});

describe("compensation", () => {
  type Context = Readonly<{ items: readonly unknown[] }>;

  // AA-037
  it("runs once after a batch that ended after callers left", async () => {
    const contexts: Context[] = [];
    const { batches, submit } = setupBatches({
      compensate: (context) => void contexts.push(context),
    });
    const abort = new AbortController();
    void submit(1);
    void submit(2, abort.signal);
    void submit(3);
    abort.abort();
    await settle();
    expect(contexts).toEqual([]);
    await batches.finish(0);
    expect(contexts).toEqual([
      {
        batchId: batches.contexts[0]?.batchId,
        items: [{ jobId: "i2", input: item(2), result: done(item(2)) }],
        interruptedBy: undefined,
        error: undefined,
      },
    ]);
  });

  it("does not run when every caller got its result", async () => {
    let runs = 0;
    const { batches, submit } = setupBatches({
      compensate: () => {
        runs++;
      },
    });
    for (const id of ids(1, 3)) void submit(id);
    await batches.finish(0);
    expect(runs).toBe(0);
  });

  // AA-038
  it("learns about the error of the batch", async () => {
    const contexts: Context[] = [];
    const { batches, clock, submit } = setupBatches({
      maxBatchSize: 1,
      itemExecutionTimeout: seconds(1),
      compensate: (context) => void contexts.push(context),
    });
    void submit(1);
    await clock.advance(1_000);
    await batches.fail(0, new Error("late"));
    expect(contexts).toMatchObject([
      {
        items: [{ jobId: "i1", result: undefined }],
        error: { type: "batch-failed", cause: { message: "late" } },
      },
    ]);
  });

  // AA-039
  it.each(["batch-timeout", "shutdown"] as const)(
    "covers every item after a %s",
    async (interruptedBy) => {
      const contexts: Context[] = [];
      const { accumulator, batches, clock, submit } = setupBatches({
        batchExecutionTimeout: seconds(1),
        compensate: (context) => void contexts.push(context),
      });
      for (const id of ids(1, 3)) void submit(id);
      if (interruptedBy === "shutdown") {
        void accumulator.close({ mode: "cancel-pending" });
      } else await clock.advance(1_000);
      await batches.finish(0);
      expect(contexts).toMatchObject([{ interruptedBy }]);
      expect(contexts[0]?.items).toHaveLength(3);
    },
  );

  // AA-040, AA-041
  it("is awaited by close, and its failure is only an event", async () => {
    let failCompensation!: (error: unknown) => void;
    let runs = 0;
    const { accumulator, batches, submit } = setupBatches({
      maxBatchSize: 1,
      compensate: () => {
        runs++;
        return new Promise<void>((_, reject) => {
          failCompensation = reject;
        });
      },
    });
    const { events } = recordEvents(accumulator);
    const abort = new AbortController();
    const result = submit(1, abort.signal);
    abort.abort();
    let closed = false;
    const close = accumulator.close().then(() => {
      closed = true;
    });
    await batches.finish(0);
    expect(closed).toBe(false);
    const error = new Error("undo failed");
    failCompensation(error);
    await close;
    expect(runs).toBe(1);
    expect(await result).toMatchObject({ error: { type: "cancelled" } });
    expect(events).toContainEqual(
      expect.objectContaining({
        type: "compensation-failed",
        jobIds: ["i1"],
        error,
      }),
    );
  });
});

describe("events and configuration", () => {
  it("announces each step in order", async () => {
    const { accumulator, batches, clock, submit } = setupBatches({
      maxBatchSize: 2,
    });
    const { events, types } = recordEvents(accumulator);
    void submit(1);
    void submit(2);
    await clock.advance(5);
    await batches.finish(0);
    await accumulator.close().orThrow();
    expect(types()).toEqual([
      "item-queued",
      "item-queued",
      "batch-started",
      "item-finished",
      "item-finished",
      "batch-finished",
      "accumulator-state-changed",
      "accumulator-state-changed",
    ]);
    expect(events[2]).toMatchObject({ size: 2, weight: 2, trigger: "size" });
    expect(events[5]).toMatchObject({ durationMs: 5, occurredAt: 5 });
  });

  it("names what closed each batch", async () => {
    const { accumulator, batches, clock, submit } = setupBatches();
    const triggers: string[] = [];
    accumulator.subscribe((event) => {
      if (event.type === "batch-started") triggers.push(event.trigger);
    });
    void submit(1);
    await clock.advance(100);
    void submit(2);
    await batches.finish(0);
    void submit(3);
    await batches.finish(1);
    void submit(4);
    void accumulator.flush();
    void submit(5);
    void accumulator.flush();
    await batches.finish(2);
    expect(batches.calls[3]).toEqual([4, 5]);
    void submit(6);
    void accumulator.close();
    await batches.finishAll();
    expect(triggers).toEqual([
      "interval",
      "backlog",
      "backlog",
      // Both flushes came while the slot was busy, so they share a batch.
      "flush",
      "shutdown",
    ]);
  });

  it("stays consistent when a listener or the batch function calls back", async () => {
    const clock = new VirtualClock(0);
    const calls: number[][] = [];
    const accumulator = createAsyncAccumulator(
      async (inputs: readonly Item[]): Promise<ItemResult[]> => {
        calls.push(inputs.map(({ id }) => id));
        if (calls.length === 1) void accumulator.submit(item(3));
        return inputs.map(done);
      },
      { maxBatchSize: 1, accumulationInterval: milliseconds(100), clock },
    );
    accumulator.subscribe((event) => {
      if (event.type === "batch-started" && calls.length === 0) {
        void accumulator.submit(item(2));
      }
    });
    void accumulator.submit(item(1));
    await settle();
    expect(calls).toEqual([[1], [2], [3]]);
    await accumulator.close().orThrow();
  });

  it("does not call the function if a listener sent everyone away", async () => {
    const { accumulator, batches, submit } = setupBatches({ maxBatchSize: 1 });
    const abort = new AbortController();
    accumulator.subscribe((event) => {
      if (event.type === "batch-started") abort.abort();
    });
    expect((await submit(1, abort.signal)).ok).toBe(false);
    await settle();
    expect(batches.calls).toEqual([]);
    expect(accumulator.snapshot()).toMatchObject({
      inFlightBatches: 0,
      totals: { batches: 0 },
    });
  });

  it("warns about a queue or a timeout that works against batching", () => {
    expect(warningCodes({})).toEqual([]);
    expect(warningCodes({ maxQueued: 2 })).toEqual(["queue-below-batch-size"]);
    expect(warningCodes({ queueWaitTimeout: milliseconds(100) })).toEqual([
      "queue-wait-within-interval",
    ]);
  });

  it.each([
    [{ maxBatchSize: 0 }, "maxBatchSize"],
    [{ accumulationInterval: milliseconds(0) }, "accumulationInterval"],
    [{ maxConcurrentBatches: 1.5 }, "maxConcurrentBatches"],
    [{ maxQueued: 0 }, "maxQueued"],
    [{ correlation: { type: "other" } }, "correlation.type"],
    [{ correlation: { type: "keyed" } }, "correlation.inputKey"],
    [{ maxBatchWeight: 5 }, "weight function"],
    [{ controller: {} }, "controller.wrap"],
    [{ compensate: 1 }, "compensate"],
  ])("refuses %j", (options, message) => {
    expect(() => setupBatches(options as object)).toThrow(message);
  });
});
