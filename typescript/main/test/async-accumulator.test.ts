import { describe, expect, it } from "vitest";
import { createAsyncAccumulator, milliseconds, seconds } from "../src/index.js";
import { BOUNDS, done, type ItemResult } from "./support/batches.js";
import { item, type Item } from "./support/tasks.js";
import { settle, VirtualClock } from "./support/virtual-clock.js";

const ids = (from: number, to: number): number[] =>
  Array.from({ length: to - from + 1 }, (_, index) => from + index);

// WAA-008, WAA-016: a constant weight of 1 behaves like a size bound
describe.each(BOUNDS)("with a $bound bound", ({ setup: setupBatches }) => {
  const setupKeyed = () =>
    setupBatches({
      correlation: {
        type: "keyed",
        inputKey: ({ id }) => `done ${id}`,
        outputKey: (value) => value,
        errorKey: ({ id }) => `done ${id}`,
      },
    });

  describe("forming batches", () => {
    // AA-001, AA-002, AA-003, AA-020
    it("calls the batch function once for a full batch and answers each caller", async () => {
      const { accumulator, batches, clock, submit } = setupBatches();
      const results = ids(1, 3).map((id) => submit(id));
      await settle();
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
      await settle();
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
      await settle();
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
      expect(await fifth).toMatchObject({
        error: { type: "waiting-room-full" },
      });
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
      await settle();
      expect(batches.calls).toEqual([[1]]);
      expect(clock.pendingTimers).toBe(0);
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
      await settle();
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
});
