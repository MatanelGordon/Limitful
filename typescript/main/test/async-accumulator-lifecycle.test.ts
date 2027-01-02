import { describe, expect, it } from "vitest";
import {
  createAsyncAccumulator,
  createRateController,
  milliseconds,
  seconds,
} from "../src/index.js";
import {
  BOUNDS,
  done,
  type ItemResult,
  setupBatches as setupBySize,
} from "./support/batches.js";
import { item, type Item, recordEvents } from "./support/tasks.js";
import { settle, VirtualClock } from "./support/virtual-clock.js";

const ids = (from: number, to: number): number[] =>
  Array.from({ length: to - from + 1 }, (_, index) => from + index);

const warningCodes = (options: Parameters<typeof setupBySize>[0]) =>
  setupBySize(options).accumulator.warnings.map((it) => it.code);

// WAA-008, WAA-016: a constant weight of 1 behaves like a size bound
describe.each(BOUNDS)(
  "with a $bound bound",
  ({ bound, setup: setupBatches }) => {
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
        const { accumulator, batches, submit } = setupBatches({
          maxBatchSize: 1,
        });
        const [running, queued] = [submit(1), submit(2)];
        await settle();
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
          error: {
            type: "cancelled",
            stage: "pre-admission",
            reason: "shutdown",
          },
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
        await settle();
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
          await settle();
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
        await settle();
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

    describe("events", () => {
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
        expect(events[2]).toMatchObject({ size: 2, weight: 2, trigger: bound });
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
        const { accumulator, batches, submit } = setupBatches({
          maxBatchSize: 1,
        });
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
    });
  },
);

describe("configuration", () => {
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
    expect(() => setupBySize(options as object)).toThrow(message);
  });
});
