import { describe, expect, it } from "vitest";
import {
  type AccumulatorEvent,
  type AsyncAccumulatorOptions,
  createRateController,
  milliseconds,
  seconds,
} from "../src/index.js";
import {
  done,
  type ItemResult,
  type Rejected,
  setupBatches,
} from "./support/batches.js";
import { type Item, recordEvents } from "./support/tasks.js";
import { settle } from "./support/virtual-clock.js";

/** Rows of docs/testing.md about accumulators that no other test proved in full. */

type Options = Partial<AsyncAccumulatorOptions<Item, string, Rejected>>;

/** A small repeatable random source. Returns a whole number below `limit`. */
function numbers(seed: number): (limit: number) => number {
  let state = seed * 7_919 + 1;
  return (limit) => {
    state = (state * 48_271) % 2_147_483_647;
    return state % limit;
  };
}

/** The outcome that the events use for an error that a caller got. */
function outcomeOf({ type }: Readonly<{ type: string }>): string {
  if (type === "queue-full") return "rejected";
  return type === "cancelled" || type === "timed-out" ? type : "failed";
}

/** A log in which reaching a size and reaching a weight read the same. */
const unify = (log: readonly unknown[]): unknown =>
  JSON.parse(
    JSON.stringify(log).replaceAll('"trigger":"weight"', '"trigger":"size"'),
  );

describe("the window", () => {
  // AA-007: with a free batch slot, a running batch has no say
  it.each([10, 60, 5_000])(
    "does not depend on a batch that runs for %i ms",
    async (duration) => {
      const { accumulator, batches, clock, submit } = setupBatches({
        maxConcurrentBatches: 2,
      });
      const starts: number[] = [];
      accumulator.subscribe((event) => {
        if (event.type === "batch-started") starts.push(event.occurredAt);
      });
      for (const id of [1, 2, 3]) void submit(id);
      clock.setTimer(() => void batches.finish(0), duration);
      await clock.advance(30);
      void submit(4);
      await clock.advance(99);
      expect(starts).toEqual([0]);
      await clock.advance(1);
      expect(starts).toEqual([0, 130]);
    },
  );

  // AA-033: no window runs after a flush until an item opens the next one
  it("starts anew with the first item after a flush", async () => {
    const { accumulator, batches, clock, submit } = setupBatches();
    void submit(1);
    await clock.advance(60);
    void accumulator.flush();
    await batches.finish(0);
    expect(clock.pendingTimers).toBe(0);
    // 60 + 100 and 130 are the ends of the windows that must not exist.
    await clock.advance(70);
    void submit(2);
    await clock.advance(99);
    expect(batches.calls).toEqual([[1]]);
    await clock.advance(1);
    expect(batches.calls).toEqual([[1], [2]]);
  });
});

describe("outcomes", () => {
  // AA-020, INV-2: whatever happens, in whatever order
  it("gives every item exactly one", async () => {
    const seen = new Set<string>();
    for (let seed = 1; seed <= 40; seed++) {
      const random = numbers(seed);
      const { accumulator, batches, clock, submit } = setupBatches({
        batchExecutionTimeout: milliseconds(150),
        itemExecutionTimeout: milliseconds(90),
        maxConcurrentBatches: 2,
        maxQueued: 6,
        queueWaitTimeout: milliseconds(120),
      });
      const { events } = recordEvents(accumulator);
      const calls = new Map<string, ReturnType<typeof submit>>();
      const signals: AbortController[] = [];
      let open = 0;
      for (let step = 0; step < 60; step++) {
        const action = random(8);
        if (action < 4) {
          const abort = new AbortController();
          signals.push(abort);
          calls.set(`i${signals.length}`, submit(signals.length, abort.signal));
        } else if (action === 4) {
          signals[random(Math.max(1, signals.length))]?.abort();
        } else if (action === 5) {
          await clock.advance(random(70));
        } else if (open < batches.calls.length) {
          const inputs = batches.calls[open] ?? [];
          if (action === 6) {
            const results = inputs.map((id): ItemResult =>
              id % 3 === 0
                ? { ok: false, error: { type: "rejected", id } }
                : done({ id }),
            );
            await batches.finish(open++, results);
          } else await batches.fail(open++, new Error("boom"));
        }
      }
      const closing = accumulator.close({
        mode: seed % 2 === 0 ? "drain" : "cancel-pending",
      });
      await clock.advance(5_000);
      while (batches.running > 0) {
        await batches.finishAll();
        await clock.advance(5_000);
      }
      await closing.orThrow();

      const ends = new Map<string, string[]>();
      for (const event of events) {
        if (event.type !== "item-finished" && event.type !== "item-rejected") {
          continue;
        }
        const end = event.type === "item-finished" ? event.outcome : "rejected";
        ends.set(event.jobId, [...(ends.get(event.jobId) ?? []), end]);
      }
      const counts: Record<string, number> = {};
      for (const [id, call] of calls) {
        const result = await call;
        const expected = result.ok ? "succeeded" : outcomeOf(result.error);
        expect([seed, id, ends.get(id)]).toEqual([seed, id, [expected]]);
        counts[expected] = (counts[expected] ?? 0) + 1;
        seen.add(expected);
      }
      expect(ends.size).toBe(calls.size);
      const { queued, totals } = accumulator.snapshot();
      expect(queued).toBe(0);
      expect(totals).toMatchObject({
        accepted: calls.size - (counts["rejected"] ?? 0),
        rejected: counts["rejected"] ?? 0,
        succeeded: counts["succeeded"] ?? 0,
        failed: counts["failed"] ?? 0,
        cancelled: counts["cancelled"] ?? 0,
        timedOut: counts["timed-out"] ?? 0,
      });
    }
    expect([...seen].sort()).toEqual([
      "cancelled",
      "failed",
      "rejected",
      "succeeded",
      "timed-out",
    ]);
  });
});

describe("weights", () => {
  /** Plays one random script and returns everything a user can observe. */
  const play = async (seed: number, bounds: Options) => {
    const random = numbers(seed);
    const { accumulator, batches, clock, submit } = setupBatches({
      maxConcurrentBatches: 1 + (seed % 2),
      maxQueued: 7,
      ...bounds,
    });
    const log: unknown[] = [];
    accumulator.subscribe((event: AccumulatorEvent) => {
      log.push({ ...event, batchId: undefined });
    });
    const calls: ReturnType<typeof submit>[] = [];
    let open = 0;
    for (let step = 0; step < 80; step++) {
      const action = random(9);
      if (action < 5) calls.push(submit(calls.length));
      else if (action < 7) await clock.advance(random(90));
      else if (action === 7) void accumulator.flush();
      else if (open < batches.calls.length) await batches.finish(open++);
      log.push(accumulator.snapshot());
    }
    const closing = accumulator.close();
    await clock.advance(1_000);
    while (batches.running > 0) await batches.finishAll();
    await closing.orThrow();
    return { calls: batches.calls, log, results: await Promise.all(calls) };
  };

  // WAA-008
  it("of 1 reproduce a size limit in every respect", async () => {
    for (let seed = 1; seed <= 20; seed++) {
      const bySize = await play(seed, { maxBatchSize: 3 });
      const byWeight = await play(seed, {
        maxBatchSize: undefined,
        weight: () => 1,
        maxBatchWeight: 3,
      });
      expect(byWeight.calls).toEqual(bySize.calls);
      expect(byWeight.results).toEqual(bySize.results);
      expect(unify(byWeight.log)).toEqual(unify(bySize.log));
      expect(bySize.calls.some((ids) => ids.length === 3)).toBe(true);
      expect(bySize.calls.some((ids) => ids.length < 3)).toBe(true);
    }
  });

  /** Items 1, 2 and 3 weigh 2, 1 and 2, and fill one batch. */
  const weighted = {
    maxBatchSize: undefined,
    weight: ({ id }: Item) => 1 + (id % 2),
    maxBatchWeight: 5,
  } as Options;
  const start = async (options: Options = {}) => {
    const setup = setupBatches({ ...weighted, ...options });
    const abort = new AbortController();
    const calls = [
      setup.submit(1),
      setup.submit(2, abort.signal),
      setup.submit(3),
    ];
    await settle();
    expect(setup.batches.calls).toEqual([[1, 2, 3]]);
    return { ...setup, abort, calls };
  };

  // WAA-016: AA-035
  it("keep a batch running when one of its callers leaves", async () => {
    const { abort, batches, calls } = await start();
    abort.abort();
    expect(await calls[1]).toMatchObject({
      error: { type: "cancelled", stage: "executing" },
    });
    expect(batches.contexts[0]?.signal.aborted).toBe(false);
    await batches.finish(0);
    expect(await calls[0]?.orThrow()).toBe("done 1");
    expect(await calls[2]?.orThrow()).toBe("done 3");
  });

  // WAA-016: item and batch timeouts
  it.each([
    ["itemExecutionTimeout", "execution", false],
    ["batchExecutionTimeout", "batch-execution", true],
  ] as const)("keep the meaning of %s", async (option, stage, isAborted) => {
    const { batches, calls, clock } = await start({
      [option]: milliseconds(50),
    });
    await clock.advance(50);
    for (const call of calls) {
      expect(await call).toMatchObject({ error: { type: "timed-out", stage } });
    }
    expect(batches.contexts[0]?.signal.aborted).toBe(isAborted);
    await batches.finish(0);
  });

  // WAA-016: cancelling the whole accumulator
  it("stop with cancel-pending", async () => {
    const { accumulator, batches, calls, submit } = await start();
    const queued = submit(4);
    const closing = accumulator.close({ mode: "cancel-pending" });
    expect(batches.contexts[0]?.signal.aborted).toBe(true);
    await batches.finish(0);
    await closing.orThrow();
    expect(await queued).toMatchObject({
      error: { type: "cancelled", stage: "queued", reason: "shutdown" },
    });
    for (const call of calls) {
      expect(await call).toMatchObject({
        error: { type: "cancelled", stage: "executing", reason: "shutdown" },
      });
    }
    expect(batches.calls).toHaveLength(1);
  });

  // WAA-016: one job per batch, whatever the batch weighs
  it("make each batch one job of a controller", async () => {
    const controller = createRateController({ concurrency: 1 });
    const { accumulator, batches, submit } = await start({
      controller,
      maxConcurrentBatches: 2,
    });
    for (const id of [4, 5, 6, 7]) void submit(id);
    const closing = accumulator.close();
    await batches.finishAll();
    await closing.orThrow();
    expect(batches.calls.flat()).toEqual([1, 2, 3, 4, 5, 6, 7]);
    expect(batches.peak).toBe(1);
    expect(controller.snapshot()).toMatchObject({
      state: "running",
      totals: { started: batches.calls.length },
    });
  });

  // WAA-016: compensation runs once, for the callers that left
  it("compensate once per batch", async () => {
    const items: string[][] = [];
    const { abort, batches, clock } = await start({
      compensate: (context) => {
        items.push(context.items.map(({ jobId }) => jobId));
      },
    });
    abort.abort();
    await clock.advance(seconds(1));
    expect(items).toEqual([]);
    await batches.finish(0);
    expect(items).toEqual([["i2"]]);
  });
});

describe("events", () => {
  // OB-011: with the batch, the items it was about, and the error itself
  it("carry what a failed compensation leaves behind", async () => {
    const error = new Error("undo failed");
    const { accumulator, batches, submit } = setupBatches({
      compensate: () => {
        throw error;
      },
    });
    const { events } = recordEvents(accumulator);
    const abort = new AbortController();
    void submit(1, abort.signal);
    void submit(2);
    void submit(3, abort.signal);
    abort.abort();
    await batches.finish(0);
    const batchId = batches.contexts[0]?.batchId;
    expect(batchId).toEqual(expect.any(String));
    expect(events.at(-1)).toEqual({
      type: "compensation-failed",
      occurredAt: 0,
      batchId,
      jobIds: ["i1", "i3"],
      error,
    });
  });
});
