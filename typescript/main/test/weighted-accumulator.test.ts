import { describe, expect, it } from "vitest";
import { seconds } from "../src/index.js";
import { setupBatches } from "./support/batches.js";
import { item, type Item } from "./support/tasks.js";
import { settle } from "./support/virtual-clock.js";

/** Items weigh as much as their id. Batches may weigh 10. */
function setup(options: Parameters<typeof setupBatches>[0] = {}) {
  const weighed: number[] = [];
  const weight = ({ id }: Item): number => {
    weighed.push(id);
    return id;
  };
  return {
    ...setupBatches({
      maxBatchSize: undefined,
      weight,
      maxBatchWeight: 10,
      ...options,
    }),
    weighed,
  };
}

describe("weighted batches", () => {
  // WAA-001, WAA-002, WAA-003, WAA-004
  it("weighs each item once and carries over what does not fit", async () => {
    const { accumulator, batches, submit, weighed } = setup();
    for (const id of [4, 5, 3, 7, 2]) void submit(id);
    await settle();
    expect(batches.calls).toEqual([[4, 5]]);
    // WAA-011
    expect(accumulator.snapshot()).toMatchObject({
      queued: 3,
      queuedWeight: 12,
    });
    await batches.finish(0);
    expect(batches.calls[1]).toEqual([3, 7]);
    await batches.finish(1);
    expect(batches.calls[2]).toEqual([2]);
    expect(weighed).toEqual([4, 5, 3, 7, 2]);
  });

  it("starts at once when the weight is reached exactly", async () => {
    const { batches, clock, submit } = setup();
    void submit(4);
    void submit(6);
    await settle();
    expect(batches.calls).toEqual([[4, 6]]);
    expect(clock.pendingTimers).toBe(0);
  });

  // WAA-005, and the choice for WAA-013
  it("rejects an item heavier than a batch by default", async () => {
    const { accumulator, batches, submit } = setup();
    expect(await submit(11)).toMatchObject({
      error: { type: "item-too-heavy", weight: 11, maxBatchWeight: 10 },
    });
    expect(accumulator.snapshot().totals.rejected).toBe(1);
    expect(batches.calls).toEqual([]);
  });

  // WAA-006, WAA-007
  it("runs a heavier item alone if asked to", async () => {
    const { batches, submit } = setup({
      overMax: { type: "run-alone" },
    });
    for (const id of [2, 11, 3]) void submit(id);
    await batches.finish(0);
    await batches.finish(1);
    expect(batches.calls).toEqual([[2], [11], [3]]);
  });

  // WAA-008
  it("behaves like a size bound when every item weighs 1", async () => {
    const { batches, clock, submit } = setup({
      weight: () => 1,
      maxBatchWeight: 3,
    });
    for (const id of [1, 2, 3, 4]) void submit(id);
    await batches.finish(0);
    await batches.finish(1);
    void submit(5);
    await clock.advance(100);
    expect(batches.calls).toEqual([[1, 2, 3], [4], [5]]);
  });

  // WAA-009: a listener re-enters while batches are being formed
  it("never puts an item in two batches", async () => {
    const { accumulator, batches, submit } = setup({ maxConcurrentBatches: 3 });
    let next = 20;
    accumulator.subscribe((event) => {
      if (event.type === "batch-started" && next < 24) {
        next++;
        void accumulator.submit(item(5));
      }
    });
    for (const id of [6, 7, 8, 9, 1]) void submit(id);
    await batches.finishAll();
    void accumulator.flush();
    await batches.finishAll();
    const seen = batches.calls.flat();
    expect(seen.filter((id) => id !== 5).sort((a, b) => a - b)).toEqual([
      1, 6, 7, 8, 9,
    ]);
    expect(seen.filter((id) => id === 5)).toHaveLength(4);
    for (const call of batches.calls) {
      expect(call.reduce((sum, id) => sum + id, 0)).toBeLessThanOrEqual(10);
    }
    expect(accumulator.snapshot()).toMatchObject({
      queued: 0,
      queuedWeight: 0,
    });
  });

  // WAA-010
  it("keeps the deadline and signal of a carried item", async () => {
    const { batches, clock, submit } = setup({ queueWaitTimeout: seconds(1) });
    const abort = new AbortController();
    void submit(9);
    await clock.advance(50);
    const [late, left] = [submit(8), submit(7, abort.signal)];
    abort.abort();
    expect((await left).ok).toBe(false);
    await clock.advance(1_000);
    expect(await late).toMatchObject({
      error: { type: "timed-out", stage: "queue-wait" },
    });
    await batches.finishAll();
    expect(batches.calls).toEqual([[9]]);
  });

  // WAA-012
  it("drains carried items as further batches", async () => {
    const { accumulator, batches, submit } = setup();
    for (const id of [6, 7, 8]) void submit(id);
    const closed = accumulator.close();
    await batches.finishAll();
    await closed.orThrow();
    expect(batches.calls).toEqual([[6], [7], [8]]);
  });

  // The choice for WAA-014
  it("closes a batch at whichever bound comes first", async () => {
    const { batches, submit } = setup({ maxBatchSize: 2 });
    for (const id of [1, 2, 3, 9]) void submit(id);
    await batches.finishAll();
    expect(batches.calls).toEqual([[1, 2], [3], [9]]);
  });

  // The choice for WAA-015
  it.each([0, -1, 1.5, Number.NaN, Infinity])(
    "refuses a weight of %s",
    async (weight) => {
      const { accumulator, submit } = setup({ weight: () => weight });
      expect(await submit(1)).toMatchObject({
        error: { type: "invalid-weight" },
      });
      expect(accumulator.snapshot().queued).toBe(0);
    },
  );

  it("refuses an item whose weight function throws", async () => {
    const cause = new Error("no weight");
    const { submit } = setup({
      weight: () => {
        throw cause;
      },
    });
    expect(await submit(1)).toMatchObject({
      error: { type: "invalid-weight", cause },
    });
  });

  it("notices when the weight function closes the accumulator", async () => {
    const { accumulator, batches, submit } = setup({
      weight: () => {
        void accumulator.close();
        return 1;
      },
    });
    expect(await submit(1)).toMatchObject({
      error: { type: "controller-closed" },
    });
    expect(batches.calls).toEqual([]);
  });

  it.each([
    [{ maxBatchWeight: 0 }, "maxBatchWeight"],
    [{ weight: 1 }, "weight"],
    [{ overMax: { type: "split" } }, "overMax.type"],
  ])("refuses %j", (options, message) => {
    expect(() => setup(options as object)).toThrow(message);
  });
});
