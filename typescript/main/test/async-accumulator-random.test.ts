import { describe, expect, it } from "vitest";
import { createRateController, milliseconds } from "../src/index.js";
import { setupBatches } from "./support/batches.js";
import { countedSignal } from "./support/counted-signal.js";
import { recordEvents } from "./support/tasks.js";
import { settle, VirtualClock } from "./support/virtual-clock.js";
import { seedList } from "./support/hardening-seeds.js";

const randomFrom = (seed: number) => {
  let state = seed;
  return (below: number): number => {
    state = (state * 1_103_515_245 + 12_345) % 2_147_483_648;
    // The low bits of this generator repeat quickly.
    return Math.floor((state / 2_147_483_648) * below);
  };
};

const MAX_WEIGHT = 10;
const MAX_SIZE = 4;
const weightOf = (id: number): number => (id % 23 === 0 ? 15 : (id % 7) + 1);

/** What one submission is allowed to end with, next to success. */
const ENDINGS = new Set([
  "queue-full",
  "waiting-room-full",
  "controller-closed",
  "cancelled",
  "timed-out",
  "batch-failed",
]);

describe("random traffic", () => {
  const seeds = seedList(24);

  // AA-017, AA-020, WAA-003, WAA-007, WAA-009, INV-3, INV-7
  it.each(seeds)(
    "keeps every bound and answers every caller once (seed %i)",
    async (seed) => {
      const random = randomFrom(seed);
      const clock = new VirtualClock(0);
      const slots = random(3) + 1;
      const maxQueued = random(8) + 2;
      const maxWaiting = random(6) + 1;
      const isControlled = seed % 2 === 0;
      const controller = createRateController({ concurrency: 1, clock });
      const { accumulator, batches, submit } = setupBatches({
        clock,
        maxBatchSize: MAX_SIZE,
        weight: ({ id }) => weightOf(id),
        maxBatchWeight: MAX_WEIGHT,
        overMax: { type: "run-alone" },
        maxConcurrentBatches: slots,
        maxQueued,
        overflow:
          seed % 3 === 0
            ? { type: "reject" }
            : {
                type: "wait",
                maxWaiting,
                preAdmissionTimeout: milliseconds(300),
              },
        queueWaitTimeout: milliseconds(400),
        itemExecutionTimeout: milliseconds(250),
        batchExecutionTimeout: milliseconds(350),
        controller: isControlled ? controller : undefined,
      });
      const { events } = recordEvents(accumulator);
      const signals = Array.from({ length: 12 }, countedSignal);
      const results = new Map<number, ReturnType<typeof submit>>();

      const check = (): void => {
        const { inFlightBatches, queued, queuedWeight, waitingForQueue } =
          accumulator.snapshot();
        expect(queued).toBeLessThanOrEqual(maxQueued);
        expect(waitingForQueue).toBeLessThanOrEqual(maxWaiting);
        // A batch has its slot a microtask before its function is called.
        expect(inFlightBatches).toBeGreaterThanOrEqual(batches.running);
        expect(inFlightBatches).toBeLessThanOrEqual(isControlled ? 1 : slots);
        expect(queuedWeight).toBeGreaterThanOrEqual(queued);
      };
      for (let id = 1; id <= 300; id++) {
        const signal =
          random(3) === 0 ? signals[random(signals.length)]?.signal : undefined;
        results.set(id, submit(id, signal));
        const what = random(20);
        const open = batches.open;
        const call = open[random(open.length)];
        if (what < 7 && call !== undefined) await batches.finish(call);
        else if (what === 7 && call !== undefined) {
          await batches.fail(call, new Error("down"));
        } else if (what < 11) await clock.advance(random(150));
        else if (what === 11) void accumulator.flush();
        else if (what === 12) signals[random(signals.length)]?.abort.abort();
        check();
        if (random(2) === 0) continue;
        await settle();
        check();
        expect(accumulator.snapshot().inFlightBatches).toBe(batches.running);
      }
      const closed = accumulator.close({
        mode: seed % 5 === 0 ? "cancel-pending" : "drain",
      });
      await batches.finishAll();
      await closed.orThrow();

      const calls = batches.calls;
      const started = calls.flat();
      expect(new Set(started).size).toBe(started.length);
      for (const call of calls) {
        const weight = call.reduce((sum, id) => sum + weightOf(id), 0);
        expect(call.length).toBeLessThanOrEqual(MAX_SIZE);
        if (call.length > 1) expect(weight).toBeLessThanOrEqual(MAX_WEIGHT);
      }
      const counts = { succeeded: 0, other: 0 };
      let uncalled = 0;
      for (const [id, pending] of results) {
        const result = await pending;
        if (result.ok) {
          counts.succeeded++;
          expect(result.value).toBe(`done ${id}`);
          expect(started).toContain(id);
          continue;
        }
        counts.other++;
        const { error } = result;
        expect(ENDINGS).toContain(error.type);
        const hasRun =
          error.type === "batch-failed" ||
          ("stage" in error &&
            (error.stage === "executing" ||
              error.stage === "execution" ||
              error.stage === "batch-execution"));
        // If everyone leaves right after the start of a batch, its function is not called.
        if (hasRun && !started.includes(id)) uncalled++;
        else expect(started.includes(id)).toBe(hasRun);
      }
      expect(counts.succeeded).toBeGreaterThan(20);
      expect(counts.other).toBeGreaterThan(20);

      const { queued, queuedWeight, totals, waitingForQueue } =
        accumulator.snapshot();
      expect({ queued, queuedWeight, waitingForQueue }).toEqual({
        queued: 0,
        queuedWeight: 0,
        waitingForQueue: 0,
      });
      const { cancelled, failed, rejected, succeeded, timedOut } = totals;
      const begun = events.filter((it) => it.type === "batch-started").length;
      expect(totals.batches).toBe(calls.length);
      expect(uncalled > 0).toBe(begun > calls.length);
      expect(succeeded).toBe(counts.succeeded);
      expect(cancelled + failed + rejected + timedOut).toBe(counts.other);
      const ended = events.flatMap((it) =>
        it.type === "item-finished" || it.type === "item-rejected"
          ? [it.jobId]
          : [],
      );
      expect(ended).toHaveLength(results.size);
      expect(new Set(ended).size).toBe(results.size);

      expect(clock.pendingTimers).toBe(0);
      for (const shared of signals) {
        expect(shared.removedAfterAbort()).toBe(0);
        if (!shared.signal.aborted) {
          expect(shared.removed()).toBe(shared.added());
        }
      }
      expect(controller.snapshot()).toMatchObject({ inFlight: 0, queued: 0 });
    },
  );
});
