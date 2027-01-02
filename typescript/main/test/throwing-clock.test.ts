import { describe, expect, it } from "vitest";
import {
  createInMemorySynchronization,
  createRateController,
  milliseconds,
} from "../src/index.js";
import { item, ManualTask } from "./support/tasks.js";
import { collectUncaught } from "./support/uncaught.js";
import { settle, VirtualClock } from "./support/virtual-clock.js";

type Options = Partial<Parameters<typeof createRateController>[0]>;

/** A controller with one slot, and a clock that can be made to throw once. */
function setup(options: Options = {}) {
  const own = new VirtualClock();
  let left = Infinity;
  const controller = createRateController({
    concurrency: 1,
    ...options,
    clock: {
      now: () => {
        if (left-- !== 0) return own.now();
        throw new Error("no time");
      },
      setTimer: (callback, delay) => own.setTimer(callback, delay),
    },
  });
  return {
    controller,
    task: new ManualTask(),
    /** Lets the clock be read so many times before it throws. */
    breakAfter: (reads: number) => {
      left = reads;
    },
  };
}

// INV-15: a clock that throws takes no slot away and leaves no caller waiting
describe("a clock that throws once", () => {
  it("does not keep the slot of a call that waited", async () => {
    const { breakAfter, controller, task } = setup();
    const started: number[] = [];
    const run = controller.wrap(({ id }: { id: number }, context) => {
      started.push(id);
      if (id !== 2) return task.run({ id }, context);
      breakAfter(0);
      throw new Error("boom");
    });
    const uncaught = collectUncaught();
    try {
      void run(item(1));
      const second = run(item(2));
      void run(item(3));
      task.succeed(1);
      await settle();
      expect(uncaught.errors).toEqual([new Error("no time")]);
      expect(started).toEqual([1, 2, 3]);
      expect(await second).toMatchObject({ error: { type: "task-threw" } });
      const closed = controller.close({ mode: "cancel-pending" });
      task.succeed(3);
      await closed.orThrow();
      expect(controller.snapshot()).toMatchObject({
        inFlight: 0,
        totals: { started: 3, succeeded: 1, failed: 1, cancelled: 1 },
      });
    } finally {
      uncaught.stop();
    }
  });

  const scoped = (): Options => ({
    synchronization: createInMemorySynchronization().scope("shared"),
  });
  it.each([
    ["of its own", (): Options => ({})],
    ["of a scope", scoped],
  ])("frees a slot %s when a task ends", async (_, options) => {
    const { breakAfter, controller, task } = setup(options());
    const run = controller.wrap(task.run);
    const uncaught = collectUncaught();
    try {
      const first = run(item(1));
      void run(item(2));
      await settle();
      breakAfter(0);
      task.succeed(1);
      await settle();
      // It is no unhandled rejection, which would fail the test run.
      expect(uncaught.errors).toEqual([new Error("no time")]);
      expect(task.started).toEqual([1, 2]);
      expect(await first).toMatchObject({ ok: true });
    } finally {
      uncaught.stop();
    }
  });

  // From the end of call 1 to the start of call 2, with a few reads to spare.
  const reads = Array.from({ length: 12 }, (_, index) => index);
  it.each(reads)(
    "frees every slot, whichever read throws (%i)",
    async (read) => {
      const { breakAfter, controller, task } = setup({
        executionTimeout: milliseconds(1_000),
        queueWaitTimeout: milliseconds(1_000),
      });
      controller.subscribe(() => {});
      const run = controller.wrap(task.run);
      const uncaught = collectUncaught();
      try {
        const calls = [run(item(1)), run(item(2))];
        await settle();
        breakAfter(read);
        task.succeed(1);
        await settle();
        breakAfter(Infinity);
        // If looking at the queue failed, the next call does it again.
        calls.push(run(item(3)));
        for (const id of [2, 3]) {
          await settle();
          expect(task.started).toContain(id);
          task.succeed(id);
        }
        for (const call of calls) {
          expect(await call).toMatchObject({ ok: true });
        }
        expect(controller.snapshot()).toMatchObject({
          inFlight: 0,
          queued: 0,
          totals: { started: 3, succeeded: 3 },
        });
      } finally {
        uncaught.stop();
      }
    },
  );
});
