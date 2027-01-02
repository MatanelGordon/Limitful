import { describe, expect, it } from "vitest";
import {
  type Clock,
  createDynamicGroupController,
  createInMemorySynchronization,
  createRateController,
  milliseconds,
  type TaskContext,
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

const scoped = (): Options => ({
  synchronization: createInMemorySynchronization().scope("shared"),
});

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

/**
 * One run in which the clock throws at its `broken`th call, whether that reads
 * the time or sets a timer. A caller whose own method throws knows that it
 * failed. Every promise that was handed out has to resolve.
 */
function brokenRun(broken: number) {
  const own = new VirtualClock();
  let calls = 0;
  const use = () => {
    // A throw in what synchronization reads itself is an open point, left out.
    const caller = new Error().stack?.split("\n")[3];
    if (caller?.includes("/synchronization/claim-")) return;
    if (calls++ === broken) throw new Error("no time");
  };
  const clock: Clock = {
    now: () => (use(), own.now()),
    setTimer: (callback, delay) => (use(), own.setTimer(callback, delay)),
  };
  const open = new Set<string>();
  return {
    own,
    clock,
    open,
    reached: () => calls > broken,
    call: (label: string, action: () => PromiseLike<unknown>) => {
      try {
        open.add(label);
        void action().then(() => open.delete(label));
      } catch {
        open.delete(label);
      }
    },
    /** Takes 100 ms, or ends when it is told to stop. */
    task: (ms: number) => (_: object, context: TaskContext) =>
      new Promise<string>((resolve) => {
        own.setTimer(() => resolve("done"), ms);
        context.signal.addEventListener("abort", () => resolve("aborted"));
      }),
    advance: async (ms: number) => {
      try {
        await own.advance(ms);
      } catch {
        // A timer of the clock threw, which a runtime reports.
      }
    },
  };
}

type Run = ReturnType<typeof brokenRun>;

type Closed = Readonly<{
  snapshot(): { state: string; inFlight: number; queued: number };
}>;

/** Repeats the scenario until the clock has broken at each of its calls once. */
async function atEveryCall(scenario: (run: Run) => Promise<Closed>) {
  const uncaught = collectUncaught();
  const left: string[] = [];
  try {
    for (let broken = 0; ; broken++) {
      const run = brokenRun(broken);
      const controller = await scenario(run);
      for (let turn = 0; turn < 10; turn++) await run.advance(1_000);
      const { state, inFlight, queued } = controller.snapshot();
      if (state !== "closed" || inFlight + queued > 0 || run.open.size > 0) {
        left.push(
          `call ${broken}: ${state}, ${inFlight} in flight, ${queued} queued, unresolved: ${[...run.open].join()}`,
        );
      }
      if (!run.reached()) return left;
    }
  } finally {
    uncaught.stop();
  }
}

/** A busy controller that is closed while two tasks run and one waits. */
const working =
  (options: Options, mode: "drain" | "cancel-pending", takes: number) =>
  async (run: Run) => {
    const controller = createRateController({
      concurrency: 2,
      ...options,
      clock: run.clock,
    });
    controller.subscribe(() => {});
    const work = controller.wrap(run.task(takes));
    for (const id of [1, 2, 3]) run.call(`call ${id}`, () => work(item(id)));
    await settle();
    run.call("close", () => controller.close({ mode }));
    return controller;
  };

/** Calls that queue, and one to an idle controller, and then a close. */
const calls = (options: () => Options) => async (run: Run) => {
  const controller = createRateController({
    concurrency: 1,
    executionTimeout: milliseconds(5_000),
    queueWaitTimeout: milliseconds(5_000),
    ...options(),
    clock: run.clock,
  });
  controller.subscribe(() => {});
  const work = controller.wrap(run.task(100));
  for (const id of [1, 2, 3]) run.call(`call ${id}`, () => work(item(id)));
  await run.advance(1_000);
  run.call("call 4", () => work(item(4)));
  await run.advance(1_000);
  run.call("close", () => controller.close());
  return controller;
};

/** Two calls that share a job key, one after the other. */
const sharedKey = async (run: Run) => {
  const controller = createRateController({ concurrency: 1, clock: run.clock });
  const work = controller.wrap(run.task(100), { shareJobBy: () => "same" });
  run.call("call 1", () => work(item(1)));
  await run.advance(1_000);
  run.call("call 2", () => work(item(2)));
  await run.advance(1_000);
  run.call("close", () => controller.close());
  return controller;
};

const groups = (shared: { globalConcurrency?: number }) => async (run: Run) => {
  const controller = createDynamicGroupController({
    ...shared,
    clock: run.clock,
    gracefulShutdownPeriod: milliseconds(2_000),
    idleTimeToLive: milliseconds(3_000),
    maxActiveGroups: 5,
    groupBy: ({ group }: { group: string }) => group,
    configureGroup: () => ({ limit: 1, maxQueued: 5 }),
  });
  controller.subscribe(() => {});
  const work = controller.wrap(run.task(100));
  for (const group of ["a", "a", "b"]) {
    run.call(`call of ${group}`, () => work({ group }));
  }
  await settle();
  run.call("close", () => controller.close());
  return controller;
};

// INV-15: whichever call of the clock throws, every slot and every close ends
describe("a clock that throws once, at any of its calls", () => {
  it.each(["drain", "cancel-pending"] as const)(
    "closes a busy controller: %s",
    async (mode) => {
      expect(await atEveryCall(working({}, mode, 100))).toEqual([]);
    },
  );

  it.each(["drain", "cancel-pending"] as const)(
    "still aborts after the graceful period: %s",
    async (mode) => {
      const options = { gracefulShutdownPeriod: milliseconds(2_000) };
      expect(await atEveryCall(working(options, mode, 60_000_000))).toEqual([]);
    },
  );

  it("serves calls and closes", async () => {
    expect(await atEveryCall(calls(() => ({})))).toEqual([]);
  });

  it("serves calls and closes with a scope", async () => {
    expect(await atEveryCall(calls(scoped))).toEqual([]);
  });

  // A key must not stay with a job that never got into the queue.
  it("keeps no shared job that nobody submitted", async () => {
    expect(await atEveryCall(sharedKey)).toEqual([]);
  });

  it.each([
    ["of its own", {}],
    ["with one of all", { globalConcurrency: 1 }],
  ])("closes dynamic groups %s", async (_, shared) => {
    expect(await atEveryCall(groups(shared))).toEqual([]);
  });
});
