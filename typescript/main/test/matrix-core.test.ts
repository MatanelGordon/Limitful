import { describe, expect, it } from "vitest";
import packageJson from "../package.json" with { type: "json" };
import {
  type ControllerEvent,
  createAsyncAccumulator,
  createDeferredRetryQueue,
  createDynamicGroupController,
  createGroupedRateController,
  createRateController,
  createThroughputController,
  milliseconds,
  minutes,
  type OwnerOptions,
  type QueueOptions,
  type Result,
  startWithin,
} from "../src/index.js";
import type { Subject } from "./support/contract.js";
import { item, type Item, ManualTask, recordEvents } from "./support/tasks.js";
import { settle, VirtualClock } from "./support/virtual-clock.js";

/**
 * Rows of docs/testing.md for which no other test proved the whole sentence.
 * The ids are the ones of the matrix.
 */

type Options = QueueOptions & OwnerOptions;

/** One controller of every kind. Each starts two calls at once and queues the rest. */
const KINDS: readonly (readonly [string, (options: Options) => Subject])[] = [
  ["rate", (options) => createRateController({ concurrency: 2, ...options })],
  [
    "throughput",
    (options) =>
      createThroughputController({
        limit: 2,
        per: minutes(1),
        strategy: { type: "sliding-window" },
        ...options,
      }),
  ],
  [
    "grouped",
    ({ clock, gracefulShutdownPeriod, ...queue }) =>
      createGroupedRateController({
        groups: { a: { concurrency: 2, ...queue } },
        groupBy: (_: Item) => "a" as const,
        clock,
        gracefulShutdownPeriod,
      }) as unknown as Subject,
  ],
  [
    "dynamic",
    ({ clock, gracefulShutdownPeriod, ...queue }) =>
      createDynamicGroupController({
        groupBy: (_: Item) => "a",
        configureGroup: () => ({
          limit: 2,
          ...queue,
          maxQueued: queue.maxQueued ?? 10,
        }),
        idleTimeToLive: minutes(10),
        maxActiveGroups: 1,
        clock,
        gracefulShutdownPeriod,
      }) as unknown as Subject,
  ],
];

function setup(create: (options: Options) => Subject, options: Options = {}) {
  const clock = new VirtualClock(0);
  const controller = create({ ...options, clock });
  const task = new ManualTask();
  const { events, types } = recordEvents(
    controller as unknown as Readonly<{
      subscribe(listener: (event: ControllerEvent) => void): () => void;
    }>,
  );
  return {
    clock,
    controller,
    events,
    run: controller.wrap(task.run),
    task,
    types,
  };
}

const rate = (options: Options) =>
  createRateController({ concurrency: 1, ...options });

describe.each(KINDS)("every controller: %s", (_, create) => {
  // LC-005: close resolves after the last task has really ended, also if its
  // caller left long ago
  // LC-003, LC-006: a drain aborts nothing that runs
  it("does not finish closing while an abandoned task still runs", async () => {
    for (const mode of ["drain", "cancel-pending"] as const) {
      const { clock, controller, run, task } = setup(create, {
        executionTimeout: milliseconds(10),
      });
      const abort = new AbortController();
      const calls = [run(item(1)), run(item(2), { signal: abort.signal })];
      abort.abort();
      await clock.advance(10);
      expect(await Promise.all(calls)).toMatchObject([
        { error: { type: "timed-out" } },
        { error: { type: "cancelled" } },
      ]);

      let isClosed = false;
      const closing = controller.close({ mode }).then(() => (isClosed = true));
      await clock.advance(60_000);
      task.succeed(1);
      await settle();
      expect(isClosed).toBe(false);
      expect(controller.snapshot()).toMatchObject({ inFlight: 1 });
      expect(controller.snapshot().state).not.toBe("closed");
      task.fail(2, new Error("aborted"));
      await closing;
      expect(controller.snapshot()).toMatchObject({
        state: "closed",
        inFlight: 0,
      });
    }
  });

  // LC-003, LC-006 as changed by D-248: a drain leaves running work alone
  it("lets running work finish on a drain", async () => {
    const { clock, controller, run, task } = setup(create);
    const call = run(item(1));
    await settle();
    const closing = controller.close({ mode: "drain" });
    await clock.advance(3_600_000);
    expect(task.contexts.get(1)?.signal.aborted).toBe(false);
    task.succeed(1);
    expect(await call.orThrow()).toBe("done 1");
    await closing.orThrow();
  });

  // QA-013: after its timeout a caller never enters the queue, whatever frees up
  it("forgets a caller whose wait for room timed out", async () => {
    const { clock, controller, run, task } = setup(create, {
      maxQueued: 1,
      overflow: {
        type: "wait",
        maxWaiting: 5,
        preAdmissionTimeout: milliseconds(10),
      },
    });
    for (const id of [1, 2, 3]) void run(item(id));
    const late = run(item(4));
    expect(controller.snapshot()).toMatchObject({
      queued: 1,
      waitingForQueue: 1,
    });
    await clock.advance(9);
    expect(controller.snapshot().waitingForQueue).toBe(1);
    await clock.advance(1);
    expect(await late).toMatchObject({
      error: { type: "timed-out", stage: "pre-admission" },
    });
    for (let turn = 0; turn < 4; turn++) {
      task.succeedAll();
      await clock.advance(60_000);
    }
    expect(task.started).toEqual([1, 2, 3]);
    expect(controller.snapshot().totals.accepted).toBe(3);
  });

  // OB-008: refusals and departures before the queue are announced too
  it("announces callers that never reached the queue", async () => {
    const { clock, controller, events, run, task } = setup(create, {
      maxQueued: 1,
      overflow: {
        type: "wait",
        maxWaiting: 3,
        preAdmissionTimeout: milliseconds(10),
      },
    });
    const abort = new AbortController();
    for (const id of [1, 2, 3]) void run(item(id), { id: `in-${id}` });
    void run(item(4), { id: "late" });
    void run(item(5), { id: "left", signal: abort.signal });
    void run(item(6), { id: "aborted", signal: AbortSignal.abort() });
    abort.abort();
    await clock.advance(10);
    void run(item(7), { id: "closed-out" });
    void controller.close();
    void run(item(8), { id: "too-late" });
    const ends = new Map<string, unknown[]>();
    for (const event of events) {
      if (event.type !== "job-finished" && event.type !== "job-rejected") {
        continue;
      }
      const end = event.type === "job-finished" ? event.outcome : event.reason;
      ends.set(event.jobId, [...(ends.get(event.jobId) ?? []), end]);
    }
    expect(Object.fromEntries(ends)).toEqual({
      aborted: ["cancelled"],
      left: ["cancelled"],
      late: ["timed-out"],
      "closed-out": ["cancelled"],
      "too-late": ["controller-closed"],
    });
    expect(task.started).toEqual([1, 2]);
  });

  // OB-002: subscribing changes nothing that a caller or a snapshot can see
  it("behaves the same with and without a listener", async () => {
    const outcomes = [true, false].map(async (isObserved) => {
      const clock = new VirtualClock(0);
      const controller = create({
        clock,
        maxQueued: 2,
        queueWaitTimeout: milliseconds(50),
      });
      if (isObserved) controller.subscribe(() => {});
      const task = new ManualTask();
      const run = controller.wrap(task.run);
      const abort = new AbortController();
      const calls = [1, 2, 3, 4, 5].map((id) =>
        run(item(id), {
          id: `job-${id}`,
          ...(id === 3 ? { signal: abort.signal } : {}),
        }),
      );
      task.fail(1, new Error("boom"));
      abort.abort();
      await clock.advance(50);
      task.succeedAll();
      await clock.advance(60_000);
      task.succeedAll();
      const closed = await controller.close();
      const results = (await Promise.all(calls)).map((it) =>
        it.ok ? it.value : it.error,
      );
      return {
        closed: closed.ok,
        results,
        snapshot: controller.snapshot(),
        started: task.started,
      };
    });
    const [observed, silent] = await Promise.all(outcomes);
    expect(silent).toEqual(observed);
    expect(silent?.closed).toBe(true);
  });

  // JO-005: every option is read once, when the call is made
  it("reads each call option once", async () => {
    const { clock, run, task } = setup(create);
    const reads: string[] = [];
    const values = {
      id: "mine",
      priority: 1,
      signal: new AbortController().signal,
      startDeadline: startWithin(minutes(5)),
    };
    const options = new Proxy(values, {
      get: (target, key: keyof typeof values) => {
        if (key in target) reads.push(key);
        return target[key];
      },
    });
    for (const id of [1, 2]) void run(item(id));
    void run(item(3), options);
    const atSubmission = [...reads].sort();
    task.succeedAll();
    await clock.advance(60_000);
    expect(task.started).toEqual([1, 2, 3]);
    expect(atSubmission).toEqual(["id", "priority", "signal", "startDeadline"]);
    expect(reads).toHaveLength(4);
  });

  // JO-034: also while the shared job runs, one caller leaving stops nothing
  it("keeps a running shared job for the callers that stay", async () => {
    const { controller, task } = setup(create);
    const run = controller.wrap(task.run, { shareJobBy: () => "k" });
    const abort = new AbortController();
    const leaving = run(item(1), { signal: abort.signal });
    const staying = run(item(1));
    await settle();
    abort.abort();
    expect(await leaving).toMatchObject({
      error: { type: "cancelled", stage: "executing", reason: "caller" },
    });
    expect(task.contexts.get(1)?.signal.aborted).toBe(false);
    task.succeed(1);
    expect(await staying.orThrow()).toBe("done 1");
    expect(controller.snapshot().totals).toMatchObject({
      accepted: 1,
      started: 1,
      succeeded: 1,
      cancelled: 0,
    });
  });
});

describe("shared jobs", () => {
  // JO-037 as changed by D-252: cost and priority are refused, on the first
  // call as well as on one that joins, and leave the shared job alone
  it.each([{ cost: 2 }, { priority: 1 }])("refuse %o", async (options) => {
    const clock = new VirtualClock(0);
    const controller = createThroughputController({
      limit: 9,
      per: minutes(1),
      strategy: { type: "sliding-window" },
      clock,
    });
    const task = new ManualTask();
    const run = controller.wrap(task.run, { shareJobBy: () => "k" });
    const refused = { error: { type: "invalid-call-options" } };
    expect(await run(item(1), options)).toMatchObject(refused);
    const shared = run(item(2));
    expect(await run(item(3), options)).toMatchObject(refused);
    await settle();
    task.succeed(2);
    expect(await shared.orThrow()).toBe("done 2");
    expect(task.started).toEqual([2]);
    expect(controller.snapshot().spentCredits).toBe(1);
  });
});

const typeOf = async (
  call: PromiseLike<Result<unknown, Readonly<{ type: string }>>>,
): Promise<string> => {
  const result = await call;
  return result.ok ? "succeeded" : result.error.type;
};

describe("errors", () => {
  // ER-003, and the TypeScript half of ER-006: each failure has its own type
  it("gives each kind of failure its own type", async () => {
    const clock = new VirtualClock(0);
    const options = { clock, maxQueued: 1 };
    const busy = (more: Options = {}) => {
      const controller = rate({ ...options, ...more });
      const task = new ManualTask();
      void controller.wrap(task.run)(item(1));
      return { controller, run: controller.wrap(task.run) };
    };
    const full = busy();
    void full.run(item(2));
    const crowded = busy({ overflow: { type: "wait", maxWaiting: 1 } });
    for (const id of [2, 3]) void crowded.run(item(id));
    const slow = busy({ queueWaitTimeout: milliseconds(5) });
    const duplicates = busy().controller.wrap(() => 1, {
      deduplicateBy: () => "k",
    });
    void duplicates({});
    const closed = rate(options);
    void closed.close();
    const batches = createAsyncAccumulator((_: readonly Item[]) => [], {
      weight: ({ id }) => id,
      maxBatchWeight: 5,
      accumulationInterval: milliseconds(1),
      clock,
    });

    const failures = {
      "queue-full": full.run(item(3)),
      "waiting-room-full": crowded.run(item(4)),
      "timed-out": slow.run(item(2)),
      cancelled: busy().run(item(2), { signal: AbortSignal.abort() }),
      "already-queued": duplicates({}),
      "invalid-call-options": busy().run(item(2), { cost: 1 } as object),
      "deadline-unreachable": busy().run(item(2), {
        startDeadline: startWithin(milliseconds(0)),
      }),
      "controller-closed": closed.wrap(() => 1)({}),
      "task-threw": rate(options).wrap(() => {
        throw new Error("boom");
      })({}),
      "task-failed": rate(options).wrapResult(() => ({
        ok: false as const,
        error: { type: "mine" },
      }))({}),
      "item-too-heavy": batches.submit(item(6)),
      "batch-contract-violated": batches.submit(item(1)),
    };
    await clock.advance(5);
    const types = await Promise.all(Object.values(failures).map(typeOf));
    expect(types).toEqual(Object.keys(failures));
  });
});

describe("defaults of every queue", () => {
  // QA-022 for the queues that the shared contract does not cover
  it("holds 1,024 items in an accumulator and rejects the next", async () => {
    const accumulator = createAsyncAccumulator(
      (_: readonly Item[]) => new Promise<never>(() => {}),
      {
        maxBatchSize: 1,
        accumulationInterval: milliseconds(1),
        clock: new VirtualClock(0),
      },
    );
    for (let id = 0; id <= 1_024; id++) void accumulator.submit(item(id));
    expect(accumulator.snapshot()).toMatchObject({
      queued: 1_024,
      inFlightBatches: 1,
    });
    expect(await accumulator.submit(item(-1))).toMatchObject({
      error: { type: "queue-full" },
    });
  });

  // QA-022
  it("holds 1,024 jobs in a deferred retry queue and rejects the next", async () => {
    const task = new ManualTask();
    const queue = createDeferredRetryQueue(task.run, {
      clock: new VirtualClock(0),
    });
    for (let id = 0; id < 1_024; id++) await queue.submit(item(id)).orThrow();
    expect(await queue.submit(item(-1))).toMatchObject({
      error: { type: "queue-full" },
    });
  });

  // QA-022: one bound per group
  it("holds 1,024 calls in each static group", async () => {
    const controller = createGroupedRateController({
      groups: { even: { concurrency: 1 }, odd: { concurrency: 1 } },
      groupBy: ({ id }: Item) => (id % 2 === 0 ? "even" : "odd"),
      clock: new VirtualClock(0),
    });
    const run = controller.wrap(new ManualTask().run);
    for (let id = 0; id < 2_050; id++) void run(item(id));
    expect(controller.snapshot().queued).toBe(2_048);
    for (const id of [0, 1]) {
      expect(await run(item(id))).toMatchObject({
        error: { type: "queue-full" },
      });
    }
  });

  // QA-023 for an accumulator: no batch or item timeout unless asked for
  it("never times out a running batch", async () => {
    const clock = new VirtualClock(0);
    const signals: AbortSignal[] = [];
    let finish!: () => void;
    const accumulator = createAsyncAccumulator(
      async (inputs: readonly Item[], { signal }) => {
        signals.push(signal);
        await new Promise<void>((resolve) => (finish = resolve));
        return inputs.map(({ id }) => ({ ok: true as const, value: id }));
      },
      { maxBatchSize: 1, accumulationInterval: milliseconds(1), clock },
    );
    const call = accumulator.submit(item(7));
    await clock.advance(1_000_000_000);
    expect(signals.map((it) => it.aborted)).toEqual([false]);
    finish();
    expect(await call.orThrow()).toBe(7);
  });
});

describe("events", () => {
  // OB-001: the events of docs/typescript/v1/observability.md that no other
  // test compares field by field
  it("have the documented fields", async () => {
    const clock = new VirtualClock(5);
    const controller = rate({ clock, maxQueued: 1 });
    const { events } = recordEvents(controller);
    const task = new ManualTask();
    const run = controller.wrap(task.run, {
      name: "load",
      shareJobBy: ({ id }) => String(id),
    });
    void run(item(1), { id: "a" });
    void run(item(1), { id: "b" });
    void run(item(2), { id: "c" });
    void run(item(3), { id: "d" });
    await clock.advance(10);
    const cause = new Error("boom");
    task.fail(1, cause);
    await settle();
    task.succeed(2);
    await settle();
    await controller.close().orThrow();

    const controllerId = controller.id;
    const job = (jobId: string, occurredAt: number) => ({
      controllerId,
      taskName: "load",
      jobId,
      occurredAt,
    });
    const error = { type: "task-threw", jobId: "a", cause };
    expect(events).toEqual([
      { ...job("a", 5), type: "job-started", queuedForMs: 0 },
      { ...job("a", 5), type: "slot-acquired", inFlight: 1 },
      { ...job("a", 5), type: "call-coalesced", callId: "b" },
      { ...job("c", 5), type: "job-queued", queueDepth: 1 },
      { ...job("d", 5), type: "job-rejected", reason: "queue-full" },
      {
        ...job("a", 15),
        type: "job-finished",
        outcome: "failed",
        durationMs: 10,
        error,
      },
      { ...job("a", 15), type: "slot-released", inFlight: 0 },
      { ...job("c", 15), type: "job-started", queuedForMs: 10 },
      { ...job("c", 15), type: "slot-acquired", inFlight: 1 },
      {
        ...job("c", 15),
        type: "job-finished",
        outcome: "succeeded",
        durationMs: 0,
      },
      { ...job("c", 15), type: "slot-released", inFlight: 0 },
      {
        controllerId,
        occurredAt: 15,
        type: "controller-state-changed",
        from: "running",
        to: "draining",
      },
      {
        controllerId,
        occurredAt: 15,
        type: "controller-state-changed",
        from: "draining",
        to: "closed",
      },
    ]);
  });

  // OB-009: nothing is installed or imported next to the package itself
  it("need no other package", () => {
    const fields = Object.keys(packageJson);
    for (const field of [
      "dependencies",
      "optionalDependencies",
      "peerDependencies",
      "bundledDependencies",
    ]) {
      expect(fields).not.toContain(field);
    }
    // @ts-expect-error Vite replaces this call by the files it finds.
    const sources: Record<string, string> = import.meta.glob("../src/**/*.ts", {
      eager: true,
      import: "default",
      query: "?raw",
    });
    expect(Object.keys(sources).length).toBeGreaterThan(20);
    const imported = Object.values(sources).flatMap((source) =>
      Array.from(
        source.matchAll(/(?:from|import)\s*\(?\s*"([^"]+)"/g),
        (match) => match[1] ?? "",
      ),
    );
    expect(imported.length).toBeGreaterThan(50);
    expect(imported.filter((name) => !name.startsWith("."))).toEqual([]);
  });
});
