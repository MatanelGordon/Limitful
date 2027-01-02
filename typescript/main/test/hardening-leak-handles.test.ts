import { afterEach, beforeEach, describe, expect, it } from "vitest";
import {
  createAdaptivePolicy,
  createAsyncAccumulator,
  createDeferredRetryQueue,
  createDynamicGroupController,
  createProbe,
  createProbeScheduler,
  createRateController,
  createThroughputController,
  minutes,
  type Result,
  withRetry,
} from "../src/index.js";

// The real clock: what counts are the handles of the runtime that are left.
const HOUR = minutes(60);

type Handles = {
  setTimeout: (callback: () => void, delay?: number) => unknown;
  clearTimeout: (handle: unknown) => void;
  setImmediate: (callback: () => void) => unknown;
  clearImmediate: (handle: unknown) => void;
};

const host = globalThis as unknown as Handles;
const original = {
  setTimeout: host.setTimeout,
  clearTimeout: host.clearTimeout,
  setImmediate: host.setImmediate,
  clearImmediate: host.clearImmediate,
};
const live = new Set<unknown>();
let scheduled = 0;

beforeEach(() => {
  live.clear();
  scheduled = 0;
  host.setTimeout = (callback, delay) => {
    const handle: unknown = original.setTimeout(() => {
      live.delete(handle);
      callback();
    }, delay);
    live.add(handle);
    scheduled++;
    return handle;
  };
  host.setImmediate = (callback) => {
    const handle: unknown = original.setImmediate(() => {
      live.delete(handle);
      callback();
    });
    live.add(handle);
    scheduled++;
    return handle;
  };
  host.clearTimeout = (handle) => {
    live.delete(handle);
    original.clearTimeout(handle);
  };
  host.clearImmediate = (handle) => {
    live.delete(handle);
    original.clearImmediate(handle);
  };
});

afterEach(() => {
  Object.assign(host, original);
});

const turn = () =>
  new Promise<void>((resolve) => original.setImmediate(resolve));

const LIVES: readonly (readonly [string, () => Promise<unknown>])[] = [
  [
    "a rate controller with every timeout",
    async () => {
      const controller = createRateController({
        concurrency: 1,
        queueWaitTimeout: HOUR,
        executionTimeout: HOUR,
        gracefulShutdownPeriod: HOUR,
        overflow: {
          type: "wait",
          maxWaiting: 5,
          preAdmissionTimeout: HOUR,
        },
        maxQueued: 2,
      });
      const run = controller.wrap(async ({ id }: { id: number }) => id);
      const calls = Array.from({ length: 6 }, (_, id) => run({ id }));
      await controller.close();
      return Promise.all(calls);
    },
  ],
  [
    "a throughput controller that is cut off",
    async () => {
      const controller = createThroughputController({
        limit: 1,
        per: HOUR,
        strategy: { type: "sliding-window" },
        queueWaitTimeout: HOUR,
      });
      const run = controller.wrap(async ({ id }: { id: number }) => id);
      const calls = [run({ id: 1 }), run({ id: 2 }), run({ id: 3 })];
      await turn();
      await controller.close({ mode: "cancel-pending" });
      return Promise.all(calls);
    },
  ],
  [
    "a dynamic group controller",
    async () => {
      const controller = createDynamicGroupController<{ key: string }>({
        groupBy: ({ key }) => key,
        configureGroup: () => ({
          limit: 1,
          per: HOUR,
          strategy: { type: "fixed-window" },
          maxQueued: 5,
          queueWaitTimeout: HOUR,
        }),
        idleTimeToLive: HOUR,
        maxActiveGroups: 10,
      });
      const run = controller.wrap(async () => 1);
      const calls = ["a", "b", "c", "a", "b"].map((key) => run({ key }));
      await turn();
      await controller.close({ mode: "cancel-pending" });
      return Promise.all(calls);
    },
  ],
  [
    "an adaptive controller",
    async () => {
      const controller = createRateController({
        concurrency: 2,
        adaptive: createAdaptivePolicy({
          initialState: {},
          every: HOUR,
          decide: (state) => ({
            state,
            proposal: { type: "keep", reason: "steady" },
          }),
        }),
      });
      const run = controller.wrap(async () => 1);
      const calls = [run({}), run({}), run({})];
      await controller.close();
      return Promise.all(calls);
    },
  ],
  [
    "an accumulator",
    async () => {
      const accumulator = createAsyncAccumulator(
        async (inputs: readonly object[]) =>
          inputs.map((): Result<number, { type: string }> => ({
            ok: true,
            value: 1,
          })),
        {
          accumulationInterval: HOUR,
          maxBatchSize: 10,
          queueWaitTimeout: HOUR,
          itemExecutionTimeout: HOUR,
          batchExecutionTimeout: HOUR,
          gracefulShutdownPeriod: HOUR,
        },
      );
      const calls = [accumulator.submit({}), accumulator.submit({})];
      await accumulator.close();
      return Promise.all(calls);
    },
  ],
  [
    "a retried call that is aborted during its wait",
    async () => {
      const abort = new AbortController();
      const run = withRetry(
        async () => {
          throw new Error("no");
        },
        { delay: HOUR },
      );
      const call = run({}, { signal: abort.signal });
      await turn();
      abort.abort();
      return call;
    },
  ],
  [
    "a deferred retry queue that is cut off",
    async () => {
      const queue = createDeferredRetryQueue(
        async () => {
          throw new Error("no");
        },
        { delay: HOUR, gracefulShutdownPeriod: HOUR },
      );
      await queue.submit({});
      await turn();
      return queue.close({ mode: "cancel-pending" });
    },
  ],
  [
    "probes, with and without a scheduler",
    async () => {
      const scheduler = createProbeScheduler({ maxConcurrentRefreshes: 1 });
      const options = {
        every: HOUR,
        freshFor: HOUR,
        timeout: HOUR,
        attemptTimeout: HOUR,
      };
      const alone = createProbe(async () => 1, options);
      const first = createProbe(async () => 2, { ...options, scheduler });
      const second = createProbe(
        async () => {
          throw new Error("no");
        },
        { ...options, delay: HOUR, scheduler },
      );
      await alone.refresh();
      await first.refresh();
      await turn();
      await alone.close();
      await scheduler.close({ mode: "cancel-pending" });
      return second.close();
    },
  ],
];

// LC-001, LC-002: a closed instance does not keep the process running.
describe("with the real clock", () => {
  it.each(LIVES)("%s leaves no timer behind", async (_, life) => {
    for (let round = 0; round < 10; round++) await life();
    await turn();
    await turn();
    // The watch saw them, so an empty set means that they are gone.
    expect(scheduled).toBeGreaterThan(0);
    expect(live.size).toBe(0);
  });
});
