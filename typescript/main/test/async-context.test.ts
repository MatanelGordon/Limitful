import { AsyncLocalStorage } from "node:async_hooks";
import { describe, expect, it } from "vitest";
import {
  createAsyncAccumulator,
  createDeferredRetryQueue,
  createDynamicGroupController,
  createGroupedRateController,
  createInMemorySynchronization,
  createProbe,
  createProbeScheduler,
  createRateController,
  createThroughputController,
  milliseconds,
  minutes,
  withRetry,
} from "../src/index.js";
import { settle, VirtualClock } from "./support/virtual-clock.js";

const request = new AsyncLocalStorage<string>();
type Item = { readonly id: string };
type Seen = [item: string, request: string | undefined];
const byItem = (seen: readonly Seen[]): Seen[] =>
  [...seen].sort(([a], [b]) => a.localeCompare(b));

/** Records, for each item, the request its task belongs to. Each task takes 1 ms. */
function recorder(clock = new VirtualClock()) {
  const seen: Seen[] = [];
  const task = async ({ id }: Item): Promise<void> => {
    seen.push([id, request.getStore()]);
    await new Promise<void>((resolve) => void clock.setTimer(resolve, 1));
  };
  return { clock, seen, task };
}

/** Lets time pass. Its timers fire in a context that belongs to no call. */
async function finish<Value>(
  clock: VirtualClock,
  work: PromiseLike<Value>,
): Promise<Value> {
  let isOver = false;
  const ended = Promise.resolve(work).finally(() => (isOver = true));
  await request.run("the clock", () => clock.advance(100));
  expect(isOver).toBe(true);
  return ended;
}

type Call = (item: Item) => PromiseLike<unknown>;

/** One call per request. Nobody else may be seen in any of them. */
const callFromRequests = (call: Call, ids: readonly string[]) =>
  Promise.all(ids.map((id) => request.run(id, () => call({ id }))));

const own = (ids: readonly string[]) => ids.map((id): Seen => [id, id]);
const ids = ["A", "B", "C", "D"];

/** A controlled task that always fails, and how to repeat it. */
const setupFailing = () => {
  const { clock, seen, task } = recorder();
  const controller = createRateController({ concurrency: 1, clock });
  const failing = controller.wrap(async (input: Item) => {
    await task(input);
    throw new Error("down");
  });
  const options = { attempts: 2, delay: milliseconds(1), clock };
  return { clock, failing, options, seen };
};
const twice = (of: readonly Seen[]) => byItem([...of, ...of]);

// JO-039: a task runs in the async context of its own call, however it got its turn
describe("async context of a task", () => {
  it("is that of its caller after waiting for a slot", async () => {
    const { clock, seen, task } = recorder();
    const controller = createRateController({ concurrency: 1, clock });
    await finish(clock, callFromRequests(controller.wrap(task), ids));
    expect(seen).toEqual(own(ids));
  });

  it("is that of its caller after waiting for credits", async () => {
    const { clock, seen, task } = recorder();
    const controller = createThroughputController({
      limit: 1,
      per: milliseconds(5),
      strategy: { type: "sliding-window" },
      clock,
    });
    await finish(clock, callFromRequests(controller.wrap(task), ids));
    expect(seen).toEqual(own(ids));
  });

  it("is that of its caller for a call that waited before the queue", async () => {
    const { clock, seen, task } = recorder();
    const controller = createRateController({
      concurrency: 1,
      maxQueued: 1,
      overflow: { type: "wait", maxWaiting: 10 },
      clock,
    });
    await finish(clock, callFromRequests(controller.wrap(task), ids));
    expect(seen).toEqual(own(ids));
  });

  it("is that of `map` for every item, also those submitted later", async () => {
    const { clock, seen, task } = recorder();
    const controller = createRateController({
      concurrency: 1,
      maxQueued: 1,
      clock,
    });
    const run = controller.wrap(task);
    const other = request.run("other", () => run({ id: "other" }));
    const items = request.run("batch", () =>
      run.map(ids.map((id) => ({ id }))),
    );
    await finish(clock, Promise.all([other, ...items]));
    expect(seen).toEqual([
      ["other", "other"],
      ...ids.map((id) => [id, "batch"]),
    ]);
  });

  it("is that of the caller whose call started a shared job", async () => {
    const { clock, seen, task } = recorder();
    const controller = createRateController({ concurrency: 1, clock });
    const run = controller.wrap(task, { shareJobBy: ({ id }) => id });
    await finish(
      clock,
      Promise.all([
        request.run("A", () => run({ id: "first" })),
        request.run("B", () => run({ id: "shared" })),
        request.run("C", () => run({ id: "shared" })),
      ]),
    );
    expect(seen).toEqual([
      ["first", "A"],
      ["shared", "B"],
    ]);
  });

  it("stays that of the first caller of a shared job who has left", async () => {
    const { clock, seen, task } = recorder();
    const controller = createRateController({ concurrency: 1, clock });
    const run = controller.wrap(task, { shareJobBy: ({ id }) => id });
    const abort = new AbortController();
    void run({ id: "first" });
    const left = request.run("B", () =>
      run({ id: "shared" }, { signal: abort.signal }),
    );
    const stayed = request.run("C", () => run({ id: "shared" }));
    request.run("D", () => abort.abort());
    expect(await left).toMatchObject({ error: { type: "cancelled" } });
    expect(await finish(clock, stayed)).toMatchObject({ ok: true });
    expect(seen.slice(1)).toEqual([["shared", "B"]]);
  });

  it("is that of its caller behind a synchronization scope", async () => {
    const { clock, seen, task } = recorder();
    const controller = createRateController({
      concurrency: 1,
      synchronization: createInMemorySynchronization().scope("shared"),
      clock,
    });
    await finish(clock, callFromRequests(controller.wrap(task), ids));
    expect(seen).toEqual(own(ids));
  });

  it("is that of its caller in groups", async () => {
    const { clock, seen, task } = recorder();
    const groups = createGroupedRateController({
      globalConcurrency: 1,
      groups: { all: { concurrency: 2 } },
      groupBy: (_: Item) => "all" as const,
      clock,
    });
    await finish(clock, callFromRequests(groups.wrap(task), ids));
    expect(seen).toEqual(own(ids));

    const dynamic = recorder(clock);
    const tenants = createDynamicGroupController<Item>({
      globalConcurrency: 1,
      groupBy: ({ id }) => (id < "C" ? "first" : "second"),
      configureGroup: () => ({ limit: 1, maxQueued: 10 }),
      idleTimeToLive: minutes(1),
      maxActiveGroups: 2,
      clock,
    });
    await finish(clock, callFromRequests(tenants.wrap(dynamic.task), ids));
    expect(byItem(dynamic.seen)).toEqual(own(ids));
  });

  describe("for every attempt", () => {
    it("is that of the retried call", async () => {
      const { clock, failing, options, seen } = setupFailing();
      const retried = withRetry(failing, options);
      await finish(clock, callFromRequests(retried, ids));
      expect(byItem(seen)).toEqual(twice(own(ids)));
    });

    it("is that of the retried `map`", async () => {
      const { clock, failing, options, seen } = setupFailing();
      const retried = withRetry(failing, options);
      // Its end, in its own context, is what starts the first item.
      void request.run("other", () => failing({ id: "0" }));
      const items = request.run("batch", () =>
        retried.map(ids.map((id) => ({ id }))),
      );
      await finish(clock, Promise.all(items));
      expect(seen[0]).toEqual(["0", "other"]);
      const ofBatch = ids.map((id): Seen => [id, "batch"]);
      expect(byItem(seen.slice(1))).toEqual(twice(ofBatch));
    });

    it("is that of the submitter to a deferred retry queue", async () => {
      const { clock, failing, options, seen } = setupFailing();
      const queue = createDeferredRetryQueue(failing, options);
      const submitAndWait = async (input: Item) => {
        const job = await queue.submit(input).orThrow();
        await job.done;
      };
      await finish(clock, callFromRequests(submitAndWait, ids));
      expect(byItem(seen)).toEqual(twice(own(ids)));
    });
  });

  it("survives a call made from inside another task or listener", async () => {
    const { clock, seen, task } = recorder();
    const controller = createRateController({ concurrency: 2, clock });
    const run = controller.wrap(task);
    const calls: PromiseLike<unknown>[] = [];
    const outer = controller.wrap(async (_: object) => {
      calls.push(request.run("inner", () => run({ id: "inner" })));
    });
    let isFirst = true;
    controller.subscribe(() => {
      if (!isFirst) return;
      isFirst = false;
      calls.push(request.run("listener", () => run({ id: "listener" })));
    });
    await finish(
      clock,
      request.run("outer", () => outer({})),
    );
    await Promise.all(calls);
    expect(byItem(seen)).toEqual(own(["inner", "listener"]));
  });

  it("is not lent to the listeners of its events", async () => {
    const { clock, task } = recorder();
    const controller = createRateController({ concurrency: 1, clock });
    const run = controller.wrap(task);
    const stores: [string, string | undefined][] = [];
    controller.subscribe((event) => {
      if (!("jobId" in event) || event.jobId !== "B") return;
      stores.push([event.type, request.getStore()]);
    });
    await finish(
      clock,
      Promise.all(
        ["A", "B"].map((id) => request.run(id, () => run({ id }, { id }))),
      ),
    );
    expect(stores.slice(0, 2)).toEqual([
      ["job-queued", "B"],
      // The end of A freed the slot.
      ["job-started", "A"],
    ]);
  });

  it("starts a call with a free slot before the call returns", async () => {
    const { clock, seen, task } = recorder();
    const run = createRateController({ concurrency: 1, clock }).wrap(task);
    const call = run({ id: "A" });
    expect(seen).toHaveLength(1);
    await finish(clock, call);
  });
});

type Batch = [items: string, request: string | undefined];
const batchOptions = (clock: VirtualClock) => ({
  maxBatchSize: 2,
  accumulationInterval: milliseconds(5),
  clock,
});
const recordBatches = (clock: VirtualClock) => {
  const seen: Batch[] = [];
  const batch = async (items: readonly Item[]) => {
    seen.push([items.map(({ id }) => id).join(""), request.getStore()]);
    await new Promise<void>((resolve) => void clock.setTimer(resolve, 2));
    return items.map(({ id }) => ({ ok: true, value: id }) as const);
  };
  return { batch, seen };
};

// JO-039: this work belongs to no single caller
describe("async context of shared work", () => {
  it("is that of the probe's creator for every read of a probe", async () => {
    const clock = new VirtualClock();
    const scheduler = createProbeScheduler({
      maxConcurrentRefreshes: 1,
      clock,
    });
    const seen: Seen[] = [];
    const probes = ids.map((id) =>
      request.run(`home of ${id}`, () =>
        createProbe(
          async () => {
            seen.push([id, request.getStore()]);
            await Promise.resolve();
            return id;
          },
          { every: milliseconds(5), scheduler },
        ),
      ),
    );
    const refreshes = ids.map((id, index) =>
      request.run(id, () => probes[index]?.refresh()),
    );
    await finish(clock, Promise.all(refreshes));
    await finish(clock, scheduler.close());
    expect(seen.length).toBeGreaterThan(12);
    const foreign = seen.filter(([id, store]) => store !== `home of ${id}`);
    expect(foreign).toEqual([]);
  });

  it("is that of the accumulator's creator, whatever started a batch", async () => {
    const clock = new VirtualClock();
    const { batch, seen } = recordBatches(clock);
    const accumulator = request.run("home", () =>
      createAsyncAccumulator(batch, batchOptions(clock)),
    );
    const all = callFromRequests(accumulator.submit, [...ids, "E"]);
    // AB is started by B, CD by the end of AB, and E by the end of CD.
    await finish(clock, all);
    // F is started by a timer, and G by a flush.
    await finish(clock, callFromRequests(accumulator.submit, ["F"]));
    const last = callFromRequests(accumulator.submit, ["G"]);
    await finish(
      clock,
      request.run("flush", () => accumulator.flush()),
    );
    await last;
    expect(seen).toEqual(
      ["AB", "CD", "E", "F", "G"].map((items) => [items, "home"]),
    );
  });

  it("is none for an accumulator that was created outside of any request", async () => {
    const clock = new VirtualClock();
    const { batch, seen } = recordBatches(clock);
    const { submit } = createAsyncAccumulator(batch, batchOptions(clock));
    await finish(clock, callFromRequests(submit, ids));
    expect(seen).toEqual([
      ["AB", undefined],
      ["CD", undefined],
    ]);
  });

  it("is that of the accumulator's creator behind a controller", async () => {
    const clock = new VirtualClock();
    const { batch, seen } = recordBatches(clock);
    const controller = createRateController({ concurrency: 1, clock });
    const accumulator = request.run("home", () =>
      createAsyncAccumulator(batch, {
        ...batchOptions(clock),
        maxConcurrentBatches: 2,
        controller,
      }),
    );
    await finish(clock, callFromRequests(accumulator.submit, ids));
    expect(seen).toEqual([
      ["AB", "home"],
      ["CD", "home"],
    ]);
  });

  it("is that of the accumulator's creator for compensation and every attempt", async () => {
    const clock = new VirtualClock();
    const { batch, seen } = recordBatches(clock);
    const compensated: (string | undefined)[] = [];
    const failing = async (items: readonly Item[]) => {
      await batch(items);
      throw new Error("down");
    };
    const accumulator = request.run("home", () =>
      createAsyncAccumulator(
        withRetry(failing, { attempts: 2, delay: milliseconds(1), clock }),
        {
          ...batchOptions(clock),
          itemExecutionTimeout: milliseconds(1),
          compensate: () => void compensated.push(request.getStore()),
        },
      ),
    );
    await finish(clock, callFromRequests(accumulator.submit, ["A", "B"]));
    await settle();
    expect(seen).toEqual([
      ["AB", "home"],
      ["AB", "home"],
    ]);
    expect(compensated).toEqual(["home"]);
  });
});
