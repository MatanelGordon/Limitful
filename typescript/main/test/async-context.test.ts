import { AsyncLocalStorage } from "node:async_hooks";
import { describe, expect, it, vi } from "vitest";
import {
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

const request = new AsyncLocalStorage<string>();
type Item = { readonly id: string };
type Seen = [item: string, request: string | undefined];
const byItem = (seen: readonly Seen[]): Seen[] =>
  [...seen].sort(([a], [b]) => a.localeCompare(b));

/** Records, for each item, the request its task belongs to. Each task outlives the synchronous part of its call. */
function recorder() {
  const seen: Seen[] = [];
  const task = async ({ id }: Item): Promise<void> => {
    seen.push([id, request.getStore()]);
    await Promise.resolve();
    await new Promise((resolve) => setTimeout(resolve, 0));
  };
  return { seen, task };
}

type Call = (item: Item) => PromiseLike<unknown>;

/** One call per request. Nobody else may be seen in any of them. */
const callFromRequests = (call: Call, ids: readonly string[]) =>
  Promise.all(ids.map((id) => request.run(id, () => call({ id }))));

const own = (ids: readonly string[]) => ids.map((id) => [id, id]);
const ids = ["A", "B", "C", "D"];

// JO-039: a task runs in the async context of its own call, however it got its turn
describe("async context of a task", () => {
  it("is that of its caller after waiting for a slot", async () => {
    const { seen, task } = recorder();
    const controller = createRateController({ concurrency: 1 });
    await callFromRequests(controller.wrap(task), ids);
    expect(seen).toEqual(own(ids));
  });

  it("is that of its caller after waiting for credits", async () => {
    const { seen, task } = recorder();
    const controller = createThroughputController({
      limit: 1,
      per: milliseconds(5),
      strategy: { type: "sliding-window" },
    });
    await callFromRequests(controller.wrap(task), ids);
    expect(seen).toEqual(own(ids));
  });

  it("is that of its caller for a call that waited before the queue", async () => {
    const { seen, task } = recorder();
    const controller = createRateController({
      concurrency: 1,
      maxQueued: 1,
      overflow: { type: "wait", maxWaiting: 10 },
    });
    await callFromRequests(controller.wrap(task), ids);
    expect(seen).toEqual(own(ids));
  });

  it("is that of `map` for every item, also those submitted later", async () => {
    const { seen, task } = recorder();
    const controller = createRateController({ concurrency: 1, maxQueued: 1 });
    const run = controller.wrap(task);
    const other = request.run("other", () => run({ id: "other" }));
    const items = request.run("batch", () =>
      run.map(ids.map((id) => ({ id }))),
    );
    await Promise.all([other, ...items]);
    expect(seen).toEqual([
      ["other", "other"],
      ...ids.map((id) => [id, "batch"]),
    ]);
  });

  it("is that of the caller whose call started a shared job", async () => {
    const { seen, task } = recorder();
    const controller = createRateController({ concurrency: 1 });
    const run = controller.wrap(task, { shareJobBy: ({ id }) => id });
    await Promise.all([
      request.run("A", () => run({ id: "first" })),
      request.run("B", () => run({ id: "shared" })),
      request.run("C", () => run({ id: "shared" })),
    ]);
    expect(seen).toEqual([
      ["first", "A"],
      ["shared", "B"],
    ]);
  });

  it("is that of its caller in groups and behind a synchronization scope", async () => {
    const synchronization = createInMemorySynchronization();
    const shared = recorder();
    const controller = createRateController({
      concurrency: 1,
      synchronization: synchronization.scope("shared"),
    });
    await callFromRequests(controller.wrap(shared.task), ids);
    expect(shared.seen).toEqual(own(ids));

    const grouped = recorder();
    const groups = createGroupedRateController({
      globalConcurrency: 1,
      groups: { all: { concurrency: 2 } },
      groupBy: (_: Item) => "all" as const,
    });
    await callFromRequests(groups.wrap(grouped.task), ids);
    expect(grouped.seen).toEqual(own(ids));

    const dynamic = recorder();
    const tenants = createDynamicGroupController<Item>({
      globalConcurrency: 1,
      groupBy: ({ id }) => (id < "C" ? "first" : "second"),
      configureGroup: () => ({ limit: 1, maxQueued: 10 }),
      idleTimeToLive: minutes(1),
      maxActiveGroups: 2,
    });
    await callFromRequests(tenants.wrap(dynamic.task), ids);
    expect(byItem(dynamic.seen)).toEqual(own(ids));
  });

  it("is that of its caller for every attempt", async () => {
    const seen: [string, string | undefined][] = [];
    const controller = createRateController({ concurrency: 1 });
    const failing = controller.wrap(async ({ id }: Item) => {
      seen.push([id, request.getStore()]);
      await Promise.resolve();
      throw new Error("down");
    });
    const options = { attempts: 2, delay: milliseconds(1) };
    await callFromRequests(withRetry(failing, options), ids);
    expect(seen).toHaveLength(8);
    expect(seen.filter(([id, store]) => id !== store)).toEqual([]);

    seen.length = 0;
    const queue = createDeferredRetryQueue(failing, options);
    await Promise.all(
      ids.map(async (id) => {
        const job = await request.run(id, () => queue.submit({ id })).orThrow();
        await job.done;
      }),
    );
    expect(seen).toHaveLength(8);
    expect(seen.filter(([id, store]) => id !== store)).toEqual([]);
  });

  it("survives a call made from inside another task or listener", async () => {
    const { seen, task } = recorder();
    const controller = createRateController({ concurrency: 2 });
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
    await request.run("outer", () => outer({}));
    await Promise.all(calls);
    expect(byItem(seen)).toEqual(own(["inner", "listener"]));
  });

  it("is that of the probe's creator for every read of a probe", async () => {
    const scheduler = createProbeScheduler({ maxConcurrentRefreshes: 1 });
    const seen: [string, string | undefined][] = [];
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
    await Promise.all(
      probes.map((probe, index) =>
        request.run(String(ids[index]), () => probe.refresh()),
      ),
    );
    await vi.waitFor(() => expect(seen.length).toBeGreaterThan(12));
    await scheduler.close();
    const foreign = seen.filter(([id, store]) => store !== `home of ${id}`);
    expect(foreign).toEqual([]);
  });

  it("starts a call with a free slot before the call returns", async () => {
    const { seen, task } = recorder();
    const run = createRateController({ concurrency: 1 }).wrap(task);
    const call = run({ id: "A" });
    expect(seen).toHaveLength(1);
    await call;
  });

  it("never runs a task whose call ended just before its turn", async () => {
    const { seen, task } = recorder();
    const controller = createRateController({ concurrency: 1 });
    const run = controller.wrap(task);
    const abort = new AbortController();
    controller.subscribe((event) => {
      if (event.type === "job-started" && event.jobId === "B") abort.abort();
    });
    const first = run({ id: "A" });
    const second = run({ id: "B" }, { id: "B", signal: abort.signal });
    await Promise.all([first, second]);
    expect(await second).toMatchObject({ error: { type: "cancelled" } });
    expect(seen.map(([id]) => id)).toEqual(["A"]);
    await controller.close({ mode: "drain" }).orThrow();
    expect(controller.snapshot()).toMatchObject({ inFlight: 0, queued: 0 });
  });
});
