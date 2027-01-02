import { afterEach, describe, expect, it } from "vitest";
import {
  createAsyncAccumulator,
  createDeferredRetryQueue,
  createDynamicGroupController,
  createInMemorySynchronization,
  createRateController,
  createThroughputController,
  milliseconds,
  type Result,
  seconds,
  withRetry,
} from "../src/index.js";
import { Scheduler } from "../src/internal/scheduler.js";
import { LocalLimit } from "../src/internal/synchronization/local-limit.js";
import {
  listenersOf,
  Watched,
  watchInstances,
} from "./support/hardening-leak.js";
import { settle, VirtualClock } from "./support/virtual-clock.js";

type Input = Readonly<{ id: number; key: string; payload: number[] }>;

const inputOf = (watched: Watched, id: number, key = `k${id}`): Input =>
  watched.add("input", {
    id,
    key,
    payload: Array.from({ length: 64 }, () => id),
  });

let restore = () => {};
afterEach(() => restore());

describe("many short-lived keys on one long-lived instance", () => {
  // DGC-009, DGC-013: an evicted group releases everything it had.
  it.each([
    ["alone", undefined],
    ["under a global limit", 4],
  ])(
    "forgets the groups of a dynamic controller %s",
    async (_, globalConcurrency) => {
      const groups = new Watched();
      restore = watchInstances(Scheduler, "submit", groups);
      const clock = new VirtualClock();
      const watched = new Watched();
      const shared = new AbortController();
      const controller = createDynamicGroupController<Input>({
        groupBy: ({ key }) => key,
        configureGroup: (key) =>
          Number(key.slice(1)) % 2 === 0
            ? { limit: 1, maxQueued: 4, queueWaitTimeout: milliseconds(30) }
            : {
                limit: 1,
                per: milliseconds(100),
                strategy: { type: "token-bucket", capacity: 1 },
                maxQueued: 4,
              },
        idleTimeToLive: milliseconds(200),
        maxActiveGroups: 50,
        globalConcurrency,
        clock,
      });
      const run = controller.wrap(async ({ id }: Input) =>
        watched.add("value", { id }),
      );
      let made = 0;
      let ended = 0;
      const round = async (from: number) => {
        for (let id = from; id < from + 30; id++) {
          // The second call of a key has to wait for the first.
          for (let call = 0; call < 2; call++) {
            made++;
            void run(inputOf(watched, id), { signal: shared.signal }).then(
              () => ended++,
            );
          }
        }
        await clock.advance(150);
      };
      for (let from = 0; from < 1_500; from += 30) await round(from);
      await clock.advance(10_000);

      expect(ended).toBe(made);
      expect(controller.snapshot()).toMatchObject({
        activeGroups: 0,
        inFlight: 0,
        queued: 0,
        waitingForQueue: 0,
      });
      expect(listenersOf(shared.signal)).toBe(0);
      expect(clock.pendingTimers).toBe(0);
      expect(groups.count).toBeGreaterThan(500);
      expect(await groups.survivors()).toEqual({});
      expect(await watched.survivors()).toEqual({});
      await controller.close();
    },
  );

  // SP-009
  it("drops the idle scopes of the in-memory provider", async () => {
    const limits = new Watched();
    restore = watchInstances(LocalLimit, "claim", limits);
    const clock = new VirtualClock();
    const provider = createInMemorySynchronization({ clock });
    const watched = new Watched();
    const live = async (id: number) => {
      const scope = provider.scope(`scope-${id}`);
      const controller = watched.add(
        "controller",
        id % 2 === 0
          ? createRateController({
              concurrency: 1,
              synchronization: scope,
              clock,
            })
          : createThroughputController({
              limit: 5,
              per: milliseconds(100),
              strategy: { type: "sliding-window" },
              synchronization: scope,
              clock,
            }),
      );
      const run = controller.wrap(async (input: Input) => input.id);
      await Promise.all([
        run(inputOf(watched, id)),
        run(inputOf(watched, id + 100_000)),
      ]);
      await controller.close();
    };
    for (let id = 0; id < 1_500; id++) {
      await live(id);
      if (id % 50 === 0) await clock.advance(1_000);
    }
    expect(limits.count).toBeGreaterThanOrEqual(1_500);
    // A sweep runs when the scopes have doubled since the last one.
    const { instance = 0 } = await limits.survivors(
      (it) => (it["instance"] ?? 0) <= 128,
    );
    expect(instance).toBeLessThanOrEqual(128);
    expect(await watched.survivors()).toEqual({});
    expect(clock.pendingTimers).toBe(0);
    await provider.close();
  });

  // JO-029, JO-033: a key is not remembered after its job.
  it.each(["deduplicateBy", "shareJobBy"] as const)(
    "forgets the keys of %s",
    async (option) => {
      const clock = new VirtualClock();
      const watched = new Watched();
      const shared = new AbortController();
      const controller = createRateController({
        concurrency: 2,
        maxQueued: 100,
        clock,
      });
      const task = async ({ id }: Input) => {
        await new Promise<void>((resolve) => {
          clock.setTimer(resolve, 10);
        });
        if (id % 5 === 0) throw watched.add("error", new Error("no"));
        return watched.add("value", { id });
      };
      const run = controller.wrap(
        task,
        option === "shareJobBy"
          ? { shareJobBy: ({ key }: Input) => key }
          : { deduplicateBy: ({ key }: Input) => key },
      );
      let made = 0;
      let ended = 0;
      const round = async (from: number) => {
        const own = new AbortController();
        watched.add("signal", own.signal);
        for (let id = from; id < from + 30; id++) {
          for (let call = 0; call < 3; call++) {
            made++;
            const options =
              call === 0
                ? { signal: own.signal }
                : call === 1
                  ? { signal: shared.signal }
                  : { startDeadline: { type: "within", duration: 40 } };
            void run(
              inputOf(watched, id, `k${id}`),
              options as Parameters<typeof run>[1],
            ).then(() => ended++);
          }
        }
        await clock.advance(from % 60 === 0 ? 5 : 1_000);
        own.abort();
      };
      for (let from = 0; from < 1_200; from += 30) await round(from);
      await clock.advance(100_000);
      expect(ended).toBe(made);
      expect(listenersOf(shared.signal)).toBe(0);
      expect(clock.pendingTimers).toBe(0);
      expect(await watched.survivors()).toEqual({});
      await controller.close();
    },
  );

  // JO-021: a controller is long-lived, and what is built on it may be per request.
  it("keeps nothing of what was built on it and dropped", async () => {
    const clock = new VirtualClock();
    const watched = new Watched();
    const controller = createRateController({ concurrency: 4, clock });
    const abort = new AbortController();
    const live = async (id: number) => {
      const task = watched.add("task", async (input: Input) => input.id);
      const wrapped = watched.add(
        "wrapped",
        controller.wrap(task, { shareJobBy: ({ key }) => key }),
      );
      const plain = watched.add("plain", controller.wrap(task));
      const retried = watched.add("retried", withRetry(plain, { clock }));
      const accumulator = watched.add(
        "accumulator",
        createAsyncAccumulator(
          async (inputs: readonly Input[]) =>
            inputs.map((it): Result<number, { type: string }> => ({
              ok: true,
              value: it.id,
            })),
          {
            accumulationInterval: milliseconds(1),
            maxBatchSize: 2,
            controller,
            clock,
          },
        ),
      );
      const queue = watched.add(
        "queue",
        createDeferredRetryQueue(plain, { clock, delay: seconds(1) }),
      );
      const results = Promise.all([
        wrapped(inputOf(watched, id)),
        retried(inputOf(watched, id), { signal: abort.signal }),
        accumulator.submit(inputOf(watched, id), { signal: abort.signal }),
        ...plain.map([inputOf(watched, id), inputOf(watched, id)], {
          signal: abort.signal,
        }),
        queue.submit(inputOf(watched, id)).orThrow(),
      ]);
      await clock.advance(5);
      await results;
      await accumulator.close();
      await queue.close();
    };
    for (let id = 0; id < 100; id++) await live(id);
    await settle();
    expect(listenersOf(abort.signal)).toBe(0);
    expect(clock.pendingTimers).toBe(0);
    expect(await watched.survivors()).toEqual({});
    await controller.close();
  });

  // LC-002, LC-010
  it("keeps no listener of a long list that was aborted or cut off", async () => {
    const clock = new VirtualClock();
    const watched = new Watched();
    const shared = new AbortController();
    const live = async (ending: number) => {
      const controller = watched.add(
        "controller",
        createRateController({ concurrency: 1, maxQueued: 5, clock }),
      );
      const run = controller.wrap(async (input: Input) => {
        await new Promise<void>((resolve) => {
          clock.setTimer(resolve, 10);
        });
        return input.id;
      });
      const own = new AbortController();
      watched.add("signal", own.signal);
      const inputs = () =>
        Array.from({ length: 100 }, (_, id) => inputOf(watched, id));
      const outcomes = [
        ...run.map(inputs(), { signal: shared.signal }),
        ...run.map(inputs(), { signal: own.signal }),
        ...run.map(inputs()),
      ];
      await clock.advance(55);
      if (ending === 0) own.abort();
      const closed = controller.close({
        mode: ending === 1 ? "cancel-pending" : "drain",
      });
      await clock.advance(100_000);
      await closed;
      await Promise.all(outcomes);
    };
    for (let life = 0; life < 9; life++) {
      await live(life % 3);
      expect(listenersOf(shared.signal)).toBe(0);
      expect(clock.pendingTimers).toBe(0);
    }
    expect(await watched.survivors()).toEqual({});
  });
});

// OB-002
describe("subscriptions on a long-lived instance", () => {
  it("keeps nothing of listeners that unsubscribed, or their events", async () => {
    const clock = new VirtualClock();
    const watched = new Watched();
    const provider = createInMemorySynchronization({ clock });
    const controller = createRateController({
      concurrency: 1,
      maxQueued: 1,
      synchronization: provider.scope("one"),
      clock,
    });
    const run = controller.wrap(async ({ id }: Input) => id);
    const live = async (id: number) => {
      const seen: object[] = [];
      const listener = watched.add("listener", (event: object) => {
        seen.push(watched.add("event", event));
      });
      const stops = [
        controller.subscribe(listener),
        controller.subscribe(listener),
        provider.subscribe(watched.add("listener", () => {})),
      ];
      // One runs, one waits, one is rejected.
      await Promise.all([
        run(inputOf(watched, id)),
        run(inputOf(watched, id)),
        run(inputOf(watched, id)),
      ]);
      for (const stop of stops) {
        stop();
        stop();
      }
    };
    for (let id = 0; id < 500; id++) await live(id);
    expect(await watched.survivors()).toEqual({});
    await controller.close();
    await provider.close();
    expect(clock.pendingTimers).toBe(0);
  });
});

describe("the rule of a long-lived throughput controller", () => {
  // TC-017: replacing the rule over and over, with work under way.
  it.each([
    ["its own limit", false],
    ["a shared limit", true],
  ])("keeps nothing of old rules with %s", async (_, isShared) => {
    const clock = new VirtualClock();
    const watched = new Watched();
    const provider = createInMemorySynchronization({ clock });
    const controller = createThroughputController({
      limit: 5,
      per: milliseconds(100),
      strategy: { type: "sliding-window" },
      maxQueued: 100,
      ...(isShared ? { synchronization: provider.scope("one") } : {}),
      clock,
    });
    const run = controller.wrap(async ({ id }: Input) =>
      watched.add("value", { id }),
    );
    const strategies = [
      { type: "sliding-window" },
      { type: "fixed-window" },
      { type: "token-bucket", capacity: 5 },
    ] as const;
    let made = 0;
    let ended = 0;
    let updated = 0;
    for (let round = 0; round < 200; round++) {
      for (let call = 0; call < 8; call++) {
        void run(inputOf(watched, made++)).then(() => ended++);
      }
      const update = watched.add("update", {
        limit: 5 + (round % 3),
        per: milliseconds(100 + (round % 4) * 50),
        strategy: strategies[round % 3] ?? strategies[0],
      });
      if ((await controller.update(update)).ok) updated++;
      await clock.advance(round % 5 === 0 ? 500 : 60);
    }
    await clock.advance(1_000_000);
    expect(updated).toBeGreaterThan(100);
    expect(ended).toBe(made);
    expect(clock.pendingTimers).toBe(0);
    // The rule in force may be the object of the last update.
    const alive = await watched.survivors(
      (it) => !it["input"] && !it["value"] && (it["update"] ?? 0) <= 1,
    );
    expect(alive["input"] ?? 0).toBe(0);
    expect(alive["value"] ?? 0).toBe(0);
    expect(alive["update"] ?? 0).toBeLessThanOrEqual(1);
    await controller.close();
    await provider.close();
    expect(clock.pendingTimers).toBe(0);
  });
});
