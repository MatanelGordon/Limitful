import { describe, expect, it } from "vitest";
import {
  type Clock,
  createAdaptivePolicy,
  createDynamicGroupController,
  createGroupedRateController,
  createInMemorySynchronization,
  createRateController,
  createThroughputController,
  type InMemorySynchronization,
  milliseconds,
  seconds,
} from "../src/index.js";
import {
  Calls,
  type Job,
  listenersOf,
  type Run,
  taskOf,
  Watched,
  cycle,
} from "./support/hardening-leak.js";
import { settle, VirtualClock } from "./support/virtual-clock.js";

/** What every kind of controller has in common here. */
type Subject = Readonly<{
  run: Run;
  close: (mode: "drain" | "cancel-pending") => PromiseLike<unknown>;
  idle: () => Readonly<{ inFlight: number; queued: number; waiting: number }>;
  /** The controller itself, to see that it can be collected. */
  instance: object;
}>;

type Factory = (
  clock: Clock,
  watched: Watched,
  provider: InMemorySynchronization,
) => Subject;

const queue = {
  maxQueued: 12,
  overflow: {
    type: "wait",
    maxWaiting: 6,
    preAdmissionTimeout: seconds(3),
  },
  queueWaitTimeout: seconds(4),
  executionTimeout: seconds(6),
} as const;

const policy = () =>
  createAdaptivePolicy({
    initialState: {},
    every: milliseconds(500),
    nominal: 2,
    enterAfter: milliseconds(500),
    decide: (state, sample) => ({
      state,
      proposal: {
        type: "set",
        capacity: sample.queued > 0 ? sample.effective + 1 : 2,
        reason: "custom",
      },
    }),
  });

function subject(
  controller: Readonly<{
    wrap: (task: ReturnType<typeof taskOf>) => Run;
    close: (options: { mode: "drain" | "cancel-pending" }) => unknown;
    snapshot: () => Readonly<{
      inFlight: number;
      queued: number;
      waitingForQueue: number;
    }>;
    subscribe: (listener: () => void) => unknown;
  }>,
  watched: Watched,
): Subject {
  // A listener that is never removed must not keep anything alive either.
  controller.subscribe(watched.add("listener", () => {}));
  const task = watched.add("task", taskOf(watched));
  return {
    instance: watched.add("controller", controller),
    run: watched.add("wrapped", controller.wrap(task)),
    close: (mode) => controller.close({ mode }) as PromiseLike<unknown>,
    idle: () => {
      const { inFlight, queued, waitingForQueue } = controller.snapshot();
      return { inFlight, queued, waiting: waitingForQueue };
    },
  };
}

type Controllerish = Parameters<typeof subject>[0];
const as = (controller: object) => controller as unknown as Controllerish;

const rate: Factory = (clock, watched) =>
  subject(
    as(createRateController({ concurrency: 3, clock, ...queue })),
    watched,
  );

const throughput =
  (strategy: "fixed-window" | "sliding-window" | "token-bucket"): Factory =>
  (clock, watched) =>
    subject(
      as(
        createThroughputController({
          limit: 10,
          per: seconds(1),
          strategy:
            strategy === "token-bucket"
              ? { type: strategy, capacity: 5 }
              : { type: strategy },
          quota: {
            type: "reset",
            capacity: 40,
            credits: 40,
            every: seconds(2),
          },
          clock,
          ...queue,
        }),
      ),
      watched,
    );

const paced: Factory = (clock, watched) =>
  subject(
    as(
      createThroughputController({
        limit: 20,
        per: seconds(1),
        strategy: { type: "sliding-window" },
        smooth: true,
        minimumStartSpacing: milliseconds(20),
        clock,
        gracefulShutdownPeriod: seconds(1),
        ...queue,
      }),
    ),
    watched,
  );

const grouped: Factory = (clock, watched) =>
  subject(
    as(
      createGroupedRateController({
        groups: {
          t0: { concurrency: 1, ...queue },
          t1: { concurrency: 2, ...queue },
          t2: { concurrency: 2, ...queue },
        },
        groupBy: ({ tenant }: Job) => tenant as "t0" | "t1" | "t2",
        globalConcurrency: 3,
        clock,
      }),
    ),
    watched,
  );

const dynamic: Factory = (clock, watched) =>
  subject(
    as(
      createDynamicGroupController<Job>({
        groupBy: ({ tenant }) => tenant,
        configureGroup: (key) =>
          key === "t1"
            ? {
                limit: 4,
                per: seconds(1),
                strategy: { type: "sliding-window" },
                ...queue,
              }
            : { limit: 1, ...queue },
        idleTimeToLive: seconds(1),
        maxActiveGroups: 5,
        globalConcurrency: 3,
        clock,
      }),
    ),
    watched,
  );

const adaptiveRate: Factory = (clock, watched) =>
  subject(
    as(
      createRateController({
        concurrency: 6,
        adaptive: policy(),
        clock,
        ...queue,
      }),
    ),
    watched,
  );

const adaptiveThroughput: Factory = (clock, watched) =>
  subject(
    as(
      createThroughputController({
        limit: 10,
        per: seconds(1),
        strategy: { type: "token-bucket", capacity: 10 },
        adaptive: policy(),
        clock,
        ...queue,
      }),
    ),
    watched,
  );

const sharedRate: Factory = (clock, watched, provider) =>
  subject(
    as(
      createRateController({
        concurrency: 3,
        synchronization: provider.scope("rate"),
        clock,
        ...queue,
      }),
    ),
    watched,
  );

const sharedThroughput: Factory = (clock, watched, provider) =>
  subject(
    as(
      createThroughputController({
        limit: 10,
        per: seconds(1),
        strategy: { type: "sliding-window" },
        synchronization: provider.scope("throughput"),
        clock,
        ...queue,
      }),
    ),
    watched,
  );

const sharedGrouped: Factory = (clock, watched, provider) =>
  subject(
    as(
      createGroupedRateController({
        groups: {
          t0: { concurrency: 1, ...queue },
          t1: { concurrency: 2, ...queue },
          t2: { concurrency: 2, ...queue },
        },
        groupBy: ({ tenant }: Job) => tenant as "t0" | "t1" | "t2",
        globalConcurrency: 3,
        synchronization: provider.scope("grouped"),
        clock,
      }),
    ),
    watched,
  );

const sharedDynamic: Factory = (clock, watched, provider) =>
  subject(
    as(
      createDynamicGroupController<Job>({
        groupBy: ({ tenant }) => tenant,
        configureGroup: (key) => ({
          limit: 2,
          synchronization: provider.scope(`dynamic-${key}`),
          ...queue,
        }),
        idleTimeToLive: seconds(1),
        maxActiveGroups: 5,
        clock,
      }),
    ),
    watched,
  );

const KINDS: readonly (readonly [string, Factory])[] = [
  ["a rate controller", rate],
  ["a fixed-window controller", throughput("fixed-window")],
  ["a sliding-window controller", throughput("sliding-window")],
  ["a token-bucket controller", throughput("token-bucket")],
  ["a paced controller with a shutdown period", paced],
  ["a grouped controller", grouped],
  ["a dynamic group controller", dynamic],
  ["an adaptive rate controller", adaptiveRate],
  ["an adaptive throughput controller", adaptiveThroughput],
  ["a rate controller with a scope", sharedRate],
  ["a throughput controller with a scope", sharedThroughput],
  ["a grouped controller with a scope", sharedGrouped],
  ["a dynamic group controller with scopes", sharedDynamic],
];

/** How one life ends. */
const ENDINGS = [
  { mode: "drain", after: 0 },
  { mode: "cancel-pending", after: 0 },
  { mode: "drain", after: 1_500 },
  { mode: "cancel-pending", after: 700 },
  { mode: "drain", after: 30_000 },
] as const;

describe.each(KINDS)("%s", (_, create) => {
  // LC-001, LC-002, LC-010: after every way of closing, nothing is left.
  it("leaves nothing behind after many lives", async () => {
    const clock = new VirtualClock();
    const provider = createInMemorySynchronization({ clock });
    const shared = new AbortController();
    const watched = new Watched();
    const calls = new Calls(watched);

    const live = async (life: number) => {
      const { close, run } = create(clock, watched, provider);
      calls.load(run, shared.signal, 30);
      const { mode, after } = cycle(ENDINGS, life);
      if (after > 0) await clock.advance(after);
      if (life % 3 === 0) calls.abortOwn();
      const closed = close(mode);
      // A drain waits for hanging tasks: their callers or their timeout end them.
      await clock.advance(5_000);
      calls.abortOwn();
      await clock.advance(60_000);
      await closed;
    };

    for (let life = 0; life < 15; life++) {
      await live(life);
      expect(listenersOf(shared.signal)).toBe(0);
      expect(calls.ended).toBe(calls.made);
    }
    // The first provider call may have left a timer of the provider: none exists.
    expect(clock.pendingTimers).toBe(0);
    expect(await watched.survivors()).toEqual({});
  });

  // JO-021: every submission has one outcome, and then nothing is kept of it.
  it("keeps nothing of ended calls while it lives", async () => {
    const clock = new VirtualClock();
    const provider = createInMemorySynchronization({ clock });
    const shared = new AbortController();
    const inputs = new Watched();
    const calls = new Calls(inputs);
    const owner = new Watched();
    const { idle, run, close, instance } = create(clock, owner, provider);

    for (let round = 0; round < 25; round++) {
      calls.load(run, shared.signal, 30, 40);
      await clock.advance(round % 4 === 0 ? 100 : 2_000);
      calls.abortOwn();
      await settle();
    }
    await clock.advance(120_000);
    calls.abortOwn();
    await clock.advance(120_000);

    expect(calls.ended).toBe(calls.made);
    expect(idle()).toEqual({ inFlight: 0, queued: 0, waiting: 0 });
    expect(listenersOf(shared.signal)).toBe(0);
    expect(clock.pendingTimers).toBe(0);
    expect(await inputs.survivors()).toEqual({});
    expect(instance).toBeDefined();
    await close("drain");
    expect(clock.pendingTimers).toBe(0);
  });
});
