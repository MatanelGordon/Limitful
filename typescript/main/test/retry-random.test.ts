import { describe, expect, it } from "vitest";
import {
  type CallOptions,
  createAsyncAccumulator,
  createDynamicGroupController,
  createGroupedRateController,
  createRateController,
  createThroughputController,
  type Duration,
  milliseconds,
  seconds,
  type TaskContext,
  withRetry,
} from "../src/index.js";
import { countedSignal } from "./support/counted-signal.js";
import { settle, VirtualClock } from "./support/virtual-clock.js";
import { seedList } from "./support/hardening-seeds.js";

type Call = Readonly<{ id: number; group: "a" | "b" }>;

/** What the test needs from a controller of any kind. */
type Controlled = Readonly<{
  wrap: (
    task: (input: Call, context: TaskContext) => unknown,
  ) => (
    input: Call,
    options?: Pick<CallOptions, "id" | "signal">,
  ) => Promise<Readonly<{ ok: boolean }>>;
  subscribe: (
    listener: (event: Readonly<{ type: string; jobId?: string }>) => void,
  ) => unknown;
  snapshot: () => Readonly<{ state: string; inFlight: number; queued: number }>;
  close: (
    options: Readonly<{ mode: "drain" | "cancel-pending" }>,
  ) => Promise<unknown>;
}>;

type Limits = Readonly<{ a: number; b: number; all: number }>;

const randomFrom = (seed: number) => {
  let state = seed;
  return (below: number): number => {
    state = (state * 1_103_515_245 + 12_345) % 2_147_483_648;
    // The low bits of this generator repeat quickly.
    return Math.floor((state / 2_147_483_648) * below);
  };
};

const timeouts = {
  maxQueued: 6,
  executionTimeout: milliseconds(120),
  queueWaitTimeout: milliseconds(300),
};
type Owner = Readonly<{
  clock: VirtualClock;
  gracefulShutdownPeriod: Duration | undefined;
}>;

const KINDS: Record<
  string,
  Readonly<{ limits: Limits; create: (owner: Owner) => Controlled }>
> = {
  rate: {
    limits: { a: 2, b: 2, all: 2 },
    create: (owner) =>
      createRateController({ concurrency: 2, ...timeouts, ...owner }),
  },
  grouped: {
    limits: { a: 1, b: 2, all: 2 },
    create: (owner) =>
      createGroupedRateController({
        groups: {
          a: { concurrency: 1, ...timeouts },
          b: { concurrency: 2, ...timeouts },
        },
        groupBy: ({ group }: Call) => group,
        globalConcurrency: 2,
        ...owner,
      }),
  },
  dynamic: {
    limits: { a: 1, b: 2, all: 2 },
    create: (owner) =>
      createDynamicGroupController({
        groupBy: ({ group }: Call) => group,
        configureGroup: (key) => ({ limit: key === "a" ? 1 : 2, ...timeouts }),
        globalConcurrency: 2,
        idleTimeToLive: milliseconds(50),
        maxActiveGroups: 2,
        ...owner,
      }),
  },
  // It limits starts, so only the answers and the end are checked.
  throughput: {
    limits: { a: Infinity, b: Infinity, all: Infinity },
    create: (owner) =>
      createThroughputController({
        limit: 3,
        per: milliseconds(100),
        strategy: { type: "sliding-window" },
        ...timeouts,
        ...owner,
      }),
  },
};

/** Tasks that end by themselves after a random time. Most ignore their signal. */
function randomTasks(clock: VirtualClock, random: (below: number) => number) {
  const running = { a: 0, b: 0, all: 0 };
  const peak = { a: 0, b: 0, all: 0 };
  let outlived = 0;
  const run = (
    { group }: Pick<Call, "group">,
    { signal }: Pick<TaskContext, "signal">,
  ): Promise<string> => {
    for (const key of [group, "all"] as const) {
      peak[key] = Math.max(peak[key], ++running[key]);
    }
    return new Promise<string>((resolve, reject) => {
      const fails = random(3) === 0;
      const stopsOnAbort = random(4) === 0;
      const end = (): void => {
        if (stopsOnAbort) signal.removeEventListener("abort", stop);
        if (signal.aborted) outlived++;
        for (const key of [group, "all"] as const) running[key]--;
        if (fails) reject(new Error("down"));
        else resolve("done");
      };
      const timer = clock.setTimer(end, random(200));
      const stop = (): void => {
        timer.cancel();
        end();
      };
      if (stopsOnAbort) signal.addEventListener("abort", stop);
    });
  };
  return { outlived: () => outlived, peak, run, running };
}

const seeds = seedList(16);

describe.each(Object.entries(KINDS))(
  "random retried traffic in a %s controller",
  (_kind, { create, limits }) => {
    // INV-2, D-248, D-261
    it.each(seeds)(
      "keeps the limit and answers every call once (seed %i)",
      async (seed) => {
        const random = randomFrom(seed);
        const clock = new VirtualClock(0);
        const controller = create({
          clock,
          gracefulShutdownPeriod: seed % 3 === 0 ? milliseconds(40) : undefined,
        });
        const ended: string[] = [];
        controller.subscribe(({ jobId, type }) => {
          if (type !== "job-finished" && type !== "job-rejected") return;
          ended.push(jobId ?? "none");
        });
        const tasks = randomTasks(clock, random);
        const retry = () => ({
          attempts: random(3) + 1,
          delay: milliseconds(random(40)),
          clock,
        });
        const retried = withRetry(tasks.run, retry());
        const signals = Array.from({ length: 12 }, countedSignal);
        const pick = (): AbortSignal =>
          signals[random(signals.length)]?.signal ?? AbortSignal.abort();
        const runs = [
          controller.wrap(retried),
          controller.wrap(withRetry(retried, retry())),
          controller.wrap((input, { signal }) =>
            retried(input, { signal }).orThrow(),
          ),
          controller.wrap(async (input, { signal }) => {
            const [result] = await Promise.all(
              retried.map([input], { signal }),
            );
            if (!result?.ok) throw new Error("no answer");
          }),
          controller.wrap((input) => retried(input, { signal: pick() })),
          controller.wrap(
            withRetry((input: Call) => retried(input, { signal: pick() }), {
              ...retry(),
            }),
          ),
        ];
        const answers = new Set<string>();
        const calls: Promise<unknown>[] = [];
        const check = (): void => {
          for (const key of ["a", "b", "all"] as const) {
            expect(tasks.peak[key]).toBeLessThanOrEqual(limits[key]);
          }
          const { inFlight } = controller.snapshot();
          expect(tasks.running.all).toBeLessThanOrEqual(inFlight);
        };
        const submit = (id: number): void => {
          const run = runs[random(runs.length)] ?? controller.wrap(retried);
          const call = run(
            { id, group: random(2) === 0 ? "a" : "b" },
            {
              id: `c${id}`,
              ...(random(3) === 0 ? { signal: pick() } : {}),
            },
          );
          calls.push(call.then(() => answers.add(`c${id}`)));
        };
        for (let id = 1; id <= 200; id++) {
          submit(id);
          const what = random(10);
          if (what < 6) await clock.advance(random(60));
          else if (what === 6 && random(3) === 0) {
            signals[random(signals.length)]?.abort.abort();
          }
          await settle();
          check();
        }
        const closed = controller
          .close({ mode: seed % 2 === 0 ? "drain" : "cancel-pending" })
          .then(() => expect(tasks.running.all).toBe(0));
        submit(201);
        for (let step = 0; step < 400; step++) {
          if (controller.snapshot().state === "closed") break;
          await clock.advance(20);
          check();
        }
        await closed;
        await Promise.all(calls);

        const ids = Array.from({ length: 201 }, (_, index) => `c${index + 1}`);
        expect(answers).toEqual(new Set(ids));
        // Exactly one final event per call.
        expect(new Set(ended)).toEqual(new Set(ids));
        expect(ended).toHaveLength(ids.length);
        expect(controller.snapshot()).toMatchObject({ inFlight: 0, queued: 0 });
        expect(clock.pendingTimers).toBe(0);
        // Without such tasks, this test would prove nothing.
        expect(tasks.outlived()).toBeGreaterThan(5);
        for (const shared of signals) {
          if (!shared.signal.aborted) {
            expect(shared.removed()).toBe(shared.added());
          }
        }
      },
    );
  },
);

describe("random retried batches", () => {
  it.each(seeds)("stay within both limits (seed %i)", async (seed) => {
    const random = randomFrom(seed);
    const clock = new VirtualClock(0);
    const isControlled = seed % 2 === 0;
    const tasks = randomTasks(clock, random);
    const controller = createRateController({
      concurrency: 2,
      executionTimeout: milliseconds(110),
      clock,
    });
    const accumulator = createAsyncAccumulator(
      withRetry(
        async (items: readonly Call[], context: TaskContext) => {
          await tasks.run({ group: "a" }, context);
          return items.map(() => ({ ok: true as const, value: 1 }));
        },
        { attempts: 2, delay: milliseconds(10), clock },
      ),
      {
        maxBatchSize: 3,
        accumulationInterval: milliseconds(20),
        maxConcurrentBatches: isControlled ? 4 : 2,
        batchExecutionTimeout: milliseconds(130),
        controller: isControlled ? controller : undefined,
        clock,
      },
    );
    const abort = new AbortController();
    const calls: Promise<unknown>[] = [];
    for (let id = 1; id <= 150; id++) {
      const signal = id % 5 === 0 ? abort.signal : undefined;
      calls.push(accumulator.submit({ id, group: "a" }, { signal }));
      if (id === 100) abort.abort();
      await clock.advance(random(30));
      expect(tasks.peak.all).toBeLessThanOrEqual(2);
    }
    const closed = accumulator.close({
      mode: seed % 3 === 0 ? "cancel-pending" : "drain",
    });
    await clock.advance(seconds(20));
    await closed;
    expect(await Promise.all(calls)).toHaveLength(150);
    expect(tasks.running.all).toBe(0);
    expect(tasks.peak.all).toBe(2);
    expect(tasks.outlived()).toBeGreaterThan(5);
    expect(controller.snapshot()).toMatchObject({ inFlight: 0, queued: 0 });
    expect(clock.pendingTimers).toBe(0);
  });
});
