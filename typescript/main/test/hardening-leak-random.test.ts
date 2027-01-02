import { describe, expect, it } from "vitest";
import {
  type CloseOptions,
  createAsyncAccumulator,
  createDeferredRetryQueue,
  createDynamicGroupController,
  createGroupedRateController,
  createRateController,
  createThroughputController,
  milliseconds,
  type Result,
  seconds,
  startWithin,
  withRetry,
} from "../src/index.js";
import { listenersOf, Watched, cycle } from "./support/hardening-leak.js";
import { type Random, randomFrom } from "./support/random.js";
import { VirtualClock } from "./support/virtual-clock.js";

const host = globalThis as {
  process?: { env: Record<string, string | undefined> };
};
const SEEDS = Number(host.process?.env["LIMITFUL_SEEDS"] ?? 3);

type Input = Readonly<{
  id: number;
  latency: number;
  fails: boolean;
  payload: number[];
}>;

type Options = Parameters<
  ReturnType<ReturnType<typeof createRateController>["wrap"]>
>[1];

type Subject = Readonly<{
  call: (input: Input, options: Options) => PromiseLike<unknown>;
  close: (options: CloseOptions) => PromiseLike<unknown>;
  subscribe: (listener: () => void) => () => void;
}>;

type Factory = (clock: VirtualClock, watched: Watched) => Subject;

/** Takes a while, and gives up early or not when its signal aborts. */
const taskOf =
  (clock: VirtualClock, watched: Watched) =>
  async (input: Input, context: { signal: AbortSignal }) => {
    await new Promise<void>((resolve) => {
      const timer = clock.setTimer(resolve, input.latency);
      context.signal.addEventListener(
        "abort",
        () => {
          if (input.id % 2 === 0) {
            timer.cancel();
            resolve();
          }
        },
        { once: true },
      );
    });
    if (input.fails) throw watched.add("error", new Error(`${input.id}`));
    return watched.add("value", { id: input.id });
  };

const limits = {
  maxQueued: 6,
  overflow: {
    type: "wait",
    maxWaiting: 4,
    preAdmissionTimeout: milliseconds(800),
  },
  queueWaitTimeout: seconds(2),
  executionTimeout: seconds(1),
} as const;

type Wrapping = Readonly<{
  wrap: (task: ReturnType<typeof taskOf>) => Subject["call"];
  close: Subject["close"];
  subscribe: Subject["subscribe"];
}>;

const subjectOf = (
  controller: object,
  clock: VirtualClock,
  watched: Watched,
): Subject => {
  const it = watched.add("controller", controller) as unknown as Wrapping;
  return {
    call: it.wrap(watched.add("task", taskOf(clock, watched))),
    close: (options) => it.close(options),
    subscribe: (listener) => it.subscribe(listener),
  };
};

const rate = (clock: VirtualClock) =>
  createRateController({ concurrency: 2, clock, ...limits });

const KINDS: readonly (readonly [string, Factory])[] = [
  ["rate", (clock, watched) => subjectOf(rate(clock), clock, watched)],
  [
    "token bucket",
    (clock, watched) =>
      subjectOf(
        createThroughputController({
          limit: 3,
          per: milliseconds(500),
          strategy: { type: "token-bucket", capacity: 3 },
          clock,
          ...limits,
        }),
        clock,
        watched,
      ),
  ],
  [
    "grouped",
    (clock, watched) =>
      subjectOf(
        createGroupedRateController({
          groups: { even: { concurrency: 1 }, odd: { concurrency: 2 } },
          groupBy: ({ id }: Input) => (id % 2 === 0 ? "even" : "odd"),
          globalConcurrency: 2,
          clock,
          ...limits,
        }),
        clock,
        watched,
      ),
  ],
  [
    "dynamic",
    (clock, watched) =>
      subjectOf(
        createDynamicGroupController<Input>({
          groupBy: ({ id }) => `${id % 7}`,
          configureGroup: (key) =>
            Number(key) % 2 === 0
              ? { limit: 1, ...limits }
              : {
                  limit: 2,
                  per: milliseconds(300),
                  strategy: { type: "sliding-window" },
                  ...limits,
                },
          idleTimeToLive: milliseconds(400),
          maxActiveGroups: 4,
          globalConcurrency: 2,
          clock,
        }),
        clock,
        watched,
      ),
  ],
  [
    "retried",
    (clock, watched) => {
      const subject = subjectOf(rate(clock), clock, watched);
      const call = withRetry(
        subject.call as (
          input: Input,
          options: Options,
        ) => PromiseLike<Result<object, object>>,
        { clock, delay: milliseconds(100) },
      );
      return { ...subject, call: watched.add("retried", call) };
    },
  ],
  [
    "deferred retries",
    (clock, watched) => {
      const controller = watched.add("controller", rate(clock));
      const queue = watched.add(
        "queue",
        createDeferredRetryQueue(
          controller.wrap(watched.add("task", taskOf(clock, watched))),
          { clock, delay: milliseconds(100), maxQueued: 8 },
        ),
      );
      return {
        call: async (input, options) => {
          const submitted = await queue.submit(input, options);
          if (submitted.ok) await submitted.value.done;
        },
        close: async (options) => {
          await queue.close(options);
          await controller.close();
        },
        subscribe: (listener) => queue.subscribe(listener),
      };
    },
  ],
  [
    "accumulator",
    (clock, watched) => {
      const batch = async (
        inputs: readonly Input[],
        context: { signal: AbortSignal },
      ) => {
        const results: Result<object, { type: string }>[] = [];
        const [first] = inputs;
        if (first === undefined) return results;
        await taskOf(clock, watched)({ ...first, fails: false }, context);
        if (first.fails) throw watched.add("error", new Error("batch"));
        for (const { id } of inputs) {
          results.push({ ok: true, value: watched.add("value", { id }) });
        }
        return results;
      };
      const accumulator = watched.add(
        "accumulator",
        createAsyncAccumulator(watched.add("batch", batch), {
          clock,
          accumulationInterval: milliseconds(50),
          maxBatchSize: 3,
          maxConcurrentBatches: 2,
          maxQueued: 8,
          overflow: limits.overflow,
          queueWaitTimeout: seconds(2),
          itemExecutionTimeout: seconds(1),
          batchExecutionTimeout: seconds(2),
        }),
      );
      return {
        call: (input, options) => accumulator.submit(input, options),
        close: (options) => accumulator.close(options),
        subscribe: (listener) => accumulator.subscribe(listener),
      };
    },
  ],
];

const ADVANCES = [0, 1, 10, 50, 100, 400, 1_000, 2_500] as const;

/** Random calls, aborts, subscriptions and closes on one instance after another. */
async function churn(create: Factory, random: Random, steps: number) {
  const clock = new VirtualClock();
  const watched = new Watched();
  const signals: AbortSignal[] = [];
  const own: AbortController[] = [];
  const stops: (() => void)[] = [];
  const closes: PromiseLike<unknown>[] = [];
  let made = 0;
  let ended = 0;
  let closed = 0;
  const newShared = () => {
    const controller = new AbortController();
    signals.push(controller.signal);
    return controller;
  };
  let shared = newShared();
  let subject = create(clock, watched);

  const close = () => {
    const mode = random(2) === 0 ? "drain" : "cancel-pending";
    const signal = random(3) === 0 ? shared.signal : undefined;
    closes.push(subject.close({ mode, signal }).then(() => closed++));
  };
  const call = (options: Options) => {
    const input = watched.add<Input>("input", {
      id: made++,
      latency: cycle([0, 5, 30, 200, 3_000], random(5)),
      fails: random(6) === 0,
      payload: Array.from({ length: 64 }, () => made),
    });
    void subject.call(input, options).then(() => ended++);
  };

  for (let step = 0; step < steps; step++) {
    const choice = random(20);
    if (choice < 6) call({ signal: shared.signal });
    else if (choice < 9) {
      const controller = new AbortController();
      watched.add("signal", controller.signal);
      own.push(controller);
      call({ signal: controller.signal });
    } else if (choice === 9) {
      call({ startDeadline: startWithin(milliseconds(1 + random(1_000))) });
    } else if (choice < 12 && own.length > 0) {
      own.splice(random(own.length), 1)[0]?.abort();
    } else if (choice < 16) {
      await clock.advance(cycle(ADVANCES, random(ADVANCES.length)));
    } else if (choice === 16) {
      const listener = watched.add("listener", () => {});
      stops.push(subject.subscribe(listener));
    } else if (choice === 17) {
      stops.splice(random(stops.length + 1), 1)[0]?.();
    } else if (choice === 18 && random(3) === 0) {
      shared.abort();
      shared = newShared();
    } else if (choice === 19 && random(3) === 0) {
      close();
      // Most of the time something is still going on when the next one starts.
      if (random(2) === 0) await clock.advance(random(500));
      stops.length = 0;
      subject = create(clock, watched);
    }
  }
  close();
  await clock.advance(1_000_000);
  await Promise.all(closes);
  stops.length = own.length = closes.length = 0;
  return { clock, watched, signals, made, ended, closed };
}

// LC-001, LC-002, LC-010, JO-021
describe.each(KINDS)("random churn of %s", (_, create) => {
  it.each(Array.from({ length: SEEDS }, (_it, seed) => seed + 1))(
    "leaves nothing behind, seed %d",
    async (seed) => {
      const result = await churn(create, randomFrom(seed), 600);
      const label = `seed ${seed}`;
      expect(result.ended, label).toBe(result.made);
      expect(result.closed, label).toBeGreaterThan(0);
      expect(result.clock.pendingTimers, label).toBe(0);
      expect(result.signals.map(listenersOf), label).toEqual(
        result.signals.map(() => 0),
      );
      expect(await result.watched.survivors(), label).toEqual({});
    },
  );
});
