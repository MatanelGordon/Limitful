import { describe, expect, it } from "vitest";
import {
  createDeferredRetryQueue,
  createRateController,
  milliseconds,
  seconds,
  type TaskContext,
  withRetry,
} from "../src/index.js";
import { listenersOf, Watched, cycle } from "./support/hardening-leak.js";
import { settle, VirtualClock } from "./support/virtual-clock.js";

type Input = Readonly<{ id: number; payload: number[] }>;

const inputOf = (watched: Watched, id: number): Input =>
  watched.add("input", { id, payload: Array.from({ length: 64 }, () => id) });

/** Every third input fails once, every seventh always, the rest succeed. */
function flaky(watched: Watched, latency: (ms: number) => Promise<void>) {
  const tried = new Set<number>();
  return async ({ id }: Input) => {
    await latency(10);
    const first = !tried.has(id);
    tried.add(id);
    if (id % 7 === 0 || (id % 3 === 0 && first)) {
      throw watched.add("error", new Error(`no ${id}`));
    }
    return watched.add("value", { id });
  };
}

const latencyOn = (clock: VirtualClock) => (ms: number) =>
  new Promise<void>((resolve) => {
    clock.setTimer(resolve, ms);
  });

type Send = (input: Input, options: { signal: AbortSignal }) => unknown;

/** A retried function with a controller under it, and one without. */
const RETRIED = [
  [
    "a controlled function",
    (clock: VirtualClock, watched: Watched): [Send, () => Promise<unknown>] => {
      const controller = watched.add(
        "controller",
        createRateController({ concurrency: 4, maxQueued: 5_000, clock }),
      );
      const run = withRetry(controller.wrap(flaky(watched, latencyOn(clock))), {
        clock,
        delay: milliseconds(50),
      });
      return [watched.add("retried", run), () => controller.close()];
    },
  ],
  [
    "a plain function",
    (clock: VirtualClock, watched: Watched): [Send, () => Promise<unknown>] => {
      const run = withRetry(flaky(watched, latencyOn(clock)), {
        clock,
        delay: milliseconds(50),
      });
      return [watched.add("retried", run), () => Promise.resolve()];
    },
  ],
] as const;

describe.each(RETRIED)("withRetry of %s", (_, create) => {
  // RD-013: neither a slot nor a listener per call that is waiting.
  it("shares a fixed number of abort listeners between thousands of calls", async () => {
    const clock = new VirtualClock();
    const shared = new AbortController();
    const watched = new Watched();
    const [run, close] = create(clock, watched);
    let ended = 0;
    let most = 0;
    for (let id = 0; id < 2_000; id++) {
      const outcome = run(inputOf(watched, id), { signal: shared.signal });
      void (outcome as PromiseLike<unknown>).then(() => ended++);
    }
    for (let step = 0; step < 40; step++) {
      most = Math.max(most, listenersOf(shared.signal));
      await clock.advance(step < 20 ? 10 : 10_000);
    }
    await clock.advance(1_000_000);
    expect(ended).toBe(2_000);
    // One for the attempts or the waits, and one of the queue below.
    expect(most).toBeLessThanOrEqual(2);
    expect(listenersOf(shared.signal)).toBe(0);
    expect(clock.pendingTimers).toBe(0);
    await close();
  });

  // JO-012, JO-021
  it("keeps nothing of calls that were aborted at any point", async () => {
    const clock = new VirtualClock();
    const watched = new Watched();
    const live = async (cutAt: number) => {
      const [run, close] = create(clock, watched);
      const abort = new AbortController();
      watched.add("signal", abort.signal);
      let made = 0;
      let ended = 0;
      for (let id = 0; id < 40; id++) {
        made++;
        const outcome = run(inputOf(watched, id), { signal: abort.signal });
        void (outcome as PromiseLike<unknown>).then(() => ended++);
      }
      await clock.advance(cutAt);
      abort.abort();
      // Attempts that were under way end on their own.
      await clock.advance(100_000);
      await close();
      expect(ended).toBe(made);
      expect(listenersOf(abort.signal)).toBe(0);
    };
    // Before the first attempt ends, during the wait, during the second one.
    for (const cutAt of [0, 5, 10, 35, 60, 65, 130, 5_000]) await live(cutAt);
    expect(clock.pendingTimers).toBe(0);
    expect(await watched.survivors()).toEqual({});
  });
});

// RD-015, RD-016, LC-001, LC-002
describe("a deferred retry queue", () => {
  const ENDINGS = [
    { mode: "drain", after: 0, period: undefined },
    { mode: "cancel-pending", after: 0, period: undefined },
    { mode: "cancel-pending", after: 12, period: undefined },
    { mode: "drain", after: 60, period: seconds(1) },
    { mode: "cancel-pending", after: 12, period: milliseconds(3) },
  ] as const;

  it("leaves nothing behind after many lives on one long-lived controller", async () => {
    const clock = new VirtualClock();
    const watched = new Watched();
    const shared = new AbortController();
    const controller = createRateController({
      concurrency: 2,
      maxQueued: 10,
      clock,
    });
    const task = controller.wrap(flaky(watched, latencyOn(clock)));
    const live = async ({ mode, after, period }: (typeof ENDINGS)[number]) => {
      const queue = watched.add(
        "queue",
        createDeferredRetryQueue(task, {
          clock,
          delay: milliseconds(50),
          maxQueued: 20,
          gracefulShutdownPeriod: period,
          onFinished: watched.add("onFinished", () => {}),
        }),
      );
      queue.subscribe(watched.add("listener", () => {}));
      let accepted = 0;
      let ended = 0;
      for (let id = 0; id < 30; id++) {
        const submitted = await queue.submit(inputOf(watched, id), {
          signal: shared.signal,
        });
        if (!submitted.ok) continue;
        accepted++;
        watched.add("job", submitted.value);
        void submitted.value.done.then(() => ended++);
      }
      expect(listenersOf(shared.signal)).toBeLessThanOrEqual(2);
      await clock.advance(after);
      const closed = queue.close({ mode });
      await clock.advance(100_000);
      await closed;
      expect(ended).toBe(accepted);
    };
    for (let life = 0; life < 15; life++) {
      await live(cycle(ENDINGS, life));
      await clock.advance(100_000);
      expect(listenersOf(shared.signal)).toBe(0);
      expect(clock.pendingTimers).toBe(0);
    }
    await controller.close();
    expect(await watched.survivors()).toEqual({});
  });

  it("keeps nothing of ended jobs while it lives", async () => {
    const clock = new VirtualClock();
    const watched = new Watched();
    const shared = new AbortController();
    const queue = createDeferredRetryQueue(flaky(watched, latencyOn(clock)), {
      clock,
      delay: milliseconds(50),
      maxQueued: 100,
    });
    let ended = 0;
    let accepted = 0;
    const round = async (from: number) => {
      const own = new AbortController();
      watched.add("signal", own.signal);
      for (let id = from; id < from + 50; id++) {
        const submitted = await queue.submit(inputOf(watched, id), {
          signal: id % 4 === 0 ? own.signal : shared.signal,
        });
        if (!submitted.ok) continue;
        accepted++;
        watched.add("job", submitted.value);
        void submitted.value.done.then(() => ended++);
      }
      await clock.advance(from % 100 === 0 ? 15 : 60);
      own.abort();
      await clock.advance(10_000);
    };
    for (let from = 0; from < 1_000; from += 50) await round(from);
    await settle();
    expect(accepted).toBe(1_000);
    expect(ended).toBe(accepted);
    expect(queue.snapshot()).toMatchObject({ running: 0, waiting: 0 });
    expect(listenersOf(shared.signal)).toBe(0);
    expect(clock.pendingTimers).toBe(0);
    expect(await watched.survivors()).toEqual({});
    await queue.close();
  });

  it("takes its close listeners away when the close ends", async () => {
    const clock = new VirtualClock();
    const waiting = new AbortController();
    const queue = createDeferredRetryQueue(
      async (_: Input, context: TaskContext) => {
        await latencyOn(clock)(1_000);
        return context.jobId;
      },
      { clock },
    );
    void queue.submit({ id: 1, payload: [] });
    const waits = Array.from({ length: 50 }, () =>
      queue.close({ signal: waiting.signal }),
    );
    await clock.advance(1_000);
    await Promise.all(waits);
    expect(listenersOf(waiting.signal)).toBe(0);
    expect(clock.pendingTimers).toBe(0);
  });
});
