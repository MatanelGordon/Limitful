import { afterEach, describe, expect, it, vi } from "vitest";
import {
  createAsyncAccumulator,
  createProbe,
  createProbeScheduler,
  createRateController,
  milliseconds,
  type ProbeContext,
  type Result,
  seconds,
} from "../src/index.js";
import { listenersOf, Watched, cycle } from "./support/hardening-leak.js";
import { settle, VirtualClock } from "./support/virtual-clock.js";

type Item = Readonly<{ id: number; payload: number[] }>;

const itemOf = (watched: Watched, id: number): Item =>
  watched.add("item", { id, payload: Array.from({ length: 64 }, () => id) });

const latencyOn = (clock: VirtualClock) => (ms: number) =>
  new Promise<void>((resolve) => {
    clock.setTimer(resolve, ms);
  });

/** Batches of every kind: slow ones, failing ones, ones that stop on abort. */
const batchOf =
  (watched: Watched, clock: VirtualClock) =>
  async (inputs: readonly Item[], { signal }: { signal: AbortSignal }) => {
    const first = inputs[0]?.id ?? 0;
    await new Promise<void>((resolve) => {
      const timer = clock.setTimer(resolve, first % 5 === 0 ? 5_000 : 20);
      signal.addEventListener(
        "abort",
        () => {
          if (first % 2 === 0) {
            timer.cancel();
            resolve();
          }
        },
        { once: true },
      );
    });
    if (first % 3 === 0) throw watched.add("error", new Error("batch"));
    return inputs.map(({ id }): Result<object, { type: string }> => ({
      ok: true,
      value: watched.add("value", { id }),
    }));
  };

const options = (clock: VirtualClock) =>
  ({
    clock,
    accumulationInterval: milliseconds(10),
    maxBatchSize: 4,
    maxConcurrentBatches: 2,
    maxQueued: 30,
    overflow: {
      type: "wait",
      maxWaiting: 20,
      preAdmissionTimeout: seconds(2),
    },
    queueWaitTimeout: seconds(3),
    itemExecutionTimeout: seconds(1),
    batchExecutionTimeout: seconds(2),
  }) as const;

// AA-020, AA-041, LC-001, LC-002
describe("an accumulator", () => {
  const ENDINGS = [
    { mode: "drain", after: 0 },
    { mode: "cancel-pending", after: 0 },
    { mode: "cancel-pending", after: 25 },
    { mode: "drain", after: 1_500 },
    { mode: "drain", after: 60_000 },
  ] as const;

  it.each([
    ["on its own", false],
    ["on a long-lived controller", true],
  ])("leaves nothing behind after many lives %s", async (_, isBorrowed) => {
    const clock = new VirtualClock();
    const watched = new Watched();
    const shared = new AbortController();
    const controller = createRateController({
      concurrency: 2,
      queueWaitTimeout: seconds(1),
      clock,
    });
    const live = async (life: number) => {
      const batch = watched.add("batch", batchOf(watched, clock));
      const accumulator = watched.add(
        "accumulator",
        createAsyncAccumulator(batch, {
          ...options(clock),
          ...(isBorrowed ? { controller } : {}),
          compensate: watched.add("compensate", () => latencyOn(clock)(30)),
        }),
      );
      accumulator.subscribe(watched.add("listener", () => {}));
      const own = new AbortController();
      watched.add("signal", own.signal);
      let ended = 0;
      for (let id = 0; id < 60; id++) {
        void accumulator
          .submit(itemOf(watched, life * 100 + id), {
            signal: id % 4 === 0 ? own.signal : shared.signal,
          })
          .then(() => ended++);
      }
      void accumulator.flush({ signal: shared.signal });
      const { mode, after } = cycle(ENDINGS, life);
      await clock.advance(after);
      if (life % 2 === 0) own.abort();
      const closed = accumulator.close({ mode, signal: shared.signal });
      await clock.advance(100_000);
      expect((await closed).ok).toBe(true);
      expect(ended).toBe(60);
    };
    for (let life = 0; life < 15; life++) {
      await live(life);
      expect(listenersOf(shared.signal)).toBe(0);
      expect(clock.pendingTimers).toBe(0);
    }
    await controller.close();
    expect(await watched.survivors()).toEqual({});
  });

  it("keeps nothing of ended items while it lives", async () => {
    const clock = new VirtualClock();
    const watched = new Watched();
    const shared = new AbortController();
    const accumulator = createAsyncAccumulator(batchOf(watched, clock), {
      ...options(clock),
      compensate: () => {},
    });
    let made = 0;
    let ended = 0;
    let flushed = 0;
    const round = async (from: number) => {
      const own = new AbortController();
      watched.add("signal", own.signal);
      for (let id = from; id < from + 30; id++) {
        made++;
        void accumulator
          .submit(itemOf(watched, id), {
            signal: id % 4 === 0 ? own.signal : shared.signal,
          })
          .then(() => ended++);
        if (id % 10 === 0) {
          void accumulator
            .flush({ signal: shared.signal })
            .then(() => flushed++);
        }
      }
      await clock.advance(from % 90 === 0 ? 5 : 3_000);
      own.abort();
    };
    for (let from = 0; from < 1_500; from += 30) await round(from);
    await clock.advance(100_000);
    expect(ended).toBe(made);
    expect(flushed).toBe(150);
    expect(accumulator.snapshot()).toMatchObject({
      queued: 0,
      queuedWeight: 0,
      waitingForQueue: 0,
      inFlightBatches: 0,
    });
    expect(listenersOf(shared.signal)).toBe(0);
    expect(clock.pendingTimers).toBe(0);
    expect(await watched.survivors()).toEqual({});
    await accumulator.close();
  });
});

/** A page whose listeners a test can count. */
function fakePage() {
  const listeners = new Set<() => void>();
  const source = {
    addEventListener: (_: string, listener: () => void) => {
      listeners.add(listener);
    },
    removeEventListener: (_: string, listener: () => void) => {
      listeners.delete(listener);
    },
  };
  vi.stubGlobal("document", { ...source, visibilityState: "visible" });
  vi.stubGlobal("addEventListener", source.addEventListener);
  vi.stubGlobal("removeEventListener", source.removeEventListener);
  return listeners;
}

/** Reads that succeed, fail, hang until aborted, or hang past their abort. */
const readOf =
  (watched: Watched, clock: VirtualClock, kind: number) =>
  async ({ signal }: ProbeContext) => {
    if (kind % 4 === 2) {
      await new Promise<void>((resolve) =>
        signal.addEventListener("abort", () => resolve(), { once: true }),
      );
    }
    await latencyOn(clock)(kind % 4 === 3 ? 3_000 : 10);
    if (kind % 4 === 1) throw watched.add("error", new Error("read"));
    return watched.add("value", { kind });
  };

describe("a probe", () => {
  afterEach(() => vi.unstubAllGlobals());

  // LC-001, LC-002, PB-015
  it.each([
    ["its own timer", false],
    ["a long-lived scheduler", true],
  ])("leaves nothing behind after many lives with %s", async (_, isShared) => {
    const clock = new VirtualClock();
    const watched = new Watched();
    const page = fakePage();
    const scheduler = createProbeScheduler({
      clock,
      maxConcurrentRefreshes: 2,
    });
    const abort = new AbortController();
    const live = async (life: number) => {
      const probes = Array.from({ length: 4 }, (_it, index) => {
        const kind = life + index;
        const probe = watched.add(
          "probe",
          createProbe(watched.add("read", readOf(watched, clock, kind)), {
            every: milliseconds(500),
            timeout: seconds(1),
            attemptTimeout: milliseconds(300),
            historyCapacity: 3,
            ...(isShared ? { scheduler } : { clock }),
          }),
        );
        probe.subscribe(watched.add("listener", () => {}));
        void probe.refresh();
        return probe;
      });
      await clock.advance(cycle([0, 5, 400, 1_100, 20_000], life));
      for (const probe of probes) {
        void probe.refresh();
        void probe.update({ every: milliseconds(700) });
      }
      await settle();
      const closed = probes.map((probe) =>
        probe.close({ signal: abort.signal }),
      );
      await clock.advance(20_000);
      for (const result of await Promise.all(closed)) {
        expect(result.ok).toBe(true);
      }
    };
    for (let life = 0; life < 20; life++) {
      await live(life);
      expect(clock.pendingTimers).toBe(0);
      expect(page.size).toBe(0);
      expect(listenersOf(abort.signal)).toBe(0);
    }
    expect(await watched.survivors()).toEqual({});
    await scheduler.close();
  });

  // PB-012, PB-013
  it("keeps only its history of the values it has read", async () => {
    const clock = new VirtualClock();
    const watched = new Watched();
    let read = 0;
    const probe = createProbe(
      async () => {
        read++;
        if (read % 5 === 0) throw watched.add("error", new Error("read"));
        return watched.add("value", { read });
      },
      { every: milliseconds(100), historyCapacity: 4, clock },
    );
    let events = 0;
    probe.subscribe(() => events++);
    for (let round = 0; round < 500; round++) {
      const refresh = watched.add("refresh", probe.refresh());
      // Enough for a second attempt.
      await clock.advance(round % 7 === 0 ? 1_000 : 300);
      await refresh;
    }
    expect(read).toBeGreaterThan(500);
    expect(events).toBeGreaterThan(500);
    const { history } = probe.snapshot();
    expect(history).toHaveLength(4);
    // The values of the history, and the error of the last failure if it stands.
    const alive = await watched.survivors(
      (it) =>
        it["value"] === 4 &&
        (it["error"] ?? 0) <= 1 &&
        (it["refresh"] ?? 0) <= 1,
    );
    expect(alive["value"]).toBe(4);
    expect(alive["error"] ?? 0).toBeLessThanOrEqual(1);
    expect(alive["refresh"] ?? 0).toBeLessThanOrEqual(1);
    await probe.close();
    expect(clock.pendingTimers).toBe(0);
  });

  // PB-015, LC-010
  it("leaves nothing of a scheduler that closes with its probes", async () => {
    const clock = new VirtualClock();
    const watched = new Watched();
    const live = async (life: number) => {
      const scheduler = watched.add(
        "scheduler",
        createProbeScheduler({ clock, maxConcurrentRefreshes: 1 }),
      );
      for (let index = 0; index < 5; index++) {
        watched.add(
          "probe",
          createProbe(
            watched.add("read", readOf(watched, clock, life + index)),
            { every: milliseconds(200), scheduler },
          ),
        );
      }
      await clock.advance(life * 130);
      const closed = scheduler.close({
        mode: life % 2 === 0 ? "drain" : "cancel-pending",
      });
      await clock.advance(30_000);
      expect((await closed).ok).toBe(true);
    };
    for (let life = 0; life < 10; life++) {
      await live(life);
      expect(clock.pendingTimers).toBe(0);
    }
    expect(await watched.survivors()).toEqual({});
  });
});
