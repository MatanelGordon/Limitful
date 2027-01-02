// INV-2, INV-5, INV-7: cancellation at every stage of the accumulator and the
// deferred retry queue, and of every signal that stops a wait for close or flush.
import { afterEach, beforeEach, describe, expect, it } from "vitest";
import {
  createAsyncAccumulator,
  createDeferredRetryQueue,
  type DeferredRetryQueue,
  createDynamicGroupController,
  createProbe,
  createProbeScheduler,
  createRateController,
  createThroughputController,
  createGroupedRateController,
  milliseconds,
  seconds,
} from "../src/index.js";
import { countedSignal } from "./support/counted-signal.js";
import { AccumulatorHarness } from "./support/hardening-accumulator.js";
import { ScriptedScope } from "./support/scripted-scope.js";
import { track, watchProcess } from "./support/hardening-faults.js";
import { settle, VirtualClock } from "./support/virtual-clock.js";

let watch: ReturnType<typeof watchProcess>;
beforeEach(() => {
  watch = watchProcess();
});
afterEach(async () => {
  expect((await watch.stop()).map(String), "would crash Node").toEqual([]);
});

const ITEMS = 14;
const isVictim = (id: number): boolean => id % 3 !== 0;

const STAGES = [
  "before submission",
  "as soon as submitted",
  "while items wait and are queued",
  "while batches run",
  "from an item-queued listener",
  "from an item-finished listener",
  "from a batch-started listener",
  "from a batch-finished listener",
  "from inside the batch function",
  "from the weight function",
  "during a flush",
  "during a drain",
  "during a cancellation",
] as const;

const ACCUMULATORS = [
  ["on its own", () => ({})],
  [
    "behind a busy controller",
    () => ({ controller: createRateController({ concurrency: 1 }) }),
  ],
  [
    "with a compensation",
    () => ({ compensate: () => {}, maxConcurrentBatches: 2 }),
  ],
] as const;

describe.each(ACCUMULATORS)("an accumulator %s", (_, options) => {
  it.each(STAGES)("has items aborted %s", async (stage) => {
    const victims = countedSignal();
    const others = countedSignal();
    let isArmed = false;
    const ids: number[] = [];
    const abort = (): void => {
      if (!isArmed || victims.signal.aborted) return;
      victims.abort.abort();
    };
    const harness: AccumulatorHarness = new AccumulatorHarness(
      {
        ...options(),
        ...(stage === "from the weight function"
          ? {
              maxBatchWeight: 3,
              weight: ({ id }: { id: number }) => {
                if (id === 10) abort();
                return 1;
              },
            }
          : {}),
      },
      (results) => {
        if (stage === "from inside the batch function") abort();
        return results;
      },
    );
    harness.accumulator.subscribe((event) => {
      if (stage.startsWith(`from an ${event.type} `)) abort();
      if (stage.startsWith(`from a ${event.type} `)) abort();
    });
    const submit = (): void => {
      for (let id = 1; id <= ITEMS; id++) {
        ids.push(id);
        harness.submit(id, {
          signal: isVictim(id) ? victims.signal : others.signal,
        });
      }
    };

    switch (stage) {
      case "before submission":
        isArmed = true;
        abort();
        submit();
        break;
      case "as soon as submitted":
        submit();
        isArmed = true;
        abort();
        break;
      case "while items wait and are queued":
        submit();
        await settle();
        isArmed = true;
        abort();
        break;
      case "while batches run":
        submit();
        await harness.clock.advance(150);
        isArmed = true;
        abort();
        break;
      case "during a flush":
        submit();
        harness.flush();
        isArmed = true;
        abort();
        break;
      case "during a drain":
      case "during a cancellation":
        submit();
        await settle();
        void harness.accumulator.close({
          mode: stage === "during a drain" ? "drain" : "cancel-pending",
        });
        isArmed = true;
        abort();
        break;
      default:
        isArmed = true;
        submit();
        await harness.drive(() => victims.signal.aborted);
        abort();
    }
    await settle();
    const unheard = ids.filter(
      (id, at) => isVictim(id) && harness.calls[at]?.settled !== 1,
    );
    expect(unheard, "cancelled callers still wait").toEqual([]);

    await harness.drive();
    // A cancelled item may be in a batch that had started, never one it left.
    const left = ids.filter((id, at) => {
      const result = harness.calls[at]?.value;
      return (
        result?.ok === false &&
        "stage" in result.error &&
        result.error.stage !== "executing" &&
        harness.sent.has(id)
      );
    });
    expect(left, "an item cancelled before its batch was sent").toEqual([]);
    await harness.verify(stage);
    expect(others.added() - others.removed(), "a listener stays").toBe(0);
  });
});

type Accepted = Readonly<
  { ok: true; value: { done: PromiseLike<unknown> } } | { ok: false }
>;

type Queue = DeferredRetryQueue<{ id: number }, number, object>;

describe.each([
  ["a plain function", false],
  ["a function behind a controller", true],
] as const)("a deferred retry queue around %s", (_, isControlled) => {
  const DEFERRED_STAGES = [
    "before submission",
    "as soon as submitted",
    "while attempts run",
    "while jobs wait for their next attempt",
    "from an attempt-failed listener",
    "from a retry-finished listener",
    "from onFinished",
    "from inside the task",
    "during a drain",
    "during a cancellation",
  ] as const;

  it.each(DEFERRED_STAGES)("has jobs aborted %s", async (stage) => {
    const clock = new VirtualClock();
    const victims = countedSignal();
    const others = countedSignal();
    let isArmed = false;
    let startedBefore: number | undefined;
    const starts: number[] = [];
    const open: (() => void)[] = [];
    const attempts = new Map<number, number>();
    const abort = (): void => {
      if (!isArmed || victims.signal.aborted) return;
      startedBefore = starts.length;
      victims.abort.abort();
    };
    const task = async ({ id }: { id: number }): Promise<number> => {
      starts.push(id);
      const attempt = (attempts.get(id) ?? 0) + 1;
      attempts.set(id, attempt);
      if (stage === "from inside the task") abort();
      await new Promise<void>((resolve) => open.push(resolve));
      if (attempt === 1) throw new Error("first attempt");
      return id;
    };
    const controller = isControlled
      ? createRateController({ concurrency: 2, clock })
      : undefined;
    const queue = (
      createDeferredRetryQueue as unknown as (...args: unknown[]) => Queue
    )(controller?.wrap(task) ?? task, {
      clock,
      delay: milliseconds(100),
      maxQueued: 20,
      onFinished: () => {
        if (stage === "from onFinished") abort();
      },
    });
    queue.subscribe((event: { type: string }) => {
      if (stage.includes(` ${event.type} `)) abort();
    });
    const done: ReturnType<typeof track>[] = [];
    const ids: number[] = [];
    const submit = (): void => {
      for (let id = 1; id <= 9; id++) {
        const signal = isVictim(id) ? victims.signal : others.signal;
        void queue.submit({ id }, { signal }).then((accepted: Accepted) => {
          ids.push(id);
          // A job that was refused has its outcome already.
          done.push(
            track(accepted.ok ? accepted.value.done : Promise.resolve()),
          );
        });
      }
    };
    const drive = async (until: () => boolean): Promise<void> => {
      for (let turn = 0; turn < 80; turn++) {
        await settle();
        if (until()) return;
        for (const resolve of open.splice(0)) resolve();
        await clock.advance(250);
      }
    };

    if (stage === "before submission") {
      isArmed = true;
      abort();
      submit();
      await settle();
    } else {
      isArmed = stage.startsWith("from");
      submit();
      if (stage === "as soon as submitted") {
        isArmed = true;
        abort();
      }
      await settle();
      isArmed = true;
      if (stage === "while attempts run") abort();
      if (stage === "while jobs wait for their next attempt") {
        for (const resolve of open.splice(0)) resolve();
        await settle();
        abort();
      }
      if (stage.startsWith("during")) {
        void queue.close({
          mode: stage === "during a drain" ? "drain" : "cancel-pending",
        });
        abort();
      }
      await drive(() => victims.signal.aborted);
    }
    expect(victims.signal.aborted, "never aborted").toBe(true);
    await settle();
    // A plain function that still runs holds nothing its caller could wait for.
    const unheard = ids.filter(
      (id, at) => isVictim(id) && done[at]?.settled !== 1,
    );
    expect(unheard, "cancelled jobs are not settled").toEqual([]);

    await drive(() => done.every((it) => it.settled > 0) && open.length === 0);
    expect(done.map((it) => it.settled)).toEqual(
      Array.from({ length: 9 }, () => 1),
    );
    expect(
      starts.slice(startedBefore).filter(isVictim),
      "a cancelled job ran later",
    ).toEqual([]);
    const closed = track(queue.close());
    await drive(() => closed.settled > 0);
    expect(closed.settled).toBe(1);
    const { running, waiting, totals } = queue.snapshot();
    expect([running, waiting]).toEqual([0, 0]);
    expect(totals.succeeded + totals.failed + totals.cancelled).toBe(
      totals.accepted,
    );
    if (controller !== undefined) {
      expect(controller.snapshot().inFlight).toBe(0);
      await controller.close().orThrow();
    }
    await clock.advance(60_000);
    expect(clock.pendingTimers).toBe(0);
    expect(others.added() - others.removed(), "a listener stays").toBe(0);
  });
});

type Waitable = Readonly<{
  wrap(task: () => Promise<void>): (input: object) => unknown;
  close(options: { signal: AbortSignal }): PromiseLike<unknown>;
  snapshot(): { state: string };
}>;

type Closing = Readonly<{
  /** Starts a wait that stops when `signal` aborts. */
  wait: (signal: AbortSignal) => PromiseLike<unknown>;
  /** Ends the work that the wait is for. */
  release: () => void;
  clock: VirtualClock;
  state: () => string;
  stopped: "close-cancelled" | "flush-cancelled";
}>;

/** Work that stays pending until it is released. */
function busy() {
  const clock = new VirtualClock();
  const open: (() => void)[] = [];
  const work = () => new Promise<void>((resolve) => open.push(resolve));
  const release = () => {
    for (const resolve of open.splice(0)) resolve();
  };
  return { clock, work, release };
}

const never = () => new Promise<never>(() => {});

const waitForController =
  (make: (clock: VirtualClock) => Waitable): (() => Closing) =>
  () => {
    const { clock, work, release } = busy();
    const it = make(clock);
    void it.wrap(work)({});
    return {
      wait: (signal) => it.close({ signal }),
      release,
      clock,
      state: () => it.snapshot().state,
      stopped: "close-cancelled",
    };
  };
const accumulator = (method: "close" | "flush") => (): Closing => {
  const { clock, work, release } = busy();
  const it = createAsyncAccumulator(
    async (inputs: readonly object[]) => {
      await work();
      return inputs.map(() => ({ ok: true as const, value: 1 }));
    },
    {
      maxBatchSize: 1,
      accumulationInterval: milliseconds(10),
      clock,
    },
  );
  void it.submit({});
  return {
    wait: (signal) =>
      method === "close" ? it.close({ signal }) : it.flush({ signal }),
    release,
    clock,
    state: () => it.snapshot().state,
    stopped: method === "close" ? "close-cancelled" : "flush-cancelled",
  };
};
const probe = (isScheduler: boolean) => (): Closing => {
  const { clock, work, release } = busy();
  const scheduler = createProbeScheduler({ clock });
  const it = createProbe(work, { every: seconds(1), scheduler });
  return {
    wait: (signal) =>
      isScheduler ? scheduler.close({ signal }) : it.close({ signal }),
    release,
    clock,
    state: () => it.snapshot().state,
    stopped: "close-cancelled",
  };
};

/** One of each thing that can be waited for, each with work that has not ended. */
const WAITS: Readonly<Record<string, () => Closing>> = {
  "a rate controller": waitForController((clock) =>
    createRateController({ concurrency: 1, clock }),
  ),
  "a throughput controller": waitForController((clock) =>
    createThroughputController({
      limit: 1,
      per: seconds(1),
      strategy: { type: "sliding-window" },
      clock,
    }),
  ),
  "a grouped controller": waitForController((clock) =>
    createGroupedRateController({
      groups: { a: { concurrency: 1 } },
      groupBy: () => "a",
      clock,
    }),
  ),
  "a dynamic group controller": waitForController((clock) =>
    createDynamicGroupController({
      groupBy: () => "a",
      configureGroup: () => ({ limit: 1, maxQueued: 1 }),
      idleTimeToLive: seconds(1),
      maxActiveGroups: 1,
      clock,
    }),
  ),
  "an accumulator that closes": accumulator("close"),
  "an accumulator that flushes": accumulator("flush"),
  "a deferred retry queue": () => {
    const { clock, work, release } = busy();
    const it = createDeferredRetryQueue(work, { clock });
    void it.submit({});
    return {
      wait: (signal) => it.close({ signal }),
      release,
      clock,
      state: () => it.snapshot().state,
      stopped: "close-cancelled",
    };
  },
  "a probe": probe(false),
  "a probe scheduler": probe(true),
};

describe.each(Object.entries(WAITS))("the signal of %s", (_, make) => {
  it.each(["before the call", "after the call", "from many calls at once"])(
    "stops only the wait, aborted %s",
    async (when) => {
      const { wait, release, clock, state, stopped } = make();
      await clock.advance(50);
      const { abort, signal, added, removed } = countedSignal();
      if (when === "before the call") abort.abort();
      const waits = Array.from(
        { length: when === "from many calls at once" ? 30 : 1 },
        () => track(wait(signal)),
      );
      abort.abort();
      await settle();
      for (const it of waits) {
        expect(it.settled).toBe(1);
        expect(it.value).toMatchObject({ ok: false, error: { type: stopped } });
      }
      const second = track(wait(new AbortController().signal));
      release();
      await clock.advance(100);
      expect(second.value).toMatchObject({ ok: true });
      if (stopped === "close-cancelled") expect(state()).toBe("closed");
      expect(added()).toBeGreaterThanOrEqual(removed());
    },
  );

  it("is let go of once the work has ended", async () => {
    const { wait, release, clock } = make();
    await clock.advance(50);
    const { abort, signal, added, removed } = countedSignal();
    const waits = [track(wait(signal)), track(wait(signal))];
    release();
    await clock.advance(100);
    expect(waits.map((it) => it.settled)).toEqual([1, 1]);
    expect(added() - removed()).toBe(0);
    abort.abort();
    await settle();
    expect(waits.map((it) => it.settled)).toEqual([1, 1]);
  });
});

describe("a scope that never answers", () => {
  it.each(["claim", "release"] as const)(
    "with its %s, holds up neither a cancelled caller nor close",
    async (method) => {
      for (const mode of ["drain", "cancel-pending"] as const) {
        const clock = new VirtualClock();
        const scope = new ScriptedScope();
        if (method === "claim") scope.onClaim = never;
        else scope.onRelease = never;
        const controller = createRateController({
          concurrency: 3,
          synchronization: scope,
          clock,
        });
        const run = controller.wrap(() => 1);
        const abort = new AbortController();
        const calls = [1, 2, 3].map(() =>
          track(run({}, { signal: abort.signal })),
        );
        await settle();
        abort.abort();
        await settle();
        expect(calls.map((it) => it.settled)).toEqual([1, 1, 1]);
        const closed = track(controller.close({ mode }));
        await clock.advance(60_000);
        expect(closed.settled, `close with ${mode}`).toBe(1);
        expect(controller.snapshot()).toMatchObject({
          state: "closed",
          inFlight: 0,
          queued: 0,
        });
        expect(clock.pendingTimers).toBe(0);
      }
    },
  );
});
