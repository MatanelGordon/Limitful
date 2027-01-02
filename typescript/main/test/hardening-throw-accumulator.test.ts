// INV-12: every function an accumulator takes from its user, failing in
// every way or calling back into the library.
import { afterEach, beforeEach, describe, expect, it } from "vitest";
import {
  type AccumulatorEvent,
  createRateController,
  milliseconds,
} from "../src/index.js";
import {
  AccumulatorHarness,
  type Entry,
  type Failure,
  type Options,
} from "./support/hardening-accumulator.js";
import {
  GARBAGE,
  watchProcess,
  throwBare,
  brokenThenable,
} from "./support/hardening-faults.js";

let watch: ReturnType<typeof watchProcess>;
beforeEach(() => {
  watch = watchProcess();
});
afterEach(async () => {
  expect((await watch.stop()).map(String), "would crash Node").toEqual([]);
});

/** A row whose fault never happens tests nothing. */
const expectCalled = (called: number, fault: string): void => {
  expect(called, `${fault}: the fault was never called`).toBeGreaterThan(0);
};

const boom = (): never => {
  throw new Error("boom");
};

type Reentry = (harness: AccumulatorHarness) => void;

const REENTRIES: Readonly<Record<string, Reentry>> = {
  "closes with drain": (harness) => void harness.accumulator.close(),
  "closes with cancel-pending": (harness) =>
    void harness.accumulator.close({ mode: "cancel-pending" }),
  "submits another item": (harness) => {
    if (harness.calls.length < 30) harness.submit(200 + harness.calls.length);
  },
  flushes: (harness) => {
    if (harness.flushes.length < 20) harness.flush();
  },
  "aborts the shared signal": (harness) => harness.signal.abort(),
};

/** A box, because a user function may run before the harness exists. */
type Box = {
  harness: AccumulatorHarness;
  isArmed: boolean;
  called: number;
};
const box = (): Box => ({ isArmed: true, called: 0 }) as Box;

/** Aborts the shared signal while batches run, so that compensation has work. */
async function abortMidway(harness: AccumulatorHarness): Promise<void> {
  await harness.clock.advance(150);
  harness.signal.abort();
}

const EVENTS: readonly AccumulatorEvent["type"][] = [
  "item-queued",
  "item-rejected",
  "item-finished",
  "batch-started",
  "batch-finished",
  "compensation-failed",
  "accumulator-state-changed",
];

const LISTENER_FAULTS: Readonly<
  Record<string, (harness: AccumulatorHarness) => unknown>
> = {
  throws: boom,
  "throws what is no error": throwBare,
  rejects: () => Promise.reject(new Error("rejected")),
  ...REENTRIES,
};

const CONTROLLED = [
  ["on its own", (): Partial<Options> => ({})],
  [
    "behind a controller",
    (): Partial<Options> => ({
      controller: createRateController({ concurrency: 1 }),
    }),
  ],
] as const;

describe.each(CONTROLLED)("an accumulator %s", (_, controlled) => {
  it.each(Object.keys(LISTENER_FAULTS))(
    "a listener that %s, on each type of event",
    async (fault) => {
      for (const type of EVENTS) {
        const harness = new AccumulatorHarness({
          ...controlled(),
          compensate: boom,
        });
        let called = 0;
        harness.accumulator.subscribe((event: AccumulatorEvent) => {
          if (event.type !== type) return undefined;
          called++;
          return LISTENER_FAULTS[fault]?.(harness) as undefined;
        });
        harness.submitAll();
        // More than can wait, so that some are refused.
        for (const id of [15, 16]) harness.submit(id);
        await abortMidway(harness);
        await harness.verify(`${fault} on ${type}`);
        expectCalled(called, `${fault} on ${type}`);
      }
    },
  );

  const batchFaults: Readonly<
    Record<string, (harness: AccumulatorHarness) => unknown>
  > = {
    throws: boom,
    "throws what is no error": throwBare,
    rejects: () => Promise.reject(new Error("rejected")),
    "returns a thenable that throws": brokenThenable,
    ...Object.fromEntries(
      GARBAGE.filter((it) => it.value !== undefined && it.value !== null).map(
        ({ name, value }) => [`returns ${name}`, () => value],
      ),
    ),
    "returns no results": () => [],
    "returns nonsense results": () => [1, 2, 3],
    // An async `map` without `Promise.all`.
    "returns promises that reject": () => [
      Promise.reject(new Error("first")),
      Promise.reject(new Error("second")),
    ],
    "returns results without values": () => [{ ok: true }],
    "returns too many results": () =>
      Array.from({ length: 9 }, () => ({ ok: true, value: 1 })),
    "returns a sparse array": () => {
      const sparse: unknown[] = [];
      sparse.length = 3;
      return sparse;
    },
  };

  it.each(Object.keys(batchFaults))("a batch that %s", async (fault) => {
    const state = box();
    let called = 0;
    state.harness = new AccumulatorHarness(controlled(), () => {
      if (!state.isArmed) return undefined;
      called++;
      return batchFaults[fault]?.(state.harness);
    });
    state.harness.submitAll();
    await state.harness.drive();
    state.isArmed = false;
    await state.harness.verify(`batch ${fault}`);
    expectCalled(called, fault);
  });

  it.each(Object.keys(REENTRIES))("a batch that %s", async (fault) => {
    let called = 0;
    const harness: AccumulatorHarness = new AccumulatorHarness(
      controlled(),
      () => {
        called++;
        REENTRIES[fault]?.(harness);
      },
    );
    harness.submitAll();
    await harness.verify(`batch ${fault}`);
    expectCalled(called, fault);
  });

  it.each(Object.keys(REENTRIES))(
    "an abort listener of a batch that %s",
    async (fault) => {
      let isArmed = true;
      let heard = 0;
      const harness: AccumulatorHarness = new AccumulatorHarness({
        ...controlled(),
        batchExecutionTimeout: milliseconds(1_000),
      });
      harness.onBatchSignal = (signal) =>
        signal.addEventListener("abort", () => {
          if (!isArmed) return;
          heard++;
          REENTRIES[fault]?.(harness);
        });
      harness.submitAll();
      await harness.clock.advance(5_000);
      isArmed = false;
      expect(heard).toBeGreaterThan(0);
      await harness.verify(`abort listener ${fault}`);
    },
  );

  /** A function of the user that misbehaves on every other call. */
  function faulty<Args extends unknown[]>(
    state: Box,
    fault: string,
    faults: Readonly<Record<string, () => unknown>>,
    real: (...args: Args) => unknown,
  ): (...args: Args) => unknown {
    let calls = 0;
    let isActing = false;
    return (...args) => {
      if (!state.isArmed || isActing || calls++ % 2 === 1) return real(...args);
      state.called++;
      const reentry = REENTRIES[fault];
      if (reentry === undefined) return faults[fault]?.();
      isActing = true;
      try {
        reentry(state.harness);
        return real(...args);
      } finally {
        isActing = false;
      }
    };
  }

  const functionFaults: Readonly<Record<string, () => unknown>> = {
    throws: boom,
    "throws what is no error": throwBare,
    rejects: () => Promise.reject(new Error("rejected")),
    ...Object.fromEntries(
      GARBAGE.map(({ name, value }) => [`returns ${name}`, () => value]),
    ),
  };
  const ALL = [...Object.keys(functionFaults), ...Object.keys(REENTRIES)];

  it.each(ALL)("a weight function that %s", async (fault) => {
    const state = box();
    const weight = faulty(state, fault, functionFaults, () => 1);
    state.harness = new AccumulatorHarness({
      ...controlled(),
      weight: weight as (input: Entry) => number,
      maxBatchWeight: 3,
    });
    state.harness.submitAll();
    await abortMidway(state.harness);
    await state.harness.drive();
    state.isArmed = false;
    await state.harness.verify(`weight ${fault}`);
    expectCalled(state.called, fault);
  });

  describe.each(["inputKey", "outputKey", "errorKey"] as const)(
    "keyed correlation, %s",
    (name) => {
      it.each(ALL)("that %s", async (fault) => {
        const state = box();
        const keys = {
          inputKey: ({ id }: Entry) => String(id),
          outputKey: (id: number) => String(id),
          errorKey: ({ id }: Failure) => String(id),
        };
        state.harness = new AccumulatorHarness({
          ...controlled(),
          correlation: {
            type: "keyed",
            ...keys,
            [name]: faulty(state, fault, functionFaults, keys[name] as never),
          },
        });
        state.harness.submitAll();
        await state.harness.drive();
        state.isArmed = false;
        await state.harness.verify(`${name} ${fault}`);
        expectCalled(state.called, fault);
      });
    },
  );

  const compensations: Readonly<
    Record<string, (harness: AccumulatorHarness) => unknown>
  > = {
    throws: boom,
    "throws what is no error": throwBare,
    rejects: () => Promise.reject(new Error("rejected")),
    "returns a thenable that throws": brokenThenable,
    ...REENTRIES,
  };

  it.each(Object.keys(compensations))(
    "a compensation that %s",
    async (fault) => {
      let ran = 0;
      const harness: AccumulatorHarness = new AccumulatorHarness({
        ...controlled(),
        compensate: (() => {
          ran++;
          return compensations[fault]?.(harness);
        }) as never,
      });
      harness.submitAll();
      await abortMidway(harness);
      await harness.verify(`compensation ${fault}`);
      expect(ran).toBeGreaterThan(0);
    },
  );

  it.each([
    ["throws", boom],
    ["rejects", () => Promise.reject(new Error("hook"))],
  ])("an onListenerError that %s", async (how, hook) => {
    let called = 0;
    const harness = new AccumulatorHarness({
      ...controlled(),
      onListenerError: () => {
        called++;
        return hook();
      },
    });
    harness.accumulator.subscribe(boom);
    harness.submitAll();
    await harness.verify(`onListenerError ${how}`);
    expectCalled(called, how);
  });

  it.each([
    ["throws", boom],
    ["rejects", () => Promise.reject(new Error("warning"))],
  ])("an onWarning that %s", async (how, hook) => {
    let harness: AccumulatorHarness;
    let called = 0;
    try {
      harness = new AccumulatorHarness({
        ...controlled(),
        onWarning: () => {
          called++;
          return hook();
        },
        overflow: { type: "wait", maxWaiting: "unbounded" },
        accumulationInterval: milliseconds(100),
      });
    } catch (error) {
      expect([how, error]).toEqual(["throws", new Error("boom")]);
      expectCalled(called, how);
      return;
    }
    harness.submitAll();
    await harness.verify(`onWarning ${how}`);
    expectCalled(called, how);
  });
});

describe("a controller of the user's own making", () => {
  type Task = (input: object, context: object) => Promise<unknown>;
  type Wrapped = (input: object, options: { signal: AbortSignal }) => unknown;

  const controllers: Readonly<
    Record<string, (task: Task, harness: () => AccumulatorHarness) => Wrapped>
  > = {
    "throws when called": () => boom,
    "rejects without running": () => () =>
      Promise.reject(new Error("rejected")),
    ...Object.fromEntries(
      GARBAGE.map(({ name, value }) => [
        `resolves ${name} without running`,
        () => () => Promise.resolve(value),
      ]),
    ),
    "claims success without running": () => () =>
      Promise.resolve({ ok: true, value: 1 }),
    refuses: () => () =>
      Promise.resolve({ ok: false, error: { type: "queue-full" } }),
    "runs the task twice": (task) => (input, context) => {
      void task(input, context).catch(() => {});
      return task(input, context).then(() => ({ ok: true, value: 1 }));
    },
    "answers before the task ends": (task) => (input, context) => {
      void task(input, context).catch(() => {});
      return Promise.resolve({ ok: false, error: { type: "gave-up" } });
    },
    "runs the task after it has answered": (task) => (input, context) => {
      queueMicrotask(() => void task(input, context).catch(() => {}));
      return Promise.reject(new Error("rejected"));
    },
    "runs the task later": (task) => (input, context) =>
      Promise.resolve()
        .then(() => task(input, context))
        .then(() => ({ ok: true, value: 1 })),
    "closes the accumulator first": (task, harness) => (input, context) => {
      void harness().accumulator.close({ mode: "cancel-pending" });
      return task(input, context).then(() => ({ ok: true, value: 1 }));
    },
  };

  it.each(Object.entries(controllers))("one that %s", async (fault, make) => {
    let called = 0;
    const harness: AccumulatorHarness = new AccumulatorHarness({
      controller: {
        wrap: ((task: Task) => {
          const wrapped = make(task, () => harness);
          return (...args: Parameters<Wrapped>) => {
            called++;
            return wrapped(...args);
          };
        }) as never,
      },
    });
    harness.submitAll();
    await harness.drive();
    // A task that the controller no longer answers for may still hold a slot.
    await harness.drive(() => harness.running === 0);
    await harness.clock.advance(5_000);
    harness.checkCalls(`controller ${fault}`);
    const snapshot = harness.accumulator.snapshot();
    expect([snapshot.queued, snapshot.inFlightBatches]).toEqual([0, 0]);
    expect(harness.peak).toBeLessThanOrEqual(2);
    await harness.close(`controller ${fault}`);
    expectCalled(called, fault);
  });

  it("one whose wrap is async and rejects", async () => {
    let called = 0;
    const wrap = () => {
      called++;
      return Promise.reject(new Error("wrap"));
    };
    const harness = new AccumulatorHarness({
      controller: { wrap: wrap as never },
    });
    harness.submitAll();
    await harness.drive();
    harness.checkCalls("controller with an async wrap");
    await harness.close("controller with an async wrap");
    expectCalled(called, "async wrap");
  });
});
