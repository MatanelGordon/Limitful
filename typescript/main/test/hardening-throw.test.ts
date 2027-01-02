// INV-12: every function and listener a controller takes from its user,
// failing in every way or calling back into the library. No call is lost or
// settles twice, no limit is exceeded, capacity comes back and close resolves.
import { afterEach, beforeEach, describe, expect, it } from "vitest";
import type { CallOptions } from "../src/index.js";
import {
  GARBAGE,
  track,
  watchProcess,
  throwBare,
  brokenThenable,
} from "./support/hardening-faults.js";
import {
  type AnyCall,
  type AnyEvent,
  type Extra,
  Harness,
  type Input,
  input,
  type Kind,
  KINDS,
} from "./support/hardening-controllers.js";
import { settle } from "./support/virtual-clock.js";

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

/** What a function of the user can do to the library that called it. */
const REENTRIES = {
  "closes with drain": ({ harness }: Reentry) =>
    void harness.controller.close(),
  "closes with cancel-pending": ({ harness }: Reentry) =>
    void harness.controller.close({ mode: "cancel-pending" }),
  "submits another call": ({ harness, run }: Reentry) => {
    if (harness.calls.length < 16) {
      harness.call(run, 200 + harness.calls.length);
    }
  },
  "submits with the shared signal": ({ harness, run }: Reentry) => {
    if (harness.calls.length < 16) {
      harness.call(run, 200 + harness.calls.length, {
        signal: harness.signal.signal,
      });
    }
  },
  "aborts the shared signal": ({ harness }: Reentry) => harness.signal.abort(),
  "aborts its own call": ({ aborts, jobId }: Reentry) =>
    aborts.get(jobId ?? "")?.abort(),
  "reads the state": ({ harness }: Reentry) => {
    harness.controller.snapshot();
  },
} as const;

type Reentry = Readonly<{
  harness: Harness;
  run: AnyCall;
  aborts: Map<string, AbortController>;
  jobId?: string | undefined;
}>;

/** A call with an id of its own, and a signal that a listener can abort. */
function ownCall(
  harness: Harness,
  run: AnyCall,
  aborts: Map<string, AbortController>,
  value: Input,
  options: CallOptions = {},
): void {
  const id = `call-${value.id}`;
  const abort = new AbortController();
  aborts.set(id, abort);
  harness.calls.push(
    track(run(value, { id, signal: abort.signal, ...options })),
  );
}

/**
 * Submits calls of every sort: ones that start, wait, fail, are refused, share
 * a signal, and belong to no group or one too many.
 */
function scenario(
  harness: Harness,
  run: AnyCall,
  aborts: Map<string, AbortController>,
): void {
  for (let id = 1; id <= 8; id++) {
    const isShared = id === 3 || id === 4 || id === 7;
    ownCall(
      harness,
      run,
      aborts,
      input(id),
      isShared ? { signal: harness.signal.signal } : {},
    );
  }
  ownCall(harness, run, aborts, { id: 9, tenant: "c" as "a" });
  ownCall(harness, run, aborts, input(10), { signal: AbortSignal.abort() });
}

/** Everything a scenario ends with, for the event types it reaches. */
async function finish(harness: Harness, run: AnyCall, note: string) {
  await harness.drive();
  if (harness.controller.update !== undefined) {
    await harness.controller.update({
      limit: 2,
      per: 1_000,
      strategy: { type: "sliding-window" },
      maxQueued: 5,
    } as never);
  }
  await harness.verify(run, note);
}

const dryRuns = new Map<string, Promise<readonly string[]>>();

/** The types of event that a kind of controller emits in the scenario. */
function eventTypes(kind: Kind): Promise<readonly string[]> {
  let types = dryRuns.get(kind.name);
  if (types === undefined) {
    types = (async () => {
      const harness = new Harness(kind);
      const run = harness.controller.wrap(harness.tasks.run);
      scenario(harness, run, new Map());
      await finish(harness, run, `${kind.name}, no fault`);
      return [...new Set(harness.events.map((it) => it.type))];
    })();
    dryRuns.set(kind.name, types);
  }
  return types;
}

const LISTENER_FAULTS: Readonly<Record<string, (reentry: Reentry) => unknown>> =
  {
    throws: boom,
    "throws what is no error": throwBare,
    rejects: () => Promise.reject(new Error("rejected")),
    ...REENTRIES,
  };

describe.each(KINDS)("$name", (kind) => {
  it.each(Object.keys(LISTENER_FAULTS))(
    "a listener that %s, on each type of event",
    async (fault) => {
      const types = await eventTypes(kind);
      expect(types).toContain("job-finished");
      for (const type of types) {
        const harness = new Harness(kind);
        const run = harness.controller.wrap(harness.tasks.run);
        const aborts = new Map<string, AbortController>();
        const reported: unknown[] = [];
        harness.controller.subscribe((event: AnyEvent) => {
          if (event.type !== type) return undefined;
          reported.push(event);
          return LISTENER_FAULTS[fault]?.({
            harness,
            run,
            aborts,
            jobId: event.jobId,
          }) as undefined;
        });
        scenario(harness, run, aborts);
        await finish(harness, run, `${kind.name}: ${fault} on ${type}`);
        expect(reported.length, `${type} was not emitted`).toBeGreaterThan(0);
      }
    },
  );

  const taskFaults: Readonly<
    Record<string, (reentry: Reentry, value: Input) => unknown>
  > = {
    "throws at once": boom,
    "throws what is no error": throwBare,
    rejects: () => Promise.reject(new Error("rejected")),
    "returns a thenable that throws": brokenThenable,
    ...Object.fromEntries(
      Object.entries(REENTRIES).map(([name, act]) => [
        name,
        (reentry: Reentry, value: Input) => {
          act(reentry);
          return reentry.harness.tasks.run(value);
        },
      ]),
    ),
  };

  it.each(Object.keys(taskFaults))("a task that %s", async (fault) => {
    const harness = new Harness(kind);
    const aborts = new Map<string, AbortController>();
    let isArmed = true;
    let called = 0;
    const run: AnyCall = harness.controller.wrap((value, { jobId }) => {
      if (!isArmed || value.id % 2 === 0) return harness.tasks.run(value);
      called++;
      return taskFaults[fault]?.({ harness, run, aborts, jobId }, value);
    });
    scenario(harness, run, aborts);
    await harness.drive();
    isArmed = false;
    expectCalled(called, fault);
    await harness.verify(run, `${kind.name}: task ${fault}`);
  });

  // The listener runs while the library aborts the task.
  it.each(Object.keys(REENTRIES))(
    "an abort listener of a task that %s",
    async (fault) => {
      const harness = new Harness(kind);
      const aborts = new Map<string, AbortController>();
      let isArmed = true;
      let heard = 0;
      const run: AnyCall = harness.controller.wrap((value, context) => {
        context.signal.addEventListener("abort", () => {
          if (!isArmed) return;
          heard++;
          const act = REENTRIES[fault as keyof typeof REENTRIES];
          act({ harness, run, aborts, jobId: context.jobId });
        });
        return harness.tasks.run(value);
      });
      scenario(harness, run, aborts);
      await settle();
      for (const abort of aborts.values()) abort.abort();
      await harness.drive();
      isArmed = false;
      expect(heard).toBeGreaterThan(0);
      await harness.verify(run, `${kind.name}: abort listener ${fault}`);
    },
  );

  it.each(GARBAGE)("a wrapResult task that returns $name", async (garbage) => {
    const harness = new Harness(kind);
    let isArmed = true;
    let called = 0;
    const run = harness.controller.wrapResult(async (value) => {
      const done = await harness.tasks.run(value).catch(() => "failed");
      if (!isArmed) return { ok: true, value: done };
      called++;
      return garbage.value;
    });
    scenario(harness, run, new Map());
    await harness.drive();
    isArmed = false;
    expectCalled(called, garbage.name);
    await harness.verify(run, `${kind.name}: wrapResult ${garbage.name}`);
  });

  const selectorFaults: Readonly<
    Record<string, (reentry: Reentry) => unknown>
  > = {
    throws: boom,
    "throws what is no error": throwBare,
    rejects: () => Promise.reject(new Error("rejected")),
    ...Object.fromEntries(
      GARBAGE.map(({ name, value }) => [`returns ${name}`, () => value]),
    ),
    ...REENTRIES,
  };

  /** A selector that misbehaves on every second input until disarmed. */
  function selector(
    harness: Harness,
    fault: string,
    select: (value: Input) => string,
  ) {
    const state = {
      isArmed: true,
      run: undefined as AnyCall | undefined,
      called: 0,
    };
    let isActing = false;
    return {
      state,
      select: (value: Input): unknown => {
        if (!state.isArmed || value.id % 2 === 0 || isActing) {
          return select(value);
        }
        isActing = true;
        state.called++;
        try {
          const returned = selectorFaults[fault]?.({
            harness,
            run: state.run as AnyCall,
            aborts: new Map(),
          });
          return fault in REENTRIES ? select(value) : returned;
        } finally {
          isActing = false;
        }
      },
    };
  }

  describe.each(["deduplicateBy", "shareJobBy"] as const)("%s", (option) => {
    it.each(Object.keys(selectorFaults))("that %s", async (fault) => {
      const harness = new Harness(kind);
      const key = selector(harness, fault, ({ id }) => `key-${id % 4}`);
      const run = harness.controller.wrap(harness.tasks.run, {
        [option]: key.select,
      });
      key.state.run = run;
      scenario(harness, run, new Map());
      await harness.drive();
      key.state.isArmed = false;
      expectCalled(key.state.called, fault);
      // A shared job does not get an event for each caller that leaves it.
      await harness.verify(run, `${kind.name}: ${option} ${fault}`);
    });

    it.each(Object.keys(selectorFaults))(
      "that %s, while a map waits for room",
      async (fault) => {
        const harness = new Harness(kind);
        const key = selector(harness, fault, ({ id }) => `key-${id}`);
        const run = harness.controller.wrap(harness.tasks.run, {
          [option]: key.select,
        });
        key.state.run = run;
        const inputs = Array.from({ length: 40 }, (_, at) => input(at + 1));
        harness.calls.push(
          ...run.map(inputs, { signal: harness.signal.signal }).map(track),
        );
        await harness.drive();
        key.state.isArmed = false;
        expectCalled(key.state.called, fault);
        await harness.drive();
        harness.checkCalls(`${kind.name}: map, ${option} ${fault}`);
        harness.checkLimits(`${kind.name}: map, ${option} ${fault}`);
        await harness.close(`${kind.name}: map, ${option} ${fault}`);
      },
    );
  });

  describe.runIf(kind.hasGroupBy)("groupBy", () => {
    it.each(Object.keys(selectorFaults))("that %s", async (fault) => {
      const harness = new Harness(kind, {
        groupBy: (value) => group.select(value),
      });
      const group = selector(harness, fault, ({ tenant }) => tenant);
      const run = harness.controller.wrap(harness.tasks.run);
      group.state.run = run;
      scenario(harness, run, new Map());
      await harness.drive();
      group.state.isArmed = false;
      expectCalled(group.state.called, fault);
      await harness.verify(run, `${kind.name}: groupBy ${fault}`);
    });

    it.each(Object.keys(selectorFaults))(
      "that %s, while a map waits for room",
      async (fault) => {
        const harness = new Harness(kind, {
          groupBy: (value) => group.select(value),
        });
        const group = selector(harness, fault, ({ tenant }) => tenant);
        const run = harness.controller.wrap(harness.tasks.run);
        group.state.run = run;
        // Reported, not fixed: a selector that closes or aborts inside a map
        // gets the item it was asked about counted twice. Its call settles once.
        harness.mayEndTwice = /^(closes|aborts)/.test(fault);
        const inputs = Array.from({ length: 40 }, (_, at) => input(at + 1));
        harness.calls.push(
          ...run.map(inputs, { signal: harness.signal.signal }).map(track),
        );
        await harness.drive();
        group.state.isArmed = false;
        expectCalled(group.state.called, fault);
        await harness.drive();
        harness.checkCalls(`${kind.name}: map, groupBy ${fault}`);
        harness.checkLimits(`${kind.name}: map, groupBy ${fault}`);
        await harness.close(`${kind.name}: map, groupBy ${fault}`);
      },
    );
  });

  // The first items go through, so the fault comes while earlier ones run.
  it.each(kind.hasGroupBy ? ["deduplicateBy", "groupBy"] : ["deduplicateBy"])(
    "a %s that gives something unprintable halfway through a map loses no item",
    async (which) => {
      const isGroupBy = which === "groupBy";
      let called = 0;
      const harness = new Harness(
        kind,
        isGroupBy
          ? {
              groupBy: ({ id, tenant }) => {
                if (id <= 20) return tenant;
                called++;
                return Object.create(null);
              },
            }
          : {},
      );
      const run = harness.controller.wrap(
        harness.tasks.run,
        isGroupBy
          ? {}
          : {
              deduplicateBy: ({ id }: Input) => {
                if (id <= 20) return `key-${id}`;
                called++;
                return throwBare();
              },
            },
      );
      const inputs = Array.from({ length: 40 }, (_, at) => input(at + 1));
      harness.calls.push(...run.map(inputs).map(track));
      await harness.drive();
      expectCalled(called, which);
      harness.checkCalls(`${kind.name}: ${which} halfway`);
      await harness.close(`${kind.name}: ${which} halfway`);
    },
  );

  describe.runIf(kind.name.startsWith("dynamic"))("configureGroup", () => {
    const faults: typeof selectorFaults = {
      ...selectorFaults,
      "returns a limit of -1": () => ({ limit: -1, maxQueued: 5 }),
      "returns no maxQueued": () => ({ limit: 1 }),
      "returns a clock without methods": () => ({
        limit: 1,
        maxQueued: 5,
        clock: {},
      }),
      "submits a call of another group": ({ harness, run }) => {
        if (harness.calls.length < 16) {
          harness.call(run, 200 + harness.calls.length * 2);
        }
      },
    };

    it.each(Object.keys(faults))("that %s", async (fault) => {
      const state = { isArmed: true, run: undefined as AnyCall | undefined };
      let isActing = false;
      let called = 0;
      const harness: Harness = new Harness(kind, {
        configure: (make) => (key) => {
          if (!state.isArmed || isActing) return make(key);
          isActing = true;
          called++;
          try {
            const returned = faults[fault]?.({
              harness,
              run: state.run as AnyCall,
              aborts: new Map(),
            });
            const isReentry = fault in REENTRIES || fault.startsWith("submits");
            return isReentry ? make(key) : returned;
          } finally {
            isActing = false;
          }
        },
      });
      const run = harness.controller.wrap(harness.tasks.run);
      state.run = run;
      scenario(harness, run, new Map());
      await harness.drive();
      state.isArmed = false;
      expectCalled(called, fault);
      await harness.verify(run, `${kind.name}: configureGroup ${fault}`);
    });
  });

  it.each([
    ["throws", boom],
    ["rejects", () => Promise.reject(new Error("hook"))],
    ["returns a thenable that rejects", () => Promise.reject(Symbol("x"))],
  ])("an onListenerError that %s", async (_, hook) => {
    let called = 0;
    const onListenerError = () => {
      called++;
      return hook();
    };
    const harness = new Harness(kind, { options: { onListenerError } });
    const run = harness.controller.wrap(harness.tasks.run);
    harness.controller.subscribe(boom);
    scenario(harness, run, new Map());
    await finish(harness, run, `${kind.name}: onListenerError`);
    expectCalled(called, "onListenerError");
  });

  it.each([
    ["rejects", () => Promise.reject(new Error("warning"))],
    [
      "throws",
      () => {
        throw new Error("warning");
      },
    ],
  ])("an onWarning that %s", async (how, hook) => {
    let called = 0;
    const overflow = { type: "wait", maxWaiting: "unbounded" };
    const group = { concurrency: 1, maxQueued: 5, overflow };
    const extra: Extra = {
      options: {
        onWarning: () => {
          called++;
          return hook();
        },
        overflow,
        // A grouped controller reads the overflow of each group.
        ...(kind.name.endsWith("grouped")
          ? { groups: { a: group, b: group } }
          : {}),
      },
      configure: (make) => (key) => ({
        ...make(key),
        overflow: { type: "wait", maxWaiting: "unbounded" },
      }),
    };
    let harness: Harness;
    try {
      harness = new Harness(kind, extra);
    } catch (error) {
      // A creation that warns tells its caller, and leaves nothing running.
      expect([how, error]).toEqual(["throws", new Error("warning")]);
      expectCalled(called, how);
      return;
    }
    const run = harness.controller.wrap(harness.tasks.run);
    scenario(harness, run, new Map());
    await settle();
    await finish(harness, run, `${kind.name}: onWarning ${how}`);
    expectCalled(called, how);
  });
});
