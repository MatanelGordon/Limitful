// INV-12: every function a probe takes from its user, failing in every
// way or calling back into the library.
import { afterEach, beforeEach, describe, expect, it } from "vitest";
import {
  createProbe,
  createProbeScheduler,
  exponentialBackoffPolicy,
  milliseconds,
  type Probe,
  type ProbeEvent,
  type ProbeOptions,
  type ProbeScheduler,
} from "../src/index.js";
import {
  GARBAGE,
  track,
  type Tracked,
  watchProcess,
  throwBare,
} from "./support/hardening-faults.js";
import { settle, VirtualClock } from "./support/virtual-clock.js";

let watch: ReturnType<typeof watchProcess>;
beforeEach(() => {
  watch = watchProcess();
});
afterEach(async () => {
  expect((await watch.stop()).map(String), "would crash Node").toEqual([]);
});

const boom = (): never => {
  throw new Error("boom");
};

type World = {
  readonly scheduler: ProbeScheduler;
  readonly probes: Probe<unknown>[];
  readonly calls: Tracked<unknown>[];
  isArmed: boolean;
};

const REENTRIES: Readonly<Record<string, (world: World) => void>> = {
  "closes a probe": (world) => void world.probes[0]?.close(),
  "closes the scheduler with drain": (world) => void world.scheduler.close(),
  "closes the scheduler with cancel-pending": (world) =>
    void world.scheduler.close({ mode: "cancel-pending" }),
  "asks for a refresh": (world) => {
    if (world.calls.length < 20) {
      for (const probe of world.probes) {
        world.calls.push(track(probe.refresh()));
      }
    }
  },
  updates: (world) => {
    for (const probe of world.probes) {
      void probe.update({ every: milliseconds(900) });
    }
  },
  "reads the state": (world) => {
    for (const probe of world.probes) probe.snapshot();
  },
};

const RETURNS: Readonly<Record<string, () => unknown>> = {
  throws: boom,
  "throws what is no error": throwBare,
  rejects: () => Promise.reject(new Error("rejected")),
  ...Object.fromEntries(
    GARBAGE.map(({ name, value }) => [`returns ${name}`, () => value]),
  ),
};

const VOID_FAULTS: Readonly<Record<string, () => unknown>> = {
  throws: boom,
  "throws what is no error": throwBare,
  rejects: () => Promise.reject(new Error("rejected")),
};

type Name =
  | "read"
  | "classify"
  | "backoff"
  | "random"
  | "listener"
  | "onListenerError"
  | "abort listener";

const EVENTS: readonly ProbeEvent<unknown>["type"][] = [
  "initialized",
  "updated",
  "attempt-failed",
  "refresh-failed",
  "stale",
  "closed",
];

async function run(name: Name, fault: string, event?: string): Promise<void> {
  const note = `${name} ${fault}${event === undefined ? "" : ` on ${event}`}`;
  const clock = new VirtualClock();
  const scheduler = createProbeScheduler({ clock, maxConcurrentRefreshes: 1 });
  const world: World = { scheduler, probes: [], calls: [], isArmed: true };
  let isActing = false;
  let called = 0;
  const user =
    <Args extends unknown[]>(
      which: Name,
      real: (...args: Args) => unknown,
    ): ((...args: Args) => unknown) =>
    (...args) => {
      if (which !== name || !world.isArmed || isActing) return real(...args);
      called++;
      const reentry = REENTRIES[fault];
      if (reentry === undefined) {
        return { ...RETURNS, ...VOID_FAULTS }[fault]?.();
      }
      isActing = true;
      try {
        reentry(world);
        return real(...args);
      } finally {
        isActing = false;
      }
    };

  let reads = 0;
  let running = 0;
  let peak = 0;
  const open: (() => void)[] = [];
  // Of three reads one fails, one succeeds and one hangs for a turn.
  const onAbort = user("abort listener", () => {});
  const read = user("read", async ({ signal }: { signal: AbortSignal }) => {
    signal.addEventListener("abort", () => onAbort());
    const turn = reads++ % 3;
    peak = Math.max(peak, ++running);
    await new Promise<void>((resolve) => open.push(resolve));
    running--;
    if (turn === 0) throw new Error("down");
    return reads;
  }) as (context: { signal: AbortSignal }) => Promise<number>;

  const options = {
    every: milliseconds(1_000),
    freshFor: milliseconds(600),
    timeout: milliseconds(900),
    attemptTimeout: milliseconds(400),
    jitter: 0.5,
    maxEvery: milliseconds(2_000),
    historyCapacity: 2,
    scheduler,
    backoff: user(
      "backoff",
      exponentialBackoffPolicy({
        base: milliseconds(100),
        max: milliseconds(200),
        jitter: true,
      }),
    ),
    classify: user("classify", () => ({ type: "transient-failure" })),
    random: user("random", () => 0.5),
    onListenerError: user("onListenerError", () => {}),
  } as unknown as ProbeOptions;

  for (let i = 0; i < 2; i++) {
    const probe = createProbe(read, options) as Probe<unknown>;
    world.probes.push(probe);
    const listener = user("listener", () => {});
    probe.subscribe((it: ProbeEvent<unknown>) => {
      if (name === "onListenerError") boom();
      return it.type === event ? (listener() as undefined) : undefined;
    });
  }
  const refreshAll = () => {
    for (const probe of world.probes) {
      world.calls.push(track(probe.refresh()));
    }
  };

  const seen = new Set<string>();
  for (const probe of world.probes) {
    probe.subscribe((it) => void seen.add(it.type));
  }
  // Long enough for reads to fail, hang, time out and grow stale.
  for (let turn = 0; turn < 40; turn++) {
    await settle();
    if (turn % 3 === 0) refreshAll();
    if (turn % 4 !== 3) for (const resolve of open.splice(0)) resolve();
    await clock.advance(turn % 5 === 0 ? 1_000 : 150);
  }

  const drive = async (until: () => boolean): Promise<void> => {
    for (let turn = 0; turn < 80; turn++) {
      await settle();
      if (until()) return;
      for (const resolve of open.splice(0)) resolve();
      await clock.advance(250);
    }
  };
  const isSettled = () => world.calls.every((it) => it.settled > 0);
  // Only closing emits `closed`.
  world.isArmed = event === "closed";
  await drive(isSettled);
  expect(
    world.calls.map((it) => it.settled),
    `${note}: every refresh settles once`,
  ).toEqual(world.calls.map(() => 1));
  for (const { rejection } of world.calls) {
    expect(rejection, `${note}: a refresh rejected`).toBeUndefined();
  }
  expect(peak, `${note}: limit of reads exceeded`).toBeLessThanOrEqual(1);

  // A probe that is still open still reads.
  for (const probe of world.probes) {
    if (probe.snapshot().state !== "running") continue;
    for (let tries = 0; tries < 3; tries++) {
      const refreshed = track(probe.refresh());
      await drive(() => refreshed.settled > 0);
      if ((refreshed.value as { ok: boolean }).ok) break;
      expect(tries, `${note}: the probe is stuck`).toBeLessThan(2);
    }
  }

  const closed = track(scheduler.close({ mode: "cancel-pending" }));
  await drive(() => closed.settled > 0);
  expect(closed.settled, `${note}: close() did not resolve`).toBe(1);
  for (const probe of world.probes) {
    expect(probe.snapshot().state, note).toBe("closed");
  }
  await clock.advance(60_000);
  expect(clock.pendingTimers, `${note}: a timer is left`).toBe(0);
  expect(called, `${note}: the fault was never called`).toBeGreaterThan(0);
  if (event !== undefined && fault === "throws") {
    expect([...seen], `${note}: never emitted`).toContain(event);
  }
}

describe.each(["read", "classify", "backoff", "random"] as const)(
  "%s",
  (name) => {
    const faults = [...Object.keys(RETURNS), ...Object.keys(REENTRIES)];
    it.each(faults)("that %s", async (fault) => {
      await run(name, fault);
    });
  },
);

describe.each(EVENTS)("a listener for %s", (event) => {
  it.each([...Object.keys(VOID_FAULTS), ...Object.keys(REENTRIES)])(
    "that %s",
    async (fault) => {
      await run("listener", fault, event);
    },
  );
});

describe("an abort listener of a read", () => {
  it.each(Object.keys(REENTRIES))("that %s", async (fault) => {
    await run("abort listener", fault);
  });
});

describe("onListenerError", () => {
  it.each([...Object.keys(VOID_FAULTS), ...Object.keys(REENTRIES)])(
    "that %s",
    async (fault) => {
      await run("onListenerError", fault);
    },
  );
});
