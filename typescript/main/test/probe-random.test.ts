import { expect, it } from "vitest";
import {
  createProbe,
  createProbeScheduler,
  type Duration,
  milliseconds,
  type ProbeContext,
  type ProbeEvent,
} from "../src/index.js";
import { settle, VirtualClock } from "./support/virtual-clock.js";
import { seedList } from "./support/hardening-seeds.js";

const randomFrom = (seed: number) => {
  let state = seed;
  return (below: number): number => {
    state = (state * 1_103_515_245 + 12_345) % 2_147_483_648;
    // The low bits of this generator repeat quickly.
    return Math.floor((state / 2_147_483_648) * below);
  };
};

const PROBES = 6;
const MAX_ATTEMPTS = 3;
/** For each probe, how many first attempts and how many repeated ones. */
type Overtakers = readonly { first: number; repeated: number }[];
/** What a manual refresh may end with. */
const ENDINGS = new Set(["ok", "retry-exhausted", "timed-out", "cancelled"]);

function setup(seed: number) {
  const random = randomFrom(seed);
  const clock = new VirtualClock(0);
  const cap = random(3) + 1;
  const scheduler = createProbeScheduler({
    clock,
    maxConcurrentRefreshes: cap,
  });
  const probes: ReturnType<typeof add>[] = [];
  const total = { running: 0, peak: 0, hung: 0, overtaken: 0 };
  const duration = (least: number, below: number): Duration =>
    milliseconds(least + random(below));

  function add(id: number) {
    const own = {
      calls: 0,
      running: 0,
      peak: 0,
      /** Its next read belongs to a refresh that had a place before. */
      retries: false,
      /** While it waits for a first attempt: the reads that others started since. */
      overtakenBy: undefined as Overtakers | undefined,
    };
    const read = ({ signal }: ProbeContext): Promise<number> => {
      own.calls++;
      total.peak = Math.max(total.peak, ++total.running);
      own.peak = Math.max(own.peak, ++own.running);
      own.overtakenBy = undefined;
      for (const { own: other } of probes) {
        const counts = other.overtakenBy?.[id];
        if (counts !== undefined) counts[own.retries ? "repeated" : "first"]++;
      }
      // A read that hangs ignores its signal.
      const hangs = random(8) === 0;
      if (hangs) total.hung++;
      const fails = random(4) === 0;
      return new Promise<number>((resolve, reject) => {
        const end = (): void => {
          timer.cancel();
          own.running--;
          total.running--;
          if (fails || signal.aborted) reject(new Error("down"));
          else resolve(own.calls);
        };
        const takes = hangs ? 500 + random(4_000) : 1 + random(150);
        const timer = clock.setTimer(end, takes);
        if (!hangs) signal.addEventListener("abort", end, { once: true });
      });
    };
    const every = duration(50, 600);
    const probe = createProbe(read, {
      every,
      scheduler,
      timeout: duration(50, 900),
      attemptTimeout: random(2) === 0 ? milliseconds(50) : undefined,
      attempts: random(MAX_ATTEMPTS) + 1,
      delay: duration(1, 60),
      maxEvery: random(2) === 0 ? milliseconds(4 * every) : undefined,
    });
    const waits: number[] = [];
    probe.subscribe((event: ProbeEvent<number>) => {
      // A stale value says nothing about the refresh that is going on.
      if (event.type !== "stale") {
        own.retries =
          event.type === "attempt-failed" && event.nextDelay !== undefined;
      }
      if (
        event.type === "refresh-failed" &&
        event.error.type === "timed-out" &&
        event.error.stage === "queue-wait"
      ) {
        waits.push(event.occurredAt);
      }
    });
    return { every, own, probe, waits };
  }
  for (let id = 0; id < PROBES; id++) probes.push(add(id));

  /** Looks at everything between two steps. */
  const check = (): void => {
    expect(total.running).toBeLessThanOrEqual(cap);
    for (const { own, probe } of probes) {
      const { isRefreshing } = probe.snapshot();
      // A probe whose last read still hangs is not in line yet.
      const waits = isRefreshing && own.running === 0 && !own.retries;
      if (!waits) own.overtakenBy = undefined;
      else {
        own.overtakenBy ??= probes.map(() => ({ first: 0, repeated: 0 }));
      }
      for (const { first, repeated } of own.overtakenBy ?? []) {
        total.overtaken += first;
        expect(first).toBeLessThanOrEqual(1);
        // Of the refresh that was going on, and of the one that was ahead in line.
        expect(repeated).toBeLessThanOrEqual(2 * (MAX_ATTEMPTS - 1));
      }
    }
  };
  return { cap, check, clock, probes, random, scheduler, total };
}

const seeds = seedList(16);

// PB-007, PB-018, INV-3
it.each(seeds)(
  "gives every probe its share while reads hang (seed %i)",
  async (seed) => {
    const { cap, check, clock, probes, random, scheduler, total } = setup(seed);
    const refreshed: Promise<
      Readonly<{ ok: boolean; error?: Readonly<{ type: string }> }>
    >[] = [];
    for (let step = 0; step < 800; step++) {
      if (random(8) === 0) {
        const asked = probes[random(PROBES)];
        if (asked !== undefined) refreshed.push(asked.probe.refresh());
      }
      await clock.advance(random(70));
      check();
    }
    const before = probes.map(({ own }) => own.calls);
    const closing = scheduler.close({
      mode: seed % 2 === 0 ? "drain" : "cancel-pending",
    });
    await clock.advance(20_000);
    await closing.orThrow();

    // In line, each of the others went ahead at most once, so nobody starved.
    // Further seeds have more hung reads, and fewer rounds for the unlucky.
    expect(Math.min(...before)).toBeGreaterThan(seed > 16 ? 3 : 5);
    expect(total.hung).toBeGreaterThan(5);
    expect(total.overtaken).toBeGreaterThan(0);
    expect(total.peak).toBe(cap);
    for (const { every, own, probe, waits } of probes) {
      expect(own.peak).toBe(1);
      expect(probe.snapshot()).toMatchObject({
        state: "closed",
        isRefreshing: false,
      });
      waits.slice(1).forEach((at, index) => {
        expect(at - (waits[index] ?? 0)).toBeGreaterThanOrEqual(every);
      });
    }

    expect(refreshed.length).toBeGreaterThan(40);
    const results: string[] = [];
    for (const promise of refreshed) {
      void promise.then((it) => results.push(it.error?.type ?? "ok"));
    }
    await settle();
    expect(results).toHaveLength(refreshed.length);
    for (const type of results) expect(ENDINGS).toContain(type);
    expect(total.running).toBe(0);
    expect(clock.pendingTimers).toBe(0);
  },
);
