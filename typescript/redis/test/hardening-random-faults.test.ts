import {
  createDynamicGroupController,
  createGroupedRateController,
  createRateController,
  createThroughputController,
  type LimitfulResult,
} from "limitful";
import { describe, expect, it } from "vitest";
import { randomFrom } from "../../main/test/support/random.js";
import { settle, VirtualClock } from "../../main/test/support/virtual-clock.js";
import {
  createLooseRedisSynchronization,
  createRedisSynchronization,
} from "../src/index.js";
import { ms } from "./support/claims.js";
import { FakeRedis } from "./support/fake-redis.js";
import { type Fault, faultyConnection } from "./support/faulty-connection.js";

// One seed runs for every limit and mode. LIMITFUL_SEEDS raises that.
const SEEDS = Array.from(
  { length: Number(process.env["LIMITFUL_SEEDS"] ?? 4) },
  (_, index) => index + 1,
);

type Kind = "concurrency" | "grouped" | "dynamic" | "throughput";

const PROCESSES = 3;
const LIMIT = 4;
const GROUP_LIMIT = 3;
const PER = 2_000;
/** Longer than a stale time, a heartbeat, a window and the longest task. */
const GRACE = 8_000;

const FAULTS: readonly ((below: (n: number) => number) => Fault)[] = [
  () => "refuse",
  () => "hang",
  () => "drop-after",
  () => "silent-after",
  (below) => ({ slow: 20 + below(150) }),
  (below) => ({ slow: 201 + below(600) }),
  (below) => (below(3) === 0 ? "refuse" : "none"),
  (below) => (below(3) === 0 ? "drop-after" : "none"),
  (below) => (below(4) === 0 ? { slow: 250 } : "none"),
];

async function runSeed(kind: Kind, mode: "accurate" | "loose", seed: number) {
  const below = randomFrom(seed);
  const clock = new VirtualClock();
  const redis = new FakeRedis(clock);
  /** Running tasks by group. */
  const running = { a: 0, b: 0 };
  const starts: number[] = [];
  let submitted = 0;
  let settled = 0;
  const failures: unknown[] = [];

  const processes = Array.from({ length: PROCESSES }, () => {
    const connection = faultyConnection(redis, clock);
    const options = {
      adapter: connection,
      clock,
      heartbeatEvery: ms(1_000),
      staleAfter: ms(3_500),
      backendTimeout: ms(200),
    };
    const synchronization =
      mode === "accurate"
        ? createRedisSynchronization({ ...options, recheckEvery: ms(50) })
        : createLooseRedisSynchronization({
            ...options,
            resampleEvery: ms(1_000),
          });
    const scope = synchronization.scope("vendor");
    const task = (group: "a" | "b"): Promise<void> => {
      running[group]++;
      starts.push(clock.now());
      return new Promise((resolve) => {
        clock.setTimer(
          () => {
            running[group]--;
            resolve();
          },
          kind === "throughput" ? 1 : 20 + below(400),
        );
      });
    };
    const common = { clock, synchronization: scope };
    type Input = { group: "a" | "b" };
    const job = ({ group }: Input) => task(group);
    const create = (): {
      close: () => PromiseLike<unknown>;
      start: (input: Input) => PromiseLike<LimitfulResult<void, object>>;
    } => {
      if (kind === "concurrency") {
        const rate = createRateController({ ...common, concurrency: LIMIT });
        return { close: () => rate.close(), start: rate.wrap(job) };
      }
      if (kind === "grouped") {
        const grouped = createGroupedRateController({
          ...common,
          groups: {
            a: { concurrency: GROUP_LIMIT },
            b: { concurrency: GROUP_LIMIT },
          },
          groupBy: ({ group }: Input) => group,
          globalConcurrency: LIMIT,
        });
        return { close: () => grouped.close(), start: grouped.wrap(job) };
      }
      if (kind === "dynamic") {
        // Groups that are evicted and made again all the time.
        const groups = createDynamicGroupController({
          clock,
          groupBy: ({ group }: Input) => group,
          configureGroup: (group) => ({
            limit: GROUP_LIMIT,
            maxQueued: 1_000,
            synchronization: synchronization.scope(`vendor-${group}`),
          }),
          idleTimeToLive: ms(30),
          maxActiveGroups: 2,
        });
        return { close: () => groups.close(), start: groups.wrap(job) };
      }
      const throughput = createThroughputController({
        ...common,
        limit: LIMIT,
        per: ms(PER),
        strategy: { type: "sliding-window" },
      });
      return { close: () => throughput.close(), start: throughput.wrap(job) };
    };
    const controller = create();
    const call = () => {
      submitted++;
      const group = below(2) === 0 ? "a" : "b";
      void controller.start({ group }).then((result) => {
        settled++;
        if (!result.ok) failures.push(result.error);
      });
    };
    return { connection, synchronization, controller, call };
  });

  const someone = () => processes[below(PROCESSES)]!;
  const heal = () => {
    for (const { connection } of processes) connection.fault = () => "none";
  };
  const breakSomething = () => {
    if (below(6) === 0) redis.flushAll();
    const fault = FAULTS[below(FAULTS.length)]!;
    const victims = below(2) === 0 ? processes : [someone()];
    // Sometimes only one kind of command fails.
    const only =
      below(3) === 0
        ? ["heartbeat", "claim", "release", "hold", "rate"][below(5)]
        : undefined;
    for (const { connection } of victims) {
      connection.fault = ({ script }) =>
        only === undefined || only === script.name ? fault(below) : "none";
    }
  };

  /** The most that ran together, or started within one window. */
  const load = async (duration: number) => {
    const peak = { all: 0, group: 0, window: 0 };
    const from = starts.length;
    for (let passed = 0; passed < duration; passed += 10) {
      // Somewhat more than the limit lets through, or closing takes for ever.
      if (below(kind === "throughput" ? 40 : 3) === 0) someone().call();
      await clock.advance(10);
      peak.all = Math.max(peak.all, running.a + running.b);
      peak.group = Math.max(peak.group, running.a, running.b);
    }
    for (let index = from; index < starts.length; index++) {
      // A task may start a moment after Redis granted its claim.
      const edge = starts[index]! - PER + 5;
      let count = 0;
      for (let other = index; starts[other]! > edge; other--) count++;
      peak.window = Math.max(peak.window, count);
    }
    return { ...peak, started: starts.length - from };
  };

  for (let episode = 0; episode < 5; episode++) {
    breakSomething();
    await load(100 + below(4_000));
    if (below(3) === 0) breakSomething();
    await load(below(1_500));
    heal();
    await load(GRACE);
    const clean = await load(3 * PER);
    const at = `seed ${seed}, episode ${episode}`;
    if (kind === "throughput") {
      expect(clean.window, at).toBeLessThanOrEqual(LIMIT);
      // Nothing is stuck: the limit is still used.
      expect(clean.started, at).toBeGreaterThanOrEqual(LIMIT);
    } else {
      // Dynamic groups have no limit over all of them.
      if (kind !== "dynamic") {
        expect(clean.all, at).toBeLessThanOrEqual(LIMIT);
      }
      expect(clean.started, at).toBeGreaterThan(0);
      if (kind === "grouped" || kind === "dynamic") {
        expect(clean.group, at).toBeLessThanOrEqual(GROUP_LIMIT);
      }
    }
    for (const { synchronization } of processes) {
      expect(synchronization.snapshot().health, at).toBe("healthy");
    }
  }

  // Closes, sometimes while something is broken.
  if (seed % 2 === 0) breakSomething();
  let closed = 0;
  for (const { controller, synchronization } of processes) {
    for (let count = below(5); count > 0; count--) someone().call();
    void controller
      .close()
      .then(() => synchronization.close())
      .then(() => closed++);
  }
  // Queued calls still run first, at the share of a process that has lost Redis.
  for (let step = 0; step < 50; step++) {
    await clock.advance(20_000);
    if (closed === PROCESSES) break;
  }
  expect(closed, `seed ${seed}: closed`).toBe(PROCESSES);
  expect(settled, `seed ${seed}: settled`).toBe(submitted);
  expect(running, `seed ${seed}`).toEqual({ a: 0, b: 0 });
  // Only calls made after their controller closed may fail.
  for (const failure of failures) {
    expect(failure).toMatchObject({ type: "controller-closed" });
  }
  heal();
  await clock.advance(20_000);
  const calls = processes.map(({ connection }) => connection.calls);
  await clock.advance(20_000);
  expect(processes.map(({ connection }) => connection.calls)).toEqual(calls);
  expect(clock.pendingTimers, `seed ${seed}: timers`).toBe(0);
  await settle();
}

describe.each(["accurate", "loose"] as const)(
  "shared limits with %s synchronization and a Redis that fails",
  (mode) => {
    // SP-030, SP-032, RDS-013
    it.each(["concurrency", "grouped", "dynamic", "throughput"] as const)(
      "holds a %s limit again after every fault, and closes",
      async (kind) => {
        for (const seed of SEEDS) await runSeed(kind, mode, seed);
      },
      600_000,
    );
  },
);
