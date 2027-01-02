import {
  createRateController,
  createThroughputController,
  type SynchronizationEvent,
} from "limitful";
import { beforeEach, describe, expect, it } from "vitest";
import { randomFrom } from "../../main/test/support/random.js";
import { VirtualClock } from "../../main/test/support/virtual-clock.js";
import {
  createLooseRedisSynchronization,
  createRedisSynchronization,
} from "../src/index.js";
import {
  ask,
  concurrency,
  ms,
  slidingRule,
  takeAll,
  throughput,
} from "./support/claims.js";
import { FakeRedis } from "./support/fake-redis.js";
import { steppedClock } from "./support/stepped-clock.js";

const SEEDS = Array.from(
  { length: Number(process.env["LIMITFUL_SEEDS"] ?? 4) },
  (_, index) => index + 1,
);

const HOUR = 3_600_000;

/** Somebody sets a clock. Returns how far back it went. */
const setClock = (
  local: ReturnType<typeof steppedClock>,
  below: (n: number) => number,
): number => {
  const size = [1, 600, 50_000, HOUR][below(4)]!;
  const isBack = below(2) === 0;
  local.step(isBack ? -size : size);
  return isBack ? size : 0;
};

let clock: VirtualClock;
let redis: FakeRedis;

beforeEach(() => {
  clock = new VirtualClock();
  redis = new FakeRedis(clock);
});

const startProcess = (mode: "accurate" | "loose" = "accurate") => {
  const local = steppedClock(clock);
  const adapter = redis.adapter();
  const options = { adapter, clock: local };
  const synchronization =
    mode === "accurate"
      ? createRedisSynchronization(options)
      : createLooseRedisSynchronization(options);
  const events: SynchronizationEvent[] = [];
  synchronization.subscribe((event) => events.push(event));
  const scope = synchronization.scope("vendor");
  return { local, adapter, synchronization, scope, events };
};

describe.each(["accurate", "loose"] as const)(
  "local clocks that step, with %s synchronization",
  (mode) => {
    it("keep a shared concurrency limit, and close", async () => {
      for (const seed of SEEDS) {
        redis.flushAll();
        const below = randomFrom(seed);
        let running = 0;
        let peak = 0;
        let submitted = 0;
        let settled = 0;
        /** What waits for a time before a step back waits that much longer. */
        let back = 0;
        const processes = [1, 2, 3].map(() => {
          const process = startProcess(mode);
          const controller = createRateController({
            concurrency: 4,
            clock: process.local,
            synchronization: process.scope,
          });
          const run = controller.wrap(
            (_: object) =>
              new Promise<void>((resolve) => {
                running++;
                clock.setTimer(
                  () => {
                    running--;
                    resolve();
                  },
                  20 + below(300),
                );
              }),
          );
          const call = () => {
            submitted++;
            void run({}).then(() => settled++);
          };
          return { ...process, controller, call };
        });
        const someone = () => processes[below(3)]!;
        // Every process counts its peers before anybody asks for much.
        for (const { call } of processes) call();
        await clock.advance(30_000);

        for (let step = 0; step < 2_000; step++) {
          if (below(3) === 0) someone().call();
          if (below(40) === 0) back += setClock(someone().local, below);
          await clock.advance(25);
          peak = Math.max(peak, running);
        }
        expect(peak, `seed ${seed}`).toBeLessThanOrEqual(4);

        let closed = 0;
        for (const { controller, synchronization } of processes) {
          void controller
            .close()
            .then(() => synchronization.close())
            .then(() => closed++);
        }
        await clock.advance(back + 200_000);
        expect(closed, `seed ${seed}`).toBe(3);
        expect(settled, `seed ${seed}`).toBe(submitted);
        expect(clock.pendingTimers, `seed ${seed}`).toBe(0);
      }
    });
  },
);

describe("local clocks that step, with a shared rate", () => {
  // Redis times every start, so the clocks of the processes do not matter.
  it("keeps every window of the real time under the limit", async () => {
    for (const seed of SEEDS) {
      redis.flushAll();
      const below = randomFrom(seed);
      const starts: number[] = [];
      let back = 0;
      let closed = 0;
      const processes = [1, 2, 3].map(() => {
        const process = startProcess();
        const controller = createThroughputController({
          limit: 4,
          per: ms(2_000),
          strategy: { type: "sliding-window" },
          clock: process.local,
          synchronization: process.scope,
        });
        const run = controller.wrap(
          async (_: object) => void starts.push(clock.now()),
        );
        return { ...process, controller, call: () => void run({}) };
      });
      for (let step = 0; step < 2_000; step++) {
        // Somewhat more than the limit lets through.
        if (below(12) === 0) processes[below(3)]!.call();
        if (below(40) === 0) {
          back += setClock(processes[below(3)]!.local, below);
        }
        await clock.advance(25);
      }
      for (let index = 4; index < starts.length; index++) {
        expect(starts[index]! - starts[index - 4]!).toBeGreaterThanOrEqual(
          2_000,
        );
      }
      for (const { controller, synchronization } of processes) {
        void controller
          .close()
          .then(() => synchronization.close())
          .then(() => closed++);
      }
      await clock.advance(back + 200_000);
      expect(closed, `seed ${seed}`).toBe(3);
      expect(clock.pendingTimers, `seed ${seed}`).toBe(0);
    }
  });

  it("counts the starts of an outage after the local clock stepped back", async () => {
    const a = startProcess();
    const rule = slidingRule(2, 600_000);
    await ask(a.scope, throughput(slidingRule(2, 600_000)));
    a.adapter.isDown = true;
    await clock.advance(10_100);
    await ask(a.scope, throughput(rule));
    a.local.step(-HOUR);
    a.adapter.isDown = false;
    await clock.advance(2_000);
    expect(a.scope.snapshot().health).toBe("healthy");
    const b = startProcess();
    expect(await takeAll(b.scope, () => throughput(rule))).toEqual([]);
  });
});

const startPair = async () => {
  const pair = [startProcess(), startProcess()] as const;
  for (const { scope } of pair) await ask(scope, concurrency(100));
  await clock.advance(10_000);
  return pair;
};

describe("a Redis server clock that steps", () => {
  // SP-029, RDS-022
  it("back frees no claim and evicts no live process", async () => {
    const [a, b] = await startPair();
    await takeAll(a.scope, () => concurrency(5), 3);
    redis.serverOffset -= HOUR;
    await clock.advance(60_000);
    // The one slot that each took at the start is still held too.
    expect(await takeAll(b.scope, () => concurrency(5))).toHaveLength(0);
    expect(redis.members()).toHaveLength(2);
    for (const { events } of [a, b]) {
      expect(events.map(({ type }) => type)).not.toContain("degraded");
    }
  });

  // A forward step counts as time that has passed, so leases end with it.
  it("forward past the leases is announced, and claims are recorded again", async () => {
    const [a, b] = await startPair();
    await takeAll(a.scope, () => concurrency(5), 3);
    redis.serverOffset += 60_000;
    await clock.advance(21_000);
    const types = [...a.events, ...b.events].map(({ type }) => type);
    expect(types).toContain("degraded");
    expect(types).toContain("recovered");
    expect(await takeAll(b.scope, () => concurrency(5))).toHaveLength(0);
  });
});
