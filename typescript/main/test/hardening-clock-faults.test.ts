import { describe, expect, it } from "vitest";
import {
  createInMemorySynchronization,
  createRateController,
  createThroughputController,
  type Duration,
  type SynchronizationScope,
  type ThroughputStrategy,
} from "../src/index.js";
import { randomFrom } from "./support/random.js";
import { VirtualClock } from "./support/virtual-clock.js";

const { process } = globalThis as {
  process?: { env: Record<string, string | undefined> };
};
const SEEDS = Array.from(
  { length: Number(process?.env["LIMITFUL_SEEDS"] ?? 10) },
  (_, index) => index + 1,
);

const HOUR = 3_600_000;
const STEPS = [1, 300, 5_000, HOUR] as const;

/**
 * A wall clock that somebody sets. Its time can jump, while its timers run for
 * as long as they were asked to, like `Date.now()` with `setTimeout`. Such a
 * clock breaks the contract of `Clock` when it goes back.
 */
function steppedClock() {
  const real = new VirtualClock();
  let offset = 0;
  return {
    real,
    now: () => real.now() + offset,
    setTimer: (callback: () => void, delay: number) =>
      real.setTimer(callback, delay),
    step: (by: number) => {
      offset += by;
    },
  };
}

type Sharing = "no synchronization" | "one shared scope";

const scopeFor = (
  sharing: Sharing,
  clock: ReturnType<typeof steppedClock>,
): SynchronizationScope | undefined =>
  sharing === "no synchronization"
    ? undefined
    : createInMemorySynchronization({ clock }).scope("vendor");

const LIMIT = 3;
const PER = 1_000;

const strategies: readonly ThroughputStrategy[] = [
  { type: "sliding-window" },
  { type: "token-bucket", capacity: LIMIT },
];

describe.each(["no synchronization", "one shared scope"] as const)(
  "a local clock that is set, with %s",
  (sharing) => {
    // A step back may delay work, but never allows more.
    it.each(strategies)(
      "keeps a $type limit when it is set back, and starts everything",
      async (strategy) => {
        for (const seed of SEEDS) {
          const below = randomFrom(seed);
          const clock = steppedClock();
          const synchronization = scopeFor(sharing, clock);
          const count = sharing === "no synchronization" ? 1 : 2;
          const starts: number[] = [];
          let submitted = 0;
          let back = 0;
          const controllers = Array.from({ length: count }, () =>
            createThroughputController({
              limit: LIMIT,
              per: PER as Duration,
              strategy,
              clock,
              synchronization,
            }),
          );
          const calls = controllers.map((controller) =>
            controller.wrap(
              async (_: object) => void starts.push(clock.real.now()),
            ),
          );
          for (let step = 0; step < 400; step++) {
            if (below(5) === 0) {
              submitted++;
              void calls.at(below(count))?.({});
            }
            if (below(100) === 0) {
              const size = STEPS[below(STEPS.length)] ?? HOUR;
              back += size;
              clock.step(-size);
            }
            await clock.real.advance(20);
          }
          // Whatever waits for a time before a step comes due after it.
          await clock.real.advance(back + submitted * PER);
          expect(starts, `seed ${seed}`).toHaveLength(submitted);
          for (const [last, until] of starts.entries()) {
            for (const [first, from] of starts.slice(0, last).entries()) {
              const passed = until - from;
              const allowed =
                strategy.type === "sliding-window"
                  ? LIMIT * (Math.floor(passed / PER) + 1)
                  : LIMIT + Math.floor((passed * LIMIT) / PER + 1e-6);
              expect(last - first + 1, `seed ${seed}`).toBeLessThanOrEqual(
                allowed,
              );
            }
          }
          for (const controller of controllers) await controller.close();
          expect(clock.real.pendingTimers, `seed ${seed}`).toBe(0);
        }
      },
    );

    it("keeps a concurrency limit when it is set back and forward, and closes", async () => {
      for (const seed of SEEDS) {
        const below = randomFrom(seed);
        const clock = steppedClock();
        const synchronization = scopeFor(sharing, clock);
        const count = sharing === "no synchronization" ? 1 : 2;
        let running = 0;
        let peak = 0;
        let submitted = 0;
        let settled = 0;
        const controllers = Array.from({ length: count }, () =>
          createRateController({ concurrency: 2, clock, synchronization }),
        );
        const calls = controllers.map((controller) =>
          controller.wrap(
            (_: object) =>
              new Promise<void>((resolve) => {
                running++;
                peak = Math.max(peak, running);
                clock.setTimer(
                  () => {
                    running--;
                    resolve();
                  },
                  10 + below(100),
                );
              }),
          ),
        );
        for (let step = 0; step < 300; step++) {
          if (below(3) === 0) {
            submitted++;
            void calls
              .at(below(count))?.({})
              .then(() => settled++);
          }
          if (below(30) === 0) {
            const size = STEPS[below(STEPS.length)] ?? HOUR;
            clock.step(below(2) === 0 ? size : -size);
          }
          await clock.real.advance(10);
        }
        let closed = 0;
        for (const controller of controllers) {
          void controller.close().then(() => closed++);
        }
        await clock.real.advance(1_000_000);
        expect(peak, `seed ${seed}`).toBeLessThanOrEqual(2);
        expect(settled, `seed ${seed}`).toBe(submitted);
        expect(closed, `seed ${seed}`).toBe(count);
        expect(clock.real.pendingTimers, `seed ${seed}`).toBe(0);
      }
    });
  },
);
