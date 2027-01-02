import { describe, expect, it } from "vitest";
import { createInMemorySynchronization, seconds } from "../src/index.js";
import { ScriptedScope } from "./support/scripted-scope.js";
import { setupRate } from "./support/synchronized.js";
import { item, type Item } from "./support/tasks.js";
import { settle, VirtualClock } from "./support/virtual-clock.js";

/** A small generator, so that a failure can be repeated from its seed. */
const randomFrom = (seed: number) => {
  let state = seed;
  return (below: number): number => {
    state = (state * 1_103_515_245 + 12_345) % 2_147_483_648;
    return Math.floor((state / 2_147_483_648) * below);
  };
};

describe("under random load", () => {
  // SP-029, LC-007
  it.each(Array.from({ length: 30 }, (_, seed) => seed + 1))(
    "keeps the limit and leaks nothing (seed %i)",
    async (seed) => {
      const random = randomFrom(seed);
      const clock = new VirtualClock();
      const provider = createInMemorySynchronization({ clock });
      const outcomes: Promise<unknown>[] = [];
      let submitted = 0;
      let running = 0;
      let peak = 0;
      const processes = [1, 2, 3].map(() => {
        const scope = new ScriptedScope(provider.scope("x"));
        const { controller, task } = setupRate(
          {
            clock,
            concurrency: 4,
            // Without a timeout, a job that is forgotten keeps its controller open.
            queueWaitTimeout: seed % 2 === 0 ? seconds(3) : undefined,
          },
          scope,
        );
        const run = controller.wrap(async (input: Item, context) => {
          peak = Math.max(peak, ++running);
          try {
            return await task.run(input, context);
          } finally {
            running--;
          }
        });
        return { controller, run, scope, task };
      });
      const cancels: AbortController[] = [];
      for (let step = 0; step < 300; step++) {
        const process = processes[random(3)];
        if (process === undefined) continue;
        const { run, scope, task } = process;
        const action = random(10);
        if (action < 4) {
          const cancel = new AbortController();
          cancels.push(cancel);
          outcomes.push(run(item(submitted++), { signal: cancel.signal }));
        } else if (action < 5) cancels[random(cancels.length)]?.abort();
        else if (action < 7) {
          task.succeedAll();
        } else if (action < 8) scope.isPaused = !scope.isPaused;
        else if (action < 9) scope.answer();
        else await clock.advance(random(1_000));
        if (random(2) === 0) await settle();
      }
      const closing = processes.map(({ controller }) =>
        controller.close({ mode: random(2) ? "drain" : "cancel-pending" }),
      );
      for (let round = 0; round < 200; round++) {
        for (const { scope, task } of processes) {
          scope.isPaused = false;
          scope.answer();
          task.succeedAll();
        }
        await clock.advance(10);
      }
      await Promise.all(closing);
      expect(await Promise.all(outcomes)).toHaveLength(submitted);
      expect(peak).toBeLessThanOrEqual(4);
      expect(peak).toBeGreaterThan(1);
      for (const { controller, scope } of processes) {
        expect(scope.held).toBe(0);
        expect(scope.listeners).toBe(0);
        const { accepted, cancelled, failed, succeeded, timedOut } =
          controller.snapshot().totals;
        expect(succeeded + cancelled + timedOut + failed).toBe(accepted);
      }
      expect(clock.pendingTimers).toBe(0);
    },
  );

  // SP-018, SP-029, SP-030
  it.each(Array.from({ length: 15 }, (_, seed) => seed + 1))(
    "survives a scope that fails at random (seed %i)",
    async (seed) => {
      const random = randomFrom(seed);
      const clock = new VirtualClock();
      const provider = createInMemorySynchronization({ clock });
      let isReliable = false;
      let running = 0;
      let peak = 0;
      const processes = [1, 2].map(() => {
        const scope = new ScriptedScope(provider.scope("x"));
        scope.instances = 2;
        const { claim, release } = scope;
        scope.claim = async (request, options) => {
          const answer = await claim(request, options);
          // The backend has decided, but the answer is lost on the way.
          if (!isReliable && random(3) === 0) throw new Error("lost");
          return answer;
        };
        scope.release = async (held, options) => {
          const isLost = !isReliable && random(3) === 0;
          if (isLost && random(2) === 0) throw new Error("never arrived");
          const answer = await release(held, options);
          if (isLost) throw new Error("lost");
          return answer;
        };
        const { controller } = setupRate({ clock, concurrency: 4 }, scope);
        const run = controller.wrap(async () => {
          peak = Math.max(peak, ++running);
          for (let turn = random(20); turn > 0; turn--) await Promise.resolve();
          running--;
        });
        return { controller, run, scope };
      });
      const work = async (): Promise<void> => {
        const calls = processes.flatMap(({ run }) =>
          Array.from({ length: 100 }, (_, id) => run({ id })),
        );
        const outcomes: boolean[] = [];
        for (const call of calls) {
          void call.then(({ ok }) => outcomes.push(ok));
        }
        // Lost slots come back, so the work takes less than five minutes.
        for (let round = 0; round < 6_000 && outcomes.length < 200; round++) {
          await clock.advance(50);
        }
        expect(outcomes.filter((ok) => ok)).toHaveLength(200);
      };
      await work();
      // The shared limit, and the local share of each process on top of it.
      expect(peak).toBeLessThanOrEqual(4 + 2 * 2);

      isReliable = true;
      await clock.advance(20_000);
      for (const { scope } of processes) expect(scope.held).toBe(0);
      peak = 0;
      await work();
      expect(peak).toBe(4);
      for (const { controller, scope } of processes) {
        expect(controller.snapshot().synchronization).toMatchObject({
          health: "healthy",
        });
        await controller.close().orThrow();
        expect(scope.held).toBe(0);
      }
      expect(clock.pendingTimers).toBe(0);
    },
  );
});
