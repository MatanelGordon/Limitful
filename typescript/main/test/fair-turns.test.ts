import { describe, expect, it } from "vitest";
import {
  createGroupedRateController,
  createRateController,
  milliseconds,
  type SynchronizationClaim,
} from "../src/index.js";
import { answerOf, ScriptedScope } from "./support/scripted-scope.js";
import { item, ManualTask } from "./support/tasks.js";
import { settle, VirtualClock } from "./support/virtual-clock.js";

/** Chances that are the same in every run. */
function chances(seed: number) {
  let state = seed;
  return (): number => {
    state = (state * 1_103_515_245 + 12_345) % 2_147_483_648;
    return state / 2_147_483_648;
  };
}

/** Grants claims with this chance, and denies the others for a millisecond. */
function grantSome(scope: ScriptedScope, chance: number): void {
  const next = chances(7);
  scope.onClaim = (request: SynchronizationClaim) =>
    answerOf(
      next() < chance
        ? { type: "granted", claim: { request, coordinated: true } }
        : { type: "denied", retry: { type: "after", delay: milliseconds(1) } },
    );
}

// JO-011: one start in eight goes to the oldest job, and no more than that
describe("the share of a low priority", () => {
  it.each([
    [1, 1],
    [0.5, 1],
    [0.25, 1],
    [0.1, 1],
    [0.5, 5],
  ])(
    "is one in eight if a scope grants %d of the claims of %d slots",
    async (chance, concurrency) => {
      const clock = new VirtualClock();
      const scope = new ScriptedScope();
      const controller = createRateController({
        concurrency,
        clock,
        synchronization: scope,
        maxQueued: 10_000,
      });
      const task = new ManualTask();
      const run = controller.wrap(task.run);
      grantSome(scope, chance);
      for (let id = 0; id < 100; id++) void run(item(id), { priority: -5 });
      for (let id = 1_000; id < 1_600; id++) {
        void run(item(id), { priority: 5 });
      }
      for (let turn = 0; turn < 6_000 && task.started.length < 400; turn++) {
        await clock.advance(1);
        task.succeedAll();
        await settle();
      }
      const first = task.started.slice(0, 400);
      const low = first.filter((id) => id < 1_000).length;
      expect(first).toHaveLength(400);
      expect(Math.abs(low - 50)).toBeLessThanOrEqual(2);
    },
  );

  it("does not change when calls leave while the scope decides", async () => {
    const scope = new ScriptedScope();
    const controller = createRateController({
      concurrency: 1,
      synchronization: scope,
    });
    const task = new ManualTask();
    const run = controller.wrap(task.run);
    void run(item(0), { priority: -5 });
    await settle();
    task.succeedAll();
    await settle();
    // Each of these is cancelled while asking, so none of them counts as a start.
    for (let turn = 0; turn < 7; turn++) {
      const abort = new AbortController();
      void run(item(50), { signal: abort.signal });
      abort.abort();
      await settle();
    }
    for (let id = 1; id < 4; id++) void run(item(id), { priority: -5 });
    for (let id = 100; id < 120; id++) void run(item(id), { priority: 5 });
    for (let turn = 0; turn < 8; turn++) {
      task.succeedAll();
      await settle();
    }
    const places = task.started.flatMap((id, place) =>
      id < 50 ? [place] : [],
    );
    // The first job asked alone. The next low one waits for the eighth start.
    expect(places).toEqual([0, 1, 7]);
  });

  it.each(
    [2, 3, 7, 8, 12, 16].flatMap((count) =>
      (["nothing", "a global limit", "a scope"] as const).map(
        (shared) => [count, shared] as const,
      ),
    ),
  )(
    "is one in eight in each of %d groups that share %s",
    async (count, shared) => {
      const clock = new VirtualClock();
      const names = Array.from({ length: count }, (_, index) => `g${index}`);
      const controller = createGroupedRateController({
        groups: Object.fromEntries(
          names.map((name) => [name, { concurrency: 1 }]),
        ),
        groupBy: ({ tier }: Readonly<{ tier: string; low: boolean }>) => tier,
        clock,
        ...(shared === "a global limit" && { globalConcurrency: count }),
        ...(shared === "a scope" && { synchronization: new ScriptedScope() }),
      });
      const starts: { tier: string; low: boolean }[] = [];
      const run = controller.wrap(
        (input: Readonly<{ tier: string; low: boolean }>) =>
          new Promise<void>((resolve) => {
            starts.push(input);
            clock.setTimer(resolve, 10);
          }),
      );
      for (const low of [true, false]) {
        for (const tier of names) {
          for (let turn = 0; turn < 100; turn++) {
            void run({ tier, low }, { priority: low ? 0 : 3 });
          }
        }
      }
      await clock.advance(810);
      for (const name of names) {
        // The very first one found an empty queue.
        const own = starts.filter(({ tier }) => tier === name).slice(1, 81);
        expect(own).toHaveLength(80);
        const fair = own.filter(({ low }) => low).length;
        expect(Math.abs(fair - 10)).toBeLessThanOrEqual(1);
      }
    },
  );
});
