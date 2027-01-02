import { describe, expect, it } from "vitest";
import {
  createDynamicGroupController,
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
function grantSome(
  scope: ScriptedScope,
  chance: number,
  next = chances(7),
): void {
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

// DGC: the limit across dynamic groups counts turns of its own
describe("the fair turn across dynamic groups", () => {
  type Call = Readonly<{ id: number; key: string }>;

  /** Groups of one slot each that share one. `scopes` decide for some of them. */
  function setup(scopes: Readonly<Record<string, ScriptedScope>>) {
    const clock = new VirtualClock();
    const controller = createDynamicGroupController<Call>({
      groupBy: ({ key }) => key,
      configureGroup: (key) => ({
        limit: 1,
        maxQueued: 1_000,
        ...(scopes[key] && { synchronization: scopes[key] }),
      }),
      idleTimeToLive: milliseconds(1_000),
      maxActiveGroups: 40,
      globalConcurrency: 1,
      clock,
    });
    const task = new ManualTask();
    const run = controller.wrap(task.run);
    return { clock, run, task };
  }

  it("is not lost if a scope denies the claim that has it", async () => {
    const denying = new ScriptedScope();
    denying.onClaim = () =>
      answerOf({ type: "denied", retry: { type: "when-signalled" } });
    const { run, task } = setup({ denied: denying });
    void run({ id: 0, key: "high" });
    void run({ id: 1, key: "denied" }, { priority: -5 });
    void run({ id: 2, key: "low" }, { priority: -5 });
    for (let id = 10; id < 40; id++) {
      void run({ id, key: "high" }, { priority: 5 });
    }
    for (let turn = 0; turn < 12; turn++) {
      await settle();
      task.succeedAll();
    }
    // Seven starts by priority come after the first, which had no competition.
    expect(denying.claims).toHaveLength(1);
    expect(task.started.indexOf(2)).toBe(8);
  });

  it.each([1, 0.5, 0.25])(
    "comes once in eight starts if scopes grant %d of the claims",
    async (chance) => {
      // So many that at least one of them may ask, or the low one is alone.
      const keys = Array.from({ length: 30 }, (_, index) => `high${index}`);
      const next = chances(7);
      const scopes = Object.fromEntries(
        keys.map((key) => {
          const scope = new ScriptedScope();
          grantSome(scope, chance, next);
          return [key, scope];
        }),
      );
      const { clock, run, task } = setup(scopes);
      for (let id = 0; id < 100; id++) {
        void run({ id, key: "low" }, { priority: -5 });
      }
      for (let id = 1_000; id < 2_200; id++) {
        const key = keys[id % keys.length] ?? "";
        void run({ id, key }, { priority: 5 });
      }
      for (let turn = 0; turn < 6_000 && task.started.length < 400; turn++) {
        await clock.advance(1);
        task.succeedAll();
        await settle();
      }
      const first = task.started.slice(0, 400);
      expect(first).toHaveLength(400);
      const low = first.filter((id) => id < 1_000).length;
      expect(Math.abs(low - 50)).toBeLessThanOrEqual(2);
    },
  );
});
