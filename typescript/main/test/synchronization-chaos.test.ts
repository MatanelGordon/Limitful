import { describe, expect, it } from "vitest";
import {
  createDynamicGroupController,
  createGroupedRateController,
  createInMemorySynchronization,
  createRateController,
  createThroughputController,
  milliseconds,
  seconds,
  startWithin,
  type SynchronizationScope,
  type ThroughputRule,
} from "../src/index.js";
import { type Random, randomFrom } from "./support/random.js";
import { ScriptedScope } from "./support/scripted-scope.js";
import { VirtualClock } from "./support/virtual-clock.js";

const CONCURRENCY = 4;
const GROUPS = { a: { concurrency: 2 }, b: { concurrency: 3 } };
const FAST = {
  limit: 10,
  per: seconds(1),
  strategy: { type: "sliding-window" },
} as const satisfies ThroughputRule;
const PACED = {
  ...FAST,
  limit: 8,
  minimumStartSpacing: milliseconds(50),
} as const satisfies ThroughputRule;

/** What all scopes of one run have in common. */
type Weather = { isBad: boolean };

/**
 * The same limit behind a bad connection: answers are late, lost or nonsense,
 * signals come at the wrong time or never, and every other method may throw.
 */
function misbehave(
  backend: SynchronizationScope,
  weather: Weather,
  random: Random,
  clock: VirtualClock,
): ScriptedScope {
  const scope = new ScriptedScope(backend);
  const happens = (oneIn: number): boolean =>
    weather.isBad && random(oneIn) === 0;
  const call = async <T>(ask: () => PromiseLike<T>): Promise<T> => {
    if (happens(6)) throw new Error("never arrived");
    if (happens(3)) {
      // A few come when closing has long given up on them.
      const delay = random(10) === 0 ? 5_000 : random(400);
      await new Promise<void>((done) => clock.setTimer(done, delay));
    }
    if (happens(8)) scope.signal();
    const answer = await ask();
    if (happens(6)) throw new Error("the answer got lost");
    if (happens(10)) return { ok: true, value: "nonsense" } as T;
    return answer;
  };
  const { claim, forgetRule, onChange, release, snapshot } = scope;
  scope.claim = (request, options) => call(() => claim(request, options));
  scope.release = (held, options) => call(() => release(held, options));
  scope.forgetRule = (controllerId) => {
    forgetRule(controllerId);
    if (happens(2)) throw new Error("no answer");
  };
  scope.snapshot = () => {
    if (happens(5)) throw new Error("unknown");
    return snapshot();
  };
  scope.onChange = (listener) => {
    // Most signals are lost, and nobody is told about them again.
    const stop = onChange(() => {
      if (!weather.isBad || random(5) === 0) listener();
    });
    return () => {
      stop();
      if (happens(2)) throw new Error("gone already");
    };
  };
  return scope;
}

/** Counts the tasks that run at the same time. */
class Meter {
  running = 0;
  peak = 0;
  async track(work: () => Promise<void>): Promise<void> {
    this.peak = Math.max(this.peak, ++this.running);
    await work();
    this.running--;
  }
}

function setup(seed: number) {
  const random = randomFrom(seed);
  const clock = new VirtualClock();
  const weather = { isBad: true };
  const provider = createInMemorySynchronization({ clock });
  const scopes: ScriptedScope[] = [];
  const connect = () => {
    const scope = misbehave(provider.scope("x"), weather, random, clock);
    scopes.push(scope);
    return scope;
  };
  const queue = { clock, maxQueued: 10_000 };

  const tasks = new Meter();
  const grouped = new Meter();
  const groups = { a: new Meter(), b: new Meter() };
  const starts: number[] = [];
  const work = () =>
    new Promise<void>((done) => clock.setTimer(done, random(150)));
  const spend = async () => {
    starts.push(clock.now());
    await work();
  };

  const rates = [1, 2].map(() =>
    createRateController({
      ...queue,
      concurrency: CONCURRENCY,
      synchronization: connect(),
    }),
  );
  const both = createGroupedRateController({
    ...queue,
    groups: GROUPS,
    groupBy: ({ group }: Readonly<{ group: "a" | "b" }>) => group,
    globalConcurrency: 4,
    synchronization: connect(),
  });
  const paced = [FAST, PACED].map((rule) =>
    createThroughputController({
      ...queue,
      ...rule,
      synchronization: connect(),
    }),
  );
  const dynamic = createDynamicGroupController({
    clock,
    groupBy: ({ key }: Readonly<{ key: string }>) => key,
    configureGroup: (key) => ({
      ...(key.startsWith("rate") ? { limit: CONCURRENCY } : FAST),
      maxQueued: 10_000,
      synchronization: connect(),
    }),
    idleTimeToLive: seconds(2),
    maxActiveGroups: 20,
  });
  const inGroup = both.wrap(({ group }) =>
    grouped.track(() => groups[group].track(work)),
  );
  const inDynamic = dynamic.wrap(({ key }) =>
    key.startsWith("rate") ? tasks.track(work) : spend(),
  );
  const calls = [
    ...rates.map((it) => {
      const run = it.wrap(() => tasks.track(work));
      return (options: object) => run({}, options);
    }),
    ...paced.map((it) => {
      const run = it.wrap(spend);
      return (options: object) => run({}, options);
    }),
    (options: object) =>
      inGroup({ group: random(2) === 0 ? "a" : "b" }, options),
    (options: object) =>
      inDynamic(
        { key: `${random(2) === 0 ? "rate" : "pace"} ${random(4)}` },
        options,
      ),
  ];
  const outcomes = { expected: 0, settled: 0 };
  return {
    clock,
    controllers: [...rates, both, ...paced, dynamic],
    /** The controller with the stricter time limit. Its calls have this index. */
    strict: { controller: paced[1], index: 3 },
    grouped,
    groups,
    outcomes,
    random,
    scopes,
    starts,
    tasks,
    weather,
    /** Claims of tasks that the backend still counts. Credits never come back. */
    countHeld: () =>
      scopes
        .filter(({ claims }) => claims[0]?.type !== "throughput")
        .reduce((sum, { held }) => sum + held, 0),
    /** Makes a call to the controller with this index. */
    submit: (index: number, options = {}) => {
      outcomes.expected++;
      void calls[index]?.(options).then(() => outcomes.settled++);
    },
    size: calls.length,
  };
}

/** Calls of every kind, while the scopes do what they want. */
async function makeTrouble(run: ReturnType<typeof setup>): Promise<void> {
  const { clock, random, size, submit } = run;
  const cancels: AbortController[] = [];
  for (let step = 0; step < 150; step++) {
    const cancel = new AbortController();
    cancels.push(cancel);
    submit(random(size), {
      signal: cancel.signal,
      priority: random(3),
      ...(random(8) === 0 && {
        startDeadline: startWithin(milliseconds(random(3) * 100)),
      }),
    });
    if (random(6) === 0) cancels[random(cancels.length)]?.abort();
    if (random(2) === 0) await clock.advance(random(120));
  }
}

const expectClosed = async (
  { clock, controllers, outcomes, scopes }: ReturnType<typeof setup>,
  closing: readonly PromiseLike<unknown>[],
): Promise<void> => {
  let closed = 0;
  for (const it of closing) void it.then(() => closed++);
  await clock.advance(120_000);
  expect(closed).toBe(controllers.length);
  expect(outcomes.settled).toBe(outcomes.expected);
  expect(scopes.reduce((sum, it) => sum + it.listeners, 0)).toBe(0);
  expect(clock.pendingTimers).toBe(0);
};

const seeds = (count: number) =>
  Array.from({ length: count }, (_, index) => index + 1);

describe("many controllers on one scope that misbehaves", () => {
  // SP-018, SP-029, SP-030, SP-015, LC-007
  it.each(seeds(12))(
    "lose nothing, and keep exact limits after a recovery (seed %i)",
    async (seed) => {
      const run = setup(seed);
      const { clock, controllers, grouped, groups, outcomes } = run;
      await makeTrouble(run);
      // Its last claims may reach the scope when it is already gone.
      const isStrictClosed = seed % 2 === 0;
      if (isStrictClosed) {
        void run.strict.controller?.close({ mode: "cancel-pending" });
      }
      await clock.advance(1_000);
      run.weather.isBad = false;
      await clock.advance(90_000);
      expect(outcomes.settled).toBe(outcomes.expected);
      expect(run.countHeld()).toBe(0);

      const meters = [run.tasks, grouped, groups.a, groups.b];
      for (const meter of meters) meter.peak = 0;
      run.starts.length = 0;
      for (let index = 0; index < run.size; index++) {
        if (isStrictClosed && index === run.strict.index) continue;
        for (let count = 0; count < 30; count++) run.submit(index);
      }
      await clock.advance(30_000);
      expect(outcomes.settled).toBe(outcomes.expected);
      expect(run.tasks.peak).toBe(CONCURRENCY);
      expect(grouped.peak).toBe(4);
      expect(groups.a.peak).toBeLessThanOrEqual(GROUPS.a.concurrency);
      expect(groups.b.peak).toBeLessThanOrEqual(GROUPS.b.concurrency);
      const { starts } = run;
      const inPeriod = starts.map(
        (at) => starts.filter((it) => it >= at && it < at + 1_000).length,
      );
      const gaps = starts
        .slice(1)
        .map((at, index) => at - (starts[index] ?? at));
      expect(Math.max(...inPeriod)).toBe(isStrictClosed ? 10 : 8);
      expect(Math.min(...gaps)).toBe(isStrictClosed ? 0 : 50);
      for (const controller of controllers) {
        const { state, synchronization } = controller.snapshot();
        if (state === "closed" || synchronization.type === "none") continue;
        expect(synchronization.health).toBe("healthy");
      }
      await expectClosed(
        run,
        controllers.map((it) => it.close()),
      );
      expect(run.countHeld()).toBe(0);
    },
  );

  // LC-007
  it.each(seeds(12))(
    "close although the scope never recovers (seed %i)",
    async (seed) => {
      const run = setup(1_000 + seed);
      await makeTrouble(run);
      await expectClosed(
        run,
        run.controllers.map((it) =>
          it.close({ mode: run.random(2) === 0 ? "drain" : "cancel-pending" }),
        ),
      );
    },
  );
});
