import { describe, expect, it } from "vitest";
import {
  createDynamicGroupController,
  createInMemorySynchronization,
  createRateController,
  createThroughputController,
  milliseconds,
  seconds,
  type SynchronizationScope,
} from "../src/index.js";
import {
  Calls,
  type Job,
  listenersOf,
  type Run,
  taskOf,
  Watched,
} from "./support/hardening-leak.js";
import { ScriptedScope } from "./support/scripted-scope.js";
import { VirtualClock } from "./support/virtual-clock.js";

type Trouble = "throws" | "rejects" | "silent" | "no-release" | "nonsense";
const TROUBLE: readonly Trouble[] = [
  "throws",
  "rejects",
  "silent",
  "no-release",
  "nonsense",
];

const never = () => new Promise<never>(() => {});

/**
 * How a silent backend behaves. One that never answers breaks the contract of
 * `claim`, but closing must still end.
 */
type Silence = () => Promise<never>;

const failsAfter =
  (clock: VirtualClock, ms: number): Silence =>
  () =>
    new Promise((_, reject) => {
      clock.setTimer(() => reject(new Error("no answer")), ms);
    });

const fail = () => Promise.reject(new Error("no backend"));

function befall(
  scope: ScriptedScope,
  trouble: Trouble | undefined,
  silence: Silence = never,
): void {
  scope.onClaim = undefined;
  scope.onRelease = undefined;
  if (trouble === "throws") {
    scope.onClaim = scope.onRelease = () => {
      throw new Error("no backend");
    };
  } else if (trouble === "rejects") {
    scope.onClaim = scope.onRelease = fail;
  } else if (trouble === "silent") {
    scope.onClaim = scope.onRelease = silence;
  } else if (trouble === "no-release") {
    scope.onRelease = fail;
  } else if (trouble === "nonsense") {
    scope.onClaim = scope.onRelease = () => Promise.resolve(42);
  }
  scope.setHealth(trouble === undefined ? "healthy" : "degraded");
}

type Subject = Readonly<{ run: Run; close: () => PromiseLike<unknown> }>;
type Factory = (
  clock: VirtualClock,
  watched: Watched,
  scope: SynchronizationScope,
) => Subject;

const lane = {
  maxQueued: 50,
  queueWaitTimeout: seconds(4),
  executionTimeout: seconds(6),
} as const;

const KINDS: readonly (readonly [string, Factory])[] = [
  [
    "a rate controller",
    (clock, watched, scope) => {
      const controller = watched.add(
        "controller",
        createRateController({
          concurrency: 3,
          synchronization: scope,
          clock,
          ...lane,
        }),
      );
      return {
        run: controller.wrap(taskOf(watched)),
        close: () => controller.close(),
      };
    },
  ],
  [
    "a throughput controller",
    (clock, watched, scope) => {
      const controller = watched.add(
        "controller",
        createThroughputController({
          limit: 10,
          per: seconds(1),
          strategy: { type: "sliding-window" },
          synchronization: scope,
          clock,
          ...lane,
        }),
      );
      return {
        run: controller.wrap(taskOf(watched)),
        close: () => controller.close({ mode: "cancel-pending" }),
      };
    },
  ],
  [
    "a dynamic group controller",
    (clock, watched, scope) => {
      const controller = watched.add(
        "controller",
        createDynamicGroupController<Job>({
          groupBy: ({ tenant }) => tenant,
          configureGroup: () => ({
            limit: 2,
            synchronization: scope,
            ...lane,
          }),
          idleTimeToLive: milliseconds(500),
          maxActiveGroups: 5,
          clock,
        }),
      );
      return {
        run: controller.wrap(taskOf(watched)),
        close: () => controller.close(),
      };
    },
  ],
];

describe.each(KINDS)("%s whose scope fails", (_, create) => {
  // LC-007: closing ends, whatever the scope does.
  it("leaves nothing behind when it closes", async () => {
    const clock = new VirtualClock();
    const watched = new Watched();
    const shared = new AbortController();
    const calls = new Calls(watched);
    const live = async (life: number) => {
      const scope = watched.add(
        "scope",
        new ScriptedScope(
          createInMemorySynchronization({ clock }).scope("remote"),
        ),
      );
      const { close, run } = create(clock, watched, scope);
      calls.load(run, shared.signal, 10);
      await clock.advance(5);
      befall(scope, TROUBLE[life % TROUBLE.length]);
      calls.load(run, shared.signal, 10);
      await clock.advance(life % 2 === 0 ? 5 : 3_000);
      // Half of them close in the middle of the outage.
      if (life % 2 === 1) befall(scope, undefined);
      const closed = close();
      await clock.advance(5_000);
      calls.abortOwn();
      await clock.advance(120_000);
      await closed;
      expect(scope.listeners).toBe(0);
    };
    for (let life = 0; life < 10; life++) {
      await live(life);
      expect(clock.pendingTimers).toBe(0);
      expect(listenersOf(shared.signal)).toBe(0);
      expect(calls.ended).toBe(calls.made);
    }
    expect(await watched.survivors()).toEqual({});
  });

  // SP-018: what an outage piled up is gone after the recovery.
  it("keeps nothing of many outages while it lives", async () => {
    const clock = new VirtualClock();
    const watched = new Watched();
    const shared = new AbortController();
    const calls = new Calls(watched);
    const scope = new ScriptedScope(
      createInMemorySynchronization({ clock }).scope("remote"),
    );
    const { close, run } = create(clock, new Watched(), scope);
    const silence = failsAfter(clock, 10_000);
    for (let round = 0; round < 20; round++) {
      befall(scope, TROUBLE[round % TROUBLE.length], silence);
      calls.load(run, shared.signal, 10);
      await clock.advance(round % 2 === 0 ? 50 : 3_000);
      befall(scope, undefined);
      calls.load(run, shared.signal, 10);
      await clock.advance(30_000);
      calls.abortOwn();
      // The scope keeps what it was asked, for other tests.
      scope.claims.length = scope.releases.length = 0;
      scope.signals.length = scope.releaseSignals.length = 0;
    }
    await clock.advance(300_000);
    calls.abortOwn();
    await clock.advance(300_000);
    expect(calls.ended).toBe(calls.made);
    expect(listenersOf(shared.signal)).toBe(0);
    expect(clock.pendingTimers).toBe(0);
    expect(await watched.survivors()).toEqual({});
    await close();
    await clock.advance(10_000);
    expect(scope.listeners).toBe(0);
    expect(clock.pendingTimers).toBe(0);
  });
});
