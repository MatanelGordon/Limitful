/**
 * Property tests: random traffic against every controller, also with calls back
 * from tasks, listeners and selectors, and with `close` at random moments.
 */
import { describe, expect, it } from "vitest";
import {
  createDynamicGroupController,
  createGroupedRateController,
  createRateController,
  createThroughputController,
  type DynamicGroupConfiguration,
  milliseconds,
  type Overflow,
  type Quota,
  type ThroughputRule,
  type ThroughputStrategy,
} from "../src/index.js";
import {
  type Bounds,
  chaos,
  type Controlled,
  type Input,
  type Setup,
  type Variant,
} from "./support/hardening-chaos.js";
import { RateLedger } from "./support/hardening-ledger.js";
import { type Dice, diceFor } from "./support/hardening-random.js";
import { seedList, seedTimeout } from "./support/hardening-seeds.js";
import { FIXED, SLIDING } from "./support/throughput.js";
import { VirtualClock } from "./support/virtual-clock.js";

/** The settings of a queue, and what they bound. */
function queueOf(dice: Dice) {
  const maxQueued = 1 + dice.below(5);
  const maxWaiting = 1 + dice.below(4);
  const overflow: Overflow = dice.oneIn(2)
    ? { type: "reject" }
    : {
        type: "wait",
        maxWaiting,
        preAdmissionTimeout: dice.oneIn(2) ? milliseconds(150) : undefined,
      };
  const queueWaitTimeout = dice.oneIn(3)
    ? milliseconds(dice.pick([40, 300, 2_000]))
    : undefined;
  const executionTimeout = dice.oneIn(3)
    ? milliseconds(dice.pick([50, 400]))
    : undefined;
  const options = {
    maxQueued,
    overflow,
    queueWaitTimeout,
    executionTimeout,
  };
  const bounds: Bounds = {
    maxQueued,
    maxWaiting: overflow.type === "wait" ? maxWaiting : 0,
    ...(queueWaitTimeout === undefined ? {} : { queueWaitTimeout }),
    ...(executionTimeout === undefined ? {} : { executionTimeout }),
  };
  return { options, bounds };
}

const rate =
  (period: number | undefined): Setup =>
  (dice, clock) => {
    const concurrency = 1 + dice.below(3);
    const { options, bounds } = queueOf(dice);
    const controller = createRateController({
      ...options,
      concurrency,
      clock,
      onListenerError: () => {},
      gracefulShutdownPeriod: period as never,
    });
    return {
      controller: controller as unknown as Controlled,
      groups: [""],
      boundsOf: () => ({ ...bounds, concurrency }),
      maxCost: 0,
    };
  };

const grouped =
  (period: number | undefined): Setup =>
  (dice, clock) => {
    const groups = ["a", "b", "c"];
    const queues = new Map(
      groups.map((group) => {
        const { options, bounds } = queueOf(dice);
        const concurrency = 1 + dice.below(3);
        return [
          group,
          {
            options: { ...options, concurrency },
            bounds: { ...bounds, concurrency },
          },
        ];
      }),
    );
    const globalConcurrency = dice.oneIn(3) ? undefined : 1 + dice.below(4);
    const controller = createGroupedRateController<Input, never>({
      groups: Object.fromEntries(
        [...queues].map(([group, { options }]) => [group, options]),
      ) as never,
      groupBy: ({ group }) => group,
      globalConcurrency,
      clock,
      onListenerError: () => {},
      gracefulShutdownPeriod: period as never,
    });
    return {
      controller: controller as unknown as Controlled,
      groups,
      boundsOf: (group) => {
        const queue = queues.get(group);
        if (queue === undefined) throw new Error(`No group "${group}".`);
        return queue.bounds;
      },
      ...(globalConcurrency === undefined ? {} : { globalConcurrency }),
      maxCost: 0,
    };
  };

const ruleOf = (dice: Dice, quota: Quota | undefined): ThroughputRule => ({
  limit: 2 + dice.below(7),
  per: milliseconds(dice.pick([100, 250, 1_000])),
  strategy: dice.pick<ThroughputStrategy>([
    SLIDING,
    FIXED,
    { type: "token-bucket", capacity: 2 + dice.below(7) },
  ]),
  ...(dice.oneIn(4) && { smooth: true }),
  ...(dice.oneIn(5) && { minimumStartSpacing: milliseconds(30) }),
  ...(quota && { quota }),
});

/** Quotas that fill up again, so that nothing waits for ever. */
const quotaOf = (dice: Dice): Quota | undefined =>
  dice.pick<Quota | undefined>([
    undefined,
    undefined,
    {
      type: "refill",
      capacity: 12,
      initialCredits: 5,
      credits: 2 + dice.below(4),
      every: milliseconds(70 + dice.below(300)),
    },
    { type: "reset", capacity: 12, credits: 8, every: milliseconds(400) },
  ]);

const throughput =
  (period: number | undefined, updates: boolean): Setup =>
  (dice, clock) => {
    const quota = quotaOf(dice);
    const first = ruleOf(dice, quota);
    const { options, bounds } = queueOf(dice);
    let { maxQueued } = bounds;
    const controller = createThroughputController({
      ...options,
      ...first,
      clock,
      onListenerError: () => {},
      gracefulShutdownPeriod: period as never,
    });
    const ledger = new RateLedger(first, clock.now());
    /** The queue bound set last. Events may tell of it later. */
    let asked = maxQueued;
    const pending = new Map<number, [ThroughputRule, number]>();
    return {
      controller: controller as unknown as Controlled,
      groups: [""],
      boundsOf: () => ({ ...bounds, maxQueued }),
      // Some are too high for the rule, and are refused.
      maxCost: 4,
      ledgerOf: () => ledger,
      onEvent: (event) => {
        if (event.type !== "configuration-updated") return undefined;
        const [rule, queue] = pending.get(event.generation ?? 0) as [
          ThroughputRule,
          number,
        ];
        ledger.update(rule, event.occurredAt);
        maxQueued = queue;
        return undefined;
      },
      ...(updates && {
        update: () => {
          const next = ruleOf(dice, quota);
          const queue = dice.oneIn(3) ? 1 + dice.below(8) : undefined;
          const generation = controller.snapshot().generation + 1;
          const previous = asked;
          // Set first: listeners run inside `update`, and may update again.
          asked = queue ?? asked;
          pending.set(generation, [next, asked]);
          void controller.update({ ...next, maxQueued: queue });
          // A refused update runs no listener, and changes no bound.
          if (controller.snapshot().generation < generation) asked = previous;
        },
      }),
    };
  };

/** Only `adjustQuota` adds to it, and the events say what it holds. */
const manualQuota =
  (period: number | undefined): Setup =>
  (dice, clock) => {
    const { options, bounds } = queueOf(dice);
    const capacity = 4 + dice.below(8);
    const controller = createThroughputController({
      ...options,
      limit: 2 + dice.below(5),
      per: milliseconds(100),
      strategy: SLIDING,
      quota: { type: "manual", capacity, initialCredits: 3 },
      clock,
      onListenerError: () => {},
      gracefulShutdownPeriod: period as never,
    });
    let balance = 3;
    return {
      controller: controller as unknown as Controlled,
      groups: [""],
      boundsOf: () => bounds,
      maxCost: 4,
      onEvent: (event) => {
        if (event.type === "credits-spent") {
          balance -= event.cost ?? 1;
          return balance < 0 ? `the quota is at ${balance}` : undefined;
        }
        if (event.type !== "quota-adjusted") return undefined;
        const before = balance;
        balance = event.balance ?? 0;
        if (balance > capacity) return `the quota holds ${balance}`;
        return event.previousBalance === before
          ? undefined
          : `the quota was ${event.previousBalance}, not ${before}`;
      },
      update: () => {
        void controller.adjustQuota({
          type: dice.pick(["add", "subtract", "set"]),
          credits: dice.below(6),
        });
      },
      // With less, the head of the queue may cost more than there is.
      waitsForCaller: () => balance < 4,
      unblock: () => {
        void controller.adjustQuota({ type: "set", credits: capacity });
      },
    };
  };

const dynamic =
  (period: number | undefined): Setup =>
  (dice, clock, reenter) => {
    const groups = ["a", "b", "c", "d", "e", "f"];
    type Configured = {
      config: DynamicGroupConfiguration;
      bounds: Bounds;
      rule: ThroughputRule | undefined;
    };
    const configurations = new Map(
      groups.map((group, index): [string, Configured] => {
        const { options, bounds } = queueOf(dice);
        if (index < 3) {
          const limit = 1 + dice.below(3);
          return [
            group,
            {
              config: { ...options, limit },
              bounds: { ...bounds, concurrency: limit },
              rule: undefined,
            },
          ];
        }
        const quota = quotaOf(dice);
        const rule = ruleOf(dice, quota);
        return [
          group,
          {
            config: { ...options, ...rule } as DynamicGroupConfiguration,
            bounds,
            rule,
          },
        ];
      }),
    );
    const of = (group: string) => configurations.get(group) as Configured;
    const maxActiveGroups = 2 + dice.below(5);
    const idleTimeToLive = 60;
    const globalConcurrency = dice.oneIn(3) ? undefined : 1 + dice.below(4);
    const controller = createDynamicGroupController<Input>({
      // No calls from `groupBy`: it must be free of side effects, and one
      // that aborts or closes makes a `map` item end twice.
      groupBy: ({ group }) => group,
      configureGroup: (group) => {
        if (dice.oneIn(15)) reenter();
        return of(group).config;
      },
      idleTimeToLive: milliseconds(idleTimeToLive),
      maxActiveGroups,
      globalConcurrency,
      clock,
      onListenerError: () => {},
      gracefulShutdownPeriod: period as never,
    });
    const ledgers = new Map<string, RateLedger>();
    return {
      controller: controller as unknown as Controlled,
      groups,
      boundsOf: (group) => of(group).bounds,
      ...(globalConcurrency === undefined ? {} : { globalConcurrency }),
      maxActiveGroups,
      idleTimeToLive,
      maxCost: 2,
      ledgerOf: (group) => ledgers.get(group),
      onEvent: (event) => {
        const group = event.group ?? "";
        if (event.type !== "group-created") return undefined;
        const { rule } = of(group);
        if (rule === undefined) return undefined;
        // The books of a key go on when its group comes back.
        const known = ledgers.get(group);
        if (known) known.recreated(event.occurredAt);
        else ledgers.set(group, new RateLedger(rule, event.occurredAt));
        return undefined;
      },
    };
  };

/** A failure names its seed and what broke. */
async function play(
  seeds: readonly number[],
  setupFor: (period: number | undefined) => Setup,
  variant: Variant,
): Promise<void> {
  for (const seed of seeds) {
    const dice = diceFor(seed);
    const clock = new VirtualClock(0);
    const setup = setupFor(variant.period);
    const problems = await chaos(dice, clock, setup, variant);
    expect(problems.slice(0, 6), `seed ${seed}`).toEqual([]);
  }
}

const KINDS: ReadonlyArray<
  readonly [string, (period: number | undefined) => Setup]
> = [
  ["a rate controller", rate],
  ["a grouped controller", grouped],
  ["a throughput controller", (period) => throughput(period, false)],
  ["a throughput controller that updates", (p) => throughput(p, true)],
  ["a throughput controller with a manual quota", manualQuota],
  ["a dynamic group controller", dynamic],
];

const VARIANTS: ReadonlyArray<readonly [string, Variant]> = [
  ["while it runs", {}],
  ["through a drain", { closes: "drain" }],
  ["through a cancelling close", { closes: "cancel-pending" }],
  ["through a drain with a period", { closes: "drain", period: 120 }],
];

// INV: no limit exceeded, every call settles once, close always resolves
describe.each(KINDS)("random traffic on %s", (_kind, setupFor) => {
  it.each(VARIANTS)(
    "keeps every limit and loses no call %s",
    async (_, variant) => {
      await play(seedList(8), setupFor, variant);
    },
    seedTimeout(8),
  );
});
