import { describe, expect, it } from "vitest";
import {
  createInMemorySynchronization,
  milliseconds,
  minutes,
  seconds,
  type SynchronizationClaim,
  type SynchronizationScope,
  type ThroughputRule,
} from "../src/index.js";
import {
  claimOf,
  describeSynchronizationProvider,
  valueOf,
} from "./support/synchronization-conformance.js";
import { VirtualClock } from "./support/virtual-clock.js";

describeSynchronizationProvider("InMemorySynchronization", () => {
  const clock = new VirtualClock();
  return {
    provider: createInMemorySynchronization({ clock }),
    advance: (ms) => clock.advance(ms),
  };
});

const { signal } = new AbortController();

async function isGranted(
  scope: SynchronizationScope,
  request: SynchronizationClaim,
): Promise<boolean> {
  const decision = valueOf(await scope.claim(request, { signal }));
  return decision.type === "granted";
}

/** How many claims of this kind are granted before the first denial. */
async function countGranted(
  scope: SynchronizationScope,
  body: Parameters<typeof claimOf>[0],
): Promise<number> {
  let granted = 0;
  while (granted < 1_000 && (await isGranted(scope, claimOf(body)))) granted++;
  return granted;
}

/** Credits that greedy claims of `cost` get within `duration`. */
async function spendGreedily(
  rule: ThroughputRule,
  share: (limit: number) => number,
  cost: number,
  duration: number,
): Promise<number> {
  const clock = new VirtualClock();
  const end = clock.now() + duration;
  const scope = createInMemorySynchronization({ clock, share }).scope("s");
  let spent = 0;
  for (;;) {
    const request = claimOf({ type: "throughput", cost, rule, epoch: 1 });
    const decision = valueOf(await scope.claim(request, { signal }));
    if (decision.type === "granted") {
      spent += cost;
    } else {
      if (decision.retry.type !== "after") throw new Error("No way forward.");
      const delay = Math.max(1, Math.ceil(decision.retry.delay));
      if (clock.now() + delay > end) return spent;
      clock.skip(delay);
    }
  }
}

const perMinute = (limit: number): ThroughputRule => ({
  limit,
  per: minutes(1),
  strategy: { type: "sliding-window" },
});

const creditFor = (controllerId: string, limit: number) =>
  claimOf(
    { type: "throughput", cost: 1, rule: perMinute(limit), epoch: 1 },
    controllerId,
  );

const quarter = (limit: number): number => limit / 4;

describe("InMemorySynchronization", () => {
  it("checks its options", () => {
    expect(() => createInMemorySynchronization({ share: 2 as never })).toThrow(
      /share must be a function/,
    );
    expect(() => createInMemorySynchronization({ clock: {} as never })).toThrow(
      /clock\.now/,
    );
  });

  it("accepts a listener although it never has anything to report", () => {
    const provider = createInMemorySynchronization();
    expect(() => provider.subscribe("no" as never)).toThrow(TypeError);
    expect(() => provider.subscribe(() => {})()).not.toThrow();
  });

  // SP-024, SP-026: a local share of each limit, rounded down
  // SP-018: and at least one task, so that work never stops
  it.each([
    { limit: 90, instances: 3, slots: 30 },
    { limit: 10, instances: 4, slots: 2 },
    { limit: 49, instances: 49, slots: 1 },
    { limit: 2, instances: 5, slots: 1 },
  ])(
    "gives one of $instances processes $slots of $limit tasks",
    async ({ instances, limit, slots }) => {
      const share = (whole: number) => whole / instances;
      const provider = createInMemorySynchronization({ share });
      const tasks = { type: "concurrency", limit } as const;
      expect(await countGranted(provider.scope("one"), tasks)).toBe(slots);

      const groups = {
        type: "grouped-concurrency",
        group: "a",
        limit: 1_000,
        globalLimit: limit,
      } as const;
      expect(await countGranted(provider.scope("two"), groups)).toBe(slots);
    },
  );

  // SP-021: a fixed limit during an outage, never above the configured one
  it("supports a share that is a fixed number", async () => {
    const provider = createInMemorySynchronization({ share: () => 2 });
    const scope = provider.scope("startup");
    expect(await countGranted(scope, { type: "concurrency", limit: 9 })).toBe(
      2,
    );
    expect(
      await countGranted(provider.scope("small"), {
        type: "concurrency",
        limit: 1,
      }),
    ).toBe(1);
  });

  // SP-019: a share of a rate is never the full rate, whatever the strategy
  describe("a quarter of a time limit", () => {
    const rules: readonly (readonly [string, ThroughputRule])[] = [
      [
        "fixed window",
        { limit: 100, per: minutes(1), strategy: { type: "fixed-window" } },
      ],
      [
        "sliding window",
        { limit: 100, per: minutes(1), strategy: { type: "sliding-window" } },
      ],
      [
        "token bucket",
        {
          limit: 100,
          per: minutes(1),
          strategy: { type: "token-bucket", capacity: 100 },
        },
      ],
      [
        "smooth pacing",
        {
          limit: 100,
          per: minutes(1),
          strategy: { type: "sliding-window" },
          smooth: true,
        },
      ],
      [
        "minimum spacing",
        {
          limit: 1_000,
          per: minutes(1),
          strategy: { type: "sliding-window" },
          minimumStartSpacing: milliseconds(600),
        },
      ],
      [
        "reset quota",
        {
          limit: 1_000,
          per: minutes(1),
          strategy: { type: "sliding-window" },
          quota: {
            type: "reset",
            capacity: 100,
            credits: 100,
            every: minutes(1),
          },
        },
      ],
      [
        "refill quota",
        {
          limit: 1_000,
          per: minutes(1),
          strategy: { type: "sliding-window" },
          quota: {
            type: "refill",
            capacity: 100,
            initialCredits: 100,
            credits: 50,
            every: seconds(30),
          },
        },
      ],
    ];
    it.each(rules)("holds for %s", async (_name, rule) => {
      const spent = await spendGreedily(rule, quarter, 1, 20 * 60_000);
      // 25 per minute for 20 minutes, and at most one more burst of 25.
      expect(spent).toBeLessThanOrEqual(525);
      expect(spent).toBeGreaterThanOrEqual(475);
    });

    // A job may cost more than the whole share. It starts, and is paid for with time.
    it.each(rules.filter(([name]) => name !== "minimum spacing"))(
      "holds for %s when a job costs more than the share",
      async (_name, rule) => {
        const spent = await spendGreedily(rule, quarter, 60, 60 * 60_000);
        expect(spent).toBeLessThanOrEqual(1_560);
        expect(spent).toBeGreaterThanOrEqual(900);
      },
    );
  });

  it("divides by a number that leaves a remainder", async () => {
    const provider = createInMemorySynchronization({
      clock: new VirtualClock(),
      share: (limit) => limit / 3,
    });
    const rule = {
      limit: 30,
      per: minutes(1),
      strategy: { type: "sliding-window" },
    } as const;
    const body = { type: "throughput", cost: 1, rule, epoch: 1 } as const;
    expect(await countGranted(provider.scope("x"), body)).toBe(10);
  });

  it.each([0, -1, Number.NaN, undefined])(
    "reports a share of %s instead of guessing",
    async (share) => {
      const provider = createInMemorySynchronization({
        share: () => share as number,
      });
      const result = await provider
        .scope("x")
        .claim(claimOf({ type: "concurrency", limit: 1 }), { signal });
      expect(result).toMatchObject({
        ok: false,
        error: { type: "synchronization-failed" },
      });
    },
  );

  it("counts an adopted claim even above the limit, and releases it", async () => {
    const scope = createInMemorySynchronization().scope("x");
    const claims = [1, 2].map(() => ({
      request: claimOf({ type: "concurrency", limit: 1 }),
      coordinated: true,
    }));
    for (const claim of [...claims, ...claims]) scope.adopt(claim);
    const tasks = { type: "concurrency", limit: 2 } as const;
    expect(await countGranted(scope, tasks)).toBe(0);
    for (const claim of claims) await scope.release(claim, { signal });
    expect(await countGranted(scope, tasks)).toBe(2);
  });

  it("does not go into debt for adopted credits", async () => {
    const clock = new VirtualClock();
    const scope = createInMemorySynchronization({
      clock,
      share: (limit) => limit / 4,
    }).scope("x");
    const rule = {
      limit: 10,
      per: seconds(10),
      strategy: { type: "token-bucket", capacity: 10 },
    } as const;
    const body = { type: "throughput", cost: 1, rule, epoch: 1 } as const;
    for (let i = 0; i < 100; i++) {
      scope.adopt({ request: claimOf(body), coordinated: true });
    }
    expect(await isGranted(scope, claimOf(body))).toBe(false);
    // One credit per second, of which a quarter is ours.
    clock.skip(4_000);
    expect(await isGranted(scope, claimOf(body))).toBe(true);
  });

  it("returns no more of a released rate claim than is still missing", async () => {
    const clock = new VirtualClock();
    const scope = createInMemorySynchronization({ clock }).scope("s");
    const body = {
      type: "throughput",
      cost: 1,
      rule: {
        limit: 2,
        per: seconds(1),
        strategy: { type: "token-bucket", capacity: 2 },
      },
      epoch: 1,
    } as const;
    const first = valueOf(await scope.claim(claimOf(body), { signal }));
    if (first.type !== "granted") throw new Error("Not granted.");
    clock.skip(400);
    expect(await isGranted(scope, claimOf(body))).toBe(true);
    clock.skip(200);
    expect(await isGranted(scope, claimOf(body))).toBe(true);
    valueOf(await scope.release(first.claim, { signal }));
    expect(await isGranted(scope, claimOf(body))).toBe(false);
    clock.skip(300);
    expect(await isGranted(scope, claimOf(body))).toBe(true);
  });

  it("forgets unused scopes, but never one that still limits something", async () => {
    const clock = new VirtualClock();
    let asked = 0;
    const provider = createInMemorySynchronization({
      clock,
      share: (limit) => (asked++, limit),
    });
    const rule = {
      limit: 1,
      per: minutes(1),
      strategy: { type: "sliding-window" },
    } as const;
    const credit = { type: "throughput", cost: 1, rule, epoch: 1 } as const;
    await isGranted(provider.scope("busy"), claimOf(credit));
    await isGranted(
      provider.scope("held"),
      claimOf({ type: "concurrency", limit: 1 }),
    );
    for (let i = 0; i < 1_000; i++) {
      const scope = provider.scope(`tenant:${i}`);
      const request = claimOf({ type: "concurrency", limit: 1 });
      const decision = valueOf(await scope.claim(request, { signal }));
      if (decision.type === "granted") {
        await scope.release(decision.claim, { signal });
      }
    }
    expect(asked).toBeGreaterThan(1_000);
    expect(await isGranted(provider.scope("busy"), claimOf(credit))).toBe(
      false,
    );
    expect(
      await isGranted(
        provider.scope("held"),
        claimOf({ type: "concurrency", limit: 1 }),
      ),
    ).toBe(false);
  });

  it("lets waiting jobs ask again when their share has grown", async () => {
    let instances = 2;
    const provider = createInMemorySynchronization({
      share: (limit) => limit / instances,
    });
    const scope = provider.scope("x");
    let signals = 0;
    scope.onChange(() => signals++);
    const tasks = { type: "concurrency", limit: 2 } as const;
    expect(await countGranted(scope, tasks)).toBe(1);
    instances = 1;
    expect(signals).toBe(0);
    provider.shareChanged();
    expect(signals).toBe(1);
    expect(await countGranted(scope, tasks)).toBe(1);
  });

  it("signals waiting claims when a strict rule is forgotten", async () => {
    const clock = new VirtualClock();
    const scope = createInMemorySynchronization({ clock }).scope("x");
    let signals = 0;
    scope.onChange(() => signals++);
    await isGranted(scope, creditFor("a", 1));
    scope.forgetRule("unknown");
    expect(await isGranted(scope, creditFor("b", 5))).toBe(false);
    scope.forgetRule("unknown");
    expect(signals).toBe(0);
    scope.forgetRule("a");
    expect(signals).toBe(1);
  });

  it("lets listeners take turns at being told first", async () => {
    const scope = createInMemorySynchronization().scope("x");
    const order: string[] = [];
    scope.onChange(() => order.push("a"));
    scope.onChange(() => order.push("b"));
    for (let round = 0; round < 2; round++) {
      const first = claimOf({ type: "concurrency", limit: 1 });
      await isGranted(scope, first);
      await isGranted(scope, claimOf({ type: "concurrency", limit: 1 }));
      await scope.release({ request: first, coordinated: true }, { signal });
    }
    expect(order).toEqual(["a", "b", "b", "a"]);
  });
});
