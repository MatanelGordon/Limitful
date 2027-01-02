import { describe, expect, it } from "vitest";
import {
  type ClaimDecision,
  createInMemorySynchronization,
  minutes,
  type Quota,
  type SynchronizationClaim,
  seconds,
  type ThroughputRule,
  type ThroughputStrategy,
} from "../src/index.js";
import { ThroughputMeter } from "../src/internal/throughput/meter.js";
import { type Random, randomFrom } from "./support/random.js";
import { claimOf, valueOf } from "./support/synchronization-conformance.js";
import { perMinute } from "./support/synchronized.js";
import { VirtualClock } from "./support/virtual-clock.js";

const { signal } = new AbortController();

function setup() {
  const clock = new VirtualClock();
  const scope = createInMemorySynchronization({ clock }).scope("x");
  const ask = async (request: SynchronizationClaim): Promise<ClaimDecision> =>
    valueOf(await scope.claim(request, { signal }));
  return {
    clock,
    scope,
    ask,
    /** Credits that single claims get before the first denial. */
    spendAll: async (controllerId: string, rule: ThroughputRule, epoch = 1) => {
      for (let spent = 0; ; spent++) {
        const claim = { type: "throughput", cost: 1, rule, epoch } as const;
        const { type } = await ask(claimOf(claim, controllerId));
        if (type === "denied") return spent;
      }
    },
  };
}

describe("controllers with different rules on one scope", () => {
  // SP-015: they share nothing but the starts
  it("do not spend twice from a bucket or quota that both describe", async () => {
    const { ask, scope, spendAll } = setup();
    const quota = {
      type: "reset",
      capacity: 6,
      credits: 6,
      every: minutes(1),
    } as const;
    const rule: ThroughputRule = {
      limit: 1,
      per: minutes(1),
      strategy: { type: "token-bucket", capacity: 6 },
      quota,
    };
    const first = { type: "throughput", cost: 1, epoch: 1 } as const;
    await ask(claimOf({ ...first, rule }, "a"));
    await ask(claimOf({ ...first, rule: { ...rule, smooth: false } }, "b"));
    const next = { ...rule, limit: 9, strategy: perMinute(9).strategy };
    await ask(claimOf({ ...first, rule: next }, "c"));
    expect(await spendAll("a", rule)).toBe(3);
    scope.forgetRule("a");
    expect(await spendAll("c", next)).toBe(0);
  });

  // SP-015
  it("give no credit for the time before a rule was known", async () => {
    const { clock, scope, spendAll } = setup();
    expect(await spendAll("old", perMinute(2))).toBe(2);
    expect(await spendAll("new", perMinute(9))).toBe(0);
    scope.forgetRule("old");
    expect(await spendAll("new", perMinute(9))).toBe(0);
    clock.skip(60_000);
    expect(await spendAll("new", perMinute(9))).toBe(9);
  });

  // SP-015
  it("start what the remaining rules have allowed all along", async () => {
    const { scope, spendAll } = setup();
    const claim = { type: "throughput", cost: 1, epoch: 1 } as const;
    scope.claim(claimOf({ ...claim, rule: perMinute(5) }, "a"), { signal });
    expect(await spendAll("b", perMinute(3))).toBe(2);
    scope.forgetRule("b");
    expect(await spendAll("a", perMinute(5))).toBe(2);
  });

  // SP-015
  it("keep a rule until the last controller that has it is gone", async () => {
    const { clock, scope, spendAll } = setup();
    await spendAll("a", perMinute(1));
    await spendAll("b", perMinute(1));
    await spendAll("c", perMinute(4));
    clock.skip(60_000);
    let signals = 0;
    scope.onChange(() => signals++);
    expect(await spendAll("c", perMinute(4))).toBe(1);
    scope.forgetRule("a");
    expect(signals).toBe(0);
    clock.skip(60_000);
    expect(await spendAll("c", perMinute(4))).toBe(1);
    scope.forgetRule("b");
    expect(signals).toBe(1);
    clock.skip(60_000);
    expect(await spendAll("c", perMinute(4))).toBe(4);
  });
});

function oneOf<T>(random: Random, first: T, ...others: readonly T[]): T {
  return others[random(others.length + 1)] ?? first;
}

function randomRule(random: Random): ThroughputRule {
  const limit = 3 + random(6);
  const strategy = oneOf<ThroughputStrategy>(
    random,
    { type: "sliding-window" },
    { type: "fixed-window" },
    { type: "token-bucket", capacity: 3 + random(5) },
  );
  const capacity = 3 + random(6);
  const every = seconds(5 + random(20));
  const quota = oneOf<Quota | undefined>(
    random,
    undefined,
    { type: "reset", capacity, credits: capacity, every },
    { type: "refill", capacity, initialCredits: capacity, credits: 1, every },
  );
  return {
    limit,
    per: seconds(5 + random(10)),
    strategy,
    smooth: random(4) === 0,
    minimumStartSpacing: random(3) === 0 ? seconds(1) : undefined,
    quota,
  };
}

// SP-015: a scope is as strict as each rule on its own, and no stricter
it.each(Array.from({ length: 60 }, (_, seed) => seed + 1))(
  "grants exactly what every rule allows (seed %i)",
  async (seed) => {
    const random = randomFrom(seed);
    const { ask, clock, scope } = setup();
    const first = randomRule(random);
    const rules = [
      first,
      randomRule(random),
      // Shares most of its state with the first one.
      { ...first, minimumStartSpacing: seconds(2) },
      first,
    ];
    const claim = (index: number, cost: number) => {
      const { [index]: rule = first } = rules;
      const body = { type: "throughput", cost, rule, epoch: 1 } as const;
      return claimOf(body, `controller ${index}`);
    };
    const meters = rules.map((rule) => new ThroughputMeter(rule, clock.now()));
    for (const index of rules.keys()) await ask(claim(index, 1));
    // From here on, it makes no difference who came first.
    clock.skip(1_000_000);
    for (const meter of meters) meter.eligibleAt(1, clock.now());

    const undecided: { request: SynchronizationClaim; at: number }[] = [];
    for (let step = 0; step < 300; step++) {
      const now = clock.now();
      const cost = 1 + random(3);
      const request = claim(random(rules.length), cost);
      const at = Math.max(...meters.map((it) => it.eligibleAt(cost, now)));
      const decision = await ask(request);
      if (at <= now) {
        expect(decision.type).toBe("granted");
        for (const meter of meters) meter.spend(cost, now);
        undecided.push({ request, at: now });
      } else {
        const delay = expect.closeTo(at - now, 2) as unknown;
        expect(decision).toMatchObject({ retry: { type: "after", delay } });
      }
      if (random(5) === 0 && undecided.length > 0) {
        const [it] = undecided.splice(random(undecided.length), 1);
        if (it?.request.type !== "throughput") continue;
        await scope.release(
          { request: it.request, coordinated: true },
          {
            signal,
          },
        );
        for (const meter of meters) meter.refund(it.request.cost, it.at);
      }
      if (random(2) === 0) clock.skip(random(4_000));
    }
  },
);

describe("a quota of a rule that no controller has anymore", () => {
  const online: ThroughputRule = {
    limit: 100,
    per: seconds(1),
    strategy: { type: "sliding-window" },
  };
  const daily: Quota = {
    type: "reset",
    capacity: 10,
    credits: 10,
    every: minutes(1_440),
  };
  const batch: ThroughputRule = { ...online, quota: daily };
  const DAY = 86_400_000;

  // SP-015: another rule keeps the scope alive, so the rule of batch goes
  it("stays spent when the controller closes and another joins", async () => {
    const { clock, scope, spendAll } = setup();
    await spendAll("online", online);
    clock.skip(1_000);
    expect(await spendAll("batch-1", batch)).toBe(10);
    scope.forgetRule("batch-1");
    clock.skip(2_000);
    expect(await spendAll("batch-2", batch)).toBe(0);
    clock.skip(DAY);
    expect(await spendAll("batch-2", batch)).toBe(10);
  });

  // SP-015: update() can take the quota away and bring it back
  it("stays spent through a rule without it", async () => {
    const { clock, ask, spendAll } = setup();
    const claim = { type: "throughput", cost: 1, epoch: 1 } as const;
    await ask(claimOf({ ...claim, rule: online }, "online"));
    expect(await spendAll("batch", batch)).toBe(10);
    await ask(claimOf({ ...claim, epoch: 2, rule: online }, "batch"));
    clock.skip(2_000);
    expect(await spendAll("batch", batch, 3)).toBe(0);
  });

  // SP-015
  it("is refilled while the rule is gone", async () => {
    const { clock, scope, spendAll } = setup();
    const refilled: ThroughputRule = {
      ...online,
      quota: {
        type: "refill",
        capacity: 10,
        initialCredits: 10,
        credits: 1,
        every: minutes(1),
      },
    };
    await spendAll("online", online);
    clock.skip(1_000);
    expect(await spendAll("batch-1", refilled)).toBe(10);
    scope.forgetRule("batch-1");
    clock.skip(180_000);
    expect(await spendAll("batch-2", refilled)).toBe(3);
  });

  // SP-015: a scope is not forgotten while a quota period runs
  it("stays spent while other scopes come and go", async () => {
    const clock = new VirtualClock();
    const provider = createInMemorySynchronization({ clock });
    const claim = async (name: string, id: string, rule: ThroughputRule) => {
      const request = { type: "throughput", cost: 1, rule, epoch: 1 } as const;
      const answer = await provider
        .scope(name)
        .claim(claimOf(request, id), { signal });
      return valueOf(answer).type;
    };
    await claim("x", "online", online);
    clock.skip(1_000);
    for (let i = 0; i < 10; i++) await claim("x", "batch-1", batch);
    provider.scope("x").forgetRule("batch-1");
    clock.skip(2_000);
    for (let i = 0; i < 200; i++) await claim(`other-${i}`, "online", online);
    expect(await claim("x", "batch-2", batch)).toBe("denied");
  });
});

const withQuota = (quota: Quota): ThroughputRule => ({
  limit: 100,
  per: seconds(1),
  strategy: { type: "sliding-window" },
  quota,
});

/** A scope, and how to ask it many times with a second before each. */
const sharedScope = () => {
  const base = setup();
  const take = async (
    id: string,
    rule: ThroughputRule,
    cost = 1,
    epoch = 1,
  ) => {
    const claim = { type: "throughput", cost, rule, epoch } as const;
    const { type } = await base.ask(claimOf(claim, id));
    return type === "granted" ? cost : 0;
  };
  const drain = async (id: string, rule: ThroughputRule, epoch = 1) => {
    let granted = 0;
    for (let i = 0; i < 30; i++) {
      base.clock.skip(1_000);
      granted += await take(id, rule, 1, epoch);
    }
    return granted;
  };
  return { ...base, take, drain };
};

describe("a quota that rules of a scope share", () => {
  const DAY = 86_400_000;
  const every = minutes(1_440);
  const daily: Quota = { type: "reset", capacity: 10, credits: 10, every };
  const quotas: Quota[] = [
    daily,
    { type: "refill", capacity: 10, initialCredits: 10, credits: 10, every },
    { type: "manual", capacity: 10, initialCredits: 10 },
  ];
  const online: ThroughputRule = {
    limit: 11,
    per: seconds(60),
    strategy: { type: "sliding-window" },
  };
  // SP-015: a rolling deploy with a changed limit
  it.each(quotas)(
    "stays spent when the new rule joins before the old one leaves: $type",
    async (quota) => {
      const { drain, scope, take } = sharedScope();
      const before = withQuota(quota);
      const after = { ...before, limit: 200 };
      await take("online", online);
      expect(await drain("old", before)).toBe(10);
      await take("new", after);
      scope.forgetRule("old");
      expect(await drain("new", after)).toBe(0);
      expect(await drain("new", after)).toBe(0);
    },
  );

  // SP-015: each start is charged once, and all of them have one quota
  it("is one quota for controllers with different rules at once", async () => {
    const { clock, drain, scope, take } = sharedScope();
    const before = withQuota(daily);
    const after = { ...before, limit: 200 };
    await take("online", online);
    let granted = 0;
    for (let i = 0; i < 4; i++) granted += await take("old", before);
    for (let i = 0; i < 20; i++) {
      clock.skip(6_000);
      granted += await take(
        i % 2 ? "old" : "new",
        i % 2 ? before : after,
        1,
        1,
      );
    }
    expect(granted).toBe(10);
    scope.forgetRule("old");
    expect(await drain("new", after)).toBe(0);
    clock.skip(DAY);
    expect(await drain("new", after)).toBe(10);
  });

  // SP-015: a rule that allows less at once is charged less for a large job
  it.each(["closes", "drops the quota", "takes the other rule"] as const)(
    "stays spent when the controller whose rule was charged more %s",
    async (way) => {
      const { clock, drain, scope, take } = sharedScope();
      const large = withQuota(daily);
      const small = { ...large, limit: 2 };
      await take("large", large);
      await take("small", small);
      clock.skip(1_000);
      expect(await take("large", large, 6)).toBe(6);
      if (way === "closes") scope.forgetRule("large");
      else {
        const next = way === "drops the quota" ? online : small;
        await take("large", next, 1, 2);
      }
      // The large job is paid for with time under the small rule.
      clock.skip(70_000_000);
      expect(await drain("small", small)).toBeLessThanOrEqual(2);
    },
  );

  // SP-015: a rule that allows less at once still counts all of a large job
  it.each(["claimed", "adopted"] as const)(
    "counts all of a large job in the quota of a rule with a small limit: %s",
    async (way) => {
      const { ask, clock, drain, scope, take } = sharedScope();
      const small = { ...withQuota(daily), limit: 2 };
      await take("large", online);
      await take("small", small);
      clock.skip(1_000);
      const large = { type: "throughput", cost: 6, epoch: 1 } as const;
      const request = claimOf({ ...large, rule: online }, "large");
      if (way === "claimed") expect(await ask(request)).toHaveProperty("claim");
      else scope.adopt({ request, coordinated: true });
      // 3 of 10 are left, and a single controller would make a cost of 6 wait.
      clock.skip(70_000_000);
      expect(await take("large", online, 6)).toBe(0);
      scope.forgetRule("large");
      expect(await drain("small", small)).toBe(3);
    },
  );

  // SP-015: more than the quota holds takes all of it, once it is whole
  it("lets a cost above the quota of another rule wait until it is whole", async () => {
    const { clock, take } = sharedScope();
    const small = { ...withQuota(daily), limit: 2 };
    const other = { ...online, limit: 100 };
    await take("other", other);
    await take("small", small);
    clock.skip(1_000);
    expect(await take("other", other, 15)).toBe(0);
    clock.skip(DAY);
    expect(await take("other", other, 15)).toBe(15);
  });

  // SP-015: a start that did not happen gives back all that it took
  it("gets all of a large job back when it never starts", async () => {
    const { ask, clock, drain, scope, take } = sharedScope();
    const small = { ...withQuota(daily), limit: 2 };
    await take("large", online);
    await take("small", small);
    clock.skip(1_000);
    const large = { type: "throughput", cost: 6, epoch: 1 } as const;
    const decision = await ask(claimOf({ ...large, rule: online }, "large"));
    if (decision.type !== "granted") throw new Error("The claim was denied.");
    await scope.release(decision.claim, { signal });
    clock.skip(70_000_000);
    expect(await drain("small", small)).toBe(9);
  });

  // SP-015: a rule that goes keeps its later reset
  it.each(["is taken over later", "meets one that stays"] as const)(
    "does not reset before the rule that goes would have, which %s",
    async (way) => {
      const { clock, scope, take } = sharedScope();
      const isKept = way === "is taken over later";
      const period = seconds(isKept ? 40 : 20);
      const ten: Quota = {
        type: "reset",
        capacity: 10,
        credits: 10,
        every: period,
      };
      // Another quota, which the scope still has when the rule is gone.
      const twenty: Quota = { ...ten, capacity: 20, credits: 20 };
      const stays = withQuota(isKept ? twenty : ten);
      const goes = { ...withQuota(ten), limit: 200 };
      const bare = { ...online, limit: 1_000 };
      await take("goes", bare);
      await take("stays", stays);
      clock.skip(30_000);
      expect(await take("goes", goes, isKept ? 8 : 4, 2)).toBeGreaterThan(0);
      scope.forgetRule("goes");
      if (isKept) {
        expect(await take("stays", stays, 10)).toBe(10);
        clock.skip(2_000);
        expect(await take("next", goes)).toBe(1);
        clock.skip(9_000);
      } else clock.skip(11_000);
      const id = isKept ? "next" : "stays";
      const rule = isKept ? goes : stays;
      // Past the earlier reset, but not yet past that of the rule that is gone.
      expect(await take(id, rule, 10)).toBe(0);
      clock.skip(30_000);
      expect(await take(id, rule, 10)).toBe(10);
    },
  );

  // SP-015: whoever joins, leaves or changes, one period grants one quota
  it.each(Array.from({ length: 40 }, (_, seed) => seed + 1))(
    "grants no more than the quota in any order (seed %i)",
    async (seed) => {
      const random = randomFrom(seed);
      const { clock, scope, take } = sharedScope();
      const base = withQuota(quotas[random(quotas.length)] ?? daily);
      const rules = [
        { ...online, limit: 1_000 },
        base,
        { ...base, limit: 200 },
        { ...base, limit: 2 },
        { ...base, limit: 5, strategy: { type: "token-bucket", capacity: 5 } },
      ] satisfies ThroughputRule[];
      const pick = () => rules[random(rules.length)] ?? base;
      const controllers = [0, 1, 2].map((id) => ({
        id: `${id}`,
        rule: pick(),
        epoch: 1,
      }));
      let granted = 0;
      for (let step = 0; step < 150; step++) {
        const index = random(controllers.length);
        const { [index]: it } = controllers;
        if (!it) continue;
        if (random(10) === 0) {
          it.rule = pick();
          it.epoch++;
        } else if (random(12) === 0) {
          scope.forgetRule(it.id);
          controllers[index] = { id: `${step + 3}`, rule: pick(), epoch: 1 };
        } else {
          const cost = Math.min(1 + random(6), it.rule.limit);
          const got = await take(it.id, it.rule, cost, it.epoch);
          // A rule without the quota does not spend it.
          if (it.rule.quota !== undefined) granted += got;
        }
        // 150 steps stay well within one period.
        clock.skip(random(400_000));
      }
      expect(granted).toBeLessThanOrEqual(10);
    },
  );
});
