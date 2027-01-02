import {
  createInMemorySynchronization,
  type Duration,
  minutes,
  type Quota,
  type ThroughputRule,
} from "limitful";
import { describe, expect, it } from "vitest";
import { randomFrom } from "../../../main/test/support/random.js";
import { valueOf } from "../../../main/test/support/synchronization-conformance.js";
import { VirtualClock } from "../../../main/test/support/virtual-clock.js";
import { encodeRule } from "../../src/internal/rule-wire.js";
import { REDIS_URL, useRedis } from "../support/real-redis.js";
import { scriptAt } from "../support/script-at.js";

const ms = (value: number) => value as Duration;
const { signal } = new AbortController();

const every = minutes(1_440);
const reset: Quota = { type: "reset", capacity: 10, credits: 10, every };
const quotas: Quota[] = [
  reset,
  { type: "refill", capacity: 10, initialCredits: 10, credits: 10, every },
  { type: "manual", capacity: 10, initialCredits: 10 },
];
const online: ThroughputRule = {
  limit: 11,
  per: ms(60_000),
  strategy: { type: "sliding-window" },
};
const wide = (quota: Quota): ThroughputRule => ({
  limit: 100,
  per: ms(1_000),
  strategy: { type: "sliding-window" },
  quota,
});

const each = (count: number) => ({ script: count, memory: count });

describe.skipIf(REDIS_URL === undefined)(
  "the throughput script, with a quota that rules share",
  () => {
    const redis = useRedis();

    /** The same calls to the script and to the in-memory limit. */
    const both = () => {
      const clock = new VirtualClock();
      const run = scriptAt(redis.client, clock, redis.prefix());
      const model = createInMemorySynchronization({ clock }).scope("model");
      let reservation = 0;
      let refundLast: () => Promise<void>;
      /** The credits that each of them grants. */
      const take = async (
        id: string,
        rule: ThroughputRule,
        cost = 1,
        epoch = 1,
      ) => {
        reservation++;
        const [isGranted] = await run(
          "claim",
          id,
          epoch,
          encodeRule(rule),
          reservation,
          cost,
        );
        const identity = { controllerId: id, jobId: "j", reservation };
        const request = { type: "throughput", cost, rule, epoch } as const;
        const decision = valueOf(
          await model.claim({ ...request, identity }, { signal }),
        );
        const taken = reservation;
        refundLast = async () => {
          await run("refund", taken, cost);
          if (decision.type !== "granted") return;
          valueOf(await model.release(decision.claim, { signal }));
        };
        return {
          script: isGranted * cost,
          memory: decision.type === "granted" ? cost : 0,
        };
      };
      return {
        clock,
        take,
        /** Gives back the start of the last claim. */
        refundLast: () => refundLast(),
        forget: async (id: string) => {
          model.forgetRule(id);
          await run("forget", id);
        },
        /** Lets the lease of every controller that is not named end. */
        expireAllBut: async (
          alive: readonly (readonly [string, ThroughputRule])[],
          ...gone: string[]
        ) => {
          for (let i = 0; i < 2; i++) {
            clock.skip(40_000);
            await run(
              "touch",
              ...alive.flatMap(([id, rule]) => [id, 1, encodeRule(rule)]),
            );
          }
          for (const id of gone) model.forgetRule(id);
        },
        /** What 30 claims get, with a second before each. */
        drain: async (id: string, rule: ThroughputRule, epoch = 1) => {
          const granted = { script: 0, memory: 0 };
          for (let i = 0; i < 30; i++) {
            clock.skip(1_000);
            const got = await take(id, rule, 1, epoch);
            granted.script += got.script;
            granted.memory += got.memory;
          }
          return granted;
        },
      };
    };

    // SP-015: a rolling deploy with a changed limit
    it.each(quotas)(
      "stays spent when the new rule joins before the old one leaves: $type",
      async (quota) => {
        const { drain, forget, take } = both();
        const before = wide(quota);
        const after = { ...before, limit: 200 };
        await take("online", online);
        expect(await drain("old", before)).toEqual(each(10));
        await take("new", after);
        await forget("old");
        expect(await drain("new", after)).toEqual(each(0));
        expect(await drain("new", after)).toEqual(each(0));
      },
    );

    // SP-015: the same when the old process died
    it("stays spent when the lease of the old rule ends after the new one joined", async () => {
      const { drain, expireAllBut, take } = both();
      const before = wide(reset);
      const after = { ...before, limit: 200 };
      await take("online", online);
      expect(await drain("old", before)).toEqual(each(10));
      await take("new", after);
      await expireAllBut(
        [
          ["online", online],
          ["new", after],
        ],
        "old",
      );
      expect(await drain("new", after)).toEqual(each(0));
    });

    // SP-015: each start is charged once, and all of them have one quota
    it("is one quota for controllers with different rules at once", async () => {
      const { clock, drain, forget, take } = both();
      const before = wide(reset);
      const after = { ...before, limit: 200 };
      await take("online", online);
      const granted = { script: 0, memory: 0 };
      for (let i = 0; i < 24; i++) {
        clock.skip(6_000);
        const isNew = i >= 4 && i % 2 === 0;
        const got = await take(isNew ? "new" : "old", isNew ? after : before);
        granted.script += got.script;
        granted.memory += got.memory;
      }
      expect(granted).toEqual(each(10));
      await forget("old");
      expect(await drain("new", after)).toEqual(each(0));
      clock.skip(86_400_000);
      expect(await drain("new", after)).toEqual(each(10));
    });

    // SP-015: a rule that allows less at once is charged less for a large job
    it.each(["closes", "drops the quota", "takes the other rule"] as const)(
      "stays spent when the controller whose rule was charged more %s",
      async (way) => {
        const { clock, drain, forget, take } = both();
        const large = wide(reset);
        const small = { ...large, limit: 2 };
        await take("large", large);
        await take("small", small);
        clock.skip(1_000);
        expect(await take("large", large, 6)).toEqual(each(6));
        if (way === "closes") await forget("large");
        else {
          const next = way === "drops the quota" ? online : small;
          await take("large", next, 1, 2);
        }
        // The large job is paid for with time under the small rule.
        clock.skip(70_000_000);
        const granted = await drain("small", small);
        expect(granted.script).toBe(granted.memory);
        expect(granted.script).toBeLessThanOrEqual(2);
      },
    );

    // SP-015: a rule that allows less at once still counts all of a large job
    it.each(quotas)(
      "counts all of a large job in the quota of a rule with a small limit: $type",
      async (quota) => {
        const { clock, drain, forget, take } = both();
        const small = { ...wide(quota), limit: 2 };
        await take("large", online);
        await take("small", small);
        clock.skip(1_000);
        expect(await take("large", online, 6)).toEqual(each(6));
        // Past the pause. Only `small` asks, as its lease would end otherwise.
        clock.skip(70_000_000);
        await forget("large");
        expect(await drain("small", small)).toEqual(each(3));
      },
    );

    // SP-015: more than the quota holds takes all of it, once it is whole
    it("lets a cost above the quota of another rule wait until it is whole", async () => {
      const { clock, take } = both();
      const small = { ...wide(reset), limit: 2 };
      const other = { ...online, limit: 100 };
      await take("other", other);
      await take("small", small);
      clock.skip(1_000);
      expect(await take("other", other, 15)).toEqual(each(0));
      clock.skip(86_400_000);
      expect(await take("other", other, 15)).toEqual(each(15));
    });

    // SP-015: a start that did not happen gives back all that it took
    it.each(quotas)(
      "gets all of a large job back when it never starts: $type",
      async (quota) => {
        const { clock, drain, refundLast, take } = both();
        const small = { ...wide(quota), limit: 2 };
        await take("large", online);
        await take("small", small);
        clock.skip(1_000);
        expect(await take("large", online, 6)).toEqual(each(6));
        await refundLast();
        clock.skip(70_000_000);
        expect(await drain("small", small)).toEqual(each(9));
      },
    );

    // SP-015: a rule that goes keeps its later reset
    it.each(["is taken over later", "meets one that stays"] as const)(
      "does not reset before the rule that goes would have, which %s",
      async (way) => {
        const { clock, forget, take } = both();
        const isKept = way === "is taken over later";
        const period = ms(isKept ? 40_000 : 20_000);
        const ten: Quota = {
          type: "reset",
          capacity: 10,
          credits: 10,
          every: period,
        };
        // Another quota, which the scope still has when the rule is gone.
        const twenty: Quota = { ...ten, capacity: 20, credits: 20 };
        const stays = wide(isKept ? twenty : ten);
        const goes = { ...wide(ten), limit: 200 };
        const bare = { ...online, limit: 1_000 };
        const cost = isKept ? 8 : 4;
        await take("goes", bare);
        await take("stays", stays);
        clock.skip(30_000);
        expect(await take("goes", goes, cost, 2)).toEqual(each(cost));
        await forget("goes");
        if (isKept) {
          expect(await take("stays", stays, 10)).toEqual(each(10));
          clock.skip(2_000);
          expect(await take("next", goes)).toEqual(each(1));
          clock.skip(9_000);
        } else clock.skip(11_000);
        const id = isKept ? "next" : "stays";
        const rule = isKept ? goes : stays;
        // Past the earlier reset, but not yet past that of the rule that is gone.
        expect(await take(id, rule, 10)).toEqual(each(0));
        clock.skip(30_000);
        expect(await take(id, rule, 10)).toEqual(each(10));
      },
    );

    // SP-015, SP-029: whoever joins, leaves or changes
    it("decides like the in-memory limit in any order", async () => {
      for (let seed = 1; seed <= 12; seed++) {
        const random = randomFrom(seed);
        const { clock, forget, take } = both();
        const base = wide(quotas[random(quotas.length)] ?? reset);
        const rules = [
          { ...online, limit: 1_000 },
          base,
          { ...base, limit: 200 },
          { ...base, limit: 2 },
          { ...base, limit: 5 },
        ] satisfies ThroughputRule[];
        const pick = () => rules[random(rules.length)] ?? base;
        const join = (id: string) => ({ id, rule: pick(), epoch: 1 });
        const controllers = [join("0"), join("1"), join("2")];
        let granted = 0;
        for (let step = 0; step < 60; step++) {
          const index = random(controllers.length);
          const { [index]: it } = controllers;
          if (!it) continue;
          if (random(8) === 0) {
            it.rule = pick();
            it.epoch++;
          } else if (random(10) === 0) {
            await forget(it.id);
            controllers[index] = join(`${step + 3}`);
          } else {
            const cost = Math.min(1 + random(6), it.rule.limit);
            const got = await take(it.id, it.rule, cost, it.epoch);
            expect(got.script, `seed ${seed}, step ${step}`).toBe(got.memory);
            if (it.rule.quota !== undefined) granted += got.script;
          }
          // All steps stay within a lease, which the in-memory limit does not have.
          clock.skip(1 + random(600));
        }
        expect(granted, `seed ${seed}`).toBeLessThanOrEqual(10);
      }
    });
  },
);
