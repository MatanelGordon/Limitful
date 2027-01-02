import {
  type ClaimDecision,
  createInMemorySynchronization,
  type Duration,
  type GrantedClaim,
  type SynchronizationClaim,
  type ThroughputRule,
} from "limitful";
import { describe, expect, it } from "vitest";
import { VirtualClock } from "../../../main/test/support/virtual-clock.js";
import { encodeRule } from "../../src/internal/rule-wire.js";
import { RATE } from "../../src/internal/scripts/rate.js";
import { REDIS_URL, useRedis } from "../support/real-redis.js";

const ms = (value: number) => value as Duration;
const { signal } = new AbortController();

/** A small generator with a seed, so that a failure can be repeated. */
function randomFrom(seed: number) {
  let state = seed;
  return (below: number) => {
    state = (state * 1_103_515_245 + 12_345) % 2_147_483_648;
    return Math.floor((state / 2_147_483_648) * below);
  };
}

type ThroughputClaim = Extract<
  SynchronizationClaim,
  Readonly<{ type: "throughput" }>
>;

const waitOf = (decision: ClaimDecision): number => {
  if (decision.type === "granted") return 0;
  const { retry } = decision;
  return retry.type === "after" ? Math.ceil(retry.delay - 1e-6) : -1;
};

describe.skipIf(REDIS_URL === undefined)("the throughput script", () => {
  const redis = useRedis();

  // The time travels in an extra key, so that Redis compiles the script once.
  const source = RATE.source.replace(
    "redis.call('TIME')",
    () => "{ string.match(KEYS[3], '(%d+):(%d+)$') }",
  );

  /** Runs the real script, with the server clock replaced by `clock`. */
  const scriptAt = (clock: VirtualClock, prefix: string) => {
    const keys = [`{${prefix}}:rate`, `{${prefix}}:rate:log`];
    return async (operation: string, epoch: number, ...rest: string[]) => {
      const now = clock.now();
      const time = `{${prefix}}:${Math.floor(now / 1_000)}:${(now % 1_000) * 1_000}`;
      return (await redis.client.eval(source, {
        keys: [...keys, time],
        arguments: [operation, String(epoch), ...rest],
      })) as [number, number];
    };
  };

  const rules: Record<string, ThroughputRule> = {
    fixed: { limit: 5, per: ms(100), strategy: { type: "fixed-window" } },
    sliding: { limit: 5, per: ms(100), strategy: { type: "sliding-window" } },
    token: {
      limit: 5,
      per: ms(100),
      strategy: { type: "token-bucket", capacity: 7, initialTokens: 3 },
    },
    "smooth with spacing": {
      limit: 5,
      per: ms(100),
      strategy: { type: "sliding-window" },
      smooth: true,
      minimumStartSpacing: ms(25),
    },
    "refill quota": {
      limit: 5,
      per: ms(100),
      strategy: { type: "fixed-window" },
      quota: {
        type: "refill",
        capacity: 8,
        initialCredits: 4,
        credits: 3,
        every: ms(130),
      },
    },
    "reset quota": {
      limit: 5,
      per: ms(100),
      strategy: { type: "token-bucket", capacity: 5 },
      quota: { type: "reset", capacity: 12, credits: 9, every: ms(270) },
    },
    "manual quota": {
      limit: 5,
      per: ms(100),
      strategy: { type: "sliding-window" },
      quota: { type: "manual", capacity: 60, initialCredits: 50 },
    },
  };
  const all = Object.entries(rules);

  /** Applies the same random history to the script and to the in-memory limit. */
  const compare = async (
    seed: number,
    pick: (step: number) => [ThroughputRule, number],
  ) => {
    const random = randomFrom(seed);
    const clock = new VirtualClock();
    const run = scriptAt(clock, redis.prefix());
    const model = createInMemorySynchronization({ clock }).scope("model");
    const granted: GrantedClaim[] = [];
    // Sent without waiting for each reply. Redis keeps their order.
    const replies: Promise<unknown>[] = [];
    const expectations: unknown[] = [];
    for (let step = 0; step < 120; step++) {
      const [rule, epoch] = pick(step);
      if (random(8) === 0 && granted.length > 0) {
        // Only starts that did not happen are refunded, and those are recent.
        const claim = granted.pop() as GrantedClaim;
        const spent = claim.request as ThroughputClaim;
        const id = String(spent.identity.reservation);
        const wire = [encodeRule(spent.rule), "60000"];
        replies.push(
          run("refund", spent.epoch, ...wire, id, String(spent.cost)),
        );
        expectations.push(expect.anything());
        await model.release(claim, { signal });
      } else {
        const cost = 1 + random(3);
        const request: SynchronizationClaim = {
          type: "throughput",
          identity: { controllerId: "c", jobId: "j", reservation: step },
          cost,
          rule,
          epoch,
        };
        const expected = (await model.claim(request, { signal })).orThrow();
        const wire = [encodeRule(rule), "60000", String(step), String(cost)];
        const label = `seed ${seed}, step ${step}, cost ${cost}`;
        replies.push(
          run("claim", epoch, ...wire).then((reply) => [label, ...reply]),
        );
        expectations.push([
          label,
          expected.type === "granted" ? 1 : 0,
          waitOf(expected),
        ]);
        if (expected.type === "granted") granted.push(expected.claim);
      }
      clock.skip(random(3) === 0 ? random(90) : random(12));
    }
    expect(await Promise.all(replies)).toEqual(expectations);
  };

  // SP-029, RDS-022
  it.each(all)("decides like the in-memory limit: %s", async (_, rule) => {
    for (const seed of [1, 2, 3]) await compare(seed, () => [rule, 1]);
  });

  // SP-015
  it("carries spent credits through rule changes like the in-memory limit", async () => {
    for (const seed of [4, 5, 6, 7, 8, 9]) {
      const random = randomFrom(seed * 31);
      let current: [ThroughputRule, number] = [
        rules["fixed"] as ThroughputRule,
        1,
      ];
      await compare(seed, (step) => {
        if (step % 15 === 14) {
          const [, base] = all[random(all.length)] as [string, ThroughputRule];
          const limit = 3 + random(6);
          current = [{ ...base, limit }, current[1] + 1];
        }
        return current;
      });
    }
  });
});
