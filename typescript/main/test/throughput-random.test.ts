import { describe, expect, it } from "vitest";
import {
  createThroughputController,
  milliseconds,
  type Quota,
  startWithin,
  type ThroughputRule,
  type ThroughputStrategy,
} from "../src/index.js";
import { ThroughputMeter } from "../src/internal/throughput/meter.js";
import { randomFrom } from "./support/random.js";
import { item, type Item } from "./support/tasks.js";
import { FIXED, SLIDING } from "./support/throughput.js";
import { VirtualClock } from "./support/virtual-clock.js";

type Random = (below: number) => number;

const pick = <T>(random: Random, values: readonly [T, ...T[]]): T =>
  values[random(values.length)] ?? values[0];

/** Absorbs rounding. A whole credit or millisecond is far more. */
const ROUNDING = 0.01;

const randomRule = (random: Random): ThroughputRule => ({
  limit: 3 + random(15),
  per: milliseconds(pick(random, [100, 400, 1_000, 3_000])),
  strategy: pick<ThroughputStrategy>(random, [
    SLIDING,
    FIXED,
    { type: "token-bucket", capacity: 2 + random(15) },
  ]),
  smooth: random(4) === 0,
});

type Start = Readonly<{
  at: number;
  cost: number;
  isOpen: boolean;
  /** How many updates came before it. */
  generation: number;
}>;

const costOf = (starts: readonly Start[]): number =>
  starts.reduce((sum, { cost }) => sum + cost, 0);

/** Makes random starts, refunds and updates, and counts every start by hand. */
class MeterModel {
  readonly #random: Random;
  readonly #keepsStrategy: boolean;
  #now = 0;
  #rule: ThroughputRule;
  #meter: ThroughputMeter;
  #generation = 0;
  #updatedAt = 0;
  #starts: Start[] = [];
  /** The last start, even if it was refunded: that does not undo its pacing. */
  #last: Start | undefined;
  /** A boundary of the fixed windows. */
  #anchor = 0;
  /** A bucket counts the starts from this update on. One that was a bucket before kept its tokens. */
  #countsFrom = 0;

  constructor(seed: number) {
    this.#random = randomFrom(seed);
    this.#keepsStrategy = seed % 2 === 0;
    this.#rule = randomRule(this.#random);
    this.#meter = new ThroughputMeter(this.#rule, 0);
  }

  step(): void {
    const action = this.#random(10);
    if (action < 4) this.#now += pick(this.#random, [1, 20, 50, 130, 400, 999]);
    else if (action < 7) this.#start();
    else if (action < 8) this.#refund();
    else this.#update();
    expect(this.#meter.available(this.#now)).toBeLessThanOrEqual(
      this.#mostAvailable() + ROUNDING,
    );
  }

  /** After a long pause, nothing may be held back any more. */
  rest(): void {
    const { limit, per, strategy } = this.#rule;
    const most = strategy.type === "token-bucket" ? strategy.capacity : limit;
    this.#now += per * Math.ceil(Math.max(1, most / limit));
    expect(this.#meter.available(this.#now)).toBe(most);
  }

  #start(): void {
    const cost = 1 + this.#random(Math.min(3, this.#meter.maxCost));
    if (this.#meter.eligibleAt(cost, this.#now) > this.#now) return;
    expect(cost).toBeLessThanOrEqual(this.#mostAvailable() + ROUNDING);
    const before = this.#last;
    const isOpen = this.#random(3) === 0;
    this.#meter.spend(cost, this.#now);
    if (!isOpen) this.#meter.confirm(cost, this.#now);
    this.#last = {
      at: this.#now,
      cost,
      isOpen,
      generation: this.#generation,
    };
    this.#starts.push(this.#last);
    if (this.#rule.smooth && before !== undefined) {
      const { limit, per } = this.#rule;
      // Only a start that was late by less than 1 ms is caught up.
      expect(this.#now - before.at).toBeGreaterThan(
        (before.cost * per) / limit - 1,
      );
    }
  }

  #refund(): void {
    const open = this.#starts.filter(({ isOpen }) => isOpen);
    const start = open[this.#random(open.length)];
    if (start === undefined) return;
    this.#meter.refund(start.cost, start.at);
    this.#starts = this.#starts.filter((other) => other !== start);
  }

  #update(): void {
    const before = this.#rule;
    const next = {
      ...randomRule(this.#random),
      ...(this.#keepsStrategy && { strategy: before.strategy }),
    };
    const now = this.#now;
    const available = this.#meter.available(now);
    const eligibleAt = this.#meter.eligibleAt(1, now);
    this.#meter = this.#meter.replaceRule(next, now);
    this.#rule = next;
    this.#updatedAt = now;
    this.#generation++;

    // An update adds no credits, and costs no more than one period.
    expect(this.#meter.available(now)).toBeLessThanOrEqual(available);
    expect(this.#meter.eligibleAt(1, now)).toBeLessThanOrEqual(
      Math.max(eligibleAt, now + next.per) + ROUNDING,
    );
    if (next.strategy.type === "fixed-window") {
      this.#anchor =
        before.strategy.type === "fixed-window"
          ? this.#windowStart(before.per)
          : now;
    } else if (next.strategy.type === "token-bucket") {
      const wasBucket = before.strategy.type === "token-bucket";
      this.#countsFrom = wasBucket ? this.#generation : 0;
    }
  }

  #windowStart(per: number): number {
    return this.#anchor + Math.floor((this.#now - this.#anchor) / per) * per;
  }

  /** What the rule allows now, from every start on record. */
  #mostAvailable(): number {
    const { limit, per, strategy } = this.#rule;
    const since = (at: number): number =>
      costOf(this.#starts.filter((start) => start.at >= at));
    switch (strategy.type) {
      case "sliding-window":
        // Times are whole numbers, so this is every start of the last period.
        return Math.max(0, limit - since(this.#now - per + 1));
      case "fixed-window":
        return Math.max(0, limit - since(this.#windowStart(per)));
      case "token-bucket":
        return this.#mostTokens(strategy.capacity, limit / per);
    }
  }

  /**
   * From any start on, a bucket allows its capacity and what comes back since.
   * Starts before the update may have been more than that. They leave a bucket
   * with no tokens, and not with a debt, so only what has come back since the
   * update can be spent on top of them.
   */
  #mostTokens(capacity: number, perMs: number): number {
    const counted = this.#starts.filter(
      ({ generation }) => generation >= this.#countsFrom,
    );
    const isOld = ({ generation }: Start) => generation < this.#generation;
    return counted.reduce((most, first, index) => {
      const starts = counted.slice(index);
      const from = isOld(first) ? this.#updatedAt : first.at;
      const atUpdate = Math.max(
        costOf(starts.filter(isOld)),
        capacity + (from - first.at) * perMs,
      );
      const allowed = atUpdate + (this.#now - from) * perMs;
      return Math.min(most, allowed - costOf(starts));
    }, capacity);
  }
}

// TC-017: whatever the updates and refunds, a limit counts every start it should
it("lets no start through too early under random updates and refunds", () => {
  for (let seed = 1; seed <= 500; seed++) {
    const model = new MeterModel(seed);
    for (let step = 0; step < 120; step++) model.step();
    model.rest();
  }
});

/** Every start is due at a whole millisecond, so no timer is late. */
function wholeRule(random: Random) {
  const quota = pick<Quota | undefined>(random, [
    undefined,
    undefined,
    {
      type: "refill",
      capacity: 20,
      initialCredits: 5,
      credits: 1 + random(4),
      every: milliseconds(50 + random(400)),
    },
    { type: "reset", capacity: 12, credits: 6, every: milliseconds(500) },
  ]);
  return {
    limit: pick(random, [1, 2, 4, 5, 10]),
    per: milliseconds(pick(random, [100, 200, 1_000])),
    strategy: pick<ThroughputStrategy>(random, [
      SLIDING,
      FIXED,
      { type: "token-bucket", capacity: 2 + random(6) },
    ]),
    smooth: random(4) === 0,
    ...(random(4) === 0 && { minimumStartSpacing: milliseconds(30) }),
    ...(quota && { quota }),
  };
}

const unevenLimit = (random: Random) => ({
  limit: pick(random, [3, 6, 7, 9]),
  per: milliseconds(pick(random, [100, 250, 1_000])),
});

const unevenBucket = (random: Random) => ({
  ...unevenLimit(random),
  strategy: { type: "token-bucket", capacity: 2 + random(3) } as const,
});

/** Its bucket refills as fast as it is used, so only the pacing decides. */
const unevenPacing = (random: Random) => ({
  ...unevenLimit(random),
  strategy: { type: "token-bucket", capacity: 5 } as const,
  smooth: true,
});

/** The same controller, queue and next call for the same seed. */
async function queueOf(
  seed: number,
  ruleOf: (random: Random) => ThroughputRule,
  hasDeadlines: boolean,
) {
  const random = randomFrom(seed);
  const clock = new VirtualClock(0);
  const rule = ruleOf(random);
  const controller = createThroughputController({ ...rule, clock });
  const started = new Map<number, number>();
  const run = controller.wrap(({ id }: Item) => {
    started.set(id, clock.now());
  });
  const { limit, strategy } = rule;
  const maxCost = strategy.type === "token-bucket" ? strategy.capacity : limit;
  const randomCall = () => ({
    priority: random(3) === 0 ? random(11) - 5 : 0,
    cost: 1 + random(Math.min(3, maxCost)),
  });
  for (let id = random(40); id >= 0; id--) {
    const startDeadline = startWithin(milliseconds(random(4_000)));
    void run(item(id), {
      ...randomCall(),
      ...(hasDeadlines && random(5) === 0 && { startDeadline }),
    });
  }
  await clock.advance(random(300));
  return { clock, controller, run, started, call: randomCall(), random };
}

// JO-016, JO-018: both are compared with what then happens
describe("random queues", () => {
  /**
   * An estimate does not know that timers fire at whole milliseconds. That can
   * delay each start by less than 1 ms. Starts never wait less than estimated.
   * What one delay does to the next start depends on the rule:
   * - A bucket that is full at a start gains nothing while that start is late,
   *   so the delays add up.
   * - Pacing takes a delay back, so only that of the last start is left.
   *
   * Without whole times, a queued job could also just miss its own deadline.
   */
  it.each([
    ["of whole times", wholeRule, true, () => ROUNDING],
    [
      "of an uneven bucket",
      unevenBucket,
      false,
      (queued: number) => queued + 1,
    ],
    ["of uneven pacing", unevenPacing, false, () => 1],
  ] as const)(
    "start a call when estimated, and refuse no deadline it could meet: %s",
    async (_, ruleOf, hasDeadlines, latestAfter) => {
      const seen = { refused: 0, accepted: 0, estimated: 0 };
      for (let seed = 1; seed <= 100; seed++) {
        const free = await queueOf(seed, ruleOf, hasDeadlines);
        const estimate = free.controller.estimateStart(free.call);
        const { queued } = free.controller.snapshot();
        const calledAt = free.clock.now();
        void free.run(item(1_000), free.call);
        await free.clock.advance(120_000);
        const wait = (free.started.get(1_000) ?? Infinity) - calledAt;

        expect(estimate.type).not.toBe("unknown");
        const startsIn = estimate.type === "at" ? estimate.startsIn : 0;
        const isNow = estimate.type === "now";
        if (!isNow) seen.estimated++;
        expect(wait, `seed ${seed}`).toBeGreaterThanOrEqual(
          startsIn - ROUNDING,
        );
        expect(wait, `seed ${seed}`).toBeLessThan(
          startsIn + latestAfter(queued),
        );

        const bound = await queueOf(seed, ruleOf, hasDeadlines);
        const deadline = bound.random(2 * wait + 2);
        const result = bound.run(item(1_000), {
          ...bound.call,
          startDeadline: startWithin(milliseconds(deadline)),
        });
        await bound.clock.advance(120_000);
        const answer = await result;
        const isRefused =
          !answer.ok && answer.error.type === "deadline-unreachable";
        seen[isRefused ? "refused" : "accepted"]++;
        // A call that starts at once has no deadline to miss.
        expect(answer.ok, `seed ${seed}`).toBe(isNow || wait < deadline);
        expect(isRefused, `seed ${seed}`).toBe(!isNow && startsIn >= deadline);
      }
      // Every kind of answer was really put to the test.
      expect(Math.min(...Object.values(seen))).toBeGreaterThan(20);
    },
  );
});
