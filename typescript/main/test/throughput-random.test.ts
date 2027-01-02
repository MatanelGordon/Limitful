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
import { VirtualClock } from "./support/virtual-clock.js";

type Random = (below: number) => number;

const pick = <T>(random: Random, values: readonly [T, ...T[]]): T =>
  values[random(values.length)] ?? values[0];

const randomStrategy = (random: Random): ThroughputStrategy =>
  pick<ThroughputStrategy>(random, [
    { type: "sliding-window" },
    { type: "fixed-window" },
    { type: "token-bucket", capacity: 2 + random(6) },
  ]);

const randomRule = (random: Random): ThroughputRule => ({
  limit: 3 + random(6),
  per: milliseconds(pick(random, [100, 400, 1_000, 3_000])),
  strategy: randomStrategy(random),
});

type Start = { at: number; cost: number; isOpen: boolean };

const costOf = (starts: readonly Start[]): number =>
  starts.reduce((sum, { cost }) => sum + cost, 0);

/** Makes random starts, refunds and updates, and counts every start by hand. */
class MeterModel {
  readonly #random: Random;
  #now = 0;
  #rule: ThroughputRule;
  #meter: ThroughputMeter;
  #starts: Start[] = [];
  /** A start of the fixed window. */
  #anchor = 0;
  /** A bucket that follows a bucket counts its starts from here. */
  #countsFrom = 0;

  constructor(seed: number) {
    this.#random = randomFrom(seed);
    this.#rule = randomRule(this.#random);
    this.#meter = new ThroughputMeter(this.#rule, 0);
  }

  step(): void {
    const action = this.#random(12);
    if (action < 4) this.#now += pick(this.#random, [1, 20, 50, 130, 400, 999]);
    else if (action < 9) this.#start();
    else if (action < 11) this.#refund();
    else this.#update();
  }

  #start(): void {
    const cost = 1 + this.#random(Math.min(3, this.#meter.maxCost));
    if (this.#meter.eligibleAt(cost, this.#now) > this.#now) return;
    this.#meter.spend(cost, this.#now);
    const isOpen = this.#random(3) === 0;
    if (!isOpen) this.#meter.confirm(cost, this.#now);
    this.#starts.push({ at: this.#now, cost, isOpen });
    this.#expectWithinRule();
  }

  #refund(): void {
    const start = this.#starts.findLast(({ isOpen }) => isOpen);
    if (start === undefined) return;
    this.#meter.refund(start.cost, start.at);
    this.#starts = this.#starts.filter((other) => other !== start);
  }

  #update(): void {
    const next = randomRule(this.#random);
    const now = this.#now;
    const before = this.#rule;
    const available = this.#meter.available(now);
    const eligibleAt = this.#meter.eligibleAt(1, now);
    this.#meter = this.#meter.replaceRule(next, now);
    this.#rule = next;

    // An update adds no credits, and costs no more than one period.
    expect(this.#meter.available(now)).toBeLessThanOrEqual(available);
    expect(this.#meter.eligibleAt(1, now)).toBeLessThanOrEqual(
      Math.max(eligibleAt, now + next.per) + 0.01,
    );
    if (next.strategy.type === "fixed-window") {
      this.#anchor =
        before.strategy.type === "fixed-window"
          ? this.#windowStart(before.per)
          : now;
    } else if (next.strategy.type === "token-bucket") {
      const wasBucket = before.strategy.type === "token-bucket";
      this.#countsFrom = wasBucket ? this.#starts.length : 0;
    }
  }

  #windowStart(per: number): number {
    return this.#anchor + Math.floor((this.#now - this.#anchor) / per) * per;
  }

  #expectWithinRule(): void {
    const { limit, per, strategy } = this.#rule;
    const since = (at: number): number =>
      costOf(this.#starts.filter((start) => start.at >= at));
    switch (strategy.type) {
      case "sliding-window":
        // Times are whole numbers, so this is every start of the last period.
        expect(since(this.#now - per + 1)).toBeLessThanOrEqual(limit);
        break;
      case "fixed-window":
        expect(since(this.#windowStart(per))).toBeLessThanOrEqual(limit);
        break;
      case "token-bucket":
        this.#starts.slice(this.#countsFrom).forEach((first, index, counted) => {
          const refilled = ((this.#now - first.at) * limit) / per;
          expect(costOf(counted.slice(index))).toBeLessThanOrEqual(
            strategy.capacity + refilled + 0.01,
          );
        });
    }
  }
}

// TC-017: whatever the updates and refunds, a limit counts every start it should
describe("a meter under random updates and refunds", () => {
  it("never lets a start through too early", () => {
    for (let seed = 1; seed <= 200; seed++) {
      const model = new MeterModel(seed);
      for (let step = 0; step < 120; step++) model.step();
    }
  });
});

/** The same controller, queue and next call for the same seed. */
async function queueOf(seed: number) {
  const random = randomFrom(seed);
  const clock = new VirtualClock(0);
  const limit = 1 + random(6);
  const strategy = randomStrategy(random);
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
  const controller = createThroughputController({
    limit,
    per: milliseconds(pick(random, [100, 250, 1_000])),
    strategy,
    smooth: random(4) === 0,
    ...(random(4) === 0 && { minimumStartSpacing: milliseconds(30) }),
    ...(quota && { quota }),
    clock,
  });
  const started = new Map<number, number>();
  const run = controller.wrap(({ id }: Item) => {
    started.set(id, clock.now());
  });
  const maxCost = Math.min(
    strategy.type === "token-bucket" ? strategy.capacity : limit,
    3,
  );
  const randomCall = () => ({
    priority: random(3) === 0 ? random(11) - 5 : 0,
    cost: 1 + random(maxCost),
  });
  for (let id = random(40); id >= 0; id--) {
    const startDeadline = startWithin(milliseconds(random(4_000)));
    void run(item(id), {
      ...randomCall(),
      ...(random(5) === 0 && { startDeadline }),
    });
  }
  await clock.advance(random(300));
  return { clock, controller, run, started, call: randomCall(), random };
}

// JO-016, JO-018: both are compared with what then happens
describe("random queues", () => {
  it("start a call when the estimate says, and refuse no deadline it could meet", async () => {
    const seen = { refused: 0, accepted: 0, estimated: 0 };
    for (let seed = 1; seed <= 120; seed++) {
      const free = await queueOf(seed);
      const estimate = free.controller.estimateStart(free.call);
      const { queued } = free.controller.snapshot();
      const calledAt = free.clock.now();
      void free.run(item(1_000), free.call);
      await free.clock.advance(60_000);
      const wait = (free.started.get(1_000) ?? Infinity) - calledAt;

      if (estimate.type === "now") expect(wait).toBe(0);
      if (estimate.type === "at") {
        seen.estimated++;
        // A timer is late by less than 1 ms, and that can add up over the queue.
        expect(wait).toBeGreaterThanOrEqual(estimate.startsIn - 0.01);
        expect(wait).toBeLessThan(estimate.startsIn + queued + 1);
      }

      const bound = await queueOf(seed);
      const deadline = bound.random(wait < Infinity ? 2 * wait + 2 : 5_000);
      const result = bound.run(item(1_000), {
        ...bound.call,
        startDeadline: startWithin(milliseconds(deadline)),
      });
      await bound.clock.advance(60_000);
      const answer = await result;
      if (!answer.ok && answer.error.type === "deadline-unreachable") {
        seen.refused++;
        expect(wait).toBeGreaterThanOrEqual(deadline);
      } else {
        seen.accepted++;
        expect(answer.ok).toBe(wait < deadline);
      }
    }
    // Every kind of answer was really put to the test.
    expect(Math.min(...Object.values(seen))).toBeGreaterThan(20);
  });
});
