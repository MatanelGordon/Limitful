import type { ThroughputRule } from "../../throughput-rule.js";
import type { AdaptiveLimit } from "../adaptive/adaptation.js";
import type { Connection } from "../connection.js";
import type { Gate } from "../gate.js";
import type { GateTrial } from "../start-order.js";
import type { Limit } from "../limit.js";
import { maxCostOf, ThroughputMeter } from "./meter.js";
import { SpendRate, type Spent } from "./spend-rate.js";

/** The share of a limit that counts as all of it. Late timers hide the rest. */
const NEARLY_ALL = 0.95;

/** At most so many credits of work over time, as a rule says that can be replaced. */
export class ThroughputLimit implements Limit {
  readonly gate: ThroughputGate;
  readonly claims: Limit["claims"];
  readonly adaptive: AdaptiveLimit | undefined;
  readonly announces = "credits";
  /** Starts committed before other work on the event loop gets a turn. */
  readonly dispatchBatch = 256;
  rule: ThroughputRule;
  /** Rises with every change of the rule. */
  generation = 1;
  readonly #isShared: boolean;

  constructor(rule: ThroughputRule, connection: Connection, now: number) {
    const { policy, scope } = connection;
    this.rule = rule;
    this.#isShared = scope !== undefined;
    this.gate = new ThroughputGate(
      new ThroughputMeter(this.#localRule(rule), now),
      policy !== undefined,
    );
    this.claims = scope && {
      scope,
      heldWhileRunning: false,
      describe: (identity, { cost }) => ({
        type: "throughput",
        identity,
        cost,
        rule: this.rule,
        epoch: this.generation,
      }),
    };
    this.adaptive = policy && adaptiveLimit(this.gate, policy);
  }

  readonly maxCost = (): number =>
    maxCallCost(this.gate.meter.rule, this.#isShared);

  /** Says why `maxCost` is less than the rule alone would allow. */
  readonly maxCostReason = (): string | undefined =>
    this.maxCost() < this.gate.meter.maxCost
      ? 'With synchronization, nothing adds to a "reset" quota beyond its credits: raise quota.credits, use a "refill" quota or lower the cost.'
      : undefined;

  readonly freshAt = (now: number): number => this.gate.meter.freshAt(now);

  /** `limit` is what to enforce now, if adaptation holds it below the limit of the rule. */
  replaceRule(rule: ThroughputRule, now: number, limit?: number): void {
    this.generation++;
    this.rule = rule;
    const next = this.#localRule(rule);
    this.gate.meter = this.gate.meter.replaceRule(next, now, limit);
  }

  /** The scope paces the starts of all controllers. Doing it here as well would only add gaps. */
  #localRule(rule: ThroughputRule): ThroughputRule {
    return this.#isShared ? withoutPacing(rule) : rule;
  }
}

/**
 * The most one call may cost. `adjustQuota()` does not reach a shared balance, so
 * a call that costs more than a reset gives could never be sure to start.
 */
export const maxCallCost = (rule: ThroughputRule, isShared: boolean): number =>
  Math.min(
    maxCostOf(rule),
    isShared && rule.quota?.type === "reset" ? rule.quota.credits : Infinity,
  );

const withoutPacing = ({
  minimumStartSpacing: _spacing,
  smooth: _smooth,
  ...rule
}: ThroughputRule): ThroughputRule => rule;

function adaptiveLimit(
  gate: ThroughputGate,
  policy: AdaptiveLimit["policy"],
): AdaptiveLimit {
  const spendRate = new SpendRate();
  return {
    policy,
    setCapacity: (capacity, now, nominal) => {
      const isRaise = capacity > gate.meter.limit;
      gate.meter.setLimit(capacity, now, nominal);
      spendRate.limitChanged(gate.spent(now), isRaise, now);
    },
    onResume: (now) =>
      spendRate.resume(gate.spent(now), gate.meter.rule.per, now),
    measure: (now, nominal) => {
      const { meter } = gate;
      const { per } = meter.rule;
      const { counted, isEarly, returned, used } = spendRate.sample(
        gate.spent(now),
        per,
        nominal,
        now,
      );
      return {
        used,
        isWarmingUp: isEarly,
        holdsBack: (cost) =>
          meter.isLimiting(cost, returned, now) ||
          // A large batch of starts may still be under way.
          (meter.eligibleAt(cost, now) <= now &&
            counted >= meter.limit * NEARLY_ALL),
      };
    },
  };
}

/** Spends credits at the start of a job and never gives them back when it ends. */
class ThroughputGate implements Gate {
  meter: ThroughputMeter;
  spentCredits = 0;
  #startedJobs = 0;
  /** Whether a policy may move the limit of the meter. */
  readonly #isAdaptive: boolean;

  constructor(meter: ThroughputMeter, isAdaptive: boolean) {
    this.meter = meter;
    this.#isAdaptive = isAdaptive;
  }

  eligibleAt(_lane: number, cost: number, now: number): number {
    return this.meter.eligibleAt(cost, now);
  }

  reserve(_lane: number, cost: number, now: number): void {
    this.meter.spend(cost, now);
  }

  confirm(_lane: number, cost: number, reservedAt: number): void {
    this.meter.confirm(cost, reservedAt);
    this.spentCredits += cost;
    this.#startedJobs++;
  }

  /** Everything that was ever spent. */
  spent(now: number): Spent {
    return {
      credits: this.spentCredits,
      jobs: this.#startedJobs,
      owed: this.meter.owed(now),
    };
  }

  rollback(_lane: number, cost: number, reservedAt: number): void {
    this.meter.refund(cost, reservedAt);
  }

  release(): void {}

  trial(now: number, atCeiling = false): GateTrial {
    const copy = this.meter.clone(now);
    if (!atCeiling || !this.#isAdaptive) return copy;
    const { limit } = copy.rule;
    // The best that may happen, so that a refused deadline is certain.
    if (copy.limit < limit) copy.setLimit(limit, now, limit);
    return {
      // The policy may lower the limit until a job ahead has expired.
      isLowerBound: true,
      eligibleAt: (cost, at) => copy.eligibleAt(cost, at),
      spend: (cost, at) => copy.spend(cost, at),
    };
  }
}
