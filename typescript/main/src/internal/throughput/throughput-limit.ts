import type { ThroughputRule } from "../../throughput-rule.js";
import type { AdaptiveLimit } from "../adaptive/adaptation.js";
import type { Connection } from "../connection.js";
import type { Gate } from "../gate.js";
import type { Limit } from "../limit.js";
import { ThroughputMeter } from "./meter.js";
import { SpendRate } from "./spend-rate.js";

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

  readonly maxCost = (): number => this.gate.meter.maxCost;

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
      if (capacity > gate.meter.limit) spendRate.raised(now);
      gate.meter.setLimit(capacity, now, nominal);
    },
    onResume: (now) => spendRate.restart(gate.spentCredits, now),
    used: (now) =>
      spendRate.measure(gate.spentCredits, gate.meter.rule.per, now),
    isWarmingUp: (now) => spendRate.isSettling(gate.meter.rule.per, now),
    holdsBack: (cost, used, now) =>
      gate.meter.isLimiting(
        cost,
        // Nobody knows yet how much would be used during a whole period.
        spendRate.isSettling(gate.meter.rule.per, now) ? Infinity : used,
        now,
      ) ||
      // A large batch of starts may still be under way.
      (gate.meter.eligibleAt(cost, now) <= now &&
        used >= gate.meter.limit * NEARLY_ALL),
  };
}

/** Spends credits at the start of a job and never gives them back when it ends. */
class ThroughputGate implements Gate {
  meter: ThroughputMeter;
  spentCredits = 0;

  constructor(meter: ThroughputMeter) {
    this.meter = meter;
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
  }

  rollback(_lane: number, cost: number, reservedAt: number): void {
    this.meter.refund(cost, reservedAt);
  }

  release(): void {}

  trial(now: number, atCeiling = false): ThroughputMeter {
    const copy = this.meter.clone(now);
    const { limit } = copy.rule;
    if (atCeiling && copy.limit < limit) {
      // The best that may happen, so that a refused deadline is certain.
      copy.setLimit(limit, now, limit);
    }
    return copy;
  }
}
