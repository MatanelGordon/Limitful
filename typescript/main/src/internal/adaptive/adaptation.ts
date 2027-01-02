import type {
  AdaptiveDecision,
  AdaptiveEvent,
  AdaptiveOutcome,
  AdaptivePolicyState,
  AdaptiveSample,
  AdaptiveSnapshot,
  CapacityReason,
  SafetySignal,
} from "../../adaptive-capacity.js";
import type { Clock, ClockTimer } from "../../clock.js";
import type { Duration } from "../../duration.js";
import type { Gate } from "../gate.js";
import type { Scheduler } from "../scheduler.js";
import {
  type CapacityState,
  expiryOf,
  follow,
  initialCapacity,
  moveTo,
  phaseOf,
  type Rules,
  rulesFor,
} from "./governor.js";
import { OutcomeTally } from "./outcome-tally.js";
import {
  type CheckedPolicy,
  type PolicySettings,
  readDecision,
  readSafety,
} from "./settings.js";

/** How much of a limit is in use, as seen by one sample. */
export type Usage = Readonly<{
  used: number;
  /** Whether it is too early to tell from `used` that demand is low. */
  isWarmingUp: boolean;
  /** Whether this limit is what holds back a queued job of this cost. */
  holdsBack: (cost: number) => boolean;
}>;

/** The limit of a controller that a policy may move. */
export type AdaptiveLimit = Readonly<{
  policy: CheckedPolicy;
  /** `nominal` is safe at any time, so a return to it takes effect at once. */
  setCapacity: (capacity: number, now: number, nominal: number) => void;
  /** Work arrived after a time without samples. */
  onResume?: (now: number) => void;
  /** Called once per sample. */
  measure: (now: number, nominal: number) => Usage;
}>;

type Cause = Readonly<{ error?: unknown; proposed?: number | undefined }>;

/**
 * Runs a policy for one controller: collects samples, asks the policy, and
 * applies what the governor allows.
 *
 * It samples only while there is work or capacity is not nominal, with one
 * background timer. The policy, the classifier and the safety source run
 * outside the scheduler's state changes.
 */
export class Adaptation {
  readonly #limit: AdaptiveLimit;
  readonly #settings: PolicySettings;
  readonly #clock: Clock;
  readonly #tally = new OutcomeTally();
  #scheduler: Scheduler | undefined;
  #rules: Rules;
  #capacity: CapacityState;
  #policyState: AdaptivePolicyState;
  #safety: SafetySignal = { type: "none" };
  #sampledAt = 0;
  #timer: ClockTimer | undefined;
  #isSampling = false;
  #isClosed = false;
  /** An outcome since the last sample could not be classified. */
  #isBlind = false;

  constructor(limit: AdaptiveLimit, clock: Clock) {
    const { ceiling, decide, settings } = limit.policy;
    this.#limit = limit;
    this.#clock = clock;
    this.#settings = settings;
    this.#rules = rulesFor(this.#settings, ceiling);
    this.#capacity = initialCapacity(this.#rules);
    this.#policyState = decide.initialState ?? {};
    limit.setCapacity(this.effective, clock.now(), this.#rules.nominal);
  }

  get effective(): number {
    return this.#capacity.effective;
  }

  /**
   * When a new adaptation would allow nothing that this one does not, as far as
   * is known. Two things are looked at again after the next sample: a capacity
   * that is not nominal, because only a sample changes it while there is no
   * work, and throttling that the policy has not been told about.
   */
  freshAt(now: number): number {
    const isAwaited = this.#isSampling && this.#tally.hasPressure;
    return this.effective === this.#rules.nominal && !isAwaited
      ? this.#capacity.coolingUntil
      : Math.max(this.#nextTickAt, now + 1);
  }

  /** Called once, when the scheduler exists. */
  attach(scheduler: Scheduler): void {
    this.#scheduler = scheduler;
    scheduler.onClosing(() => this.#close());
  }

  /**
   * The same gate, which also reports when work starts. An overclock that is
   * due ends before the gate answers: the timer of the scheduler or a caller
   * may come before the one here.
   */
  watch(gate: Gate): Gate {
    const trial = gate.trial?.bind(gate);
    return {
      eligibleAt: (lane, cost, now) => {
        this.#expire(now);
        return gate.eligibleAt(lane, cost, now);
      },
      reserve: (lane, cost, now) => {
        this.#expire(now);
        this.#resume(now);
        gate.reserve(lane, cost, now);
      },
      confirm: (lane, cost, reservedAt) => gate.confirm(lane, cost, reservedAt),
      rollback: (lane, cost, at) => gate.rollback(lane, cost, at),
      release: (lane, cost) => gate.release(lane, cost),
      ...(trial === undefined
        ? {}
        : {
            trial: (now, atCeiling) => {
              this.#expire(now);
              return trial(now, atCeiling);
            },
          }),
    };
  }

  /** A job was queued, which may be long before the next one starts. */
  onQueued(): void {
    this.#resume(this.#clock.now());
  }

  /** Classifies the end of a task that ran. */
  observe(outcome: AdaptiveOutcome): void {
    if (this.#isClosed) return;
    try {
      this.#tally.add(outcome, this.#settings.classify);
    } catch (error) {
      this.#isBlind = true;
      this.#returnToNominal("classifier-threw", { error });
    }
  }

  /** The user replaced the limit. Must be called inside a state change. */
  setCeiling(ceiling: number): void {
    const { effective } = this;
    const wasNominal = effective === this.#rules.nominal;
    this.#rules = rulesFor(this.#settings, ceiling);
    const { minimum, nominal } = this.#rules;
    const capacity = wasNominal
      ? nominal
      : Math.max(minimum, Math.min(effective, ceiling));
    const now = this.#clock.now();
    this.#capacity = moveTo(
      this.#capacity,
      capacity,
      "limit-updated",
      this.#rules,
      now,
    );
    if (capacity !== effective) this.#emitChange(effective, {});
  }

  snapshot(): AdaptiveSnapshot {
    const now = this.#clock.now();
    const { coolingUntil, effective, reason } = this.#capacity;
    const { minimum, nominal } = this.#rules;
    const left = (until: number): Duration | undefined =>
      until > now && until < Infinity ? ((until - now) as Duration) : undefined;
    return Object.freeze({
      nominal,
      minimum,
      effective,
      phase: phaseOf(this.#capacity, this.#rules, now),
      reason,
      overclockEndsIn: left(expiryOf(this.#capacity, this.#rules)),
      cooldownEndsIn: left(coolingUntil),
      safety: this.#safety,
    });
  }

  /** Ends an overclock whose time is over. This never makes a start possible. */
  #expire(now: number): void {
    if (now < expiryOf(this.#capacity, this.#rules)) return;
    const previous = this.effective;
    const { nominal } = this.#rules;
    this.#capacity = moveTo(
      this.#capacity,
      nominal,
      "overclock-expired",
      this.#rules,
      now,
    );
    this.#limit.setCapacity(nominal, now, nominal);
    this.#emitChange(previous, {});
  }

  #resume(now: number): void {
    if (this.#isSampling || this.#isClosed) return;
    this.#sampledAt = now;
    this.#limit.onResume?.(now);
    this.#arm(now);
    this.#isSampling = true;
  }

  get #nextSampleAt(): number {
    return this.#sampledAt + this.#settings.every;
  }

  get #nextTickAt(): number {
    return Math.min(this.#nextSampleAt, expiryOf(this.#capacity, this.#rules));
  }

  #arm(now: number): void {
    this.#timer = this.#clock.setTimer(
      () => this.#tick(),
      Math.max(0, Math.ceil(this.#nextTickAt - now)),
      // Adaptation alone must not keep a process running.
      { background: true },
    );
  }

  #tick(): void {
    this.#timer = undefined;
    try {
      this.#takeTurn();
    } finally {
      // Also after a clock that threw: the next work starts sampling again.
      this.#isSampling = this.#timer !== undefined;
    }
  }

  #takeTurn(): void {
    const now = this.#clock.now();
    this.#expire(now);
    if (now >= this.#nextSampleAt) this.#evaluate(now);
    if (this.#isClosed) return;
    if (this.#isIdle()) {
      this.#capacity = { ...this.#capacity, askingSince: undefined };
    } else {
      this.#arm(this.#clock.now());
    }
  }

  #isIdle(): boolean {
    const { inFlight } = this.#scheduler as Scheduler;
    return (
      inFlight === 0 &&
      this.#queued === 0 &&
      this.effective === this.#rules.nominal
    );
  }

  get #queued(): number {
    const { lanes } = this.#scheduler as Scheduler;
    return lanes.reduce((sum, it) => sum + it.queued + it.waiting.length, 0);
  }

  #evaluate(now: number): void {
    // Work that may start by now would otherwise look as if it was held back.
    (this.#scheduler as Scheduler).wake();
    if (this.#isClosed) return;
    const isBlind = this.#isBlind;
    this.#isBlind = false;
    const safety = readSafety(this.#settings.safety);
    const sample = this.#sample(safety.signal, now);
    this.#safety = sample.safety;
    this.#sampledAt = now;
    let decision: AdaptiveDecision | undefined;
    try {
      decision = readDecision(
        this.#limit.policy.decide(this.#policyState, sample),
      );
    } catch (error) {
      this.#returnToNominal("policy-threw", { error }, true);
      return;
    }
    if (decision === undefined) {
      this.#returnToNominal("invalid-proposal", {}, true);
      return;
    }
    this.#policyState = decision.state;
    const { proposal } = decision;
    const proposed = proposal.type === "set" ? proposal.capacity : undefined;
    const doubt = isBlind
      ? "classifier-threw"
      : safety.signal.type === "stale"
        ? "stale-safety-signal"
        : safety.signal.type === "invalid"
          ? "invalid-safety-signal"
          : undefined;
    if (doubt !== undefined) {
      const isNews = "error" in safety || proposed !== undefined;
      const { error } = safety;
      this.#returnToNominal(
        doubt,
        "error" in safety ? { error, proposed } : { proposed },
        isNews,
      );
      return;
    }
    if (this.#isClosed) return;
    // The policy may have called `update()`, so only the current state counts.
    const next = follow(this.#capacity, proposal, this.#rules, now);
    this.#commit(next.state, { proposed }, next.rejected);
  }

  #sample(safety: SafetySignal, now: number): AdaptiveSample {
    const { ceiling, minimum, nominal } = this.#rules;
    const { holdsBack, isWarmingUp, used } = this.#limit.measure(now, nominal);
    const head = (this.#scheduler as Scheduler).lanes[0]?.highest();
    return Object.freeze({
      now,
      elapsedMs: now - this.#sampledAt,
      ceiling,
      nominal,
      minimum,
      effective: this.effective,
      phase: phaseOf(this.#capacity, this.#rules, now),
      used,
      isWarmingUp,
      queued: this.#queued,
      isSaturated: head !== undefined && holdsBack(head.cost),
      safety: Object.freeze(safety),
      ...this.#tally.take(),
    });
  }

  /** `isNews` announces the reason even if capacity was nominal already. */
  #returnToNominal(
    reason: CapacityReason,
    cause: Cause,
    isNews = "error" in cause,
  ): void {
    const next = this.#isClosed
      ? this.#capacity
      : moveTo(
          this.#capacity,
          this.#rules.nominal,
          reason,
          this.#rules,
          this.#clock.now(),
        );
    this.#commit(next, cause, isNews ? reason : undefined);
  }

  #commit(
    next: CapacityState,
    cause: Cause,
    rejected: CapacityReason | undefined,
  ): void {
    const scheduler = this.#scheduler as Scheduler;
    const previous = this.effective;
    this.#capacity = next;
    if (next.effective !== previous) {
      const now = this.#clock.now();
      scheduler.reconfigure(
        () => this.#limit.setCapacity(next.effective, now, this.#rules.nominal),
        () => this.#change(previous, cause),
      );
    } else if (rejected !== undefined) {
      scheduler.emit(() => ({
        type: "adaptation-rejected",
        effectiveCapacity: previous,
        reason: rejected,
        ...optional(cause),
      }));
    }
  }

  /** Runs while the scheduler begins to close, so it must not start anything. */
  #close(): void {
    this.#isClosed = true;
    this.#timer?.cancel();
    this.#timer = undefined;
    const previous = this.effective;
    const { nominal } = this.#rules;
    if (previous <= nominal) return;
    const now = this.#clock.now();
    this.#capacity = moveTo(
      this.#capacity,
      nominal,
      "closing",
      this.#rules,
      now,
    );
    this.#limit.setCapacity(nominal, now, nominal);
    this.#emitChange(previous, {});
  }

  #emitChange(previous: number, cause: Cause): void {
    this.#scheduler?.emit(() => this.#change(previous, cause));
  }

  #change(
    previousCapacity: number,
    cause: Cause,
  ): Omit<
    Extract<AdaptiveEvent, { type: "capacity-changed" }>,
    "controllerId" | "occurredAt"
  > {
    return {
      type: "capacity-changed",
      previousCapacity,
      effectiveCapacity: this.effective,
      nominalCapacity: this.#rules.nominal,
      phase: phaseOf(this.#capacity, this.#rules, this.#clock.now()),
      reason: this.#capacity.reason as CapacityReason,
      ...optional(cause),
    };
  }
}

const optional = (cause: Cause) => ({
  ...("error" in cause ? { error: cause.error } : {}),
  ...(cause.proposed === undefined ? {} : { proposedCapacity: cause.proposed }),
});
