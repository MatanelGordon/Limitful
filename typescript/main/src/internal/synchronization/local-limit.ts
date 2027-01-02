import type { Duration } from "../../duration.js";
import type {
  ClaimDecision,
  ClaimIdentity,
  GrantedClaim,
  SynchronizationClaim,
} from "../../synchronization/types.js";
import { RecentMap } from "./recent-map.js";
import { SharedMeter, type Spend } from "./shared-meter.js";

type ThroughputClaim = Extract<
  SynchronizationClaim,
  Readonly<{ type: "throughput" }>
>;
type ConcurrencyClaim = Exclude<SynchronizationClaim, ThroughputClaim>;

/** Decisions that hold no task, kept so that a repeated claim gets the same answer. */
type Answer = Readonly<{ decision: ClaimDecision; spend?: Spend }>;

const REMEMBERED_ANSWERS = 1_024;

/** Absorbs the rounding of a division. It is far smaller than one task or credit. */
const ROUNDING = 1e-9;

/** The state of one in-memory scope. Every decision is made in one synchronous step. */
export class LocalLimit {
  readonly #share: (limit: number) => number;
  /** Claims of running tasks. */
  readonly #held = new Map<string, GrantedClaim>();
  /** The same claims, as one set for each limit that counts them. */
  readonly #sets = new Map<string, Set<string>>();
  readonly #answers = new RecentMap<Answer>(REMEMBERED_ANSWERS);
  readonly #listeners = new Set<Readonly<{ listener: () => void }>>();
  #meter: SharedMeter | undefined;
  /** A claim was denied since listeners were last told to ask again. */
  #isAwaited = false;

  constructor(share: (limit: number) => number) {
    this.#share = share;
  }

  claim(request: SynchronizationClaim, now: number): ClaimDecision {
    const key = keyOf(request.identity);
    const held = this.#held.get(key);
    if (held !== undefined) return { type: "granted", claim: held };
    const answer = this.#answers.get(key);
    if (answer !== undefined) return answer.decision;
    return request.type === "throughput"
      ? this.#reserve(key, request, now)
      : this.#enter(key, request);
  }

  adopt(claim: GrantedClaim, now: number): void {
    const { request } = claim;
    const key = keyOf(request.identity);
    if (this.#held.has(key) || this.#answers.get(key)?.spend !== undefined) {
      return;
    }
    if (request.type === "throughput") {
      const meter = this.#meterFor(request, now);
      const weight = this.#weightOf(meter.limit);
      const spend = meter.record(request.cost, weight, now);
      this.#answers.set(key, { decision: { type: "granted", claim }, spend });
    } else {
      this.#hold(key, request, claim);
    }
  }

  release({ request }: GrantedClaim): void {
    const key = keyOf(request.identity);
    if (request.type === "throughput") {
      const spend = this.#answers.get(key)?.spend;
      if (spend === undefined) return;
      this.#answers.delete(key);
      this.#meter?.refund(spend);
    } else {
      if (!this.#held.delete(key)) return;
      for (const { name } of limitsOf(request)) {
        const claims = this.#sets.get(name);
        claims?.delete(key);
        if (claims?.size === 0) this.#sets.delete(name);
      }
    }
    if (this.#isAwaited) this.signal();
  }

  forgetRule(controllerId: string): void {
    const mayAllowMore = this.#meter?.forget(controllerId) ?? false;
    if (mayAllowMore && this.#isAwaited) this.signal();
  }

  onChange(listener: () => void): () => void {
    const entry = { listener };
    this.#listeners.add(entry);
    return () => {
      this.#listeners.delete(entry);
    };
  }

  /** Tells every listener to ask again. They take turns at being the first. */
  signal(): void {
    this.#isAwaited = false;
    const listeners = Array.from(this.#listeners);
    const [first] = listeners;
    if (first === undefined) return;
    this.#listeners.delete(first);
    this.#listeners.add(first);
    for (const { listener } of listeners) listener();
  }

  /** When a new limit would allow nothing that this one does not. */
  freshAt(now: number): number {
    return this.#meter?.freshAt(now) ?? -Infinity;
  }

  /** True if nobody uses this limit and forgetting it would allow nothing more. */
  isIdle(now: number): boolean {
    return (
      this.#listeners.size === 0 &&
      this.#held.size === 0 &&
      this.freshAt(now) <= now
    );
  }

  #enter(key: string, request: ConcurrencyClaim): ClaimDecision {
    const isFull = limitsOf(request).some(
      ({ limit, name }) =>
        limit !== undefined &&
        (this.#sets.get(name)?.size ?? 0) >= this.#slotsOf(limit),
    );
    if (isFull) return this.#deny(key, { type: "when-signalled" });
    const claim = grant(request);
    this.#hold(key, request, claim);
    return { type: "granted", claim };
  }

  #hold(key: string, request: ConcurrencyClaim, claim: GrantedClaim): void {
    this.#held.set(key, claim);
    for (const { name } of limitsOf(request)) {
      const claims = this.#sets.get(name);
      if (claims === undefined) this.#sets.set(name, new Set([key]));
      else claims.add(key);
    }
  }

  #reserve(key: string, request: ThroughputClaim, now: number): ClaimDecision {
    const meter = this.#meterFor(request, now);
    const weight = this.#weightOf(meter.limit);
    const at = meter.eligibleAt(request.cost, weight, now);
    if (at > now) {
      if (Number.isFinite(at)) {
        return this.#deny(key, {
          type: "after",
          delay: (at - now) as Duration,
        });
      }
      return this.#deny(key, { type: "when-signalled" });
    }
    const spend = meter.spend(request.cost, weight, now);
    const decision = { type: "granted", claim: grant(request) } as const;
    this.#answers.set(key, { decision, spend });
    return decision;
  }

  #deny(
    key: string,
    retry: Extract<ClaimDecision, Readonly<{ type: "denied" }>>["retry"],
  ): ClaimDecision {
    const decision = { type: "denied", retry } as const;
    this.#answers.set(key, { decision });
    this.#isAwaited = true;
    return decision;
  }

  #meterFor(request: ThroughputClaim, now: number): SharedMeter {
    const { epoch, identity, rule } = request;
    const meter = (this.#meter ??= new SharedMeter(rule, now));
    meter.follow(identity.controllerId, { rule, epoch }, now);
    return meter;
  }

  #slotsOf(limit: number): number {
    return Math.max(1, Math.floor(this.#shareOf(limit) + ROUNDING));
  }

  /** What one credit costs, so that the whole limit allows only this share. */
  #weightOf(limit: number): number {
    const share = this.#shareOf(limit);
    return share === limit ? 1 : (limit / share) * (1 - ROUNDING);
  }

  #shareOf(limit: number): number {
    const share = this.#share(limit);
    if (!(share > 0)) {
      throw new RangeError(
        `share must return a number above zero. Received ${String(share)}.`,
      );
    }
    return Math.min(share, limit);
  }
}

/** The limits a claim counts against. Separate kinds of claims never mix. */
function limitsOf(
  request: ConcurrencyClaim,
): readonly Readonly<{ name: string; limit: number | undefined }>[] {
  return request.type === "concurrency"
    ? [{ name: "tasks", limit: request.limit }]
    : [
        { name: `group:${request.group}`, limit: request.limit },
        { name: "groups", limit: request.globalLimit },
      ];
}

const keyOf = ({ controllerId, reservation }: ClaimIdentity): string =>
  `${reservation}:${controllerId}`;

const grant = (request: SynchronizationClaim): GrantedClaim =>
  Object.freeze({ request, coordinated: true });
