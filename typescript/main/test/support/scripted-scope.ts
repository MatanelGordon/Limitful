import {
  type ClaimDecision,
  type CoordinatedSnapshot,
  createInMemorySynchronization,
  type GrantedClaim,
  type SynchronizationCapability,
  type SynchronizationClaim,
  type SynchronizationMode,
  type SynchronizationScope,
} from "../../src/index.js";

export const ALL_CAPABILITIES: readonly SynchronizationCapability[] = [
  "membership",
  "atomic-concurrency-claim",
  "atomic-grouped-claim",
  "atomic-throughput-reservation",
  "leases",
  "idempotent-identities",
  "authoritative-time",
  "configuration-epoch",
  "health-and-degradation",
];

/**
 * A scope whose every answer a test can hold back, replace or break. Scopes
 * given the same `backend` act like processes that share one limit.
 */
export class ScriptedScope implements SynchronizationScope {
  readonly name = "scripted";
  mode: SynchronizationMode = "accurate";
  capabilities: ReadonlySet<SynchronizationCapability> = new Set(
    ALL_CAPABILITIES,
  );
  health: CoordinatedSnapshot["health"] = "healthy";
  instances: number | undefined = 1;
  readonly claims: SynchronizationClaim[] = [];
  readonly signals: AbortSignal[] = [];
  readonly releases: GrantedClaim[] = [];
  readonly releaseSignals: AbortSignal[] = [];
  readonly forgotten: string[] = [];
  /** Runs instead of the backend. May throw or return anything. */
  onClaim: ((request: SynchronizationClaim) => unknown) | undefined;
  onRelease: ((claim: GrantedClaim) => unknown) | undefined;
  /** Set to hold answers back until `answer()`. */
  isPaused = false;
  readonly #backend: SynchronizationScope;
  readonly #listeners = new Set<() => void>();
  readonly #waiting: (() => void)[] = [];

  constructor(
    backend: SynchronizationScope = createInMemorySynchronization().scope("x"),
  ) {
    this.#backend = backend;
  }

  /** Grants that have not been given back. */
  get held(): number {
    return this.#held.size;
  }
  readonly #held = new Set<number>();

  get listeners(): number {
    return this.#listeners.size;
  }

  claim: SynchronizationScope["claim"] = (request, options) => {
    this.claims.push(request);
    this.signals.push(options.signal);
    if (this.onClaim !== undefined) return this.onClaim(request) as never;
    const decision = this.#backend.claim(request, options).then((result) => {
      if (result.ok && result.value.type === "granted") {
        this.#held.add(request.identity.reservation);
      }
      return result;
    });
    if (!this.isPaused) return decision;
    return new Promise<void>((resolve) => this.#waiting.push(resolve)).then(
      () => decision,
    ) as never;
  };

  release: SynchronizationScope["release"] = (claim, options) => {
    this.releases.push(claim);
    this.releaseSignals.push(options.signal);
    if (this.onRelease !== undefined) return this.onRelease(claim) as never;
    this.#held.delete(claim.request.identity.reservation);
    return this.#backend.release(claim, options);
  };

  forgetRule = (controllerId: string): void => {
    this.forgotten.push(controllerId);
    this.#backend.forgetRule(controllerId);
  };

  snapshot = (): CoordinatedSnapshot => ({
    type: "coordinated",
    mode: this.mode,
    health: this.health,
    instances: this.instances,
  });

  onChange = (listener: () => void): (() => void) => {
    this.#listeners.add(listener);
    const stop = this.#backend.onChange(listener);
    return () => {
      this.#listeners.delete(listener);
      stop();
    };
  };

  /** Lets every answer go that was held back. */
  answer(): void {
    for (const resolve of this.#waiting.splice(0)) resolve();
  }

  signal(): void {
    for (const listener of this.#listeners) listener();
  }

  setHealth(health: CoordinatedSnapshot["health"]): void {
    this.health = health;
    this.signal();
  }
}

/** A granted or denied answer, in the shape a scope returns. */
export const answerOf = (decision: ClaimDecision): unknown =>
  Promise.resolve({ ok: true, value: decision });
