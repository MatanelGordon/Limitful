import type { Clock } from "../clock.js";
import type { Duration } from "../duration.js";
import type { LimitfulPromise, Result } from "../result.js";
import type { ThroughputRule } from "../throughput-rule.js";

/**
 * A guarantee a scope declares. Support that holds only under some conditions
 * must not be declared.
 *
 * - `membership`: knows how many processes share the limit, and removes what a
 *   dead process left behind.
 * - `atomic-concurrency-claim`: checks one limit and records the claim in one step.
 * - `atomic-grouped-claim`: the same for a group limit and a global limit together.
 * - `atomic-throughput-reservation`: checks a {@link ThroughputRule} and spends
 *   the credits in one step.
 * - `leases`: claims of a dead process end on their own. Claims of a live one do not.
 * - `idempotent-identities`: repeating an operation with the same
 *   {@link ClaimIdentity} has no further effect.
 * - `authoritative-time`: time limits use one timeline for all processes.
 * - `configuration-epoch`: an outdated rule cannot raise a limit.
 * - `health-and-degradation`: reports when the backend is lost and recovered.
 */
export type SynchronizationCapability =
  | "membership"
  | "atomic-concurrency-claim"
  | "atomic-grouped-claim"
  | "atomic-throughput-reservation"
  | "leases"
  | "idempotent-identities"
  | "authoritative-time"
  | "configuration-epoch"
  | "health-and-degradation";

/**
 * - `accurate`: the backend grants every start, so a healthy limit is exact.
 * - `loose`: each process enforces its own share, with no backend call per start.
 * - `in-process`: nothing is shared between processes.
 */
export type SynchronizationMode = "accurate" | "loose" | "in-process";

/** While `degraded`, limits are local shares and not a shared guarantee. */
export type SynchronizationHealth = "healthy" | "degraded";

/**
 * Identifies one claim. `controllerId` and `reservation` together are unique
 * across processes and restarts.
 */
export type ClaimIdentity = Readonly<{
  /**
   * The `id` of the controller. Each group of a dynamic group controller counts
   * as a controller of its own, so the number of the group follows the `id`.
   */
  controllerId: string;
  /** For correlation only. Callers choose it, so two jobs may have the same one. */
  jobId: string;
  /** Never used twice by one controller. A job that claims again gets a new one. */
  reservation: number;
}>;

/** A request for permission to start one job. It never carries the input or the task. */
export type SynchronizationClaim =
  | Readonly<{
      type: "concurrency";
      identity: ClaimIdentity;
      /**
       * Grant only while fewer claims than this are held. Each claim is decided
       * by its own number, also if other controllers have another one.
       */
      limit: number;
    }>
  | Readonly<{
      type: "grouped-concurrency";
      identity: ClaimIdentity;
      group: string;
      /** Applies to the claims of this group. */
      limit: number;
      /** Applies to the claims of all groups. Checked with `limit` in one atomic step. */
      globalLimit?: number;
    }>
  | Readonly<{
      type: "throughput";
      identity: ClaimIdentity;
      cost: number;
      rule: ThroughputRule;
      /**
       * Starts at 1 and rises with every `update()` of the controller. It orders
       * the rules of that one controller: a claim with an older epoch than the
       * scope has seen from it is decided by the newer rule. It says nothing
       * about other controllers.
       *
       * While controllers of a scope have different rules, a claim is granted
       * only if every one of them allows it, and a grant spends its cost under
       * all of them. Equal rules count as one. A controller takes part from its
       * first claim until `forgetRule` or the end of its process. Earlier starts
       * count under a new rule, which never makes credit available at once.
       */
      epoch: number;
    }>;

/** A granted claim. Pass it back to `release` unchanged. */
export type GrantedClaim = Readonly<{
  request: SynchronizationClaim;
  /** False when a local share granted it while the backend was unreachable. */
  coordinated: boolean;
}>;

export type ClaimDecision =
  | Readonly<{ type: "granted"; claim: GrantedClaim }>
  | Readonly<{
      type: "denied";
      /**
       * When to ask again. Use `when-signalled` only if the scope will call its
       * `onChange` listeners once a claim could succeed. The controller asks
       * again after five seconds all the same, in case a signal was lost.
       * `after` needs no signal, but one still ends the wait early.
       */
      retry:
        | Readonly<{ type: "when-signalled" }>
        | Readonly<{ type: "after"; delay: Duration }>;
    }>;

export type SynchronizationError =
  | Readonly<{ type: "synchronization-failed"; cause: unknown }>
  /** The provider has been closed. */
  | Readonly<{ type: "synchronization-closed" }>;

/** The provider is closed, but could not remove its entries from the backend. */
export type SynchronizationCloseError = Readonly<{
  type: "synchronization-close-failed";
  cause: unknown;
}>;

export type CoordinatedSnapshot = Readonly<{
  type: "coordinated";
  mode: SynchronizationMode;
  health: SynchronizationHealth;
  /** Processes last known to share the limit. Undefined before the first sample. */
  instances: number | undefined;
}>;

/** How the limit of one controller is being enforced right now. */
export type SynchronizationSnapshot =
  Readonly<{ type: "none" }> | CoordinatedSnapshot;

/** One shared limit. Scopes with different names never share state. */
export interface SynchronizationScope {
  readonly name: string;
  readonly mode: SynchronizationMode;
  readonly capabilities: ReadonlySet<SynchronizationCapability>;

  /**
   * Asks for permission to start one job. Any promise of a plain
   * {@link Result} will do as the answer. Repeating a claim with the same
   * identity returns the original decision and takes nothing more.
   *
   * It always settles, so every backend call needs a timeout. An unreachable
   * backend is not a failure: answer from a finite local share instead. After
   * `signal` aborts nobody needs the answer, but a grant is still released.
   */
  claim(
    request: SynchronizationClaim,
    options: Readonly<{ signal: AbortSignal }>,
  ): PromiseLike<Result<ClaimDecision, SynchronizationError>>;

  /**
   * Gives a claim back. Repeating it, or releasing a claim that is not held, is
   * harmless. A concurrency claim is released when its task ends. A throughput
   * claim is released only if its job never started, and returns its credits.
   *
   * It always settles, as `claim` does. If it fails, the same claim comes again
   * until it works, except after `synchronization-closed`. A release can arrive
   * before the answer to its claim, and after the controller has closed.
   *
   * `signal` aborts when the controller has closed without waiting any longer
   * for this release. Nobody needs the answer then, but the claim still has to
   * be given back if that is possible.
   */
  release(
    claim: GrantedClaim,
    options: Readonly<{ signal: AbortSignal }>,
  ): PromiseLike<Result<void, SynchronizationError>>;

  /**
   * The controller has closed, so its {@link ThroughputRule} no longer applies.
   * An `update()` does not call it: the next claim brings the new rule, and the
   * old one applies until then.
   *
   * It is called once, returns nothing and must not throw, so a backend call
   * behind it has to be repeated by the provider until it works. A claim that
   * was sent earlier may still arrive afterwards, and must not bring the rule
   * back. A scope without throughput claims has nothing to do here.
   */
  forgetRule(controllerId: string): void;

  snapshot(): CoordinatedSnapshot;

  /**
   * Calls `listener` when a denied claim may now succeed, and when the health
   * in `snapshot()` changes. Returns an unsubscribe function.
   */
  onChange(listener: () => void): () => void;
}

export type SynchronizationProviderSnapshot = Readonly<{
  state: "open" | "closed";
  mode: SynchronizationMode;
  health: SynchronizationHealth;
  /** Processes last known to share the limits. Undefined before the first sample. */
  instances: number | undefined;
}>;

type SynchronizationEventEnvelope = Readonly<{
  occurredAt: number;
  /** Processes last known to share the limits. */
  instances: number | undefined;
}>;

export type SynchronizationEvent =
  /** The backend is lost. Every process continues on a finite local share. */
  | (SynchronizationEventEnvelope &
      Readonly<{ type: "degraded"; cause: unknown }>)
  /** The backend is back, and its state has been reconciled. */
  | (SynchronizationEventEnvelope & Readonly<{ type: "recovered" }>)
  /** The entries of a process that stopped responding were removed. */
  | (SynchronizationEventEnvelope &
      Readonly<{ type: "peer-evicted"; instanceId: string }>);

/**
 * Shares limits between processes. It coordinates permission to start. Queues,
 * inputs and tasks stay in the process that received them.
 *
 * Controllers only borrow a scope. Close them before the provider.
 */
export interface SynchronizationProvider {
  readonly mode: SynchronizationMode;
  readonly capabilities: ReadonlySet<SynchronizationCapability>;
  /** The limit with this name. Equal names share one limit. */
  scope(name: string): SynchronizationScope;
  snapshot(): SynchronizationProviderSnapshot;
  /** Observes events synchronously and in order. Returns an unsubscribe function. */
  subscribe(listener: (event: SynchronizationEvent) => void): () => void;
  /**
   * Gives back everything this process still holds and leaves the membership.
   * Safe to repeat. Any promise of a plain {@link Result} will do as the answer.
   */
  close(): PromiseLike<Result<void, SynchronizationCloseError>>;
}

export type InMemorySynchronizationOptions = Readonly<{
  clock?: Clock | undefined;
  /**
   * The part of a limit that this process may use. It is called for every
   * claim, must return a number above zero, and is rounded down to a whole
   * number of tasks, but never below one. Defaults to the whole limit.
   *
   * Providers use it to enforce a local share: `(limit) => limit / instances`.
   */
  share?: ((limit: number) => number) | undefined;
}>;

/** One limit that lives in this process. */
export interface InMemoryScope extends SynchronizationScope {
  /**
   * Counts a claim that another scope granted, also if that exceeds the limit.
   * A provider that loses its backend uses it to keep counting running work.
   */
  adopt(claim: GrantedClaim): void;
}

/** Shares limits between the controllers of one process. */
export interface InMemorySynchronization extends SynchronizationProvider {
  readonly mode: "in-process";
  scope(name: string): InMemoryScope;
  close(): LimitfulPromise<void, SynchronizationCloseError>;
  /**
   * Lets waiting jobs ask again because `share` may now return more. Without
   * it, they only notice when something else happens.
   */
  shareChanged(): void;
}
