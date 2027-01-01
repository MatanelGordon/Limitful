import type { Duration } from "../duration.js";
import type { LimitfulPromise } from "../result.js";
import type { ThroughputRule } from "../throughput-rule.js";

/** A guarantee a provider declares. Partial support must not be declared. */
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

/** Identifies one claim. Repeating an operation with the same identity has no further effect. */
export type ClaimIdentity = Readonly<{
  controllerId: string;
  jobId: string;
  /** Rises each time the same job claims again after a denial. */
  reservation: number;
}>;

/** A request for permission to start one job. It never carries the input or the task. */
export type SynchronizationClaim =
  | Readonly<{
      type: "concurrency";
      identity: ClaimIdentity;
      /** The limit shared by every process. */
      limit: number;
    }>
  | Readonly<{
      type: "grouped-concurrency";
      identity: ClaimIdentity;
      group: string;
      limit: number;
      /** Checked together with the group limit, in one atomic step. */
      globalLimit?: number;
    }>
  | Readonly<{
      type: "throughput";
      identity: ClaimIdentity;
      cost: number;
      rule: ThroughputRule;
      /** Rises with every `update()`. An older epoch must never raise the limit. */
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
      /** Ask again when the scope signals capacity, or after `delay`. */
      retry:
        | Readonly<{ type: "when-signalled" }>
        | Readonly<{ type: "after"; delay: Duration }>;
    }>;

export type SynchronizationError = Readonly<{
  type: "synchronization-failed";
  cause: unknown;
}>;

/** How the limit of one scope is being enforced right now. */
export type SynchronizationSnapshot =
  | Readonly<{ type: "none" }>
  | Readonly<{
      type: "coordinated";
      mode: SynchronizationMode;
      /** While `degraded`, the limit is a local share and not a shared guarantee. */
      health: "healthy" | "degraded";
      /** Processes last known to share the limit. Undefined before the first sample. */
      instances: number | undefined;
    }>;

/** One shared limit. Scopes of the same provider never share state. */
export interface SynchronizationScope {
  readonly name: string;
  readonly capabilities: ReadonlySet<SynchronizationCapability>;

  /**
   * Asks for permission to start one job.
   *
   * An unreachable backend must not fail this call: answer from a finite local
   * share instead.
   */
  claim(
    request: SynchronizationClaim,
    options: Readonly<{ signal: AbortSignal }>,
  ): LimitfulPromise<ClaimDecision, SynchronizationError>;

  /**
   * Gives a claim back. Repeating it is harmless. A concurrency claim is
   * released when its task ends. A throughput claim is released only if its job
   * never started.
   */
  release(
    claim: GrantedClaim,
    options: Readonly<{ signal: AbortSignal }>,
  ): LimitfulPromise<void, SynchronizationError>;

  snapshot(): SynchronizationSnapshot;

  /** Calls `listener` when a denied claim may now succeed. Returns an unsubscribe function. */
  onCapacity(listener: () => void): () => void;
}
