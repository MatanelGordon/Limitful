// The interface between the host and a shared limit (README `[[sync]]`). The Rust engine never talks
// to a backend: the host asks a `SyncProvider` "may I start one more?" and tells it when a job ends.
// Behavior follows docs/utilities/synchronization-provider.md and docs/subsystems/redis-synchronization.md.

export type SyncMode = 'accurate' | 'loose';
export type SyncUse = 'each' | 'batch';
export type SyncHealth = 'healthy' | 'degraded';

/** A start rate: `count` starts per `perMs` milliseconds. */
export interface RateWindow {
  readonly count: number;
  readonly perMs: number;
}

export interface Limits {
  /** The overall ceiling across every machine on this sync. */
  readonly global: number;
  /** The group's ceiling, checked together with `global` in one atomic operation. */
  readonly group?: number;
}

export interface AcquireRequest {
  /**
   * Identity of this start. Repeating an acquire with the same id while it is held is idempotent,
   * so the id must be unique per attempt: the host uses `${job}.${attempt}`, never just `${job}`.
   */
  readonly claimId: string;
  readonly kind: SyncUse;
  readonly group?: string;
  readonly limits: Limits;
  readonly rate?: RateWindow;
}

export type AcquireResult =
  { readonly granted: true } | { readonly granted: false; readonly retryAfterMs: number };

/** The live machines of a sync, sampled at `sampledAt` (milliseconds on the provider's clock). */
export interface Members {
  /** Sorted, one entry per live process (`<machine>/<instance>`). */
  readonly names: readonly string[];
  readonly sampledAt: number;
  /** True when this is the last sample kept while the backend is unreachable. */
  readonly stale: boolean;
}

export interface HealthEvent {
  readonly status: SyncHealth;
  /** Why it became degraded. Never contains the url or its password. */
  readonly reason?: string;
}

export interface SyncProvider {
  readonly id: string;
  readonly mode: SyncMode;
  readonly machine: string;
  /** Join membership and start the heartbeat and the peer cleanup. Never rejects. */
  start(): Promise<void>;
  /**
   * Accurate: one atomic claim against every machine. Loose: always granted, no backend call (the
   * host applies `share`). Degraded: granted or denied against this machine's local share.
   */
  acquire(request: AcquireRequest): Promise<AcquireResult>;
  /** Idempotent; removes only this provider's own claim. Never rejects. */
  release(claimId: string): Promise<void>;
  /** The last sample of the live machines; never rejects, never calls the backend. */
  members(): Promise<Members>;
  /**
   * The limits this machine may use now: unchanged for a healthy accurate sync, divided by the live
   * machines for a loose one and while degraded.
   */
  share(limits: Limits, rate?: RateWindow): { readonly limits: Limits; readonly rate?: RateWindow };
  health(): SyncHealth;
  /** Listen for health changes; returns the function that stops listening. */
  onHealth(listener: (event: HealthEvent) => void): () => void;
  /**
   * Listen for moments when `share()` may return something else: the live machines changed, the
   * provider became degraded, or it recovered. The host re-reads `share()` then, and need not poll.
   */
  onShareChange(listener: () => void): () => void;
  /**
   * How many listeners (health or share) threw. A listener's error never escapes into admission or
   * a timer; it is counted here and passed to the provider's `onError` option when there is one.
   */
  readonly listenerErrors: number;
  /** Remove this provider's membership and claims. Never rejects. */
  close(): Promise<void>;
}

/** What a reader (`limitful status`) can see of one shared limit. */
export interface SyncSnapshot {
  /** Backend time, milliseconds. */
  readonly now: number;
  /** The limits the last acquire recorded; absent until something has started through this key. */
  readonly meta?: {
    readonly kind: SyncUse;
    readonly limit: number;
    readonly groups: readonly { readonly name: string; readonly limit: number }[];
  };
  /** Live processes, with the time of their last heartbeat. */
  readonly members: readonly { readonly name: string; readonly lastSeen: number }[];
  /** Every claim in the global set, with the process that owns it (`<machine>/<instance>`). */
  readonly claims: readonly { readonly owner: string; readonly startedAt: number }[];
  /** How many claims each group holds. */
  readonly groupUse: Readonly<Record<string, number>>;
}

/** What a backend (memory or Redis) does. Every call may reject: that means the backend is down. */
export interface SyncBackend {
  /** Refresh this process's membership, prune stale peers and their claims, return the live names. */
  beat(meta?: SyncMeta): Promise<readonly string[]>;
  /** The live names, without changing anything. */
  sample(): Promise<readonly string[]>;
  claim(request: BackendClaim): Promise<AcquireResult>;
  release(claim: { readonly claimId: string; readonly group?: string }): Promise<void>;
  /** Make the claims of this process exactly `running`: add missing ones, remove the others. */
  reconcile(running: readonly RunningClaim[], meta?: SyncMeta): Promise<void>;
  /** Remove this process's membership and claims. */
  leave(): Promise<void>;
  /** Read everything `status` shows, without joining. */
  read(): Promise<SyncSnapshot>;
  /** Drop a connection that may be stuck; the next call starts a fresh one. */
  reset(): void;
  close(): Promise<void>;
}

export interface SyncMeta {
  readonly kind: SyncUse;
  readonly limit: number;
  readonly groups: readonly { readonly name: string; readonly limit: number }[];
}

/** A claim is owned by the backend's own process name (`<machine>/<instance>`). */
export type BackendClaim = AcquireRequest;

export interface RunningClaim {
  readonly claimId: string;
  readonly group?: string;
  /** How long it has been running, so a backend can restore its start on its own clock. */
  readonly ageMs: number;
}

export type Cancel = () => void;

/** Time and timers; the clock is public API so tests can drive it. */
export interface Scheduler {
  now(): number;
  /** Run `fn` once after `ms`. */
  after(ms: number, fn: () => void | Promise<void>): Cancel;
  /** Run `fn` every `ms` until cancelled. */
  every(ms: number, fn: () => void | Promise<void>): Cancel;
}
