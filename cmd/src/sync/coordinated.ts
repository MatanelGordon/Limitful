// The provider both backends share. It owns what does not depend on where the state lives: the
// heartbeat and sampling timers, the 500 ms call timeout (D-208), the running claims, and the
// degraded mode (D-199): on an outage the machine keeps working on a finite local share and comes
// back through a reconcile, never by throwing at the caller.
//
// Two behaviors are accepted as they are, so a later reader does not "fix" them: a denial with no
// better hint asks the host to retry after a fixed 100 ms, and a machine that starts while the
// backend is down knows only itself, so it runs on the full limit until the first recovery.

import { decideLocal, type LocalClaim } from './local.js';
import { SYNC_DEFAULTS, type SyncOptions } from './options.js';
import { effectiveLimits, freezeMembers, memberName } from './share.js';
import type {
  AcquireRequest,
  AcquireResult,
  Cancel,
  HealthEvent,
  Limits,
  Members,
  RateWindow,
  Scheduler,
  SyncBackend,
  SyncHealth,
  SyncMeta,
  SyncMode,
  SyncProvider,
} from './types.js';

export interface CoordinatedConfig extends SyncOptions {
  readonly id: string;
  readonly mode: SyncMode;
  readonly machine: string;
  /** Tells this process apart from another one on the same machine; restart-safe (random). */
  readonly instance: string;
  readonly backend: SyncBackend;
  readonly scheduler: Scheduler;
  /** Told about an error a listener threw (which is also counted in `listenerErrors`). */
  readonly onError?: (error: unknown) => void;
}

type Attempt<T> = { readonly ok: true; readonly value: T } | { readonly ok: false };

const STARTS_KEPT_MS = 3_600_000;

function toError(error: unknown): Error {
  return error instanceof Error ? error : new Error(String(error));
}

function describe(error: unknown): string {
  return error instanceof Error ? error.message : String(error);
}

export class CoordinatedSync implements SyncProvider {
  readonly id: string;
  readonly mode: SyncMode;
  readonly machine: string;
  private readonly self: string;
  private readonly backend: SyncBackend;
  private readonly scheduler: Scheduler;
  private readonly timing: Required<SyncOptions>;

  private status: SyncHealth = 'healthy';
  private names: string[];
  private sampledAt: number;
  private readonly listeners = new Set<(event: HealthEvent) => void>();
  private readonly shareListeners = new Set<() => void>();
  private readonly reportError: ((error: unknown) => void) | undefined;
  private failedListeners = 0;

  private readonly running = new Map<string, LocalClaim & { readonly startedAt: number }>();
  private starts: number[] = [];
  /** Bumped on every change to `running`, so a reconcile can tell it was overtaken. */
  private version = 0;

  private kind: AcquireRequest['kind'] = 'each';
  private globalLimit: number | undefined;
  private readonly groupLimits = new Map<string, number>();
  private metaDirty = false;

  private started = false;
  private closed = false;
  private readonly cancels: Cancel[] = [];
  private cancelRecovery: Cancel | undefined;
  private attempts = 0;

  constructor(config: CoordinatedConfig) {
    this.id = config.id;
    this.mode = config.mode;
    this.machine = config.machine;
    this.self = memberName(config.machine, config.instance);
    this.backend = config.backend;
    this.scheduler = config.scheduler;
    this.reportError = config.onError;
    this.timing = {
      callTimeoutMs: config.callTimeoutMs ?? SYNC_DEFAULTS.callTimeoutMs,
      heartbeatMs: config.heartbeatMs ?? SYNC_DEFAULTS.heartbeatMs,
      staleMs: config.staleMs ?? SYNC_DEFAULTS.staleMs,
      sampleMs: config.sampleMs ?? SYNC_DEFAULTS.sampleMs,
      denyRetryMs: config.denyRetryMs ?? SYNC_DEFAULTS.denyRetryMs,
      retryBaseMs: config.retryBaseMs ?? SYNC_DEFAULTS.retryBaseMs,
      retryMaxMs: config.retryMaxMs ?? SYNC_DEFAULTS.retryMaxMs,
    };
    this.names = [this.self];
    this.sampledAt = this.scheduler.now();
  }

  async start(): Promise<void> {
    if (this.started || this.closed) return;
    this.started = true;
    const joined = await this.attempt(() => this.backend.beat(this.takeMeta()));
    if (joined.ok) this.applySample(joined.value);
    this.cancels.push(this.scheduler.every(this.timing.heartbeatMs, () => this.heartbeat()));
    if (this.mode === 'loose') {
      this.cancels.push(this.scheduler.every(this.timing.sampleMs, () => this.resample()));
    }
  }

  async acquire(request: AcquireRequest): Promise<AcquireResult> {
    if (this.closed) return { granted: false, retryAfterMs: this.timing.denyRetryMs };
    this.noteLimits(request);
    // Loose: the host enforces the share; nothing is asked, nothing is tracked.
    if (this.mode === 'loose') return { granted: true };

    if (this.status === 'healthy') {
      const answer = await this.attempt(() => this.backend.claim(request));
      if (answer.ok) {
        if (!answer.value.granted) {
          return {
            granted: false,
            retryAfterMs:
              answer.value.retryAfterMs > 0 ? answer.value.retryAfterMs : this.timing.denyRetryMs,
          };
        }
        this.remember(request);
        return answer.value;
      }
      // The call failed or timed out: the claim is uncertain and goes on the local share below.
    }
    const now = this.scheduler.now();
    const decision = decideLocal(
      { running: this.running, starts: this.starts },
      request,
      this.names,
      this.self,
      now,
      this.timing.denyRetryMs,
    );
    if (decision.granted) this.remember(request);
    return decision;
  }

  async release(claimId: string): Promise<void> {
    const claim = this.running.get(claimId);
    if (claim === undefined) return;
    this.running.delete(claimId);
    this.version += 1;
    if (this.mode === 'loose' || this.status === 'degraded' || this.closed) return;
    await this.attempt(() =>
      this.backend.release({
        claimId,
        ...(claim.group !== undefined ? { group: claim.group } : {}),
      }),
    );
  }

  members(): Promise<Members> {
    return Promise.resolve({
      names: [...this.names],
      sampledAt: this.sampledAt,
      stale: this.status === 'degraded',
    });
  }

  share(
    limits: Limits,
    rate?: RateWindow,
  ): { readonly limits: Limits; readonly rate?: RateWindow } {
    if (this.mode === 'accurate' && this.status === 'healthy') {
      return { limits, ...(rate !== undefined ? { rate } : {}) };
    }
    return effectiveLimits(
      { limits, ...(rate !== undefined ? { rate } : {}) },
      this.names,
      this.self,
    );
  }

  health(): SyncHealth {
    return this.status;
  }

  onHealth(listener: (event: HealthEvent) => void): () => void {
    this.listeners.add(listener);
    return () => {
      this.listeners.delete(listener);
    };
  }

  onShareChange(listener: () => void): () => void {
    this.shareListeners.add(listener);
    return () => {
      this.shareListeners.delete(listener);
    };
  }

  get listenerErrors(): number {
    return this.failedListeners;
  }

  async close(): Promise<void> {
    if (this.closed) return;
    this.closed = true;
    for (const cancel of this.cancels.splice(0)) cancel();
    this.cancelRecovery?.();
    this.running.clear();
    try {
      await this.call(() => this.backend.leave());
    } catch {
      // The backend is unreachable: its own peer cleanup removes this process after the staleness time.
      this.backend.reset();
    }
    await this.backend.close();
  }

  // --- timers -----------------------------------------------------------------------------------

  private async heartbeat(): Promise<void> {
    if (this.closed || this.status !== 'healthy') return;
    const meta = this.takeMeta();
    const beat = await this.attempt(() => this.backend.beat(meta));
    if (!beat.ok) {
      if (meta !== undefined) this.metaDirty = true;
      return;
    }
    // A loose sync keeps its sample for the minute; an accurate one uses every heartbeat's answer.
    if (this.mode === 'accurate') this.applySample(beat.value);
  }

  private async resample(): Promise<void> {
    if (this.closed || this.status !== 'healthy') return;
    const sample = await this.attempt(() => this.backend.sample());
    if (sample.ok) this.applySample(sample.value);
  }

  private async recover(): Promise<void> {
    if (this.isClosed() || this.status !== 'degraded') return;
    try {
      await this.call(() => this.backend.beat(this.takeMeta(true)));
      let names: readonly string[] = [];
      for (let round = 0; ; round += 1) {
        // A close during the recovery ends it: nothing may be written to the backend after `close`.
        if (this.isClosed()) return;
        const version = this.version;
        const now = this.scheduler.now();
        const snapshot = [...this.running.values()].map((claim) => ({
          claimId: claim.claimId,
          ...(claim.group !== undefined ? { group: claim.group } : {}),
          ageMs: Math.max(0, now - claim.startedAt),
        }));
        await this.call(() => this.backend.reconcile(snapshot, this.takeMeta(true)));
        if (this.isClosed()) return;
        names = await this.call(() => this.backend.sample());
        if (version === this.version) break;
        if (round >= 4) throw new Error('claims kept changing while reconciling');
      }
      if (this.isClosed()) return;
      // Reconciled: report healthy only now, with the membership Redis really has.
      this.names = [...names].sort();
      this.sampledAt = this.scheduler.now();
      this.status = 'healthy';
      this.attempts = 0;
      this.emit({ status: 'healthy' });
      this.emitShare();
    } catch {
      this.backend.reset();
      if (this.isClosed()) return;
      this.attempts += 1;
      this.scheduleRecovery();
    }
  }

  // --- state ------------------------------------------------------------------------------------

  /** `closed` can change while an await is pending; a method keeps the compiler from assuming it did not. */
  private isClosed(): boolean {
    return this.closed;
  }

  private applySample(names: readonly string[]): void {
    const sorted = [...names].sort();
    // Frozen membership (D-084): while blind, a late answer may remove machines but never add any.
    const next = this.status === 'degraded' ? freezeMembers(this.names, sorted) : sorted;
    const changed = next.join('\n') !== this.names.join('\n');
    this.names = next;
    this.sampledAt = this.scheduler.now();
    if (changed) this.emitShare();
  }

  private remember(request: AcquireRequest): void {
    const now = this.scheduler.now();
    this.running.set(request.claimId, {
      claimId: request.claimId,
      ...(request.group !== undefined ? { group: request.group } : {}),
      startedAt: now,
    });
    this.starts = [...this.starts.filter((at) => at > now - STARTS_KEPT_MS), now];
    this.version += 1;
  }

  private noteLimits(request: AcquireRequest): void {
    let changed = this.kind !== request.kind || this.globalLimit !== request.limits.global;
    this.kind = request.kind;
    this.globalLimit = request.limits.global;
    if (request.group !== undefined && request.limits.group !== undefined) {
      changed = changed || this.groupLimits.get(request.group) !== request.limits.group;
      this.groupLimits.set(request.group, request.limits.group);
    }
    if (changed) this.metaDirty = true;
  }

  /** The limits to record for `status`, when they changed (or always, with `force`). */
  private takeMeta(force = false): SyncMeta | undefined {
    if (this.globalLimit === undefined || (!this.metaDirty && !force)) return undefined;
    this.metaDirty = false;
    return {
      kind: this.kind,
      limit: this.globalLimit,
      groups: [...this.groupLimits].map(([name, limit]) => ({ name, limit })),
    };
  }

  // --- the backend ------------------------------------------------------------------------------

  /** Call the backend with the timeout; a timeout or any error rejects. */
  private call<T>(operation: () => Promise<T>): Promise<T> {
    return new Promise<T>((resolve, reject) => {
      let settled = false;
      const cancel = this.scheduler.after(this.timing.callTimeoutMs, () => {
        if (settled) return;
        settled = true;
        reject(new Error(`no answer within ${String(this.timing.callTimeoutMs)} ms`));
      });
      const finish = (action: () => void): void => {
        if (settled) return;
        settled = true;
        cancel();
        action();
      };
      let pending: Promise<T>;
      try {
        pending = operation();
      } catch (error) {
        finish(() => {
          reject(toError(error));
        });
        return;
      }
      pending.then(
        (value) => {
          finish(() => {
            resolve(value);
          });
        },
        (error: unknown) => {
          finish(() => {
            reject(toError(error));
          });
        },
      );
    });
  }

  /** `call`, turning a failure into the degraded mode instead of an exception. */
  private async attempt<T>(operation: () => Promise<T>): Promise<Attempt<T>> {
    try {
      return { ok: true, value: await this.call(operation) };
    } catch (error) {
      this.backend.reset();
      this.degrade(describe(error));
      return { ok: false };
    }
  }

  private degrade(reason: string): void {
    if (this.status === 'degraded' || this.closed) return;
    this.status = 'degraded';
    this.emit({ status: 'degraded', reason });
    this.emitShare();
    this.scheduleRecovery();
  }

  private scheduleRecovery(): void {
    if (this.closed) return;
    const delay = Math.min(this.timing.retryBaseMs * 2 ** this.attempts, this.timing.retryMaxMs);
    this.cancelRecovery = this.scheduler.after(delay, () => this.recover());
  }

  private emit(event: HealthEvent): void {
    for (const listener of [...this.listeners])
      this.notify(() => {
        listener(event);
      });
  }

  private emitShare(): void {
    for (const listener of [...this.shareListeners]) this.notify(listener);
  }

  /** Run a listener. Its error must not break admission or a timer, and must not vanish: count it and report it. */
  private notify(call: () => void): void {
    try {
      call();
    } catch (error) {
      this.failedListeners += 1;
      try {
        this.reportError?.(error);
      } catch {
        // The error handler failed too; it is already counted and there is nowhere left to report it.
      }
    }
  }
}
