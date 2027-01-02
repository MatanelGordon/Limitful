// The in-memory backend. Several providers ("machines") in one test process share a `MemoryStore`
// and coordinate exactly like they would through Redis: same claim, prune and rate semantics, the
// same names. The store's clock plays the part of Redis server time.

import { CoordinatedSync } from './coordinated.js';
import { SYNC_DEFAULTS, type SyncOptions } from './options.js';
import { memberName } from './share.js';
import type {
  AcquireResult,
  BackendClaim,
  RunningClaim,
  Scheduler,
  SyncBackend,
  SyncMeta,
  SyncMode,
  SyncProvider,
  SyncSnapshot,
} from './types.js';

interface StoredClaim {
  readonly owner: string;
  readonly group?: string;
  readonly startedAt: number;
}

interface SharedLimit {
  readonly members: Map<string, number>;
  /** Keyed by `<owner>/<claimId>`. */
  readonly claims: Map<string, StoredClaim>;
  /** Start times of recent starts, for the rate window. */
  readonly starts: Map<string, number>;
  meta?: SyncMeta;
}

export class MemoryStore {
  private readonly limits = new Map<string, SharedLimit>();

  constructor(readonly clock: () => number) {}

  limit(key: string): SharedLimit {
    let limit = this.limits.get(key);
    if (limit === undefined) {
      limit = { members: new Map(), claims: new Map(), starts: new Map() };
      this.limits.set(key, limit);
    }
    return limit;
  }
}

export interface MemoryBackendConfig {
  readonly store: MemoryStore;
  readonly key: string;
  /** This process, `<machine>/<instance>`. */
  readonly owner: string;
  readonly staleMs?: number;
}

export class MemoryBackend implements SyncBackend {
  private readonly shared: SharedLimit;
  private readonly staleMs: number;
  /** Makes each start's rate entry unique, so a claim id used again still counts as a new start. */
  private started = 0;

  constructor(private readonly config: MemoryBackendConfig) {
    this.shared = config.store.limit(config.key);
    this.staleMs = config.staleMs ?? SYNC_DEFAULTS.staleMs;
  }

  private now(): number {
    return this.config.store.clock();
  }

  private live(now: number): string[] {
    return [...this.shared.members]
      .filter(([, seen]) => seen > now - this.staleMs)
      .map(([name]) => name)
      .sort();
  }

  /** Remove stale members, and every claim whose owner is no longer a live member. */
  private prune(now: number): string[] {
    for (const [name, seen] of this.shared.members) {
      if (seen <= now - this.staleMs) this.shared.members.delete(name);
    }
    const live = new Set(this.shared.members.keys());
    for (const [name, claim] of this.shared.claims) {
      if (!live.has(claim.owner)) this.shared.claims.delete(name);
    }
    return this.live(now);
  }

  private claimName(claimId: string): string {
    return `${this.config.owner}/${claimId}`;
  }

  beat(meta?: SyncMeta): Promise<readonly string[]> {
    const now = this.now();
    this.shared.members.set(this.config.owner, now);
    if (meta !== undefined) this.shared.meta = meta;
    return Promise.resolve(this.prune(now));
  }

  sample(): Promise<readonly string[]> {
    return Promise.resolve(this.live(this.now()));
  }

  claim(request: BackendClaim): Promise<AcquireResult> {
    const now = this.now();
    const name = this.claimName(request.claimId);
    const { claims, starts } = this.shared;
    if (claims.has(name)) return Promise.resolve({ granted: true });
    this.shared.members.set(this.config.owner, now);

    if (claims.size >= request.limits.global)
      return Promise.resolve({ granted: false, retryAfterMs: 0 });
    const grouped = request.group !== undefined && request.limits.group !== undefined;
    if (grouped) {
      let inGroup = 0;
      for (const claim of claims.values()) if (claim.group === request.group) inGroup += 1;
      if (inGroup >= request.limits.group)
        return Promise.resolve({ granted: false, retryAfterMs: 0 });
    }
    if (request.rate !== undefined) {
      for (const [id, at] of starts) if (at <= now - request.rate.perMs) starts.delete(id);
      if (starts.size >= request.rate.count) {
        const oldest = Math.min(...starts.values());
        return Promise.resolve({
          granted: false,
          retryAfterMs: Math.max(1, oldest + request.rate.perMs - now),
        });
      }
      starts.set(`${name}#${String(this.started++)}`, now);
    }
    claims.set(name, {
      owner: this.config.owner,
      ...(grouped ? { group: request.group } : {}),
      startedAt: now,
    });
    this.shared.meta = {
      kind: request.kind,
      limit: request.limits.global,
      groups: mergeGroups(
        this.shared.meta?.groups ?? [],
        request.group !== undefined && request.limits.group !== undefined
          ? { name: request.group, limit: request.limits.group }
          : undefined,
      ),
    };
    return Promise.resolve({ granted: true });
  }

  release(claim: { readonly claimId: string; readonly group?: string }): Promise<void> {
    this.shared.claims.delete(this.claimName(claim.claimId));
    return Promise.resolve();
  }

  reconcile(running: readonly RunningClaim[], meta?: SyncMeta): Promise<void> {
    const now = this.now();
    for (const [name, claim] of this.shared.claims) {
      if (claim.owner === this.config.owner) this.shared.claims.delete(name);
    }
    this.shared.members.set(this.config.owner, now);
    for (const claim of running) {
      this.shared.claims.set(this.claimName(claim.claimId), {
        owner: this.config.owner,
        ...(claim.group !== undefined ? { group: claim.group } : {}),
        startedAt: now - claim.ageMs,
      });
    }
    if (meta !== undefined) this.shared.meta = meta;
    return Promise.resolve();
  }

  leave(): Promise<void> {
    for (const [name, claim] of this.shared.claims) {
      if (claim.owner === this.config.owner) this.shared.claims.delete(name);
    }
    this.shared.members.delete(this.config.owner);
    if (this.shared.members.size === 0 && this.shared.claims.size === 0) delete this.shared.meta;
    return Promise.resolve();
  }

  read(): Promise<SyncSnapshot> {
    const now = this.now();
    const groupUse: Record<string, number> = {};
    for (const claim of this.shared.claims.values()) {
      if (claim.group !== undefined) groupUse[claim.group] = (groupUse[claim.group] ?? 0) + 1;
    }
    return Promise.resolve({
      now,
      ...(this.shared.meta !== undefined ? { meta: this.shared.meta } : {}),
      members: [...this.shared.members]
        .filter(([, seen]) => seen > now - this.staleMs)
        .map(([name, lastSeen]) => ({ name, lastSeen }))
        .sort((a, b) => a.name.localeCompare(b.name)),
      claims: [...this.shared.claims.values()].map((claim) => ({
        owner: claim.owner,
        startedAt: claim.startedAt,
      })),
      groupUse,
    });
  }

  reset(): void {
    // Nothing to drop: there is no connection.
  }

  close(): Promise<void> {
    return Promise.resolve();
  }
}

function mergeGroups(
  known: readonly { readonly name: string; readonly limit: number }[],
  added: { readonly name: string; readonly limit: number } | undefined,
): { readonly name: string; readonly limit: number }[] {
  if (added === undefined) return [...known];
  return [...known.filter((group) => group.name !== added.name), added];
}

export interface MemorySyncConfig extends SyncOptions {
  readonly store: MemoryStore;
  readonly scheduler: Scheduler;
  readonly id: string;
  readonly key: string;
  readonly mode: SyncMode;
  readonly machine: string;
  readonly instance?: string;
}

/** A provider on a shared in-memory store: a "machine" in tests. */
export function createMemorySync(config: MemorySyncConfig): SyncProvider {
  const instance = config.instance ?? Math.random().toString(16).slice(2, 10);
  const { store, key, id, mode, machine, scheduler, ...options } = config;
  return new CoordinatedSync({
    ...options,
    id,
    mode,
    machine,
    instance,
    scheduler,
    backend: new MemoryBackend({
      store,
      key,
      owner: memberName(machine, instance),
      ...(options.staleMs !== undefined ? { staleMs: options.staleMs } : {}),
    }),
  });
}
