// The Redis backend: membership and claims in sorted sets under one hash tag, changed only by the
// Lua scripts in `scripts.ts`. Key layout, for a sync whose key is `K`:
//   limitful:{K}:members       ZSET  <machine>/<instance>            score: last heartbeat (Redis time, ms)
//   limitful:{K}:claims        ZSET  <machine>/<instance>/<claimId>  score: start time
//   limitful:{K}:group:<name>  ZSET  the claims of one group
//   limitful:{K}:rate          ZSET  recent starts, for the start rate
//   limitful:{K}:meta          HASH  kind, limit, group:<name>  (what `limitful status` shows)

import { SYNC_DEFAULTS } from '../options.js';
import type {
  AcquireResult,
  BackendClaim,
  RunningClaim,
  SyncBackend,
  SyncMeta,
  SyncSnapshot,
} from '../types.js';
import { RedisLink } from './link.js';
import { BEAT, CLAIM, LEAVE, READ, RECONCILE, RELEASE, SAMPLE, type Script } from './scripts.js';

export interface RedisBackendConfig {
  readonly link: RedisLink;
  /** The sync's `key`. */
  readonly key: string;
  /** This process, `<machine>/<instance>`. */
  readonly owner: string;
  readonly staleMs?: number;
  /** Explicit "Redis time" in milliseconds; tests only. Default: the server's own `TIME`. */
  readonly clock?: () => number;
}

/** Braces in the key would end the hash tag early; escape them so every key of a sync shares one slot. */
export function keyPrefix(key: string): string {
  return `limitful:{${key.replaceAll('%', '%25').replaceAll('{', '%7B').replaceAll('}', '%7D')}}:`;
}

function asArray(value: unknown): unknown[] {
  if (!Array.isArray(value)) throw new Error('unexpected reply from Redis');
  return value as unknown[];
}

function strings(value: unknown): string[] {
  return asArray(value).map(String);
}

function pairs(flat: readonly string[]): [string, string][] {
  const result: [string, string][] = [];
  for (let i = 0; i + 1 < flat.length; i += 2) result.push([flat[i] ?? '', flat[i + 1] ?? '']);
  return result;
}

export class RedisBackend implements SyncBackend {
  private readonly prefix: string;
  private readonly staleMs: number;
  /** Makes each start's rate entry unique within this process (the owner is unique per process). */
  private starts = 0;

  constructor(private readonly config: RedisBackendConfig) {
    this.prefix = keyPrefix(config.key);
    this.staleMs = config.staleMs ?? SYNC_DEFAULTS.staleMs;
  }

  private key(name: string): string {
    return `${this.prefix}${name}`;
  }

  private now(): string {
    return this.config.clock === undefined ? '-1' : String(this.config.clock());
  }

  private run(script: Script, keys: readonly string[], args: readonly (string | number)[]) {
    return this.config.link.eval(script, keys, args);
  }

  private claimName(claimId: string): string {
    return `${this.config.owner}/${claimId}`;
  }

  private metaArgs(meta: SyncMeta): string[] {
    return [
      meta.kind,
      String(meta.limit),
      ...meta.groups.flatMap((g) => [g.name, String(g.limit)]),
    ];
  }

  async beat(meta?: SyncMeta): Promise<readonly string[]> {
    const reply = await this.run(
      BEAT,
      [this.key('members'), this.key('claims'), this.key('meta')],
      [
        this.prefix,
        this.now(),
        this.config.owner,
        this.staleMs,
        meta === undefined ? '0' : '1',
        ...(meta === undefined ? [] : this.metaArgs(meta)),
      ],
    );
    return strings(reply).sort();
  }

  async sample(): Promise<readonly string[]> {
    const reply = await this.run(SAMPLE, [this.key('members')], [this.now(), this.staleMs]);
    return strings(reply).sort();
  }

  async claim(request: BackendClaim): Promise<AcquireResult> {
    // A group counts only when both its name and its limit are given, as in every other provider.
    const group =
      request.group !== undefined && request.limits.group !== undefined
        ? { name: request.group, limit: request.limits.group }
        : undefined;
    const reply = asArray(
      await this.run(
        CLAIM,
        [
          this.key('members'),
          this.key('claims'),
          this.key('meta'),
          this.key('rate'),
          group === undefined ? this.key('claims') : this.key(`group:${group.name}`),
        ],
        [
          this.now(),
          this.config.owner,
          this.claimName(request.claimId),
          request.limits.global,
          group?.limit ?? -1,
          group?.name ?? '',
          request.rate?.count ?? 0,
          request.rate?.perMs ?? 0,
          request.kind,
          this.staleMs,
          `${this.claimName(request.claimId)}#${String(this.starts++)}`,
        ],
      ),
    );
    return Number(reply[0]) === 1
      ? { granted: true }
      : { granted: false, retryAfterMs: Number(reply[1] ?? 0) };
  }

  async release(claim: { readonly claimId: string; readonly group?: string }): Promise<void> {
    await this.run(
      RELEASE,
      [
        this.key('claims'),
        claim.group !== undefined ? this.key(`group:${claim.group}`) : this.key('claims'),
      ],
      [this.claimName(claim.claimId)],
    );
  }

  async reconcile(running: readonly RunningClaim[], meta?: SyncMeta): Promise<void> {
    const metaItems = meta === undefined ? [] : this.metaArgs(meta);
    await this.run(
      RECONCILE,
      [this.key('members'), this.key('claims'), this.key('meta')],
      [
        this.prefix,
        this.now(),
        this.config.owner,
        this.staleMs,
        meta === undefined ? '0' : '1',
        metaItems.length,
        ...metaItems,
        ...running.flatMap((claim) => [
          this.claimName(claim.claimId),
          claim.group ?? '',
          claim.ageMs,
        ]),
      ],
    );
  }

  async leave(): Promise<void> {
    await this.run(
      LEAVE,
      [this.key('members'), this.key('claims'), this.key('meta')],
      [this.prefix, this.config.owner],
    );
  }

  async read(): Promise<SyncSnapshot> {
    const reply = asArray(
      await this.run(
        READ,
        [this.key('members'), this.key('claims'), this.key('meta')],
        [this.prefix, this.now(), this.staleMs],
      ),
    );
    const now = Number(reply[0]);
    const metaFields = new Map(pairs(strings(reply[3])));
    const groups = [...metaFields]
      .filter(([field]) => field.startsWith('group:'))
      .map(([field, limit]) => ({ name: field.slice('group:'.length), limit: Number(limit) }))
      .sort((a, b) => a.name.localeCompare(b.name));
    const kind = metaFields.get('kind');
    const limit = metaFields.get('limit');
    return {
      now,
      ...(kind !== undefined && limit !== undefined
        ? { meta: { kind: kind === 'batch' ? 'batch' : 'each', limit: Number(limit), groups } }
        : {}),
      members: pairs(strings(reply[1]))
        .map(([name, seen]) => ({ name, lastSeen: Number(seen) }))
        .sort((a, b) => a.name.localeCompare(b.name)),
      claims: pairs(strings(reply[2])).map(([name, startedAt]) => ({
        owner: ownerOf(name),
        startedAt: Number(startedAt),
      })),
      groupUse: Object.fromEntries(
        pairs(strings(reply[4])).map(([name, count]) => [name, Number(count)]),
      ),
    };
  }

  reset(): void {
    this.config.link.reset();
  }

  close(): Promise<void> {
    return this.config.link.close();
  }
}

/** `<machine>/<instance>/<claimId>` -> `<machine>/<instance>`; the claim id may contain `/`. */
export function ownerOf(claimName: string): string {
  const first = claimName.indexOf('/');
  const second = first < 0 ? -1 : claimName.indexOf('/', first + 1);
  return second < 0 ? claimName : claimName.slice(0, second);
}
