// The public surface of the sync layer: build a provider from a resolved `[[sync]]` entry, read a
// sync for `status`, and check that a sync fits the use it is attached to.

import { randomBytes } from 'node:crypto';
import { ConfigError, type SyncConfig } from '../config/index.js';
import { CoordinatedSync } from './coordinated.js';
import { SYNC_DEFAULTS, type SyncOptions } from './options.js';
import { RedisBackend } from './redis/backend.js';
import { RedisLink } from './redis/link.js';
import { realScheduler } from './scheduler.js';
import { memberName } from './share.js';
import type { Scheduler, SyncMode, SyncProvider, SyncSnapshot, SyncUse } from './types.js';

export { CoordinatedSync } from './coordinated.js';
export { MemoryBackend, MemoryStore, createMemorySync } from './memory.js';
export { SYNC_DEFAULTS, type SyncOptions } from './options.js';
export { redactMessage, redactUrl } from './redis/redact.js';
export { realScheduler } from './scheduler.js';
export { divideLimit, divideRate, effectiveLimits, machineOf, memberName } from './share.js';
export type * from './types.js';

export interface CreateSyncOptions extends SyncOptions {
  /** How this PC appears in `limitful status` (the config's `machine`). */
  readonly machine: string;
  readonly scheduler?: Scheduler;
  /** Tells processes on one PC apart; random by default. */
  readonly instance?: string;
  /** Explicit Redis time, for deterministic tests on a real server only. */
  readonly clock?: () => number;
  /** Told about an error thrown by a health or share listener (also counted in `listenerErrors`). */
  readonly onError?: (error: unknown) => void;
}

/** Fail at configuration time, naming the sync, and never echoing the url. */
export function assertRedisUrl(sync: Pick<SyncConfig, 'id' | 'url'>): void {
  let protocol = '';
  try {
    protocol = new URL(sync.url).protocol;
  } catch {
    // reported below, without the value
  }
  if (protocol !== 'redis:' && protocol !== 'rediss:') {
    throw new ConfigError(
      `sync "${sync.id}": url is not a valid redis:// or rediss:// url (the value is not shown because it may hold a password)`,
    );
  }
}

/** A provider for one `[[sync]]` entry. The connection is made lazily, by `start()`. */
export function createSync(config: SyncConfig, options: CreateSyncOptions): SyncProvider {
  assertRedisUrl(config);
  const instance = options.instance ?? randomBytes(4).toString('hex');
  const callTimeoutMs = options.callTimeoutMs ?? SYNC_DEFAULTS.callTimeoutMs;
  const link = new RedisLink({ url: config.url, connectTimeoutMs: callTimeoutMs });
  const { machine, scheduler, clock, ...timing } = options;
  return new CoordinatedSync({
    ...timing,
    id: config.id,
    mode: config.mode,
    machine,
    instance,
    scheduler: scheduler ?? realScheduler,
    backend: new RedisBackend({
      link,
      key: config.key,
      owner: memberName(machine, instance),
      ...(options.staleMs !== undefined ? { staleMs: options.staleMs } : {}),
      ...(clock !== undefined ? { clock } : {}),
    }),
  });
}

export interface SyncReader {
  read(): Promise<SyncSnapshot>;
  close(): Promise<void>;
}

/** Read a sync without joining it (no membership, no claims): what `limitful status` uses. */
export function openReader(
  config: SyncConfig,
  options: { readonly timeoutMs?: number; readonly staleMs?: number } = {},
): SyncReader {
  assertRedisUrl(config);
  const timeoutMs = options.timeoutMs ?? 2_000;
  const link = new RedisLink({ url: config.url, connectTimeoutMs: timeoutMs });
  const backend = new RedisBackend({
    link,
    key: config.key,
    owner: 'status/reader',
    ...(options.staleMs !== undefined ? { staleMs: options.staleMs } : {}),
  });
  return {
    read: () =>
      new Promise<SyncSnapshot>((resolve, reject) => {
        const timer = setTimeout(() => {
          link.reset();
          reject(new Error(`no answer within ${String(timeoutMs)} ms`));
        }, timeoutMs);
        backend.read().then(
          (snapshot) => {
            clearTimeout(timer);
            resolve(snapshot);
          },
          (error: unknown) => {
            clearTimeout(timer);
            reject(error instanceof Error ? error : new Error(String(error)));
          },
        );
      }),
    close: () => backend.close(),
  };
}

/**
 * A loose sync divides the limit and never asks for a claim, so it cannot promise "one batch at a
 * time" (README `[async-accumulator]` `sync-id`). The wiring calls this for every attachment.
 */
export function assertSyncFitsUse(
  sync: { readonly id: string; readonly mode: SyncMode },
  use: SyncUse,
): void {
  if (use === 'batch' && sync.mode === 'loose') {
    throw new ConfigError(
      `sync "${sync.id}" is loose: a loose sync cannot guarantee one batch at a time; use mode = "accurate" for a batch (sync-id on [async-accumulator])`,
    );
  }
}
