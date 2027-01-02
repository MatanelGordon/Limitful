// Redis-specific behavior the shared contract cannot see: the key layout, set-based counting, the
// script cache fallback, secrets and the hash tag. Skipped without LIMITFUL_TEST_REDIS_URL.

import { createHash, randomBytes } from 'node:crypto';
import { createClient } from 'redis';
import { afterEach, describe, expect, it } from 'vitest';
import { assertRedisUrl, createSync, openReader } from '../../src/sync/index.js';
import { RedisBackend, keyPrefix, ownerOf } from '../../src/sync/redis/backend.js';
import { RedisLink } from '../../src/sync/redis/link.js';
import type { Script } from '../../src/sync/redis/scripts.js';
import type { SyncConfig } from '../../src/config/index.js';

const URL_ENV = process.env['LIMITFUL_TEST_REDIS_URL'];
const suite = URL_ENV === undefined ? describe.skip : describe;
const url = URL_ENV ?? 'redis://127.0.0.1:6390';

const cleanups: (() => Promise<void>)[] = [];
afterEach(async () => {
  for (const cleanup of cleanups.splice(0)) await cleanup();
});

function uniqueKey(): string {
  return `limitful-test-${randomBytes(6).toString('hex')}`;
}

async function raw(): Promise<{ send(...args: string[]): Promise<unknown> }> {
  const client = createClient({ url, RESP: 2 });
  client.on('error', () => undefined);
  await client.connect();
  cleanups.push(() => {
    client.destroy();
    return Promise.resolve();
  });
  return { send: (...args) => client.sendCommand(args) };
}

function backend(key: string, owner: string, clock?: () => number): RedisBackend {
  const link = new RedisLink({ url, connectTimeoutMs: 500 });
  cleanups.push(() => link.close());
  return new RedisBackend({ link, key, owner, ...(clock !== undefined ? { clock } : {}) });
}

async function cleanupKey(key: string): Promise<void> {
  const client = await raw();
  const keys = (await client.send('KEYS', `${keyPrefix(key)}*`)) as string[];
  if (keys.length > 0) await client.send('DEL', ...keys);
}

suite('RedisBackend', () => {
  it('stores claims and members as sorted sets and limits in a hash, never as counters', async () => {
    const key = uniqueKey();
    cleanups.push(() => cleanupKey(key));
    const a = backend(key, 'pc-a/i1');
    await a.beat();
    await a.claim({ claimId: 'j1', kind: 'each', group: 'video', limits: { global: 4, group: 2 } });
    const client = await raw();
    const prefix = keyPrefix(key);
    const types = await Promise.all(
      ['members', 'claims', 'group:video', 'meta'].map((name) =>
        client.send('TYPE', `${prefix}${name}`),
      ),
    );
    expect(types).toEqual(['zset', 'zset', 'zset', 'hash']);
    expect(await client.send('ZRANGE', `${prefix}claims`, '0', '-1')).toEqual(['pc-a/i1/j1']);
    expect(await client.send('HGETALL', `${prefix}meta`)).toEqual(
      expect.arrayContaining(['kind', 'each', 'limit', '4', 'group:video', '2']),
    );
    const all = (await client.send('KEYS', `${prefix}*`)) as string[];
    for (const name of all) expect(await client.send('TYPE', name)).not.toBe('string');
  });

  it('puts every key of a sync in one hash slot, even when the key holds braces', () => {
    for (const key of ['team/nightly', 'a}b{c', '}x', '{}']) {
      const prefix = keyPrefix(key);
      const names = ['members', 'claims', 'meta', 'rate', 'group:video'].map(
        (n) => `${prefix}${n}`,
      );
      const tags = names.map((name) => /\{([^}]*)\}/.exec(name)?.[1]);
      expect(new Set(tags).size, key).toBe(1);
      expect(tags[0], key).not.toBe('');
    }
  });

  it('uses the Redis server time when no explicit time is given', async () => {
    const key = uniqueKey();
    cleanups.push(() => cleanupKey(key));
    await backend(key, 'pc-a/i1').beat();
    const client = await raw();
    const [, score] = (await client.send(
      'ZRANGE',
      `${keyPrefix(key)}members`,
      '0',
      '-1',
      'WITHSCORES',
    )) as [string, string];
    expect(Math.abs(Number(score) - Date.now())).toBeLessThan(5_000);
  });

  it('falls back to EVAL when the server has not cached the script yet', async () => {
    const link = new RedisLink({ url, connectTimeoutMs: 500 });
    cleanups.push(() => link.close());
    const body = `-- ${randomBytes(8).toString('hex')}\nreturn 42`;
    const script: Script = { body, sha: createHash('sha1').update(body).digest('hex') };
    const client = await raw();
    expect(await client.send('SCRIPT', 'EXISTS', script.sha)).toEqual([0]);
    expect(await link.eval(script, [], [])).toBe(42);
    expect(await client.send('SCRIPT', 'EXISTS', script.sha)).toEqual([1]);
    expect(await link.eval(script, [], [])).toBe(42); // now by EVALSHA
  });

  it('reads back what status shows: limits, group use, members and claims', async () => {
    const key = uniqueKey();
    cleanups.push(() => cleanupKey(key));
    const a = backend(key, 'pc-a/i1');
    const b = backend(key, 'pc-b/i9');
    await a.beat();
    await b.beat();
    const grant = { kind: 'each', limits: { global: 5, group: 2 }, group: 'video' } as const;
    await a.claim({ ...grant, claimId: 'j/with/slashes' });
    await b.claim({ ...grant, claimId: 'j2' });
    await b.claim({ kind: 'each', limits: { global: 5 }, claimId: 'j3' });
    const snapshot = await a.read();
    expect(snapshot.meta).toEqual({
      kind: 'each',
      limit: 5,
      groups: [{ name: 'video', limit: 2 }],
    });
    expect(snapshot.members.map((m) => m.name)).toEqual(['pc-a/i1', 'pc-b/i9']);
    expect(snapshot.claims.map((c) => c.owner).sort()).toEqual(['pc-a/i1', 'pc-b/i9', 'pc-b/i9']);
    expect(snapshot.groupUse).toEqual({ video: 2 });
    expect(Math.abs(snapshot.now - Date.now())).toBeLessThan(5_000);
  });

  it('a read does not join: the reader is not a member', async () => {
    const key = uniqueKey();
    cleanups.push(() => cleanupKey(key));
    await backend(key, 'pc-a/i1').beat();
    const reader = openReader({ id: 's', backend: 'redis', url, key, mode: 'accurate' });
    cleanups.push(() => reader.close());
    const snapshot = await reader.read();
    expect(snapshot.members.map((m) => m.name)).toEqual(['pc-a/i1']);
    const again = await reader.read();
    expect(again.members.map((m) => m.name)).toEqual(['pc-a/i1']);
  });

  it('removes the limits when the last process leaves, and only then', async () => {
    const key = uniqueKey();
    cleanups.push(() => cleanupKey(key));
    const a = backend(key, 'pc-a/i1');
    const b = backend(key, 'pc-b/i1');
    await a.beat();
    await b.beat();
    await a.claim({ claimId: 'j', kind: 'each', limits: { global: 2 } });
    await a.leave();
    expect((await b.read()).meta).toBeDefined();
    await b.leave();
    const snapshot = await a.read();
    expect(snapshot.meta).toBeUndefined();
    expect(snapshot.members).toEqual([]);
  });

  it('tells two processes on one machine apart', async () => {
    const key = uniqueKey();
    cleanups.push(() => cleanupKey(key));
    const one = backend(key, 'pc-a/i1');
    const two = backend(key, 'pc-a/i2');
    await one.beat();
    await two.beat();
    expect(await one.sample()).toEqual(['pc-a/i1', 'pc-a/i2']);
    await one.claim({ claimId: 'j', kind: 'each', limits: { global: 1 } });
    expect(await two.claim({ claimId: 'j', kind: 'each', limits: { global: 1 } })).toEqual({
      granted: false,
      retryAfterMs: 0,
    });
  });

  it('works with a key that holds braces and percent signs', async () => {
    const key = `we{ird}%key-${randomBytes(4).toString('hex')}`;
    cleanups.push(() => cleanupKey(key));
    const a = backend(key, 'pc-a/i1');
    await a.beat();
    expect(await a.claim({ claimId: 'j', kind: 'each', limits: { global: 1 } })).toEqual({
      granted: true,
    });
    expect((await a.read()).claims).toHaveLength(1);
  });
});

suite('secrets', () => {
  it('never puts the password in a health event when the connection fails', async () => {
    const dead: SyncConfig = {
      id: 'lan',
      backend: 'redis',
      url: 'redis://user:sekret-pw@127.0.0.1:1/0',
      key: 'k',
      mode: 'accurate',
    };
    const provider = createSync(dead, { machine: 'pc-a' });
    const reasons: string[] = [];
    provider.onHealth((event) => reasons.push(event.reason ?? ''));
    await provider.start();
    await provider.acquire({ claimId: 'x', kind: 'each', limits: { global: 1 } });
    await provider.close();
    expect(reasons.length).toBeGreaterThan(0);
    expect(reasons.join('\n')).not.toContain('sekret-pw');
  });

  it('never puts the password in the error of a status read', async () => {
    const reader = openReader({
      id: 'lan',
      backend: 'redis',
      url: 'redis://user:sekret-pw@127.0.0.1:1',
      key: 'k',
      mode: 'accurate',
    });
    const error = await reader.read().then(
      () => undefined,
      (caught: unknown) => caught,
    );
    await reader.close();
    expect(error).toBeInstanceOf(Error);
    expect((error as Error).message).not.toContain('sekret-pw');
  });

  it('rejects a url that is not redis, without echoing it', () => {
    let message = '';
    try {
      assertRedisUrl({ id: 'lan', url: 'http://user:sekret-pw@host' });
    } catch (error) {
      message = (error as Error).message;
    }
    expect(message).toContain('sync "lan"');
    expect(message).not.toContain('sekret-pw');
    expect(() => {
      assertRedisUrl({ id: 'lan', url: 'redis://host' });
    }).not.toThrow();
    expect(() => {
      assertRedisUrl({ id: 'lan', url: 'rediss://:pw@host:6380/1' });
    }).not.toThrow();
    expect(() => {
      assertRedisUrl({ id: 'lan', url: 'nonsense' });
    }).toThrow(/sync "lan"/);
  });
});

describe('ownerOf', () => {
  it('takes the machine and instance out of a claim name, whatever the claim id holds', () => {
    expect(ownerOf('pc-a/i1/j')).toBe('pc-a/i1');
    expect(ownerOf('pc-a/i1/dir/file.txt')).toBe('pc-a/i1');
    expect(ownerOf('pc-a')).toBe('pc-a');
  });
});
