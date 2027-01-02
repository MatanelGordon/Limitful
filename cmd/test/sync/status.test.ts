// `limitful status`: every README sample shape, the exit codes, and that the url never shows.

import { describe, expect, it } from 'vitest';
import { main } from '../../src/cli.js';
import { COMMAND_HANDLERS } from '../../src/commands/index.js';
import { createStatus } from '../../src/commands/status.js';
import { MemoryBackend, MemoryStore } from '../../src/sync/memory.js';
import { classifyFailure } from '../../src/sync/failure.js';
import { formatAge, formatSeen, renderSync } from '../../src/sync/status-render.js';
import type { SyncReader } from '../../src/sync/index.js';
import { ConfigError, type SyncConfig } from '../../src/config/index.js';
import { captureIo, makeProject } from '../cli/io.js';

const T0 = 1_700_000_000_000;

function backendFor(store: MemoryStore, key: string, owner: string): MemoryBackend {
  return new MemoryBackend({ store, key, owner });
}

/** A handler registry whose `status` reads from the memory store instead of Redis. */
function registry(store: MemoryStore, opened: string[] = []) {
  const status = createStatus({
    openReader: (sync: SyncConfig): SyncReader => {
      opened.push(sync.id);
      const backend = backendFor(store, sync.key, 'status/reader');
      return { read: () => backend.read(), close: () => Promise.resolve() };
    },
  });
  return { ...COMMAND_HANDLERS, status };
}

async function runStatus(
  toml: string,
  store: MemoryStore,
  argv: string[] = ['status'],
  env: Record<string, string> = {},
) {
  const project = makeProject(toml);
  const captured = captureIo({ cwd: project.dir, env: { ...project.env, ...env } });
  const opened: string[] = [];
  const code = await main(argv, captured.io, registry(store, opened));
  return { code, out: captured.stdout(), err: captured.stderr(), opened };
}

const TWO_SYNCS = `
[[sync]]
id = "lan"
backend = "redis"
url = "redis://:topsecret@10.0.0.5:6379"
key = "team/nightly"

[[sync]]
id = "cloud"
backend = "redis"
url = "redis://:topsecret@cloud.example:6379"
key = "acme/deploy-lock"
`;

const LAN_ONLY = `
[[sync]]
id = "lan"
backend = "redis"
url = "redis://h"
key = "team/nightly"
`;

/** The state behind the README sample: 8 places, 5 in use, three machines. */
async function readmeState(): Promise<MemoryStore> {
  const clock = { now: T0 };
  const store = new MemoryStore(() => clock.now);
  const meta = {
    kind: 'each' as const,
    limit: 8,
    groups: [
      { name: 'video', limit: 2 },
      { name: 'other', limit: 2 },
    ],
  };
  const studio = backendFor(store, 'team/nightly', 'pc-studio/a');
  const laptop = backendFor(store, 'team/nightly', 'pc-laptop/b');
  const nas = backendFor(store, 'team/nightly', 'pc-nas/c');
  clock.now = T0 - 2_000;
  await nas.reconcile([], meta);
  clock.now = T0;
  await studio.reconcile(
    [
      { claimId: 's1', group: 'video', ageMs: 252_000 },
      { claimId: 's2', group: 'video', ageMs: 100_000 },
      { claimId: 's3', ageMs: 5_000 },
    ],
    meta,
  );
  await laptop.reconcile(
    [
      { claimId: 'l1', ageMs: 41_000 },
      { claimId: 'l2', ageMs: 10_000 },
    ],
    meta,
  );
  // The batch sync of the sample: held by pc-studio for 1m05s.
  const lock = backendFor(store, 'acme/deploy-lock', 'pc-studio/a');
  await lock.reconcile([{ claimId: 'deploy', ageMs: 65_000 }], {
    kind: 'batch',
    limit: 1,
    groups: [],
  });
  return store;
}

describe('limitful status: the README sample', () => {
  it('prints exactly the documented shape', async () => {
    const { code, out, err } = await runStatus(TWO_SYNCS, await readmeState());
    expect(err).toBe('');
    expect(code).toBe(0);
    expect(out).toBe(
      [
        'sync lan   key: team/nightly   mode: accurate   limit: 8   in use: 5',
        '  group video    2 of 2',
        '  group other    0 of 2',
        '  pc-studio   3 running   oldest 4m12s',
        '  pc-laptop   2 running   oldest 0m41s',
        '  pc-nas      0 running   (live, last seen 2s ago)',
        'sync cloud key: acme/deploy-lock   mode: accurate   held by: pc-studio (1m05s)',
        '',
      ].join('\n'),
    );
  });

  it('never prints the url or its password, anywhere', async () => {
    const { out, err } = await runStatus(TWO_SYNCS, await readmeState());
    for (const text of [out, err]) {
      expect(text).not.toContain('topsecret');
      expect(text).not.toContain('10.0.0.5');
      expect(text).not.toContain('redis://');
    }
  });
});

describe('limitful status: shapes', () => {
  it('says so when a batch sync is free', async () => {
    const store = new MemoryStore(() => T0);
    const { out, code } = await runStatus(TWO_SYNCS, store);
    expect(code).toBe(0);
    expect(out).toContain(
      'sync cloud key: acme/deploy-lock   mode: accurate   limit: not recorded yet   in use: 0',
    );
  });

  it('shows an idle batch sync as free once it has recorded its limit', async () => {
    const store = new MemoryStore(() => T0);
    await backendFor(store, 'acme/deploy-lock', 'pc-a/x').reconcile([], {
      kind: 'batch',
      limit: 1,
      groups: [],
    });
    const { out } = await runStatus(TWO_SYNCS, store);
    expect(out).toContain('sync cloud key: acme/deploy-lock   mode: accurate   held by: nobody');
  });

  it('shows each live machine and its share in loose mode', async () => {
    const toml = `${LAN_ONLY}mode = "loose"\n`;
    const clock = { now: T0 };
    const store = new MemoryStore(() => clock.now);
    const meta = { kind: 'each' as const, limit: 8, groups: [{ name: 'video', limit: 3 }] };
    clock.now = T0 - 3_000;
    await backendFor(store, 'team/nightly', 'pc-b/1').reconcile([], meta);
    clock.now = T0 - 1_000;
    await backendFor(store, 'team/nightly', 'pc-c/1').reconcile([], meta);
    clock.now = T0;
    await backendFor(store, 'team/nightly', 'pc-a/1').reconcile([], meta);
    const { out, code } = await runStatus(toml, store);
    expect(code).toBe(0);
    expect(out).toBe(
      [
        'sync lan key: team/nightly   mode: loose   limit: 8   machines: 3',
        '  group video    limit 3',
        '  pc-a   share 3   (live, last seen 0s ago)',
        '  pc-b   share 3   (live, last seen 3s ago)',
        '  pc-c   share 2   (live, last seen 1s ago)',
        '',
      ].join('\n'),
    );
  });

  it('adds up the processes of one machine', async () => {
    const clock = { now: T0 };
    const store = new MemoryStore(() => clock.now);
    const meta = { kind: 'each' as const, limit: 8, groups: [] };
    await backendFor(store, 'team/nightly', 'pc-a/1').reconcile(
      [{ claimId: 'x', ageMs: 2_000 }],
      meta,
    );
    await backendFor(store, 'team/nightly', 'pc-a/2').reconcile(
      [{ claimId: 'y', ageMs: 9_000 }],
      meta,
    );
    const { out } = await runStatus(LAN_ONLY, store);
    expect(out).toContain('in use: 2');
    expect(out).toContain('pc-a   2 running   oldest 0m09s');
  });

  it('marks a machine that has claims but is no longer sending heartbeats', async () => {
    const clock = { now: T0 };
    const store = new MemoryStore(() => clock.now);
    const meta = { kind: 'each' as const, limit: 4, groups: [] };
    clock.now = T0 - 60_000;
    await backendFor(store, 'team/nightly', 'pc-gone/1').reconcile(
      [{ claimId: 'x', ageMs: 0 }],
      meta,
    );
    clock.now = T0;
    await backendFor(store, 'team/nightly', 'pc-up/1').reconcile([], meta);
    const { out } = await runStatus(LAN_ONLY, store);
    expect(out).toContain('pc-gone   1 running   oldest 1m00s   (no heartbeat)');
    expect(out).toContain('pc-up     0 running   (live, last seen 0s ago)');
  });
});

describe('limitful status: exit codes and selection', () => {
  it('exits 2 with no sync configured, saying how to add one', async () => {
    const { code, out, err } = await runStatus(
      '[rate-controller]\nconcurrency = 2\n',
      new MemoryStore(() => T0),
    );
    expect(code).toBe(2);
    expect(out).toBe('');
    expect(err).toContain('no [[sync]]');
  });

  it('exits 1 when Redis is unreachable, still printing the syncs it could read', async () => {
    const store = await readmeState();
    const status = createStatus({
      openReader: (sync) =>
        sync.id === 'lan'
          ? {
              read: () => Promise.reject(new Error('connect ECONNREFUSED 10.0.0.5:6379')),
              close: () => Promise.resolve(),
            }
          : {
              read: () => backendFor(store, sync.key, 'status/reader').read(),
              close: () => Promise.resolve(),
            },
    });
    const project = makeProject(TWO_SYNCS);
    const captured = captureIo({ cwd: project.dir, env: project.env });
    const code = await main(['status'], captured.io, { ...COMMAND_HANDLERS, status });
    expect(code).toBe(1);
    expect(captured.stdout()).toContain(
      'sync lan   key: team/nightly   mode: accurate   unreachable: connection refused',
    );
    expect(captured.stdout()).toContain('held by: pc-studio (1m05s)');
    expect(captured.stdout() + captured.stderr()).not.toContain('topsecret');
    // Only the kind of failure, never the address it was about.
    expect(captured.stdout() + captured.stderr()).not.toContain('10.0.0.5');
    expect(captured.stdout() + captured.stderr()).not.toContain('6379');
  });

  it('reports a sync with a bad url as unreachable and still prints the others', async () => {
    const store = await readmeState();
    const status = createStatus({
      openReader: (sync) => {
        if (sync.id === 'lan')
          throw new ConfigError('sync "lan": url is not a valid redis:// or rediss:// url');
        return {
          read: () => backendFor(store, sync.key, 'status/reader').read(),
          close: () => Promise.resolve(),
        };
      },
    });
    const project = makeProject(TWO_SYNCS);
    const captured = captureIo({ cwd: project.dir, env: project.env });
    const code = await main(['status'], captured.io, { ...COMMAND_HANDLERS, status });
    expect(code).toBe(1);
    expect(captured.stdout()).toContain(
      'sync lan   key: team/nightly   mode: accurate   unreachable: invalid url',
    );
    expect(captured.stdout()).toContain('held by: pc-studio (1m05s)');
    expect(captured.stderr()).toBe('');
  });

  it('treats a sync whose url is still ${...} as not configured here, and does not connect', async () => {
    const toml = `
[[sync]]
id = "lan"
backend = "redis"
url = "\${LAN_REDIS_URL}"
key = "team/nightly"
`;
    const { code, out, err, opened } = await runStatus(toml, new MemoryStore(() => T0));
    expect(opened).toEqual([]);
    expect(out).toBe('sync lan key: team/nightly (url not set on this machine)\n');
    expect(code).toBe(2);
    expect(err).toContain('no sync');
  });

  it('still succeeds when another sync could be read', async () => {
    const toml = `${TWO_SYNCS}
[[sync]]
id = "spare"
backend = "redis"
url = "\${SPARE_URL}"
key = "spare"
`;
    const { code, out, opened } = await runStatus(toml, await readmeState());
    expect(code).toBe(0);
    expect(opened).toEqual(['lan', 'cloud']);
    expect(out).toContain('sync spare key: spare (url not set on this machine)');
  });

  it('follows the selected profile', async () => {
    const toml = `${TWO_SYNCS}
[[profiles.ci.sync]]
id = "cloud"
key = "ci/deploy-lock"
`;
    const { out } = await runStatus(toml, await readmeState(), ['status', '--profile', 'ci']);
    expect(out).toContain('key: ci/deploy-lock');
    expect(out).not.toContain('key: acme/deploy-lock');
  });

  it('includes a sync created by LIMITFUL_SYNC_<ID>_URL and _KEY', async () => {
    const store = await readmeState();
    const { code, out } = await runStatus('timeout = "1m"\n', store, ['status'], {
      LIMITFUL_SYNC_LAN_URL: 'redis://:topsecret@h',
      LIMITFUL_SYNC_LAN_KEY: 'team/nightly',
    });
    expect(code).toBe(0);
    expect(out).toContain('sync lan key: team/nightly   mode: accurate   limit: 8');
    expect(out).not.toContain('topsecret');
  });

  it('is read only: it never writes to the store', async () => {
    const store = await readmeState();
    const before = JSON.stringify(await backendFor(store, 'team/nightly', 'x/y').read());
    await runStatus(TWO_SYNCS, store);
    expect(JSON.stringify(await backendFor(store, 'team/nightly', 'x/y').read())).toBe(before);
  });

  it('documents only --profile among its flags', async () => {
    const project = makeProject(TWO_SYNCS);
    const captured = captureIo({ cwd: project.dir, env: project.env });
    expect(await main(['status', '--help'], captured.io)).toBe(0);
    expect(captured.stdout()).toContain('limitful status [--profile <name>]');
  });
});

describe('classifyFailure', () => {
  it.each([
    ['connect ECONNREFUSED 10.0.0.5:6379', 'connection refused'],
    ['no answer within 2000 ms', 'timed out'],
    ['Connection timeout', 'timed out'],
    ['connect ETIMEDOUT 10.0.0.5:6379', 'timed out'],
    ['WRONGPASS invalid username-password pair or user is disabled.', 'authentication failed'],
    ['NOAUTH Authentication required.', 'authentication failed'],
    ['getaddrinfo ENOTFOUND redis.internal', 'host not found'],
    ['read ECONNRESET', 'connection lost'],
    ['Socket closed unexpectedly', 'connection lost'],
    ['something else entirely at 10.1.1.1', 'connection failed'],
  ])('%s -> %s', (message, expected) => {
    expect(classifyFailure(new Error(message))).toBe(expected);
  });

  it('names a bad url, whatever the message says', () => {
    const error = new ConfigError('sync "lan": url is not valid');
    expect(classifyFailure(error)).toBe('invalid url');
  });
});

describe('durations', () => {
  it('formats the age of a claim as minutes and seconds', () => {
    expect(formatAge(41_000)).toBe('0m41s');
    expect(formatAge(252_000)).toBe('4m12s');
    expect(formatAge(65_000)).toBe('1m05s');
    expect(formatAge(3_725_000)).toBe('1h02m05s');
    expect(formatAge(-5)).toBe('0m00s');
  });

  it('formats how long ago a machine was seen', () => {
    expect(formatSeen(2_400)).toBe('2s');
    expect(formatSeen(59_999)).toBe('59s');
    expect(formatSeen(65_000)).toBe('1m05s');
  });
});

describe('renderSync', () => {
  const config: SyncConfig = {
    id: 'lan',
    backend: 'redis',
    url: 'redis://x',
    key: 'k',
    mode: 'accurate',
  };

  it('puts a group that is full before one that is idle, then by name', () => {
    const lines = renderSync(
      config,
      {
        now: T0,
        meta: {
          kind: 'each',
          limit: 9,
          groups: [
            { name: 'b', limit: 3 },
            { name: 'a', limit: 3 },
            { name: 'c', limit: 3 },
          ],
        },
        members: [],
        claims: [],
        groupUse: { c: 3 },
      },
      3,
    );
    expect(lines.filter((l) => l.startsWith('  group')).map((l) => l.trim().split(' ')[1])).toEqual(
      ['c', 'a', 'b'],
    );
  });
});
