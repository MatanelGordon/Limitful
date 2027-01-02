// `limitful status` against a real Redis, end to end: a provider made from a resolved [[sync]]
// entry starts jobs, and the real `status` command (no injected reader) shows them. Skipped without
// LIMITFUL_TEST_REDIS_URL.

import { randomBytes } from 'node:crypto';
import { createClient } from 'redis';
import { describe, expect, it } from 'vitest';
import { main } from '../../src/cli.js';
import { createSync } from '../../src/sync/index.js';
import { keyPrefix } from '../../src/sync/redis/backend.js';
import { captureIo, makeProject } from '../cli/io.js';

const URL_ENV = process.env['LIMITFUL_TEST_REDIS_URL'];
const suite = URL_ENV === undefined ? describe.skip : describe;

suite('limitful status against Redis', () => {
  it('shows the claims of a real provider, then nothing after it closes', async () => {
    const url = URL_ENV ?? '';
    const key = `limitful-test-${randomBytes(6).toString('hex')}`;
    const entry = { id: 'lan', backend: 'redis', url, key, mode: 'accurate' } as const;
    const provider = createSync(entry, { machine: 'pc-test' });
    try {
      await provider.start();
      const grant = { kind: 'each', limits: { global: 3, group: 2 }, group: 'video' } as const;
      expect(await provider.acquire({ ...grant, claimId: 'j1' })).toEqual({ granted: true });
      expect(
        await provider.acquire({ kind: 'each', limits: { global: 3 }, claimId: 'j2' }),
      ).toEqual({
        granted: true,
      });

      const project = makeProject(
        `[[sync]]\nid = "lan"\nbackend = "redis"\nurl = "\${STATUS_URL}"\nkey = "${key}"\n`,
      );
      const run = async () => {
        const captured = captureIo({ cwd: project.dir, env: { ...project.env, STATUS_URL: url } });
        const code = await main(['status'], captured.io);
        return { code, out: captured.stdout(), err: captured.stderr() };
      };

      const first = await run();
      expect(first.code).toBe(0);
      expect(first.err).toBe('');
      const lines = first.out.trimEnd().split('\n');
      expect(lines[0]).toBe(`sync lan key: ${key}   mode: accurate   limit: 3   in use: 2`);
      expect(lines[1]).toBe('  group video    1 of 2');
      expect(lines[2]).toMatch(/^ {2}pc-test {3}2 running {3}oldest 0m0\ds$/);

      await provider.close();
      const after = await run();
      expect(after.code).toBe(0);
      expect(after.out).toContain('limit: not recorded yet   in use: 0');
      expect(after.out).not.toContain('pc-test');
    } finally {
      await provider.close();
      const client = createClient({ url, RESP: 2 });
      client.on('error', () => undefined);
      await client.connect();
      const keys = await client.sendCommand<string[]>(['KEYS', `${keyPrefix(key)}*`]);
      if (keys.length > 0) await client.sendCommand(['DEL', ...keys]);
      client.destroy();
    }
  });

  it('exits 1 and names the problem, without the password, when Redis is unreachable', async () => {
    const project = makeProject(
      `[[sync]]\nid = "lan"\nbackend = "redis"\nurl = "redis://:topsecret@127.0.0.1:1"\nkey = "k"\n`,
    );
    const captured = captureIo({ cwd: project.dir, env: project.env });
    const code = await main(['status'], captured.io);
    expect(code).toBe(1);
    expect(captured.stdout()).toContain('sync lan key: k   mode: accurate   unreachable:');
    expect(captured.stdout() + captured.stderr()).not.toContain('topsecret');
  });
});
