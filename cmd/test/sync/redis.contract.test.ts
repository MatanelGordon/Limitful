// The same contract suite against a real Redis. It needs LIMITFUL_TEST_REDIS_URL (CI provides a
// service container) and is skipped without it. Each test uses a fresh key and removes it.

import { randomBytes } from 'node:crypto';
import { createClient } from 'redis';
import { CoordinatedSync } from '../../src/sync/coordinated.js';
import { RedisBackend, keyPrefix } from '../../src/sync/redis/backend.js';
import { RedisLink } from '../../src/sync/redis/link.js';
import { memberName } from '../../src/sync/share.js';
import type { SyncProvider } from '../../src/sync/types.js';
import { defineSyncContract, type ContractEnv, type Flaky, type ProviderSpec } from './contract.js';
import { World } from './helpers.js';
import { CuttableProxy } from './proxy.js';

const URL_ENV = process.env['LIMITFUL_TEST_REDIS_URL'];

async function deleteKeys(url: string, pattern: string): Promise<void> {
  const client = createClient({ url, RESP: 2 });
  client.on('error', () => undefined);
  await client.connect();
  try {
    let cursor = '0';
    do {
      const reply = await client.sendCommand<[string, string[]]>([
        'SCAN',
        cursor,
        'MATCH',
        pattern,
        'COUNT',
        '200',
      ]);
      cursor = reply[0];
      if (reply[1].length > 0) await client.sendCommand(['DEL', ...reply[1]]);
    } while (cursor !== '0');
  } finally {
    client.destroy();
  }
}

function openRedis(): Promise<ContractEnv> {
  const url = URL_ENV ?? '';
  const parsed = new URL(url);
  const world = new World();
  world.clock.now = Date.now();
  const key = `limitful-test-${randomBytes(6).toString('hex')}`;
  const providers: SyncProvider[] = [];
  const proxies: CuttableProxy[] = [];
  let counter = 0;

  const build = (spec: ProviderSpec, providerUrl: string): SyncProvider => {
    counter += 1;
    const instance = `i${String(counter)}`;
    const scheduler = world.scheduler();
    const backend = new RedisBackend({
      link: new RedisLink({ url: providerUrl, connectTimeoutMs: 500 }),
      key,
      owner: memberName(spec.machine, instance),
      clock: () => world.clock.now,
    });
    const provider = world.register(
      new CoordinatedSync({
        id: 'lan',
        mode: spec.mode ?? 'accurate',
        machine: spec.machine,
        instance,
        backend,
        scheduler,
      }),
      scheduler,
    );
    providers.push(provider);
    return provider;
  };

  const env: ContractEnv = {
    make: (spec) => build(spec, url),
    makeFlaky: async (spec): Promise<Flaky> => {
      const proxy = new CuttableProxy({ host: parsed.hostname, port: Number(parsed.port) });
      proxies.push(proxy);
      await proxy.start();
      const provider = build(spec, `redis://127.0.0.1:${String(proxy.port)}`);
      return { provider, down: () => proxy.down(), up: () => proxy.up() };
    },
    makeDead: (spec) => build(spec, 'redis://127.0.0.1:1'),
    advance: (ms, skip) => world.advance(ms, skip),
    teardown: async () => {
      for (const provider of providers) await provider.close();
      for (const proxy of proxies) await proxy.down();
      await deleteKeys(url, `${keyPrefix(key)}*`.replace(/[[\]\\]/g, '\\$&'));
    },
  };
  return Promise.resolve(env);
}

defineSyncContract('RedisSync', openRedis, { skip: URL_ENV === undefined });
