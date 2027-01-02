import { MemoryStore } from '../../src/sync/memory.js';
import { CoordinatedSync } from '../../src/sync/coordinated.js';
import { MemoryBackend } from '../../src/sync/memory.js';
import { defineSyncContract, type ContractEnv, type Flaky, type ProviderSpec } from './contract.js';
import { FlakyBackend } from './flaky.js';
import { World } from './helpers.js';
import type { SyncProvider } from '../../src/sync/types.js';

function openMemory(): Promise<ContractEnv> {
  const world = new World();
  const store = new MemoryStore(() => world.clock.now);
  const key = 'team/nightly';
  const providers: SyncProvider[] = [];
  let counter = 0;

  const build = (
    spec: ProviderSpec,
    backendOf: (b: MemoryBackend) => FlakyBackend | MemoryBackend,
  ) => {
    counter += 1;
    const instance = `i${String(counter)}`;
    const owner = `${spec.machine}/${instance}`;
    const scheduler = world.scheduler();
    const backend = backendOf(new MemoryBackend({ store, key, owner }));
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
    return { provider, backend };
  };

  const env: ContractEnv = {
    make: (spec) => build(spec, (b) => b).provider,
    makeFlaky: (spec): Promise<Flaky> => {
      const { provider, backend } = build(spec, (b) => new FlakyBackend(b));
      const flaky = backend as FlakyBackend;
      return Promise.resolve({
        provider,
        down: () => {
          flaky.down = true;
          return Promise.resolve();
        },
        up: () => {
          flaky.down = false;
          return Promise.resolve();
        },
      });
    },
    makeDead: (spec) => {
      const { provider, backend } = build(spec, (b) => new FlakyBackend(b));
      (backend as FlakyBackend).down = true;
      return provider;
    },
    advance: (ms, skip) => world.advance(ms, skip),
    teardown: async () => {
      for (const provider of providers) await provider.close();
    },
  };
  return Promise.resolve(env);
}

defineSyncContract('MemorySync', openMemory);
