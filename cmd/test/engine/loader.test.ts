import { describe, expect, it } from 'vitest';
import {
  createAccumulator,
  createScheduler,
  EngineError,
  type AccumulatorConfig,
} from '../../src/engine/scheduler.js';
import { createEngineLoader, loadEngine } from '../../src/engine/wasm.js';

describe('loadEngine', () => {
  it('loads the real engine once and shares it', async () => {
    expect(await loadEngine()).toBe(await loadEngine());
  });

  it('does not cache a failure: a later call retries', async () => {
    const real = await loadEngine();
    let calls = 0;
    const load = createEngineLoader(() => {
      calls += 1;
      return calls === 1 ? Promise.reject(new Error('disk hiccup')) : Promise.resolve(real);
    });
    await expect(load()).rejects.toThrow('disk hiccup');
    await expect(load()).resolves.toBe(real);
    await expect(load()).resolves.toBe(real);
    expect(calls).toBe(2);
  });

  it('shares one in-flight load between concurrent callers', async () => {
    const real = await loadEngine();
    let calls = 0;
    const load = createEngineLoader(() => {
      calls += 1;
      return Promise.resolve(real);
    });
    const [a, b] = await Promise.all([load(), load()]);
    expect(a).toBe(b);
    expect(calls).toBe(1);
  });

  it('exposes the module shape the wrapper needs', async () => {
    const engine = await loadEngine();
    expect(typeof engine.WasmScheduler).toBe('function');
  });
});

describe('config hardening', () => {
  it('requires window_ms: a missing value is an error, null means off', async () => {
    const missing = { max: 5 } as unknown as AccumulatorConfig;
    await expect(createAccumulator(missing)).rejects.toThrow(EngineError);
    await expect(createAccumulator(missing)).rejects.toThrow(/window_ms/);
    const off = await createAccumulator({ window_ms: null, max: 5 });
    expect(off.add(0, 'a')).toEqual([]); // no quiet-window timer
    expect(off.tick(1e9)).toEqual([]);
    off.free();
  });

  it('rejects a seed that is not a safe non-negative integer', async () => {
    for (const seed of [2 ** 53, 1.5, -1, Number.NaN, Number.POSITIVE_INFINITY]) {
      await expect(createScheduler({ concurrency: 1, seed })).rejects.toThrow(EngineError);
      await expect(createScheduler({ concurrency: 1, seed })).rejects.toThrow(/seed/);
      await expect(createAccumulator({ window_ms: 1, max: 1, seed })).rejects.toThrow(/seed/);
    }
    const ok = await createScheduler({ concurrency: 1, seed: Number.MAX_SAFE_INTEGER });
    ok.free();
    const zero = await createAccumulator({ window_ms: 1, max: 1, seed: 0 });
    zero.free();
  });

  it('turns an overflowing clock or retry_after into EngineError', async () => {
    const s = await createScheduler({ concurrency: 1, permits: true });
    s.submit(0, 1);
    expect(() => s.permitDenied(0, 1, 1e308)).toThrow(EngineError);
    expect(() => s.tick(Number.MAX_VALUE)).toThrow(EngineError);
    expect(s.permitGranted(1, 1)).toEqual([{ kind: 'start', job: 1, attempt: 1, group: -1 }]);
    s.free();
  });
});
