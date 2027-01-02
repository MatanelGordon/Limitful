import { describe, expect, it } from 'vitest';
import { loadEngine } from '../src/engine/wasm.js';

describe('wasm engine', () => {
  it('loads the compiled engine and reports its version', async () => {
    const engine = await loadEngine();
    expect(engine.engine_version()).toBe('0.0.0');
  });
});
