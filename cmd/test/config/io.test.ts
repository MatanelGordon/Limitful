import { mkdirSync, mkdtempSync } from 'node:fs';
import { tmpdir } from 'node:os';
import path from 'node:path';
import { describe, expect, it } from 'vitest';
import { ConfigError } from '../../src/config/errors.js';
import { nodeIo } from '../../src/config/io.js';

describe('nodeIo.readFile', () => {
  it('turns a file-system error into a ConfigError naming the path', () => {
    const directory = mkdtempSync(path.join(tmpdir(), 'limitful-io-'));
    const asFile = path.join(directory, 'limitful.toml');
    mkdirSync(asFile);
    try {
      nodeIo.readFile(asFile);
      expect.unreachable();
    } catch (error) {
      expect(error).toBeInstanceOf(ConfigError);
      expect((error as ConfigError).file).toBe(asFile);
      expect((error as ConfigError).message).toContain(asFile);
      expect((error as ConfigError).detail).toMatch(/cannot read file \(E[A-Z]+\)/);
    }
  });

  it('turns a missing file into a ConfigError too', () => {
    const missing = path.join(tmpdir(), 'limitful-io-does-not-exist', 'x.toml');
    expect(() => nodeIo.readFile(missing)).toThrow(ConfigError);
  });
});
