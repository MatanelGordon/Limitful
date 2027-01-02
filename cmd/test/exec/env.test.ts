import { describe, expect, it } from 'vitest';
import { getEnv, mergeEnv } from '../../src/exec/env.js';

describe('mergeEnv', () => {
  it('adds the extra variables to the parent and drops undefined values', () => {
    expect(mergeEnv({ A: '1', B: undefined }, { C: '3' }, 'linux')).toEqual({ A: '1', C: '3' });
  });

  it('lets the extra value win', () => {
    expect(mergeEnv({ A: '1' }, { A: '2' }, 'linux')).toEqual({ A: '2' });
  });

  it('treats names case-insensitively on Windows, keeping one entry', () => {
    const merged = mergeEnv({ Path: 'C:\\old' }, { PATH: 'C:\\new' }, 'win32');
    expect(Object.keys(merged)).toHaveLength(1);
    expect(getEnv(merged, 'PATH', 'win32')).toBe('C:\\new');
  });

  it('is case-sensitive elsewhere', () => {
    expect(mergeEnv({ Path: 'a' }, { PATH: 'b' }, 'linux')).toEqual({ Path: 'a', PATH: 'b' });
  });

  it('does not change its inputs', () => {
    const base = Object.freeze({ A: '1' });
    const extra = Object.freeze({ B: '2' });
    expect(() => mergeEnv(base, extra, 'win32')).not.toThrow();
  });
});

describe('getEnv', () => {
  it('finds a Windows variable whatever its case', () => {
    expect(getEnv({ PATHEXT: '.EXE' }, 'pathext', 'win32')).toBe('.EXE');
    expect(getEnv({ PATHEXT: '.EXE' }, 'pathext', 'linux')).toBeUndefined();
  });
});
