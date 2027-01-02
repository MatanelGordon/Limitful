// Dividing a limit across the live machines (README `[[sync]]` "loose": `limit ÷ live machines`).

import { describe, expect, it } from 'vitest';
import {
  divideLimit,
  divideRate,
  effectiveLimits,
  machineOf,
  memberName,
} from '../../src/sync/share.js';

const names = (n: number): string[] => Array.from({ length: n }, (_, i) => `m${String(i)}/x`);

describe('divideLimit', () => {
  it('gives the whole limit to a machine that is alone', () => {
    expect(divideLimit(8, ['a/1'], 'a/1')).toBe(8);
  });

  it('counts itself even when the sample does not list it yet', () => {
    expect(divideLimit(8, [], 'a/1')).toBe(8);
    expect(divideLimit(8, ['b/1'], 'a/1')).toBe(4);
  });

  it('divides evenly when it can', () => {
    expect(divideLimit(8, ['a/1', 'b/1', 'c/1', 'd/1'], 'c/1')).toBe(2);
  });

  it('gives the remainder to the first machines in sorted name order so the sum is the limit', () => {
    const members = ['c/1', 'a/1', 'b/1'];
    // 8 / 3 = 2 remainder 2: a and b get 3, c gets 2
    expect(divideLimit(8, members, 'a/1')).toBe(3);
    expect(divideLimit(8, members, 'b/1')).toBe(3);
    expect(divideLimit(8, members, 'c/1')).toBe(2);
  });

  it('sums exactly to the limit for every limit and machine count up to the limit', () => {
    for (let limit = 1; limit <= 24; limit += 1) {
      for (let n = 1; n <= limit; n += 1) {
        const members = names(n);
        const sum = members.reduce((total, self) => total + divideLimit(limit, members, self), 0);
        expect(sum, `limit ${String(limit)} over ${String(n)}`).toBe(limit);
      }
    }
  });

  it('never gives a machine less than 1, so more machines than the limit overshoots (recorded choice)', () => {
    const members = names(5);
    for (const self of members) expect(divideLimit(2, members, self)).toBeGreaterThanOrEqual(1);
    expect(members.reduce((total, self) => total + divideLimit(2, members, self), 0)).toBe(5);
  });

  it('does not depend on the order the members were listed in', () => {
    expect(divideLimit(7, ['b/1', 'c/1', 'a/1'], 'b/1')).toBe(
      divideLimit(7, ['a/1', 'b/1', 'c/1'], 'b/1'),
    );
  });
});

describe('divideRate', () => {
  it('keeps the window and divides the count', () => {
    expect(divideRate({ count: 20, perMs: 1000 }, ['a/1', 'b/1'], 'a/1')).toEqual({
      count: 10,
      perMs: 1000,
    });
  });

  it('gives the remainder to the first machines, like a limit', () => {
    const members = ['a/1', 'b/1', 'c/1'];
    const shares = members.map(
      (self) => divideRate({ count: 10, perMs: 1000 }, members, self).count,
    );
    expect(shares).toEqual([4, 3, 3]);
  });

  it('lengthens the window when the share would be less than one per window', () => {
    // 1 per second over 4 machines: each machine may start 1 per 4 seconds
    const members = names(4);
    expect(divideRate({ count: 1, perMs: 1000 }, members, members[0] ?? '')).toEqual({
      count: 1,
      perMs: 4000,
    });
    // 3 per second over 4 machines: the total rate stays 3 per second
    expect(divideRate({ count: 3, perMs: 1000 }, members, members[3] ?? '')).toEqual({
      count: 1,
      perMs: 1334, // rounded up: the total never exceeds 3 per second
    });
  });

  it('is unchanged for a machine that is alone', () => {
    expect(divideRate({ count: 5, perMs: 60_000 }, ['a/1'], 'a/1')).toEqual({
      count: 5,
      perMs: 60_000,
    });
  });
});

describe('effectiveLimits', () => {
  it('divides the global limit, the group limit and the rate together', () => {
    const result = effectiveLimits(
      { limits: { global: 8, group: 4 }, rate: { count: 10, perMs: 1000 } },
      ['a/1', 'b/1'],
      'b/1',
    );
    expect(result).toEqual({ limits: { global: 4, group: 2 }, rate: { count: 5, perMs: 1000 } });
  });

  it('leaves out what was not given', () => {
    expect(effectiveLimits({ limits: { global: 3 } }, ['a/1', 'b/1'], 'a/1')).toEqual({
      limits: { global: 2 },
    });
  });
});

describe('names', () => {
  it('builds the member name and takes the machine out of it', () => {
    expect(memberName('pc-studio', 'ab12')).toBe('pc-studio/ab12');
    expect(machineOf('pc-studio/ab12')).toBe('pc-studio');
  });

  it('replaces a slash in the machine name, because the slash separates the parts', () => {
    expect(memberName('a/b', 'ab12')).toBe('a_b/ab12');
  });
});
