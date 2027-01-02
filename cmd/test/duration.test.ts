import { describe, expect, it } from 'vitest';
import { formatDuration, parseDuration } from '../src/duration.js';

describe('parseDuration', () => {
  it.each([
    ['200ms', 200],
    ['30s', 30_000],
    ['2m', 120_000],
    ['1h', 3_600_000],
    ['0s', 0],
    ['1.5s', 1500],
    ['0.5m', 30_000],
  ])('parses %s', (text, ms) => {
    expect(parseDuration(text)).toBe(ms);
  });

  it.each([
    '5',
    '',
    '1.5.2',
    '-5s',
    '+5s',
    ' 5s',
    '5s ',
    '5 s',
    's',
    '5d',
    '5sec',
    '1e3s',
    '0.0001ms',
  ])('rejects %j', (text) => {
    expect(() => parseDuration(text)).toThrow(/duration/i);
  });

  it('names the accepted units in the message', () => {
    expect(() => parseDuration('5')).toThrow(/ms, s, m, or h/);
  });
});

describe('formatDuration', () => {
  it.each([
    [0, '0ms'],
    [200, '200ms'],
    [1500, '1500ms'],
    [30_000, '30s'],
    [90_000, '90s'],
    [120_000, '2m'],
    [3_600_000, '1h'],
    [7_200_000, '2h'],
  ])('formats %d', (ms, text) => {
    expect(formatDuration(ms)).toBe(text);
  });

  it('round-trips through parseDuration', () => {
    for (const ms of [1, 999, 1000, 61_000, 60_000, 3_660_000]) {
      expect(parseDuration(formatDuration(ms))).toBe(ms);
    }
  });

  it('rejects negative and fractional input', () => {
    expect(() => formatDuration(-1)).toThrow(RangeError);
    expect(() => formatDuration(1.5)).toThrow(RangeError);
    expect(() => formatDuration(Number.NaN)).toThrow(RangeError);
  });
});
