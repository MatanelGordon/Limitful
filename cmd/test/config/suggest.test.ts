import { describe, expect, it } from 'vitest';
import { nearestMatch } from '../../src/config/suggest.js';

const KEYS = ['concurrency', 'rate', 'command', 'keep-going', 'stream', 'retry-id', 'sync-id'];

describe('nearestMatch', () => {
  it('suggests the closest key for a typo', () => {
    expect(nearestMatch('concurency', KEYS)).toBe('concurrency');
    expect(nearestMatch('comand', KEYS)).toBe('command');
    expect(nearestMatch('strem', KEYS)).toBe('stream');
  });

  it('treats underscores and case as the same as hyphens and lower case', () => {
    expect(nearestMatch('keep_going', KEYS)).toBe('keep-going');
    expect(nearestMatch('Retry-Id', KEYS)).toBe('retry-id');
  });

  it('returns nothing when no key is close', () => {
    expect(nearestMatch('zzzzzz', KEYS)).toBeUndefined();
    expect(nearestMatch('x', KEYS)).toBeUndefined();
  });

  it('returns nothing for an empty candidate list', () => {
    expect(nearestMatch('rate', [])).toBeUndefined();
  });
});
