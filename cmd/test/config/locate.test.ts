import { describe, expect, it } from 'vitest';
import { buildLocator } from '../../src/config/locate.js';

const SOURCE = [
  '# limitful.toml', // 1
  'env-file = ".env"', // 2
  'timeout  = "20m"', // 3
  '', // 4
  '[[sync]]', // 5
  'id = "lan"', // 6
  'url = "${LAN}"', // 7
  '', // 8
  '[[sync]]', // 9
  'id = "cloud"', // 10
  'key = """', // 11
  'multi = [not a key]', // 12
  '"""', // 13
  'mode = "loose"', // 14
  '', // 15
  '[rate-controller]', // 16
  'concurrency = 8', // 17
  'command = [', // 18
  '  "tsc", # a comment [', // 19
  '  "-p",', // 20
  ']', // 21
  'keep-going = true', // 22
  '',
  '[rate-controller.groups."video hd"]', // 24
  'match = ["**/*.mov"]', // 25
  'params = { crf = "18" }', // 26
  '',
  '[profiles.ci.rate-controller]', // 28
  'concurrency = 2', // 29
  '',
  '[[profiles.ci.retry]]', // 31
  'id = "patient"', // 32
  '[[profiles.ci.retry]]', // 33
  'id = "quick"', // 34
  'attempts = 2', // 35
  'a.b.c = 1', // 36
].join('\n');

describe('buildLocator', () => {
  const locate = buildLocator(SOURCE);

  it('finds top-level keys', () => {
    expect(locate(['env-file'])).toBe(2);
    expect(locate(['timeout'])).toBe(3);
  });

  it('finds keys inside a table and the table header itself', () => {
    expect(locate(['rate-controller'])).toBe(16);
    expect(locate(['rate-controller', 'concurrency'])).toBe(17);
    expect(locate(['rate-controller', 'keep-going'])).toBe(22);
  });

  it('indexes array-of-tables entries by position', () => {
    expect(locate(['sync', 0])).toBe(5);
    expect(locate(['sync', 0, 'url'])).toBe(7);
    expect(locate(['sync', 1])).toBe(9);
    expect(locate(['sync', 1, 'id'])).toBe(10);
    expect(locate(['sync', 1, 'mode'])).toBe(14);
  });

  it('does not treat the inside of a multi-line string as keys', () => {
    expect(locate(['sync', 1, 'multi'])).toBe(9);
    expect(locate(['sync', 1, 'key'])).toBe(11);
  });

  it('skips multi-line arrays and brackets inside comments', () => {
    expect(locate(['rate-controller', 'command'])).toBe(18);
    expect(locate(['rate-controller', 'keep-going'])).toBe(22);
  });

  it('handles quoted table names', () => {
    expect(locate(['rate-controller', 'groups', 'video hd'])).toBe(24);
    expect(locate(['rate-controller', 'groups', 'video hd', 'match'])).toBe(25);
  });

  it('falls back to the enclosing key for keys inside an inline table', () => {
    expect(locate(['rate-controller', 'groups', 'video hd', 'params', 'crf'])).toBe(26);
  });

  it('locates profiles and their array-of-tables entries', () => {
    expect(locate(['profiles', 'ci', 'rate-controller', 'concurrency'])).toBe(29);
    expect(locate(['profiles', 'ci', 'retry', 0, 'id'])).toBe(32);
    expect(locate(['profiles', 'ci', 'retry', 1])).toBe(33);
    expect(locate(['profiles', 'ci', 'retry', 1, 'attempts'])).toBe(35);
  });

  it('handles dotted keys', () => {
    expect(locate(['profiles', 'ci', 'retry', 1, 'a', 'b', 'c'])).toBe(36);
  });

  it('falls back to the nearest known ancestor, and to undefined when nothing matches', () => {
    expect(locate(['rate-controller', 'missing'])).toBe(16);
    expect(locate(['nothing-here'])).toBeUndefined();
  });

  it('copes with CRLF line endings', () => {
    const crlf = buildLocator('a = 1\r\n[t]\r\nb = 2\r\n');
    expect(crlf(['t', 'b'])).toBe(3);
  });
});
