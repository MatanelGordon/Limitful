import { describe, expect, it } from 'vitest';
import { ConfigError } from '../../src/config/errors.js';
import { parseConfigFile } from '../../src/config/load.js';

function load(text: string, file = '/p/limitful.toml') {
  return parseConfigFile(text, file, 'linux');
}

function errorOf(text: string): ConfigError {
  try {
    load(text);
  } catch (error) {
    if (error instanceof ConfigError) return error;
    throw error;
  }
  throw new Error('expected a ConfigError');
}

describe('parseConfigFile: entries', () => {
  it('flattens tables into path/value entries with file and line', () => {
    const loaded = load(
      ['timeout = "20m"', '', '[rate-controller]', 'concurrency = 8', 'keep-going = true'].join(
        '\n',
      ),
    );
    const byPath = Object.fromEntries(loaded.top.map((e) => [e.path.join('.'), e]));
    expect(byPath['timeout']?.value).toBe('20m');
    expect(byPath['timeout']?.source).toEqual({ kind: 'file', file: '/p/limitful.toml', line: 1 });
    expect(byPath['rate-controller.concurrency']?.value).toBe(8);
    expect(byPath['rate-controller.concurrency']?.source).toMatchObject({ line: 4 });
    expect(byPath['rate-controller.keep-going']?.value).toBe(true);
  });

  it('names array-of-tables entries by id and marks their existence', () => {
    const loaded = load(
      ['[[retry]]', 'id = "patient"', 'attempts = 4', '', '[[retry]]', 'id = "quick"'].join('\n'),
    );
    const paths = loaded.top.map((e) => e.path.join('.'));
    expect(paths).toContain('retry.patient.$exists');
    expect(paths).toContain('retry.patient.attempts');
    expect(paths).toContain('retry.quick.id');
    const marker = loaded.top.find((e) => e.path.join('.') === 'retry.quick.$exists');
    expect(marker?.source).toMatchObject({ line: 5 });
  });

  it('gives an entry without an id an anonymous segment', () => {
    const loaded = load('[[retry]]\nattempts = 3');
    const segment = loaded.top.find((e) => e.path[2] === 'attempts')?.path[1];
    expect(segment).toMatch(/^#/);
  });

  it('flattens group and params tables, including inline tables', () => {
    const loaded = load(
      [
        '[params]',
        'crf = "23"',
        '[rate-controller.groups.video]',
        'match = ["**/*.mov"]',
        'params = { crf = "18" }',
        'args = ["-preset", "slow"]',
      ].join('\n'),
    );
    const byPath = Object.fromEntries(loaded.top.map((e) => [e.path.join('.'), e]));
    expect(byPath['params.crf']?.value).toBe('23');
    expect(byPath['rate-controller.groups.video.params.crf']?.value).toBe('18');
    expect(byPath['rate-controller.groups.video.params.crf']?.source).toMatchObject({ line: 5 });
    expect(byPath['rate-controller.groups.video.match']?.value).toEqual(['**/*.mov']);
    expect(byPath['rate-controller.groups.video.args']?.value).toEqual(['-preset', 'slow']);
  });

  it('accepts env-file as a string or an array', () => {
    expect(load('env-file = ".env"').top[0]?.value).toEqual(['.env']);
    expect(load('env-file = [".env", "x.env"]').top[0]?.value).toEqual(['.env', 'x.env']);
  });

  it('keeps profiles apart from the top-level entries', () => {
    const loaded = load(
      [
        '[profiles.ci.rate-controller]',
        'concurrency = 2',
        '[[profiles.ci.retry]]',
        'id = "patient"',
        '[profiles.win]',
        'extends = "ci"',
        'shell = "pwsh"',
      ].join('\n'),
    );
    expect(loaded.top).toEqual([]);
    const ci = loaded.profiles.get('ci');
    expect(ci?.entries.map((e) => e.path.join('.'))).toContain('rate-controller.concurrency');
    expect(ci?.entries.map((e) => e.path.join('.'))).toContain('retry.patient.id');
    const win = loaded.profiles.get('win');
    expect(win?.extends).toEqual({ name: 'ci', line: 6 });
    expect(win?.entries.map((e) => e.path.join('.'))).toEqual(['shell']);
  });
});

describe('parseConfigFile: strict keys', () => {
  it('reports a typo at the top level with file, line and a suggestion', () => {
    const error = errorOf('timeout = "5s"\nshel = "cmd"');
    expect(error.file).toBe('/p/limitful.toml');
    expect(error.line).toBe(2);
    expect(error.message).toContain('unknown key `shel`');
    expect(error.message).toContain('did you mean `shell`?');
  });

  it('reports a typo inside a table', () => {
    const error = errorOf('[rate-controller]\nconcurrency = 2\nconcurency = 3');
    expect(error.line).toBe(3);
    expect(error.message).toContain('unknown key `concurency` in [rate-controller]');
    expect(error.message).toContain('did you mean `concurrency`?');
  });

  it('reports a typo inside a profile', () => {
    const error = errorOf('[profiles.ci.rate-controller]\nconcurency = 2');
    expect(error.line).toBe(2);
    expect(error.message).toContain('unknown key `concurency` in [profiles.ci.rate-controller]');
    expect(error.message).toContain('did you mean `concurrency`?');
  });

  it('reports a typo in a profile itself', () => {
    const error = errorOf('[profiles.ci]\nshel = "cmd"');
    expect(error.message).toContain('in [profiles.ci]');
    expect(error.message).toContain('did you mean `shell`?');
  });

  it('reports a typo in a group', () => {
    const error = errorOf('[rate-controller.groups.video]\nconcurrency = 2\nmatches = ["a"]');
    expect(error.line).toBe(3);
    expect(error.message).toContain('unknown key `matches` in [rate-controller.groups.video]');
    expect(error.message).toContain('did you mean `match`?');
  });

  it('reports a typo in an array-of-tables entry, on the right entry', () => {
    const error = errorOf(
      ['[[retry]]', 'id = "a"', '', '[[retry]]', 'id = "b"', 'atempts = 3'].join('\n'),
    );
    expect(error.line).toBe(6);
    expect(error.message).toContain('unknown key `atempts` in [[retry]]');
    expect(error.message).toContain('did you mean `attempts`?');
  });

  it('reports a typo in a profile array-of-tables entry', () => {
    const error = errorOf('[[profiles.ci.sync]]\nid = "lan"\nbackned = "redis"');
    expect(error.message).toContain('in [[profiles.ci.sync]]');
    expect(error.message).toContain('did you mean `backend`?');
  });

  it('reports an unknown table', () => {
    const error = errorOf('[rate-controler]\nconcurrency = 2');
    expect(error.line).toBe(1);
    expect(error.message).toContain('unknown key `rate-controler`');
    expect(error.message).toContain('did you mean `rate-controller`?');
  });

  it('lists the valid keys when nothing is close', () => {
    const error = errorOf('[async-accumulator]\nqqqqqqqq = 1');
    expect(error.message).toContain('unknown key `qqqqqqqq`');
    expect(error.message).not.toContain('did you mean');
    expect(error.message).toContain('watch, window, max, command, retry-id, sync-id');
  });

  it('rejects extends outside a profile', () => {
    const error = errorOf('extends = "ci"');
    expect(error.message).toContain('unknown key `extends`');
  });

  it('rejects unknown keys inside a group that hides in an inline table', () => {
    const error = errorOf('[rate-controller.groups]\nvideo = { concurrency = 2, mtch = ["a"] }');
    expect(error.message).toContain('unknown key `mtch`');
    expect(error.line).toBe(2);
  });
});

describe('parseConfigFile: shape errors', () => {
  it('reports TOML syntax errors with the line', () => {
    const error = errorOf('a = 1\nb = = 2');
    expect(error.file).toBe('/p/limitful.toml');
    expect(error.line).toBe(2);
  });

  it('reports duplicate tables as TOML errors', () => {
    const error = errorOf('[rate-controller]\nconcurrency = 1\n[rate-controller]\nstream = true');
    expect(error.line).toBe(3);
  });

  it.each([
    ['timeout = 5', 'timeout', 'expected a string'],
    ['[rate-controller]\nconcurrency = "8"', 'rate-controller.concurrency', 'expected an integer'],
    ['[rate-controller]\nconcurrency = 2.5', 'rate-controller.concurrency', 'expected an integer'],
    [
      '[rate-controller]\nkeep-going = "yes"',
      'rate-controller.keep-going',
      'expected true or false',
    ],
    [
      '[rate-controller]\ncommand = "tsc"',
      'rate-controller.command',
      'expected an array of strings',
    ],
    ['[rate-controller]\ncommand = [1]', 'rate-controller.command', 'expected an array of strings'],
    ['[[retry]]\nretry-on = ["a"]', 'retry[0].retry-on', 'expected an array of integers'],
    ['[params]\ncrf = 23', 'params.crf', 'expected a string'],
    ['[env]\nA = true', 'env.A', 'expected a string'],
    ['env-file = 3', 'env-file', 'expected a string or an array of strings'],
    ['rate-controller = 3', 'rate-controller', 'expected a table'],
    ['retry = 3', 'retry', 'expected an array of tables'],
    ['[rate-controller]\ngroups = 3', 'rate-controller.groups', 'expected a table'],
    ['[rate-controller.groups]\nvideo = 3', 'rate-controller.groups.video', 'expected a table'],
    ['profiles = 3', 'profiles', 'expected a table'],
    ['[profiles]\nci = 3', 'profiles.ci', 'expected a table'],
  ])('rejects %j', (text, key, detail) => {
    const error = errorOf(text);
    expect(error.key?.startsWith(key)).toBe(true);
    expect(error.detail).toContain(detail);
    expect(error.file).toBe('/p/limitful.toml');
    expect(error.line).toBeGreaterThan(0);
  });

  it('rejects a duplicate id within one file', () => {
    const error = errorOf('[[sync]]\nid = "a"\n[[sync]]\nid = "a"');
    expect(error.detail).toContain('duplicate id "a"');
    expect(error.line).toBe(3);
  });

  it('rejects an id that is not a string', () => {
    const error = errorOf('[[retry]]\nid = 4');
    expect(error.detail).toContain('expected a string');
  });
});
