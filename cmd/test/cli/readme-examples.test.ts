// The command lines in the README: each one parses, and the headline ones parse to the values the
// README describes.

import { readFileSync } from 'node:fs';
import { describe, expect, it } from 'vitest';
import { parseArgs } from '../../src/args/parse.js';
import { parseOk } from './helpers.js';

const README = readFileSync(new URL('../../README.md', import.meta.url), 'utf8');

/** Split a shell line into words: single and double quotes group, an unquoted `#` starts a comment. */
function words(line: string): string[] {
  const out: string[] = [];
  let current: string | undefined;
  let quote: string | undefined;
  for (const char of line) {
    if (quote !== undefined) {
      if (char === quote) quote = undefined;
      else current = (current ?? '') + char;
    } else if (char === '"' || char === "'") {
      quote = char;
      current ??= '';
    } else if (char === '#' && current === undefined) {
      break;
    } else if (/\s/.test(char)) {
      if (current !== undefined) out.push(current);
      current = undefined;
    } else {
      current = (current ?? '') + char;
    }
  }
  if (current !== undefined) out.push(current);
  return out;
}

/** Every `limitful ...` (or `npx @limitful/cmd ...`) line in the README's sh code blocks. */
function readmeCommandLines(): string[][] {
  const lines: string[][] = [];
  for (const block of README.matchAll(/```sh\n([\s\S]*?)```/g)) {
    for (const line of (block[1] ?? '').split('\n')) {
      const tokens = words(line);
      const at = tokens.findIndex((token) => token === 'limitful' || token === '@limitful/cmd');
      if (at >= 0 && at + 1 < tokens.length) lines.push(tokens.slice(at + 1));
    }
  }
  return lines;
}

describe('every command line in the README', () => {
  const lines = readmeCommandLines();

  it('finds them', () => {
    expect(lines.length).toBeGreaterThanOrEqual(25);
  });

  it.each(lines.map((argv) => [argv.join(' '), argv] as const))('%s', (_text, argv) => {
    const outcome = parseArgs(argv);
    expect(outcome.kind === 'run' || outcome.kind === 'help').toBe(true);
    if (outcome.kind === 'usage-error') throw new Error(outcome.message);
  });
});

describe('README: each', () => {
  it('inputs after :::', () => {
    expect(
      parseOk('each', '-j', '4', '--', 'npm', 'test', '{}', ':::', 'pkg-a', 'pkg-b', 'pkg-c'),
    ).toEqual({
      command: 'each',
      flags: { concurrency: 4 },
      overrides: { 'rate-controller': { concurrency: 4 } },
      retryFlags: {},
      params: {},
      commandTokens: ['npm', 'test', '{}'],
      inputs: ['pkg-a', 'pkg-b', 'pkg-c'],
    });
  });

  it('inputs from stdin', () => {
    const parsed = parseOk('each', '-j', '8', '--', 'oxipng', '{}');
    expect(parsed.commandTokens).toEqual(['oxipng', '{}']);
    expect(parsed.inputs).toBeUndefined();
    expect(parsed.overrides).toEqual({ 'rate-controller': { concurrency: 8 } });
  });

  it('inputs from a file, with a rate', () => {
    const parsed = parseOk(
      'each',
      '--from',
      'urls.txt',
      '--rate',
      '10/s',
      '--',
      'curl',
      '-fsS',
      '{}',
    );
    expect(parsed.flags).toEqual({ from: 'urls.txt', rate: '10/s' });
    expect(parsed.overrides).toEqual({ 'rate-controller': { rate: '10/s' } });
    expect(parsed.commandTokens).toEqual(['curl', '-fsS', '{}']);
  });

  it('parameters', () => {
    const parsed = parseOk(
      'each',
      '-p',
      'crf=23',
      '-p',
      'out=encoded',
      '--',
      'ffmpeg',
      '-i',
      '{}',
      '-crf',
      '{crf}',
      '{out}/{name}.mkv',
      ':::',
      'a.mov',
      'b.mov',
    );
    expect(parsed.params).toEqual({ crf: '23', out: 'encoded' });
    expect(parsed.inputs).toEqual(['a.mov', 'b.mov']);
  });

  it('fields', () => {
    const parsed = parseOk('each', '--sep', ',', '--from', 'jobs.csv', '--', 'ffmpeg', '{1}');
    expect(parsed.flags).toEqual({ sep: ',', from: 'jobs.csv' });
  });

  it('extra arguments with a profile', () => {
    const parsed = parseOk(
      'each',
      '--profile',
      'encode',
      '--',
      '-loglevel',
      'error',
      ':::',
      'a.mov',
    );
    expect(parsed.profile).toBe('encode');
    expect(parsed.commandTokens).toEqual(['-loglevel', 'error']);
  });

  it('--dry-run', () => {
    const parsed = parseOk('each', '--dry-run', '--profile', 'encode', '--from', 'files.txt');
    expect(parsed.flags).toEqual({ dryRun: true, from: 'files.txt' });
  });

  it('a shell', () => {
    const parsed = parseOk(
      'each',
      '--shell',
      'pwsh',
      '--',
      'Get-Item {} | Measure-Object',
      ':::',
      'a.txt',
      'b.txt',
    );
    expect(parsed.overrides).toEqual({ shell: 'pwsh' });
    expect(parsed.commandTokens).toEqual(['Get-Item {} | Measure-Object']);
  });

  it('@@ placeholders are plain tokens', () => {
    expect(parseOk('each', '--', 'npm', 'test', '@@', ':::', 'a').commandTokens).toEqual([
      'npm',
      'test',
      '@@',
    ]);
  });
});

describe('README: coming from xargs', () => {
  it('-0 and -d', () => {
    expect(parseOk('each', '-0', '--', 'x').flags).toEqual({ null: true });
    expect(parseOk('each', '-d', ',', '--', 'x').flags).toEqual({ delimiter: ',' });
  });

  it('-a and -P', () => {
    expect(parseOk('each', '-a', 'f', '-P', '3', '--', 'x').flags).toEqual({
      from: 'f',
      concurrency: 3,
    });
  });

  it('xargs -n N', () => {
    const parsed = parseOk('batch', '--max', '50', '--window', 'off', '--', 'x', '{files}');
    expect(parsed.overrides).toEqual({ 'async-accumulator': { max: 50, window: 'off' } });
  });
});

describe('README: retry', () => {
  it('limitful retry -- npm ci', () => {
    expect(parseOk('retry', '--', 'npm', 'ci')).toEqual({
      command: 'retry',
      flags: {},
      overrides: {},
      retryFlags: {},
      params: {},
      commandTokens: ['npm', 'ci'],
      inputs: undefined,
    });
  });

  it('attempts, delay and backoff', () => {
    const parsed = parseOk(
      'retry',
      '--attempts',
      '5',
      '--delay',
      '2s',
      '--backoff',
      'exponential',
      '--',
      'curl',
      '-fsS',
      'https://example.com/health',
    );
    expect(parsed.retryFlags).toEqual({ attempts: 5, delayMs: 2000, backoff: 'exponential' });
    expect(parsed.commandTokens).toEqual(['curl', '-fsS', 'https://example.com/health']);
  });

  it('--retry-on 75', () => {
    expect(parseOk('retry', '--retry-on', '75', '--', './deploy.sh').retryFlags).toEqual({
      retryOn: [75],
    });
  });

  it('--retry-id', () => {
    expect(parseOk('retry', '--retry-id', 'patient', '--', './upload.sh').flags.retryId).toBe(
      'patient',
    );
  });
});

describe('README: batch', () => {
  it('a debounced rebuild', () => {
    const parsed = parseOk('batch', '--watch', 'src/**/*.ts', '--', 'tsc', '-p', '.');
    expect(parsed.overrides).toEqual({ 'async-accumulator': { watch: ['src/**/*.ts'] } });
    expect(parsed.commandTokens).toEqual(['tsc', '-p', '.']);
  });

  it('xargs at a pace', () => {
    const parsed = parseOk('batch', '--max', '50', '--window', '2s', '--', './import', '{files}');
    expect(parsed.overrides).toEqual({ 'async-accumulator': { max: 50, window: '2s' } });
  });

  it('config only', () => {
    expect(parseOk('batch').commandTokens).toEqual([]);
  });
});

describe('README: config and status', () => {
  it('limitful config --profile ci', () => {
    expect(parseOk('config', '--profile', 'ci')).toEqual({
      command: 'config',
      flags: {},
      overrides: {},
      retryFlags: {},
      params: {},
      commandTokens: [],
      inputs: undefined,
      profile: 'ci',
    });
  });

  it('limitful status --profile ci', () => {
    expect(parseOk('status', '--profile', 'ci').profile).toBe('ci');
  });
});
