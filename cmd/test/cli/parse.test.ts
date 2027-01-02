// Every flag spelling, the separators, and the shape of the parsed value.

import { describe, expect, it } from 'vitest';
import { parseArgs } from '../../src/args/parse.js';
import { parseOk } from './helpers.js';

const RC = 'rate-controller';
const AA = 'async-accumulator';

describe('flag spellings that set the concurrency', () => {
  it.each([
    ['-j', '8'],
    ['-P', '8'],
    ['--concurrency', '8'],
  ])('%s 8', (flag, value) => {
    const parsed = parseOk('each', flag, value);
    expect(parsed.flags.concurrency).toBe(8);
    expect(parsed.overrides).toEqual({ [RC]: { concurrency: 8 } });
  });

  it('accepts --flag=value', () => {
    expect(parseOk('each', '--concurrency=8').overrides).toEqual({ [RC]: { concurrency: 8 } });
  });

  it('lets the last of a repeated flag win', () => {
    expect(parseOk('each', '-j', '2', '-j', '3').flags.concurrency).toBe(3);
  });
});

describe('each flags', () => {
  const cases: readonly (readonly [string, readonly string[], Record<string, unknown>])[] = [
    ['--rate', ['--rate', '10/s'], { [RC]: { rate: '10/s' } }],
    ['--rate per minute', ['--rate', '5/m'], { [RC]: { rate: '5/m' } }],
    ['--retry-id', ['--retry-id', 'patient'], { [RC]: { 'retry-id': 'patient' } }],
    ['--sync-id', ['--sync-id', 'lan'], { [RC]: { 'sync-id': 'lan' } }],
    ['--timeout', ['--timeout', '30s'], { timeout: '30s' }],
    ['--timeout 2m', ['--timeout=2m'], { timeout: '2m' }],
    ['--keep-going', ['--keep-going'], { [RC]: { 'keep-going': true } }],
    ['--stream', ['--stream'], { [RC]: { stream: true } }],
    ['--shell', ['--shell', 'pwsh'], { shell: 'pwsh' }],
    ['--dry-run', ['--dry-run'], {}],
    ['--words', ['--words'], {}],
    ['-0', ['-0'], {}],
    ['--null', ['--null'], {}],
    ['-a', ['-a', 'in.txt'], {}],
    ['--from', ['--from', 'in.txt'], {}],
    ['--sep', ['--sep', ','], {}],
    ['--sep words', ['--sep', 'words'], {}],
  ];
  it.each(cases)('%s', (_name, argv, overrides) => {
    expect(parseOk('each', ...argv).overrides).toEqual(overrides);
  });

  it('records the input flags', () => {
    expect(parseOk('each', '-a', 'in.txt').flags.from).toBe('in.txt');
    expect(parseOk('each', '--from=in.txt').flags.from).toBe('in.txt');
    expect(parseOk('each', '-0').flags.null).toBe(true);
    expect(parseOk('each', '--null').flags.null).toBe(true);
    expect(parseOk('each', '--words').flags.words).toBe(true);
    expect(parseOk('each', '--dry-run').flags.dryRun).toBe(true);
    expect(parseOk('each', '--sep', 'words').flags.sep).toBe('words');
    expect(parseOk('each', '--sep', ',').flags.sep).toBe(',');
  });

  it('decodes escapes in --delimiter', () => {
    expect(parseOk('each', '-d', ',').flags.delimiter).toBe(',');
    expect(parseOk('each', '--delimiter', '\\t').flags.delimiter).toBe('\t');
    expect(parseOk('each', '--delimiter=\\n').flags.delimiter).toBe('\n');
    expect(parseOk('each', '-d', '\\0').flags.delimiter).toBe('\0');
    expect(parseOk('each', '-d', '\\\\').flags.delimiter).toBe('\\');
  });

  it('leaves flags that were not given out of flags and overrides', () => {
    const parsed = parseOk('each');
    expect(parsed.flags).toEqual({});
    expect(parsed.overrides).toEqual({});
    expect(parsed.retryFlags).toEqual({});
    expect(parsed.params).toEqual({});
    expect(parsed.commandTokens).toEqual([]);
    expect(parsed.inputs).toBeUndefined();
    expect(parsed.profile).toBeUndefined();
  });
});

describe('--param', () => {
  it.each([['-p'], ['--param']])('%s name=value', (flag) => {
    expect(parseOk('each', flag, 'crf=23').params).toEqual({ crf: '23' });
  });

  it('is repeatable, and the value may contain =', () => {
    expect(parseOk('each', '-p', 'a=1', '--param', 'b=x=y', '-p', 'c=').params).toEqual({
      a: '1',
      b: 'x=y',
      c: '',
    });
  });

  it('lets the last of the same name win', () => {
    expect(parseOk('each', '-p', 'a=1', '-p', 'a=2').params).toEqual({ a: '2' });
  });

  it('does not go through the config layer: --param beats a group through paramsForGroup', () => {
    expect(parseOk('each', '-p', 'a=1').overrides).toEqual({});
  });
});

describe('retry flags', () => {
  it('builds retryFlags for each', () => {
    expect(
      parseOk(
        'each',
        '--attempts',
        '3',
        '--delay',
        '2s',
        '--backoff',
        'exponential',
        '--max-delay',
        '1m',
        '--retry-on',
        '1,75',
      ).retryFlags,
    ).toEqual({
      attempts: 3,
      delayMs: 2000,
      backoff: 'exponential',
      maxDelayMs: 60_000,
      retryOn: [1, 75],
    });
  });

  it('accepts --retry-on repeated, and both forms together', () => {
    expect(parseOk('each', '--retry-on', '1', '--retry-on', '75').retryFlags).toEqual({
      retryOn: [1, 75],
    });
    expect(parseOk('each', '--retry-on=1,2', '--retry-on', '3').retryFlags).toEqual({
      retryOn: [1, 2, 3],
    });
  });

  it('is empty when no retry flag is given', () => {
    expect(parseOk('each', '-j', '2').retryFlags).toEqual({});
  });

  it('does not put retry flags in the config layer', () => {
    expect(parseOk('each', '--attempts', '3').overrides).toEqual({});
  });

  it('accepts them on retry and batch', () => {
    expect(parseOk('retry', '--attempts', '5', '--delay', '2s', '--', 'x').retryFlags).toEqual({
      attempts: 5,
      delayMs: 2000,
    });
    expect(parseOk('batch', '--attempts', '2').retryFlags).toEqual({ attempts: 2 });
  });
});

describe('batch flags', () => {
  it('collects --watch (repeatable)', () => {
    const parsed = parseOk('batch', '--watch', 'src/**/*.ts', '--watch=test/**');
    expect(parsed.flags.watch).toEqual(['src/**/*.ts', 'test/**']);
    expect(parsed.overrides).toEqual({ [AA]: { watch: ['src/**/*.ts', 'test/**'] } });
  });

  it('sets the window, including off', () => {
    expect(parseOk('batch', '--window', '2s').overrides).toEqual({ [AA]: { window: '2s' } });
    expect(parseOk('batch', '--window', '300ms').flags.window).toBe(300);
    expect(parseOk('batch', '--window', 'off').overrides).toEqual({ [AA]: { window: 'off' } });
    expect(parseOk('batch', '--window', 'off').flags.window).toBe('off');
  });

  it('sets --max', () => {
    expect(parseOk('batch', '--max', '50').overrides).toEqual({ [AA]: { max: 50 } });
  });

  it('puts the shared flags in the async-accumulator table', () => {
    expect(
      parseOk('batch', '--retry-id', 'p', '--sync-id', 's', '--timeout', '1m', '--shell', 'bash')
        .overrides,
    ).toEqual({
      [AA]: { 'retry-id': 'p', 'sync-id': 's' },
      timeout: '1m',
      shell: 'bash',
    });
  });
});

describe('retry command flags', () => {
  it('keeps --retry-id out of the config layer (selectRetry takes it)', () => {
    const parsed = parseOk('retry', '--retry-id', 'patient', '--timeout', '10s', '--', 'x');
    expect(parsed.flags.retryId).toBe('patient');
    expect(parsed.overrides).toEqual({ timeout: '10s' });
  });

  it('takes --shell', () => {
    expect(parseOk('retry', '--shell', 'cmd', '--', 'x').overrides).toEqual({ shell: 'cmd' });
  });
});

describe('--profile and the global flags', () => {
  it('is accepted after the command on all five commands', () => {
    for (const command of ['each', 'batch', 'retry', 'config', 'status']) {
      const tail = command === 'retry' ? ['--', 'x'] : [];
      expect(parseOk(command, '--profile', 'ci', ...tail).profile).toBe('ci');
      expect(parseOk(command, '--profile=ci', ...tail).profile).toBe('ci');
    }
  });

  it('is accepted before the command', () => {
    const parsed = parseOk('--profile', 'ci', 'config');
    expect(parsed.command).toBe('config');
    expect(parsed.profile).toBe('ci');
  });

  it('is not put into the config layer', () => {
    expect(parseOk('each', '--profile', 'ci').overrides).toEqual({});
  });

  it('returns help and version as outcomes', () => {
    expect(parseArgs(['--help'])).toEqual({ kind: 'help' });
    expect(parseArgs(['-h'])).toEqual({ kind: 'help' });
    expect(parseArgs(['--version'])).toEqual({ kind: 'version' });
    expect(parseArgs(['each', '--help'])).toEqual({ kind: 'help', command: 'each' });
    expect(parseArgs(['batch', '-h'])).toEqual({ kind: 'help', command: 'batch' });
    expect(parseArgs(['config', '--version'])).toEqual({ kind: 'version' });
  });

  it('does not treat -h after -- as help', () => {
    const parsed = parseOk('each', '--', 'ls', '-h', '--help');
    expect(parsed.commandTokens).toEqual(['ls', '-h', '--help']);
  });
});

describe('the command line separators', () => {
  it('treats every token after -- as a command token, even one that starts with a dash', () => {
    const parsed = parseOk('each', '-j', '2', '--', 'ls', '-la', '--color', '{}');
    expect(parsed.commandTokens).toEqual(['ls', '-la', '--color', '{}']);
    expect(parsed.flags.concurrency).toBe(2);
  });

  it('puts everything after ::: into inputs, flags and -- included', () => {
    const parsed = parseOk('each', '--', 'echo', '{}', ':::', 'a', '-x', '--', ':::', 'b c');
    expect(parsed.commandTokens).toEqual(['echo', '{}']);
    expect(parsed.inputs).toEqual(['a', '-x', '--', ':::', 'b c']);
  });

  it('allows ::: without -- (the command comes from config)', () => {
    const parsed = parseOk('each', '--from', 'x', ':::', 'a', 'b');
    expect(parsed.commandTokens).toEqual([]);
    expect(parsed.inputs).toEqual(['a', 'b']);
  });

  it('does not read flags after --', () => {
    const parsed = parseOk('each', '--', '-j', '4');
    expect(parsed.flags.concurrency).toBeUndefined();
    expect(parsed.commandTokens).toEqual(['-j', '4']);
  });

  it('keeps an empty ::: distinct from no :::', () => {
    expect(parseOk('each', '--', 'x', ':::').inputs).toEqual([]);
    expect(parseOk('each', '--', 'x').inputs).toBeUndefined();
  });

  it('allows a bare -- with no command tokens', () => {
    expect(parseOk('each', '--').commandTokens).toEqual([]);
  });

  it('allows -- on retry', () => {
    expect(parseOk('retry', '--', 'npm', 'ci').commandTokens).toEqual(['npm', 'ci']);
  });

  it('allows a value that looks like a flag after an =', () => {
    expect(parseOk('each', '--delimiter=--').flags.delimiter).toBe('--');
  });

  it('takes the next token as the value even when it starts with a dash', () => {
    expect(parseOk('each', '--sep', '-').flags.sep).toBe('-');
    expect(parseOk('each', '-d', '-').flags.delimiter).toBe('-');
  });
});
