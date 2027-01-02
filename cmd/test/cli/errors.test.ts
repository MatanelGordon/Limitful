// Every way the command line can be wrong: exit 2, and the message says what to do.

import { describe, expect, it } from 'vitest';
import { parseArgs } from '../../src/args/parse.js';
import { parseFail } from './helpers.js';

describe('unknown flags', () => {
  it('suggests the nearest flag', () => {
    expect(parseFail('each', '--concurency', '4')).toContain(
      'unknown flag --concurency, did you mean --concurrency?',
    );
    expect(parseFail('batch', '--windo', '2s')).toContain('did you mean --window?');
    expect(parseFail('each', '--keep-goin')).toContain('did you mean --keep-going?');
  });

  it('gives no suggestion when nothing is close', () => {
    const message = parseFail('each', '--zzzzzzzz');
    expect(message).toContain('unknown flag --zzzzzzzz');
    expect(message).not.toContain('did you mean');
  });

  it('rejects combined short flags and says so', () => {
    expect(parseFail('each', '-jd')).toContain('combined short flags are not supported');
    expect(parseFail('each', '-j4')).toContain('combined short flags are not supported');
    expect(parseFail('each', '-j4')).toContain('-j 4');
  });

  it('rejects a short flag with =', () => {
    expect(parseFail('each', '-j=4')).toContain('-j 4');
  });

  it('rejects an unknown short flag', () => {
    expect(parseFail('each', '-z')).toContain('unknown flag -z');
  });
});

describe('a flag the command does not take', () => {
  it.each([
    ['each', '--watch', 'x', '`each`'],
    ['each', '--window', '1s', '`each`'],
    ['each', '--max', '3', '`each`'],
    ['batch', '--keep-going', '', '`batch`'],
    ['batch', '--stream', '', '`batch`'],
    ['batch', '-j', '2', '`batch`'],
    ['batch', '--rate', '1/s', '`batch`'],
    ['batch', '--from', 'f', '`batch`'],
    ['batch', '--dry-run', '', '`batch`'],
    ['batch', '-p', 'a=b', '`batch`'],
    ['retry', '-j', '2', '`retry`'],
    ['retry', '--sync-id', 'x', '`retry`'],
    ['retry', '--watch', 'x', '`retry`'],
    ['retry', '--dry-run', '', '`retry`'],
    ['config', '--attempts', '2', '`config`'],
    ['config', '--shell', 'sh', '`config`'],
    ['status', '--timeout', '1s', '`status`'],
  ])('%s %s', (command, flag, value, named) => {
    const message = parseFail(command, flag, ...(value === '' ? [] : [value]));
    expect(message).toContain(`${flag} is not accepted by ${named}`);
  });

  it('says which command does take it', () => {
    expect(parseFail('each', '--watch', 'x')).toContain('`batch`');
    expect(parseFail('batch', '-j', '2')).toContain('`each`');
  });

  it('rejects a command flag written before the command', () => {
    expect(parseFail('-j', '4', 'each')).toContain('after the command');
  });
});

describe('missing and bad values', () => {
  it.each([
    [['each', '-j'], '--concurrency needs a value'],
    [['each', '--concurrency'], '--concurrency needs a value'],
    [['each', '-j', '--', 'x'], '--concurrency needs a value'],
    [['each', '-j', ':::', 'x'], '--concurrency needs a value'],
    [['each', '--from'], '--from needs a value'],
    [['each', '--profile'], '--profile needs a value'],
    [['each', '--concurrency='], '--concurrency needs a value'],
    [['each', '--profile='], '--profile needs a value'],
  ])('%j', (argv, expected) => {
    expect(parseFail(...argv)).toContain(expected);
  });

  it.each([
    [['each', '-j', '0']],
    [['each', '-j', 'abc']],
    [['each', '-j', '1.5']],
    [['each', '-j', '-2']],
    [['each', '-j', '']],
    [['each', '--attempts', '0']],
    [['each', '--attempts', 'x']],
    [['batch', '--max', '0']],
    [['batch', '--max', 'many']],
  ])('%j is not a whole number of 1 or more', (argv) => {
    const message = parseFail(...argv);
    expect(message).toContain('whole number');
    expect(message).toMatch(/^limitful: |--/);
  });

  it.each([
    [['each', '--timeout', '30']],
    [['each', '--timeout', 'soon']],
    [['each', '--delay', '2']],
    [['each', '--max-delay', 'x']],
    [['batch', '--window', '5']],
    [['batch', '--window', 'never']],
  ])('%j is not a duration', (argv) => {
    const message = parseFail(...argv);
    expect(message).toContain('duration');
    expect(message).toContain('ms, s, m, or h');
  });

  it.each([
    [['each', '--rate', '10']],
    [['each', '--rate', '10/h']],
    [['each', '--rate', '0/s']],
    [['each', '--rate', 'fast']],
    [['each', '--rate', '/s']],
    [['each', '--rate', '1.5/s']],
  ])('%j is not a rate', (argv) => {
    expect(parseFail(...argv)).toContain('<n>/s or <n>/m');
  });

  it('lists the valid shells', () => {
    const message = parseFail('each', '--shell', 'zsh');
    expect(message).toContain('--shell');
    expect(message).toContain('bash, sh, pwsh, powershell, cmd, auto or none');
  });

  it('lists the valid backoffs', () => {
    expect(parseFail('each', '--backoff', 'linear')).toContain('fixed or exponential');
  });

  it.each([[['--retry-on', '0']], [['--retry-on', 'a']], [['--retry-on', '1,,2']]])(
    '%j is not a list of exit codes',
    (argv) => {
      expect(parseFail('each', ...argv)).toContain('exit codes');
    },
  );

  it('rejects an empty delimiter and an empty separator', () => {
    expect(parseFail('each', '-d', '')).toContain('--delimiter');
    expect(parseFail('each', '--sep', '')).toContain('--sep');
  });

  it('rejects an empty --watch', () => {
    expect(parseFail('batch', '--watch', '')).toContain('--watch');
  });

  it('rejects an empty id', () => {
    expect(parseFail('each', '--retry-id', '')).toContain('--retry-id');
  });

  it('rejects a value on a flag that takes none', () => {
    expect(parseFail('each', '--keep-going=yes')).toContain('--keep-going does not take a value');
  });
});

describe('--param', () => {
  it.each([
    ['foo', 'name=value'],
    ['=x', 'name'],
    ['bad name=x', 'letters, digits'],
    ['a.b=x', 'letters, digits'],
  ])('rejects %j', (value, expected) => {
    expect(parseFail('each', '--param', value)).toContain(expected);
  });

  it.each([['name=x'], ['1=x'], ['9=x']])('rejects the reserved name in %s', (value) => {
    const message = parseFail('each', '-p', value);
    expect(message).toContain('reserved');
    expect(message).toContain('{name}');
  });
});

describe('conflicting flags', () => {
  it('rejects -0 with -d and --words', () => {
    expect(parseFail('each', '-0', '-d', ',')).toContain('--null');
    expect(parseFail('each', '-0', '--words')).toContain('--words');
    expect(parseFail('each', '--words', '-d', ',')).toContain('--words');
  });
});

describe('what is not allowed after the command name', () => {
  it('rejects ::: on batch, retry, config and status', () => {
    for (const command of ['batch', 'retry', 'config', 'status']) {
      const message = parseFail(command, ':::', 'a');
      expect(message).toContain(':::');
      expect(message).toContain(`\`${command}\``);
    }
  });

  it('rejects -- on config and status', () => {
    expect(parseFail('config', '--', 'x')).toContain('--');
    expect(parseFail('status', '--', 'x')).toContain('`status`');
  });

  it('rejects a stray word and explains where commands and inputs go', () => {
    const message = parseFail('each', 'npm', 'test');
    expect(message).toContain('unexpected argument "npm"');
    expect(message).toContain('--');
    expect(message).toContain(':::');
  });

  it('requires a command for retry', () => {
    expect(parseFail('retry', '--attempts', '3')).toContain('retry needs a command');
  });

  it('rejects a stray word on config', () => {
    expect(parseFail('config', 'ci')).toContain('unexpected argument "ci"');
  });
});

describe('commands', () => {
  it('suggests the nearest command', () => {
    expect(parseFail('eech', '-j', '2')).toContain('unknown command "eech", did you mean each?');
  });

  it('lists the commands when nothing is close', () => {
    expect(parseFail('frobnicate')).toContain('each, batch, retry, config, status');
  });

  it('explains there is no command', () => {
    expect(parseFail('--profile', 'ci')).toContain('no command given');
    expect(parseFail()).toContain('no command given');
  });

  it('reports the command with the error, for the exit code', () => {
    expect(parseArgs(['retry', '-j', '2'])).toMatchObject({
      kind: 'usage-error',
      command: 'retry',
    });
    expect(parseArgs(['each', '-j', '0'])).toMatchObject({ kind: 'usage-error', command: 'each' });
  });

  it('has no command on an error before the command is known', () => {
    const outcome = parseArgs(['--bogus', 'retry']);
    expect(outcome.kind).toBe('usage-error');
    expect('command' in outcome ? outcome.command : undefined).toBeUndefined();
  });
});

describe('short flag with = (review nit)', () => {
  it('explains that = works with long flags only', () => {
    expect(parseFail('each', '-j=8')).toContain('separate argument');
  });
});
