// main(): dispatch, exit codes, the retry 125 mapping, --version, EPIPE and the bin wrapper.

import { readFileSync } from 'node:fs';
import { EventEmitter } from 'node:events';
import { PassThrough } from 'node:stream';
import { describe, expect, it } from 'vitest';
import { guardStdout, main, runBin } from '../../src/cli.js';
import {
  COMMAND_HANDLERS,
  loadConfigFor,
  toolErrorExitCode,
  type CommandHandler,
  type CommandRegistry,
} from '../../src/commands/index.js';
import { ConfigError } from '../../src/config/index.js';
import { captureIo, makeProject } from './io.js';

const VERSION = (
  JSON.parse(readFileSync(new URL('../../package.json', import.meta.url), 'utf8')) as {
    version: string;
  }
).version;

function registryWith(handler: CommandHandler): CommandRegistry {
  return { each: handler, batch: handler, retry: handler, config: handler, status: handler };
}

describe('exit codes', () => {
  it('returns what the handler returns: 0, 1 and 130', async () => {
    for (const code of [0, 1, 130]) {
      const { io } = captureIo();
      expect(
        await main(
          ['each', '--', 'x'],
          io,
          registryWith(() => Promise.resolve(code)),
        ),
      ).toBe(code);
    }
  });

  it('exits 2 on a usage error, prints it on stderr, and runs nothing', async () => {
    const captured = captureIo();
    let ran = false;
    const registry = registryWith(() => {
      ran = true;
      return Promise.resolve(0);
    });
    expect(await main(['each', '--concurency', '4'], captured.io, registry)).toBe(2);
    expect(ran).toBe(false);
    expect(captured.stdout()).toBe('');
    expect(captured.stderr()).toContain(
      'limitful: unknown flag --concurency, did you mean --concurrency?',
    );
    expect(captured.stderr()).toContain('limitful each --help');
  });

  it('maps a usage error of retry to 125', async () => {
    const captured = captureIo();
    expect(await main(['retry', '-j', '2'], captured.io)).toBe(125);
    expect(captured.stderr()).toContain('-j is not accepted by `retry`');
  });

  it('maps a configuration error of retry to 125, and of the others to 2', async () => {
    const project = makeProject('[rate-controller]\nconcurency = 3\n');
    const handler: CommandHandler = (input) => {
      loadConfigFor(input.parsed, input);
      return Promise.resolve(0);
    };
    for (const [command, expected] of [
      ['retry', 125],
      ['each', 2],
      ['batch', 2],
      ['config', 2],
    ] as const) {
      const captured = captureIo({ cwd: project.dir, env: project.env });
      expect(
        await main(
          [command, ...(command === 'retry' ? ['--', 'x'] : [])],
          captured.io,
          registryWith(handler),
        ),
      ).toBe(expected);
      expect(captured.stderr()).toContain('limitful.toml:2');
    }
  });

  it('keeps the exit code of the command for retry (it is not mapped)', async () => {
    const captured = captureIo();
    expect(
      await main(
        ['retry', '--', 'x'],
        captured.io,
        registryWith(() => Promise.resolve(7)),
      ),
    ).toBe(7);
  });

  it('reports an unexpected error as a tool error, with its message', async () => {
    const captured = captureIo();
    const boom = registryWith(() => Promise.reject(new Error('boom')));
    expect(await main(['each', '--', 'x'], captured.io, boom)).toBe(2);
    expect(await main(['retry', '--', 'x'], captureIo().io, boom)).toBe(125);
    expect(captured.stderr()).toContain('limitful: unexpected error: boom');
  });

  it('exposes the mapping in one place', () => {
    expect(toolErrorExitCode('retry')).toBe(125);
    for (const command of ['each', 'batch', 'config', 'status', undefined] as const) {
      expect(toolErrorExitCode(command)).toBe(2);
    }
  });

  it('prints a message for a command that is not implemented yet, and exits 2', async () => {
    // `config` and `status` are implemented; the three commands that run things are not yet.
    for (const argv of [['each', '--', 'x'], ['batch'], ['retry', '--', 'x']]) {
      const captured = captureIo();
      expect(await main(argv, captured.io)).toBe(2);
      expect(captured.stderr()).toContain(`limitful ${argv[0] ?? ''}: not implemented yet`);
    }
    expect(Object.keys(COMMAND_HANDLERS).sort()).toEqual([
      'batch',
      'config',
      'each',
      'retry',
      'status',
    ]);
  });
});

describe('help and version', () => {
  it('--version prints the package version and exits 0', async () => {
    const captured = captureIo();
    expect(await main(['--version'], captured.io)).toBe(0);
    expect(captured.stdout()).toBe(`${VERSION}\n`);
    expect(captured.stderr()).toBe('');
  });

  it('--help prints the top-level help on stdout and exits 0', async () => {
    const captured = captureIo();
    expect(await main(['--help'], captured.io)).toBe(0);
    expect(captured.stdout()).toContain('Usage: limitful [flags] <command>');
  });

  it('<command> --help prints that command help', async () => {
    const captured = captureIo();
    expect(await main(['batch', '--help'], captured.io)).toBe(0);
    expect(captured.stdout()).toContain('Usage: limitful batch');
    expect(captured.stdout()).toContain('--window');
  });

  it('no arguments is a usage error that shows the help on stderr', async () => {
    const captured = captureIo();
    expect(await main([], captured.io)).toBe(2);
    expect(captured.stdout()).toBe('');
    expect(captured.stderr()).toContain('no command given');
    expect(captured.stderr()).toContain('limitful --help');
  });
});

describe('what a handler receives', () => {
  it('gets the parsed command line, the environment, cwd, the signal and the clock', async () => {
    const captured = captureIo({ env: { A: '1' }, cwd: '/somewhere', now: () => 42 });
    let seen: Parameters<CommandHandler>[0] | undefined;
    const registry = registryWith((input) => {
      seen = input;
      return Promise.resolve(0);
    });
    await main(['each', '-j', '3', '--', 'echo', '{}', ':::', 'a'], captured.io, registry);
    expect(seen?.parsed.command).toBe('each');
    expect(seen?.parsed.flags.concurrency).toBe(3);
    expect(seen?.parsed.commandTokens).toEqual(['echo', '{}']);
    expect(seen?.parsed.inputs).toEqual(['a']);
    expect(seen?.env).toEqual({ A: '1' });
    expect(seen?.cwd).toBe('/somewhere');
    expect(seen?.signal).toBe(captured.io.signal);
    expect(seen?.now()).toBe(42);
    expect(seen?.io).toBe(captured.io);
  });

  it('loadConfigFor resolves the flags over the file and prints warnings once', async () => {
    const project = makeProject(
      '[rate-controller]\nconcurrency = 3\n[[sync]]\nid = "x"\nbackend = "redis"\nurl = "redis://h"\nkey = "k"\n',
    );
    const captured = captureIo({ cwd: project.dir, env: project.env });
    let concurrency: number | undefined;
    const registry = registryWith((input) => {
      const ctx = loadConfigFor(input.parsed, input);
      concurrency = ctx.config.rateController.concurrency;
      expect(ctx.warnings).toHaveLength(1);
      expect(ctx.sources['rate-controller.concurrency']?.source).toEqual({ kind: 'flag' });
      return Promise.resolve(0);
    });
    await main(['each', '-j', '9', '--', 'x'], captured.io, registry);
    expect(concurrency).toBe(9);
    expect(captured.stderr().match(/warning/g)).toHaveLength(1);
  });

  it('loadConfigFor throws the ConfigError for main to report', () => {
    const project = makeProject('[rate-controller]\nconcurency = 3\n');
    const captured = captureIo({ cwd: project.dir, env: project.env });
    const parsed = {
      command: 'each',
      flags: {},
      overrides: {},
      retryFlags: {},
      params: {},
      commandTokens: [],
      inputs: undefined,
    } as const;
    expect(() =>
      loadConfigFor(parsed, {
        parsed,
        io: captured.io,
        env: captured.io.env,
        cwd: captured.io.cwd,
        signal: captured.io.signal,
        now: captured.io.now,
      }),
    ).toThrow(ConfigError);
  });
});

describe('EPIPE', () => {
  it('is ignored quietly on stdout, as in `limitful config | head`', () => {
    const stream = new PassThrough();
    guardStdout(stream);
    const error = Object.assign(new Error('write EPIPE'), { code: 'EPIPE' });
    expect(() => stream.emit('error', error)).not.toThrow();
  });

  it('does not hide any other stream error', () => {
    const stream = new PassThrough();
    guardStdout(stream);
    const error = Object.assign(new Error('disk on fire'), { code: 'EIO' });
    expect(() => stream.emit('error', error)).toThrow('disk on fire');
  });
});

describe('the bin wrapper', () => {
  function fakeProcess(argv: string[], env: Record<string, string> = {}) {
    const events = new EventEmitter();
    return Object.assign(events, {
      argv: ['node', 'limitful', ...argv],
      env,
      cwd: () => '/work',
      stdout: new PassThrough(),
      stderr: new PassThrough(),
      stdin: new PassThrough(),
      exitCode: undefined as number | string | undefined,
    });
  }

  it('sets process.exitCode instead of exiting, and prints to process.stdout', async () => {
    const proc = fakeProcess(['--version']);
    await runBin(proc);
    expect(proc.exitCode).toBe(0);
    expect(String(proc.stdout.read())).toBe(`${VERSION}\n`);
  });

  it('aborts the signal on SIGINT and SIGTERM, and stops listening afterwards', async () => {
    for (const name of ['SIGINT', 'SIGTERM'] as const) {
      const proc = fakeProcess(['each', '--', 'x']);
      let signal: AbortSignal | undefined;
      const done = runBin(proc, {
        ...COMMAND_HANDLERS,
        each: (input) => {
          signal = input.signal;
          return new Promise((resolve) => {
            input.signal.addEventListener('abort', () => {
              resolve(130);
            });
          });
        },
      });
      await Promise.resolve();
      expect(signal?.aborted).toBe(false);
      proc.emit(name);
      await done;
      expect(signal?.aborted).toBe(true);
      expect(proc.exitCode).toBe(130);
      expect(proc.listenerCount('SIGINT')).toBe(0);
      expect(proc.listenerCount('SIGTERM')).toBe(0);
    }
  });

  it('removes its signal listeners when the command ends on its own', async () => {
    const proc = fakeProcess(['config', '--help']);
    await runBin(proc);
    expect(proc.listenerCount('SIGINT')).toBe(0);
    expect(proc.listenerCount('SIGTERM')).toBe(0);
  });
});
