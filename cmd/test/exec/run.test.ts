import { existsSync, readFileSync, writeFileSync } from 'node:fs';
import path from 'node:path';
import { Readable } from 'node:stream';
import { describe, expect, it } from 'vitest';
import { printCaptured } from '../../src/exec/print.js';
import { runProcess } from '../../src/exec/run.js';
import {
  fakeTimers,
  fixture,
  isAlive,
  killQuietly,
  memorySinks,
  nodePlan,
  plan,
  tempDir,
  waitFor,
  waitUntilGone,
} from './helpers.js';

const onWindows = process.platform === 'win32';
/** A POSIX-only test; on Windows it shows as skipped, with the reason in its title. */
const posixOnly = (title: string, fn: () => Promise<void>) => {
  if (onWindows) it.skip(`${title} [skipped: POSIX only]`, fn);
  else it(title, fn);
};

describe('runProcess: capture mode', () => {
  it.each([0, 1, 42, 255])('passes exit code %i through', async (code) => {
    const result = await runProcess(nodePlan('exit.mjs', String(code)), { mode: 'capture' });
    expect(result).toMatchObject({ kind: 'exit', code, signal: null, interrupted: false });
  });

  it('captures stdout and stderr separately, as undecoded bytes', async () => {
    const result = await runProcess(nodePlan('binary.mjs'), { mode: 'capture' });
    if (result.kind !== 'exit') throw new Error(`unexpected ${result.kind}`);
    expect([...result.stdout]).toEqual([0xff, 0xfe, 0x00, 0x41, 0xc3]);
    expect([...result.stderr]).toEqual([0x80, 0x42]);
    expect(result.stdoutTruncated).toBe(false);
  });

  it('reports one argument per value, exactly', async () => {
    const values = [
      'a b',
      "it's",
      'say "hi"',
      '100%',
      '%PATH%',
      '$HOME',
      'a&b|c^d',
      '',
      'h\u00e9llo\u2603',
      'c:\\dir\\',
    ];
    const result = await runProcess(nodePlan('argdump.mjs', ...values), { mode: 'capture' });
    if (result.kind !== 'exit') throw new Error(`unexpected ${result.kind}`);
    expect(JSON.parse(result.stdout.toString('utf8'))).toEqual(values);
  });

  posixOnly('reports the signal that ended the command, and 128+n as its code', async () => {
    const result = await runProcess(nodePlan('sigterm.mjs'), { mode: 'capture' });
    expect(result).toMatchObject({ kind: 'exit', signal: 'SIGTERM', code: 143 });
  });

  it('adds env to the parent environment and never passes undefined through', async () => {
    const result = await runProcess(nodePlan('env.mjs', 'LIMITFUL_T4B', 'PATH'), {
      mode: 'capture',
      env: { LIMITFUL_T4B: 'secret-value', DROPPED: undefined },
    });
    if (result.kind !== 'exit') throw new Error(`unexpected ${result.kind}`);
    const seen = JSON.parse(result.stdout.toString('utf8')) as {
      env: Record<string, string | null>;
    };
    expect(seen.env.LIMITFUL_T4B).toBe('secret-value');
    expect(seen.env.PATH).not.toBeNull();
  });

  it('runs in the given working directory', async () => {
    const dir = tempDir();
    const result = await runProcess(nodePlan('env.mjs'), { mode: 'capture', cwd: dir });
    if (result.kind !== 'exit') throw new Error(`unexpected ${result.kind}`);
    const seen = JSON.parse(result.stdout.toString('utf8')) as { cwd: string };
    expect(path.resolve(seen.cwd).toLowerCase()).toBe(path.resolve(dir).toLowerCase());
  });

  it('gives the command an empty stdin, so a command that reads it does not hang', async () => {
    const result = await runProcess(nodePlan('echo-stdin.mjs'), { mode: 'capture' });
    if (result.kind !== 'exit') throw new Error(`unexpected ${result.kind}`);
    expect(result.stdout.length).toBe(0);
    expect(result.stderr.toString()).toContain('stdin-closed');
  });

  it('caps a huge output, keeps draining so the command finishes, and flags the truncation', async () => {
    const result = await runProcess(nodePlan('output.mjs', String(3 * 1024 * 1024), '1000'), {
      mode: 'capture',
      maxCaptureBytes: 1024,
    });
    if (result.kind !== 'exit') throw new Error(`unexpected ${result.kind}`);
    expect(result.code).toBe(0);
    expect(result.stdout.length).toBe(1024);
    expect(result.stdoutTruncated).toBe(true);
    expect(result.stderr.length).toBe(1000);
    expect(result.stderrTruncated).toBe(false);
    expect(result.captureLimitBytes).toBe(1024);
  });

  it('measures the duration with the injected clock', async () => {
    const fake = fakeTimers(7);
    const result = await runProcess(nodePlan('exit.mjs', '0'), {
      mode: 'capture',
      timers: fake.timers,
    });
    if (result.kind !== 'exit') throw new Error(`unexpected ${result.kind}`);
    expect(result.durationMs).toBe(7);
  });
});

describe('runProcess: could not start', () => {
  it('turns a plan failure into spawn_error with its code and message', async () => {
    const failed = plan({ kind: 'argv', command: 'definitely-not-a-command-limitful', args: [] });
    const result = await runProcess(failed, { mode: 'capture' });
    expect(result).toMatchObject({ kind: 'spawn_error', code: 127, interrupted: false });
    if (result.kind === 'spawn_error')
      expect(result.message).toContain('definitely-not-a-command-limitful');
  });

  it('reports a missing working directory as such, not as "command not found"', async () => {
    const missing = path.join(tempDir(), 'no-such-dir');
    const result = await runProcess(nodePlan('exit.mjs', '0'), { mode: 'capture', cwd: missing });
    expect(result).toMatchObject({ kind: 'spawn_error', code: 126 });
    if (result.kind === 'spawn_error') {
      expect(result.message).toMatch(/working directory/);
      expect(result.message).toContain(missing);
      expect(result.message).not.toMatch(/command not found/);
    }
  });

  it('reports a file that is not a program as not runnable (126), naming it', async () => {
    const file = path.join(tempDir(), onWindows ? 'bad.exe' : 'bad');
    writeFileSync(file, 'this is not a program', { mode: 0o755 });
    const result = await runProcess(plan({ kind: 'argv', command: file, args: [] }), {
      mode: 'capture',
    });
    expect(result).toMatchObject({ kind: 'spawn_error', code: 126 });
    if (result.kind === 'spawn_error') expect(result.message).toContain('bad');
  });

  it('never puts environment values into a message', async () => {
    const result = await runProcess(
      plan({ kind: 'argv', command: 'definitely-not-a-command-limitful', args: [] }),
      { mode: 'capture', env: { LIMITFUL_T4B_TOKEN: 'hunter2-secret' } },
    );
    expect(JSON.stringify(result)).not.toContain('hunter2-secret');
  });

  posixOnly('reports 126 for a file that is not executable', async () => {
    const dir = tempDir();
    const file = path.join(dir, 'not-executable');
    writeFileSync(file, '#!/bin/sh\necho hi\n', { mode: 0o644 });
    const result = await runProcess(plan({ kind: 'argv', command: file, args: [] }), {
      mode: 'capture',
    });
    expect(result).toMatchObject({ kind: 'spawn_error', code: 126 });
    if (result.kind === 'spawn_error') expect(result.message).toContain('not-executable');
  });
});

describe('runProcess: inherit mode', () => {
  it('passes a given stdin through to the command and its stdout and stderr to the sinks', async () => {
    const out = memorySinks();
    const result = await runProcess(nodePlan('echo-stdin.mjs'), {
      mode: 'inherit',
      stdin: Readable.from(['piped ', 'text']),
      sinks: out.sinks,
    });
    expect(result).toMatchObject({ kind: 'exit', code: 0 });
    expect(out.stdout()).toBe('piped text');
    expect(out.stderr()).toBe('stdin-closed\n');
  });

  it('buffers nothing', async () => {
    const out = memorySinks();
    const result = await runProcess(nodePlan('output.mjs', '2000', '0'), {
      mode: 'inherit',
      sinks: out.sinks,
      stdin: Readable.from([]),
    });
    if (result.kind !== 'exit') throw new Error(`unexpected ${result.kind}`);
    expect(result.stdout.length).toBe(0);
    expect(out.stdout().length).toBe(2000);
  });

  it('returns the last exit code unchanged', async () => {
    const out = memorySinks();
    const result = await runProcess(nodePlan('exit.mjs', '75'), {
      mode: 'inherit',
      sinks: out.sinks,
      stdin: Readable.from([]),
    });
    expect(result).toMatchObject({ kind: 'exit', code: 75 });
  });
});

describe('runProcess: prefix mode', () => {
  it('prints whole lines with [label], holds partial lines, flushes the last at exit', async () => {
    const out = memorySinks();
    const result = await runProcess(nodePlan('lines.mjs'), {
      mode: 'prefix',
      label: 'a.mov',
      sinks: out.sinks,
    });
    expect(result).toMatchObject({ kind: 'exit', code: 0 });
    expect(out.stdout()).toBe('[a.mov] hello\n[a.mov] world\n[a.mov] last-no-newline\n');
    expect(out.stderr()).toBe('[a.mov] oops\n');
  });
});

describe('runProcess: cancelling and timeouts', () => {
  it('does not start a command when the signal is already aborted', async () => {
    const marker = path.join(tempDir(), 'started.txt');
    const controller = new AbortController();
    controller.abort();
    const result = await runProcess(nodePlan('touch.mjs', marker), {
      mode: 'capture',
      signal: controller.signal,
    });
    expect(result).toMatchObject({ kind: 'cancelled', interrupted: true, durationMs: 0 });
    expect(existsSync(marker)).toBe(false);
  });

  async function runTreeFixture(
    options: Parameters<typeof runProcess>[1],
    end: () => void,
    pidFile: string,
  ) {
    const running = runProcess(nodePlan('grandchild.mjs', pidFile), options);
    const pids = await waitFor(() => {
      try {
        return JSON.parse(readFileSync(pidFile, 'utf8')) as { parent: number; child: number };
      } catch {
        return undefined;
      }
    }, 'the grandchild to start');
    expect(isAlive(pids.parent)).toBe(true);
    expect(isAlive(pids.child)).toBe(true);
    end();
    const result = await running;
    return { result, pids };
  }

  it('kills the whole process tree when aborted, and reports cancelled', async () => {
    const pidFile = path.join(tempDir(), 'pids.json');
    const controller = new AbortController();
    const { result, pids } = await runTreeFixture(
      { mode: 'capture', signal: controller.signal, killGraceMs: 500 },
      () => {
        controller.abort();
      },
      pidFile,
    );
    expect(result).toMatchObject({ kind: 'cancelled', interrupted: true });
    await waitUntilGone(pids.parent, 'the command');
    await waitUntilGone(pids.child, 'its child');
  });

  it('kills the whole process tree on timeout, and reports timeout', async () => {
    const pidFile = path.join(tempDir(), 'pids.json');
    const fake = fakeTimers();
    const { result, pids } = await runTreeFixture(
      { mode: 'capture', timeoutMs: 1234, timers: fake.timers },
      () => {
        fake.fire(1234);
      },
      pidFile,
    );
    expect(result).toMatchObject({ kind: 'timeout', interrupted: false });
    await waitUntilGone(pids.parent, 'the command');
    await waitUntilGone(pids.child, 'its child');
  });

  it('kills a tree in inherit mode too, and exposes interrupted', async () => {
    const pidFile = path.join(tempDir(), 'pids.json');
    const controller = new AbortController();
    const out = memorySinks();
    const { result, pids } = await runTreeFixture(
      {
        mode: 'inherit',
        signal: controller.signal,
        sinks: out.sinks,
        stdin: new Readable({ read() {} }),
      },
      () => {
        controller.abort();
      },
      pidFile,
    );
    expect(result).toMatchObject({ kind: 'cancelled', interrupted: true });
    await waitUntilGone(pids.parent, 'the command');
    await waitUntilGone(pids.child, 'its child');
  });

  it('does not arm a timeout when none is given, and disarms it when the command ends first', async () => {
    const fake = fakeTimers();
    await runProcess(nodePlan('exit.mjs', '0'), { mode: 'capture', timers: fake.timers });
    expect(fake.armed()).toEqual([]);
    const withTimeout = fakeTimers();
    const result = await runProcess(nodePlan('exit.mjs', '3'), {
      mode: 'capture',
      timeoutMs: 60_000,
      timers: withTimeout.timers,
    });
    expect(result).toMatchObject({ kind: 'exit', code: 3 });
    expect(withTimeout.armed()).toEqual([]);
  });

  it('does not wait forever for a leaked process that keeps the output pipes open', async () => {
    const pidFile = path.join(tempDir(), 'leak.pid');
    const fake = fakeTimers();
    const running = runProcess(nodePlan('leaky.mjs', pidFile), {
      mode: 'capture',
      drainMs: 777,
      timers: fake.timers,
    });
    try {
      await waitFor(() => fake.armed().includes(777) || undefined, 'the drain timer to arm');
      fake.fire(777);
      const result = await running;
      expect(result).toMatchObject({ kind: 'exit', code: 0 });
      if (result.kind === 'exit') expect(result.stdout.toString()).toContain('done');
    } finally {
      const pid = Number(readFileSync(pidFile, 'utf8'));
      killQuietly(pid);
      await waitUntilGone(pid, 'the leaked process');
    }
  });
});

describe('runProcess with printCaptured', () => {
  it('prints the output of jobs that ran at the same time as whole, unmixed blocks', async () => {
    const out = memorySinks();
    const jobs = ['one', 'two', 'three'].map(async (label) => {
      const result = await runProcess(nodePlan('lines.mjs'), { mode: 'capture' });
      if (result.kind !== 'exit') throw new Error(result.kind);
      await printCaptured(result, { label, attemptLabel: `attempt ${label}` }, out.sinks);
    });
    await Promise.all(jobs);
    const blocks = out.stdout().split('hello\nworld\nlast-no-newline').length - 1;
    expect(blocks).toBe(3);
    expect(out.stdout()).toBe('hello\nworld\nlast-no-newline'.repeat(3));
    expect(
      out
        .stderr()
        .split('\n')
        .filter((l) => l.includes('attempt')),
    ).toHaveLength(3);
  });
});

describe('fixtures', () => {
  it('exist', () => {
    expect(existsSync(fixture('argdump.mjs'))).toBe(true);
  });
});
