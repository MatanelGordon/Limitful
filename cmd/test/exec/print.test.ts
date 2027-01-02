import { describe, expect, it } from 'vitest';
import { printCaptured } from '../../src/exec/print.js';
import type { Captured, OutputSinks } from '../../src/exec/types.js';

function captured(stdout: string, stderr = '', extra: Partial<Captured> = {}): Captured {
  return {
    stdout: Buffer.from(stdout),
    stderr: Buffer.from(stderr),
    stdoutTruncated: false,
    stderrTruncated: false,
    captureLimitBytes: 64 * 1024 * 1024,
    durationMs: 1,
    ...extra,
  };
}

/** Sinks that complete each write on a later turn, so interleaving would show. */
function slowSinks() {
  const log: string[] = [];
  const make = (tag: string) => ({
    write(chunk: string | Uint8Array, callback?: (error?: Error | null) => void) {
      log.push(`${tag}:${Buffer.from(chunk).toString()}`);
      setImmediate(() => callback?.(null));
      return true;
    },
  });
  const sinks: OutputSinks = { stdout: make('out'), stderr: make('err') };
  return { sinks, log };
}

describe('printCaptured', () => {
  it('writes stdout then stderr, whole', async () => {
    const { sinks, log } = slowSinks();
    await printCaptured(captured('O1\nO2\n', 'E1\n'), {}, sinks);
    expect(log).toEqual(['out:O1\nO2\n', 'err:E1\n']);
  });

  it('writes nothing for a command with no output', async () => {
    const { sinks, log } = slowSinks();
    await printCaptured(captured(''), {}, sinks);
    expect(log).toEqual([]);
  });

  it('prints an attempt header on stderr before the output of a failed attempt', async () => {
    const { sinks, log } = slowSinks();
    await printCaptured(
      captured('o\n', 'e\n'),
      { label: 'a.mov', attemptLabel: 'attempt 2/3' },
      sinks,
    );
    expect(log).toEqual(['err:[a.mov] attempt 2/3\n', 'out:o\n', 'err:e\n']);
  });

  it('prints the attempt label alone when there is no label', async () => {
    const { sinks, log } = slowSinks();
    await printCaptured(captured('o\n'), { attemptLabel: 'attempt 1/2' }, sinks);
    expect(log).toEqual(['err:attempt 1/2\n', 'out:o\n']);
  });

  it('does not interleave concurrent prints, whatever order the writes complete in', async () => {
    const { sinks, log } = slowSinks();
    await Promise.all([
      printCaptured(captured('A-out\n', 'A-err\n'), { attemptLabel: 'A' }, sinks),
      printCaptured(captured('B-out\n', 'B-err\n'), { attemptLabel: 'B' }, sinks),
      printCaptured(captured('C-out\n'), {}, sinks),
    ]);
    expect(log).toEqual([
      'err:A\n',
      'out:A-out\n',
      'err:A-err\n',
      'err:B\n',
      'out:B-out\n',
      'err:B-err\n',
      'out:C-out\n',
    ]);
  });

  it('marks truncated output with a visible line, on its own line', async () => {
    const { sinks, log } = slowSinks();
    await printCaptured(
      captured('no newline', '', { stdoutTruncated: true, captureLimitBytes: 10 }),
      {},
      sinks,
    );
    expect(log).toEqual([
      'out:no newline',
      'out:\nlimitful: output truncated after 10 bytes (capture limit)\n',
    ]);
  });

  it('keeps printing after a sink error and rejects that one call only', async () => {
    const written: string[] = [];
    let failNext = true;
    const flaky: OutputSinks = {
      stdout: {
        write(chunk, cb) {
          if (failNext) {
            failNext = false;
            cb?.(new Error('closed'));
          } else {
            written.push(Buffer.from(chunk).toString());
            cb?.(null);
          }
          return true;
        },
      },
      stderr: { write: (_c, cb) => (cb?.(null), true) },
    };
    const first = printCaptured(captured('x'), {}, flaky);
    const second = printCaptured(captured('y'), {}, flaky);
    await expect(first).rejects.toThrow('closed');
    await second;
    expect(written).toEqual(['y']);
  });
});
