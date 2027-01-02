// runProcess: start a plan, stream or capture its output, and end it on timeout or abort.
//
// One result per call; it never rejects for a command that fails, only for a bug in the host.
// The lifecycle is a small state machine: running -> (exit | timeout | cancelled). The first
// cause wins: an abort after the command already ended is ignored, and a timeout that fires
// after an abort does not change the verdict.

import { spawn, type ChildProcess, type SpawnOptions } from 'node:child_process';
import { statSync } from 'node:fs';
import { constants as osConstants } from 'node:os';
import type { Readable } from 'node:stream';
import { createCapture, DEFAULT_MAX_CAPTURE_BYTES, type Capture } from './capture.js';
import { mergeEnv } from './env.js';
import { killTree } from './kill.js';
import { uncProblem } from './plan.js';
import { createLineSplitter } from './lines.js';
import type {
  OutputSinks,
  ProcessPlan,
  ProcessResult,
  RunOptions,
  SpawnPlan,
  Timers,
} from './types.js';

const DEFAULT_KILL_GRACE_MS = 2000;
const DEFAULT_DRAIN_MS = 1000;

const realTimers: Timers = {
  now: () => performance.now(),
  after(ms, fn) {
    const handle = setTimeout(fn, ms);
    return () => {
      clearTimeout(handle);
    };
  },
};

function emptyCapture(limit: number, durationMs: number) {
  return {
    stdout: Buffer.alloc(0),
    stderr: Buffer.alloc(0),
    stdoutTruncated: false,
    stderrTruncated: false,
    captureLimitBytes: limit,
    durationMs,
  };
}

function exitCodeOf(code: number | null, signal: NodeJS.Signals | null): number {
  if (code !== null) return code;
  return signal === null ? 1 : 128 + osConstants.signals[signal];
}

const REAL_SINKS: OutputSinks = { stdout: process.stdout, stderr: process.stderr };

function spawnErrorResult(error: NodeJS.ErrnoException, plan: SpawnPlan): ProcessResult {
  const name = plan.display;
  const code = error.code;
  if (code === 'ENOENT') {
    return {
      kind: 'spawn_error',
      code: 127,
      message: `cannot run "${name}": command not found`,
      interrupted: false,
    };
  }
  // UNKNOWN is what Windows reports for a file that is not a valid program.
  if (
    code === 'EACCES' ||
    code === 'EPERM' ||
    code === 'EISDIR' ||
    code === 'ENOEXEC' ||
    code === 'EFTYPE' ||
    code === 'UNKNOWN'
  ) {
    return {
      kind: 'spawn_error',
      code: 126,
      message: `cannot run "${name}": not executable (${code})`,
      interrupted: false,
    };
  }
  return {
    kind: 'spawn_error',
    code: 1,
    message: `cannot run "${name}": ${error.message}`,
    interrupted: false,
  };
}

function isDirectory(candidate: string): boolean {
  try {
    return statSync(candidate).isDirectory();
  } catch {
    return false;
  }
}

type Outcome = 'exit' | 'timeout' | 'cancelled';

export function runProcess(plan: ProcessPlan, options: RunOptions): Promise<ProcessResult> {
  const timers = options.timers ?? realTimers;
  const limit = options.maxCaptureBytes ?? DEFAULT_MAX_CAPTURE_BYTES;

  if (plan.kind === 'error') {
    return Promise.resolve({
      kind: 'spawn_error',
      code: plan.code,
      message: plan.message,
      interrupted: false,
    });
  }
  if (options.signal?.aborted === true) {
    return Promise.resolve({
      kind: 'cancelled',
      interrupted: true,
      code: 130,
      signal: null,
      ...emptyCapture(limit, 0),
    });
  }
  const cwd = options.cwd ?? plan.cwd;
  const unc = plan.usesCmd && plan.platform === 'win32' ? uncProblem(cwd, plan.display) : undefined;
  if (unc !== undefined) {
    return Promise.resolve({ kind: 'spawn_error', code: 126, message: unc, interrupted: false });
  }
  if (!isDirectory(cwd)) {
    return Promise.resolve({
      kind: 'spawn_error',
      code: 126,
      message: `cannot run "${plan.display}": the working directory "${cwd}" does not exist or is not a directory`,
      interrupted: false,
    });
  }
  return new Promise((resolve, reject) => {
    const mode = options.mode;
    const inheritStdin = mode === 'inherit' && options.stdin === undefined;
    const sinks: OutputSinks = {
      stdout: options.sinks?.stdout ?? REAL_SINKS.stdout,
      stderr: options.sinks?.stderr ?? REAL_SINKS.stderr,
    };
    const inheritOut = mode === 'inherit' && options.sinks?.stdout === undefined;
    const inheritErr = mode === 'inherit' && options.sinks?.stderr === undefined;
    // A command in its own process group cannot read the terminal, so when a terminal is
    // wired straight through, the command stays in ours and the terminal delivers Ctrl+C.
    const groupLeader = plan.platform !== 'win32' && !(inheritStdin && plan.stdinIsTTY);

    const spawnOptions: SpawnOptions = {
      cwd,
      env: mergeEnv(plan.env, options.env, plan.platform),
      stdio: [
        inheritStdin ? 'inherit' : mode === 'inherit' ? 'pipe' : 'ignore',
        inheritOut ? 'inherit' : 'pipe',
        inheritErr ? 'inherit' : 'pipe',
      ],
      shell: false,
      detached: groupLeader,
      windowsHide: true,
      windowsVerbatimArguments: plan.windowsVerbatimArguments,
    };

    let child: ChildProcess;
    try {
      child = spawn(plan.file, [...plan.args], spawnOptions);
    } catch (error) {
      resolve(spawnErrorResult(error as NodeJS.ErrnoException, plan));
      return;
    }

    const startedAt = timers.now();
    const captures: { stdout: Capture; stderr: Capture } = {
      stdout: createCapture(limit),
      stderr: createCapture(limit),
    };
    let outcome: Outcome = 'exit';
    let exited = false;
    let spawned = false;
    let settled = false;
    const cleanups: (() => void)[] = [];

    const settle = (result: ProcessResult): void => {
      if (settled) return;
      settled = true;
      for (const cleanup of cleanups.splice(0)) cleanup();
      resolve(result);
    };

    // Output handling per mode.
    const flushers: (() => void)[] = [];
    const attach = (stream: Readable | null, which: 'stdout' | 'stderr'): void => {
      if (stream === null) return;
      if (mode === 'capture') {
        stream.on('data', (chunk: Buffer) => {
          captures[which].push(chunk);
        });
      } else if (mode === 'prefix') {
        const prefix = options.label === undefined ? '' : `[${options.label}] `;
        const splitter = createLineSplitter((line) => sinks[which].write(`${prefix}${line}\n`));
        stream.on('data', (chunk: Buffer) => {
          splitter.push(chunk);
        });
        flushers.push(() => {
          splitter.flush();
        });
      } else {
        stream.on('data', (chunk: Buffer) => {
          sinks[which].write(chunk);
        });
      }
    };
    attach(child.stdout, 'stdout');
    attach(child.stderr, 'stderr');

    if (child.stdin !== null && options.stdin !== undefined) {
      const stdinStream = child.stdin;
      stdinStream.on('error', (error: NodeJS.ErrnoException) => {
        // The command closed its stdin early: normal, not an error.
        if (error.code !== 'EPIPE' && error.code !== 'ERR_STREAM_DESTROYED') reject(error);
      });
      options.stdin.pipe(stdinStream);
      cleanups.push(() => {
        options.stdin?.unpipe(stdinStream);
      });
    }

    const finish = (
      code: number | null,
      signal: NodeJS.Signals | null,
      durationMs: number,
    ): void => {
      for (const flush of flushers) flush();
      const out = captures.stdout.result();
      const err = captures.stderr.result();
      const base = {
        code: exitCodeOf(code, signal),
        signal,
        stdout: out.data,
        stderr: err.data,
        stdoutTruncated: out.truncated,
        stderrTruncated: err.truncated,
        captureLimitBytes: limit,
        durationMs,
      };
      if (outcome === 'cancelled') settle({ kind: 'cancelled', interrupted: true, ...base });
      else if (outcome === 'timeout') settle({ kind: 'timeout', interrupted: false, ...base });
      else settle({ kind: 'exit', interrupted: false, ...base });
    };

    const endTree = (why: Outcome): void => {
      if (exited || outcome !== 'exit') return;
      outcome = why;
      killTree({
        child,
        platform: plan.platform,
        groupLeader,
        graceMs: options.killGraceMs ?? DEFAULT_KILL_GRACE_MS,
        timers,
        hasExited: () => exited,
      });
    };

    if (options.timeoutMs !== undefined) {
      const timeoutMs = options.timeoutMs;
      cleanups.push(
        timers.after(timeoutMs, () => {
          endTree('timeout');
        }),
      );
    }
    if (options.signal !== undefined) {
      const signal = options.signal;
      const onAbort = (): void => {
        endTree('cancelled');
      };
      signal.addEventListener('abort', onAbort, { once: true });
      cleanups.push(() => {
        signal.removeEventListener('abort', onAbort);
      });
    }

    child.on('spawn', () => {
      spawned = true;
    });
    child.on('error', (error: NodeJS.ErrnoException) => {
      if (!spawned && !exited) {
        settle(spawnErrorResult(error, plan));
      } else {
        reject(error);
      }
    });

    let exitInfo:
      { code: number | null; signal: NodeJS.Signals | null; durationMs: number } | undefined;
    child.on('exit', (code, signal) => {
      exited = true;
      exitInfo = { code, signal, durationMs: timers.now() - startedAt };
      // Normally `close` follows at once. A process left behind may hold the pipes open
      // forever; after the drain period they are abandoned so the caller is not stuck.
      cleanups.push(
        timers.after(options.drainMs ?? DEFAULT_DRAIN_MS, () => {
          child.stdout?.destroy();
          child.stderr?.destroy();
          finish(exitInfo?.code ?? null, exitInfo?.signal ?? null, exitInfo?.durationMs ?? 0);
        }),
      );
    });
    child.on('close', (code, signal) => {
      finish(
        exitInfo?.code ?? code,
        exitInfo?.signal ?? signal,
        exitInfo?.durationMs ?? timers.now() - startedAt,
      );
    });
  });
}
