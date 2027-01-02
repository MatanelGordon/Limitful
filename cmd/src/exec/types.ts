// Shared types of the process host. No dependency on the config or engine code except ShellName.

import type { Readable } from 'node:stream';
import type { ShellName } from '../config/types.js';
import type { Env } from './env.js';

/** A shell the host can start: `ShellName` without "no shell" and "choose for me". */
export type ConcreteShell = Exclude<ShellName, 'none' | 'auto'>;

/** What to run. The two kinds never mix: a shell gets one string, a program gets an array. */
export type ProcessSpec =
  | { readonly kind: 'argv'; readonly command: string; readonly args: readonly string[] }
  | {
      readonly kind: 'shell';
      readonly shell: Exclude<ShellName, 'none'>;
      /** The whole command. Insert values with `escapeForShell` first. */
      readonly commandLine: string;
    };

export interface PlanContext {
  readonly platform: NodeJS.Platform;
  /** The environment the command will see (use `mergeEnv`): command lookup reads its PATH. */
  readonly env: Env;
  readonly cwd: string;
  /** Existing-file probe; defaults to the real file system. */
  readonly isFile?: (candidate: string) => boolean;
  /** Explicit shell binaries, for tests and unusual installs; otherwise found by name. */
  readonly shellPaths?: Partial<Record<ConcreteShell, string>>;
  /** Whether the host's stdin is a terminal; defaults to `process.stdin.isTTY`. */
  readonly stdinIsTTY?: boolean;
}

/** A ready-to-spawn plan. Never contains a shell string unless the caller asked for a shell. */
export interface SpawnPlan {
  readonly kind: 'spawn';
  readonly file: string;
  readonly args: readonly string[];
  /** True when `args` are already a finished Windows command line (cmd.exe targets). */
  readonly windowsVerbatimArguments: boolean;
  readonly platform: NodeJS.Platform;
  readonly cwd: string;
  readonly env: Readonly<Record<string, string>>;
  readonly stdinIsTTY: boolean;
  /** The command runs under cmd.exe (a `.cmd`/`.bat` target or the cmd shell). */
  readonly usesCmd: boolean;
  /** For messages only: the program's name as the user wrote it. Never contains env values. */
  readonly display: string;
}

/** The command cannot be started; `code` follows the shells (127 not found, 126 not runnable). */
export interface PlanFailure {
  readonly kind: 'error';
  readonly code: 126 | 127;
  readonly message: string;
}

export type ProcessPlan = SpawnPlan | PlanFailure;

/** Where text goes. `process.stdout` fits; a custom sink must call `callback` when written. */
export interface Sink {
  write(chunk: string | Uint8Array, callback?: (error?: Error | null) => void): unknown;
}

export interface OutputSinks {
  readonly stdout: Sink;
  readonly stderr: Sink;
}

export type OutputMode = 'capture' | 'inherit' | 'prefix';

export interface Timers {
  /** Run `fn` after `ms`; the returned function cancels it. */
  readonly after: (ms: number, fn: () => void) => () => void;
  /** Monotonic milliseconds. */
  readonly now: () => number;
}

export interface RunOptions {
  readonly mode: OutputMode;
  /** Kill the process tree after this long; the result is `timeout`. */
  readonly timeoutMs?: number;
  /** Aborting kills the process tree; the result is `cancelled`. */
  readonly signal?: AbortSignal;
  /** Added to the parent environment of the plan. */
  readonly env?: Env;
  readonly cwd?: string;
  /** `prefix` mode: the label of every line, printed as `[label] `. */
  readonly label?: string;
  /**
   * Where live output goes. `prefix` writes here (default: the real stdout and stderr).
   * `inherit` pipes the stream through it instead of inheriting the real one.
   */
  readonly sinks?: Partial<OutputSinks>;
  /** `inherit` mode: a stream to feed the command's stdin instead of the real stdin. */
  readonly stdin?: Readable;
  /** Wait between the terminate request and the forced kill (POSIX). Default 2000. */
  readonly killGraceMs?: number;
  /** `capture` mode: keep at most this many bytes per stream. Default 64 MiB. */
  readonly maxCaptureBytes?: number;
  /** Time after the command exits before open pipes are abandoned. Default 1000. */
  readonly drainMs?: number;
  readonly timers?: Timers;
}

export interface Captured {
  readonly stdout: Buffer;
  readonly stderr: Buffer;
  /** Output beyond `maxCaptureBytes` was discarded. */
  readonly stdoutTruncated: boolean;
  readonly stderrTruncated: boolean;
  /** The per-stream cap that was in force (bytes), for the truncation marker. */
  readonly captureLimitBytes: number;
  readonly durationMs: number;
}

interface Finished extends Captured {
  /** The command's exit code; `128 + n` when a signal ended it (as shells report it). */
  readonly code: number;
  readonly signal: NodeJS.Signals | null;
}

export type ProcessResult =
  | (Finished & { readonly kind: 'exit'; readonly interrupted: false })
  | (Finished & { readonly kind: 'timeout'; readonly interrupted: false })
  /** Aborted by the caller (Ctrl+C). Callers return 130 and never retry. */
  | (Finished & { readonly kind: 'cancelled'; readonly interrupted: true })
  | {
      readonly kind: 'spawn_error';
      /** 127 not found, 126 not executable, or 1 for anything else. */
      readonly code: number;
      readonly message: string;
      readonly interrupted: false;
    };
