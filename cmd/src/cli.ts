#!/usr/bin/env node
// The `limitful` entry point. `main` parses the command line and dispatches to a command handler;
// it takes every outside resource through `CliIo`, so tests run it without touching the process.
// `runBin` is the thin wrapper that wires it to the real process: signals, stdout and the exit code.

import { readFileSync, realpathSync } from 'node:fs';
import { resolve } from 'node:path';
import { fileURLToPath } from 'node:url';
import { renderHelp } from './args/help.js';
import { parseArgs } from './args/parse.js';
import type { CommandName } from './args/types.js';
import { ConfigError } from './config/index.js';
import {
  COMMAND_HANDLERS,
  toolErrorExitCode,
  type CliIo,
  type CommandRegistry,
} from './commands/index.js';

function readVersion(): string {
  const file = new URL('../package.json', import.meta.url);
  return (JSON.parse(readFileSync(file, 'utf8')) as { version: string }).version;
}

function describe(error: unknown): string {
  return error instanceof Error ? error.message : String(error);
}

function hint(command: CommandName | undefined): string {
  return `Run \`limitful ${command === undefined ? '' : `${command} `}--help\` for usage.\n`;
}

/** Run one command line and return the exit code. Never calls `process.exit`. */
export async function main(
  argv: readonly string[],
  io: CliIo,
  handlers: CommandRegistry = COMMAND_HANDLERS,
): Promise<number> {
  const outcome = parseArgs(argv);
  switch (outcome.kind) {
    case 'help':
      io.stdout.write(renderHelp(outcome.command));
      return 0;
    case 'version':
      io.stdout.write(`${readVersion()}\n`);
      return 0;
    case 'usage-error':
      io.stderr.write(`limitful: ${outcome.message}\n${hint(outcome.command)}`);
      return toolErrorExitCode(outcome.command);
    case 'run': {
      const { parsed } = outcome;
      try {
        return await handlers[parsed.command]({
          parsed,
          io,
          env: io.env,
          cwd: io.cwd,
          signal: io.signal,
          now: io.now,
        });
      } catch (error) {
        const prefix = error instanceof ConfigError ? 'limitful: ' : 'limitful: unexpected error: ';
        io.stderr.write(`${prefix}${describe(error)}\n`);
        return toolErrorExitCode(parsed.command);
      }
    }
  }
}

/** Ignore EPIPE on an output stream (`limitful config | head`); any other error still surfaces. */
export function guardStdout(stream: NodeJS.WritableStream): void {
  stream.on('error', (error: NodeJS.ErrnoException) => {
    if (error.code !== 'EPIPE') throw error;
  });
}

/** The parts of `process` the wrapper uses, so a test can pass a fake. */
export interface BinProcess {
  readonly argv: readonly string[];
  readonly env: CliIo['env'];
  readonly stdout: NodeJS.WritableStream;
  readonly stderr: NodeJS.WritableStream;
  readonly stdin: NodeJS.ReadableStream;
  cwd(): string;
  once(signal: 'SIGINT' | 'SIGTERM', listener: () => void): unknown;
  removeListener(signal: 'SIGINT' | 'SIGTERM', listener: () => void): unknown;
  exitCode: number | string | null | undefined;
}

/**
 * Run `main` against the real process. SIGINT and SIGTERM abort the signal once; the listeners are
 * `once`, so a second Ctrl+C gets the default behavior and ends a stuck process. The exit code is
 * set on `process.exitCode`, never with `process.exit`, so pending output is still written.
 */
export async function runBin(
  proc: BinProcess,
  handlers: CommandRegistry = COMMAND_HANDLERS,
): Promise<void> {
  guardStdout(proc.stdout);
  guardStdout(proc.stderr);
  const controller = new AbortController();
  const onSignal = (): void => {
    controller.abort();
  };
  proc.once('SIGINT', onSignal);
  proc.once('SIGTERM', onSignal);
  try {
    proc.exitCode = await main(
      proc.argv.slice(2),
      {
        stdout: proc.stdout,
        stderr: proc.stderr,
        stdin: proc.stdin,
        env: proc.env,
        cwd: proc.cwd(),
        now: Date.now,
        signal: controller.signal,
      },
      handlers,
    );
  } finally {
    proc.removeListener('SIGINT', onSignal);
    proc.removeListener('SIGTERM', onSignal);
  }
}

/** True when this file is the program being run (and not imported by a test). */
function isEntryPoint(): boolean {
  const entry = process.argv[1];
  if (entry === undefined) return false;
  const self = realpathSync(fileURLToPath(import.meta.url));
  try {
    return realpathSync(entry) === self;
  } catch {
    // `node dist/cli` (no extension): the entry cannot be resolved as given, so compare without `.js`.
    return self.replace(/\.js$/, '') === resolve(entry);
  }
}

if (isEntryPoint()) {
  await runBin(process);
}
