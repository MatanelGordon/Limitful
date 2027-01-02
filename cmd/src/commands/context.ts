// What a command receives and the helpers every handler shares. Kept apart from `index.ts` (the
// registry) so handlers can import it without a cycle.

import type { CommandName, ParsedArgs } from '../args/types.js';
import {
  resolveConfig,
  type ConfigSources,
  type ConfigWarning,
  type ResolvedConfig,
} from '../config/index.js';

export type { CommandName } from '../args/types.js';

/** Where text goes. `process.stdout` and a test buffer both fit. */
export interface Output {
  write(text: string): unknown;
}

/** Everything a run needs from the outside world; tests replace all of it. */
export interface CliIo {
  readonly stdout: Output;
  readonly stderr: Output;
  readonly stdin: NodeJS.ReadableStream;
  readonly env: Readonly<Record<string, string | undefined>>;
  readonly cwd: string;
  /** Milliseconds; only differences are meaningful. */
  readonly now: () => number;
  /** Aborted on SIGINT and SIGTERM (the bin wrapper wires it up). */
  readonly signal: AbortSignal;
}

/** What `main` hands to a handler, before configuration has been read. */
export interface CommandInput {
  readonly parsed: ParsedArgs;
  readonly io: CliIo;
  readonly env: CliIo['env'];
  readonly cwd: string;
  readonly signal: AbortSignal;
  readonly now: () => number;
}

/** A handler's view once it has called `loadConfigFor`. */
export interface CommandContext extends CommandInput {
  readonly config: ResolvedConfig;
  readonly sources: ConfigSources;
  readonly warnings: readonly ConfigWarning[];
}

export type CommandHandler = (input: CommandInput) => Promise<number>;
export type CommandRegistry = Readonly<Record<CommandName, CommandHandler>>;

export const EXIT = { ok: 0, failed: 1, usage: 2, interrupted: 130, retryTool: 125 } as const;

/**
 * The exit code for a usage or configuration error: 2, except for `retry`, which is a transparent
 * wrapper and must not return a code a wrapped command could also return (README "Exit codes").
 */
export function toolErrorExitCode(command: CommandName | undefined): number {
  return command === 'retry' ? EXIT.retryTool : EXIT.usage;
}

/**
 * Read `limitful.toml`, the profile and the environment, and put the command-line flags on top.
 * Warnings are printed once, to stderr. A configuration problem throws a `ConfigError`.
 */
export function loadConfigFor(parsed: ParsedArgs, input: CommandInput): CommandContext {
  const resolution = resolveConfig({
    cwd: input.cwd,
    env: input.env,
    overrides: parsed.overrides,
    ...(parsed.profile !== undefined ? { profile: parsed.profile } : {}),
  });
  for (const warning of resolution.warnings) {
    input.io.stderr.write(`limitful: warning: ${warning.message}\n`);
  }
  return {
    ...input,
    config: resolution.config,
    sources: resolution.sources,
    warnings: resolution.warnings,
  };
}
