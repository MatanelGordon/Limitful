// The value the parser produces. Everything is plain data; nothing here reads the environment or
// the file system.

import type { RawConfigLayer, RetryFlags, ShellName } from '../config/index.js';

export const COMMANDS = ['each', 'batch', 'retry', 'config', 'status'] as const;
export type CommandName = (typeof COMMANDS)[number];

/** Every flag that was given, typed. A flag that was not given is absent. */
export interface ParsedFlags {
  readonly concurrency?: number;
  /** Normalized `<n>/s` or `<n>/m`. */
  readonly rate?: string;
  readonly retryId?: string;
  readonly syncId?: string;
  readonly attempts?: number;
  readonly delayMs?: number;
  readonly backoff?: 'fixed' | 'exponential';
  readonly maxDelayMs?: number;
  readonly retryOn?: readonly number[];
  readonly timeoutMs?: number;
  readonly keepGoing?: boolean;
  readonly stream?: boolean;
  readonly from?: string;
  readonly null?: boolean;
  /** Escapes (`\n`, `\t`, `\0`, `\\`) are already decoded. */
  readonly delimiter?: string;
  readonly words?: boolean;
  /** A separator text, or the word `words` for xargs quoting rules. */
  readonly sep?: string;
  readonly dryRun?: boolean;
  readonly shell?: ShellName;
  readonly watch?: readonly string[];
  /** Milliseconds, or `off`. */
  readonly window?: number | 'off';
  readonly max?: number;
}

export interface ParsedArgs {
  readonly command: CommandName;
  readonly flags: ParsedFlags;
  /** The flags as a config layer in `limitful.toml` layout, for `resolveConfig`. */
  readonly overrides: RawConfigLayer;
  /** `--attempts`, `--delay`, ... for `selectRetry`. */
  readonly retryFlags: RetryFlags;
  /** `--param name=value`; applied over every other parameter source. */
  readonly params: Readonly<Record<string, string>>;
  /** The tokens after `--`, up to `:::`. */
  readonly commandTokens: readonly string[];
  /** The tokens after `:::`; `undefined` when `:::` was not given (read stdin or `--from`). */
  readonly inputs: readonly string[] | undefined;
  readonly profile?: string;
}

export type ParseOutcome =
  | { readonly kind: 'run'; readonly parsed: ParsedArgs }
  | { readonly kind: 'help'; readonly command?: CommandName }
  | { readonly kind: 'version' }
  | { readonly kind: 'usage-error'; readonly message: string; readonly command?: CommandName };
