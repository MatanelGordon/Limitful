// The resolved configuration: what every command receives after the TOML files, the profile,
// the environment and the command-line flags have been merged (see README "Precedence").
// Everything is a plain value; durations are milliseconds.

export type ShellName = 'none' | 'auto' | 'bash' | 'sh' | 'pwsh' | 'powershell' | 'cmd';

export interface RetryPolicy {
  /** Absent for the anonymous policy built from `--attempts` and friends. */
  readonly id?: string;
  /** Total runs, first run included. */
  readonly attempts: number;
  /** True when the entry did not set `attempts`, so `attempts` is only the built-in `1`. */
  readonly attemptsImplicit?: boolean;
  readonly delayMs?: number;
  readonly backoff: 'fixed' | 'exponential';
  readonly maxDelayMs?: number;
  /** Exit codes worth retrying; absent means any non-zero exit (and timeouts). */
  readonly retryOn?: readonly number[];
}

export interface SyncConfig {
  readonly id: string;
  readonly backend: 'redis';
  /** Contains a secret: never printed by `config` or `status`. */
  readonly url: string;
  readonly key: string;
  readonly mode: 'accurate' | 'loose';
}

export interface RateLimit {
  readonly count: number;
  readonly unit: 's' | 'm';
}

export interface GroupConfig {
  readonly name: string;
  /** Globs tested against the raw input text. Empty only for the default group. */
  readonly match: readonly string[];
  readonly concurrency: number;
  readonly retryId?: string;
  readonly params: Readonly<Record<string, string>>;
  readonly args: readonly string[];
}

export interface RateControllerConfig {
  readonly concurrency: number;
  readonly rate?: RateLimit;
  readonly command?: readonly string[];
  readonly keepGoing: boolean;
  readonly stream: boolean;
  readonly retryId?: string;
  readonly syncId?: string;
  readonly defaultGroup?: string;
  readonly groups: readonly GroupConfig[];
}

export interface AsyncAccumulatorConfig {
  readonly watch: readonly string[];
  /** `'off'` means only `max` and end of input start a batch. */
  readonly windowMs: number | 'off';
  readonly max: number;
  readonly command?: readonly string[];
  readonly retryId?: string;
  readonly syncId?: string;
}

export interface ResolvedConfig {
  readonly profile?: string;
  readonly timeoutMs?: number;
  readonly shell: ShellName;
  /** Variables added to every spawned process (after `${...}` injection and env-file). */
  readonly env: Readonly<Record<string, string>>;
  /** Named values for `{param}` placeholders, already merged in precedence order. */
  readonly params: Readonly<Record<string, string>>;
  /**
   * The `LIMITFUL_PARAM_<NAME>` values that are already part of `params`. They rank above a
   * group's `params`, so `paramsForGroup` re-applies them after the group's values.
   */
  readonly envParams?: Readonly<Record<string, string>>;
  /** Absolute paths of the `env-file`s that were loaded, in order. */
  readonly envFiles?: readonly string[];
  readonly machine: string;
  readonly rateController: RateControllerConfig;
  readonly asyncAccumulator: AsyncAccumulatorConfig;
  readonly retries: readonly RetryPolicy[];
  readonly syncs: readonly SyncConfig[];
}

/** Where a resolved value came from. */
export type ValueSource =
  | { readonly kind: 'file'; readonly file: string; readonly line?: number }
  | { readonly kind: 'env'; readonly variable: string }
  | { readonly kind: 'env-file'; readonly file: string; readonly line?: number }
  | { readonly kind: 'flag' }
  | { readonly kind: 'default' };

export interface SourceInfo {
  readonly source: ValueSource;
  /** The text as written when it contained `${...}`, so `config` never prints the resolved value. */
  readonly reference?: string;
}

/** Dotted key path (`rate-controller.concurrency`, `retry.patient.attempts`) to its source. */
export type ConfigSources = Readonly<Record<string, SourceInfo>>;
