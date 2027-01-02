// Which retry settings apply to one run (README "limitful retry" and "[[retry]]"):
//   - `--retry-id` attaches an entry; flags override single keys of it, or build an anonymous one;
//   - the `retry` command, with no id, takes the only entry, or the built-in policy;
//   - attached to `each` or `batch`, an entry without `attempts` means 1.

import { ConfigError } from './errors.js';
import { EXPONENTIAL_NEEDS_DELAY } from './buildentities.js';
import type { ResolvedConfig, RetryPolicy } from './types.js';

export interface RetryFlags {
  readonly attempts?: number;
  readonly delayMs?: number;
  readonly backoff?: 'fixed' | 'exponential';
  readonly maxDelayMs?: number;
  readonly retryOn?: readonly number[];
}

export interface SelectRetryOptions {
  /** The entry to attach: `--retry-id`, or the `retry-id` of the controller or group. */
  readonly retryId?: string;
  readonly flags?: RetryFlags;
  /**
   * Attempts when no entry and no `--attempts` say otherwise: 1 for `each` and `batch`, 3 for
   * `retry`. Also the attempts of an attached entry that has none of its own.
   */
  readonly defaultAttempts: number;
  /** The `retry` command: with no id, use the only entry (several entries is an error). */
  readonly pickOnly?: boolean;
}

function fail(detail: string, key: string): never {
  throw new ConfigError(detail, { flag: true, key });
}

function knownList(entries: readonly RetryPolicy[]): string {
  const ids = entries.flatMap((entry) => (entry.id === undefined ? [] : [`"${entry.id}"`]));
  return ids.length === 0 ? 'no [[retry]] entry is defined' : `known: ${ids.join(', ')}`;
}

function chooseEntry(config: ResolvedConfig, options: SelectRetryOptions): RetryPolicy | undefined {
  const { retries } = config;
  if (options.retryId !== undefined) {
    const found = retries.find((entry) => entry.id === options.retryId);
    return (
      found ?? fail(`unknown retry id "${options.retryId}" (${knownList(retries)})`, '--retry-id')
    );
  }
  if (options.pickOnly !== true) return undefined;
  if (retries.length > 1) {
    return fail(
      `${String(retries.length)} [[retry]] entries are defined and none was chosen; pass --retry-id (${knownList(retries)})`,
      '--retry-id',
    );
  }
  return retries[0];
}

function check(policy: RetryPolicy): RetryPolicy {
  if (!Number.isInteger(policy.attempts) || policy.attempts < 1) {
    fail(`must be at least 1, got ${String(policy.attempts)}`, '--attempts');
  }
  if (policy.backoff === 'exponential' && policy.delayMs === undefined) {
    fail(EXPONENTIAL_NEEDS_DELAY, '--backoff');
  }
  if (
    policy.maxDelayMs !== undefined &&
    policy.delayMs !== undefined &&
    policy.maxDelayMs < policy.delayMs
  ) {
    fail('max-delay must not be shorter than the delay', '--max-delay');
  }
  if (policy.retryOn !== undefined) {
    if (policy.retryOn.length === 0) fail('must not be empty', '--retry-on');
    if (policy.retryOn.some((code) => code < 1))
      fail('exit codes must be 1 or above', '--retry-on');
  }
  return policy;
}

/**
 * The policy for one run, or `undefined` when the run does not retry at all (an `each` or `batch`
 * with no entry attached and no retry flag).
 */
export function selectRetry(
  config: ResolvedConfig,
  options: SelectRetryOptions,
): RetryPolicy | undefined {
  const entry = chooseEntry(config, options);
  const flags = options.flags ?? {};
  const hasFlags = Object.values(flags).some((value) => value !== undefined);
  if (entry === undefined && !hasFlags && options.defaultAttempts <= 1) return undefined;

  const base: RetryPolicy = entry ?? { attempts: options.defaultAttempts, backoff: 'fixed' };
  const ownAttempts = entry !== undefined && entry.attemptsImplicit !== true;
  const attempts =
    flags.attempts ??
    (ownAttempts || entry === undefined ? base.attempts : options.defaultAttempts);
  const delayMs = flags.delayMs ?? base.delayMs;
  const maxDelayMs = flags.maxDelayMs ?? base.maxDelayMs;
  const retryOn = flags.retryOn ?? base.retryOn;
  return check({
    ...(base.id !== undefined ? { id: base.id } : {}),
    attempts,
    ...(delayMs !== undefined ? { delayMs } : {}),
    backoff: flags.backoff ?? base.backoff,
    ...(maxDelayMs !== undefined ? { maxDelayMs } : {}),
    ...(retryOn !== undefined ? { retryOn } : {}),
  });
}
