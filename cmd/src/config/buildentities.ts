// `[[retry]]`, `[[sync]]` and `[rate-controller.groups.*]`: the parts of the file that are lists of
// named things.

import { type Entry } from './entries.js';
import { makeWarning } from './errors.js';
import {
  type BuildContext,
  type EntityRef,
  entityRefs,
  readOptional,
  readWithDefault,
  recordEntry,
} from './buildcontext.js';
import { EXISTS, RESERVED_PARAM_NAMES } from './schema.js';
import type { GroupConfig, RetryPolicy, SyncConfig } from './types.js';
import {
  asDuration,
  asEnum,
  asExitCodes,
  asInt,
  asNonEmptyString,
  asString,
  asStrings,
  entryWhere,
  fail,
} from './values.js';

export const EXPONENTIAL_NEEDS_DELAY =
  'backoff "exponential" needs a `delay` to start from (for example delay = "1s")';

function marker(ctx: BuildContext, path: readonly string[]): Entry {
  return ctx.index.get([...path, EXISTS]) as Entry;
}

export function buildRetries(ctx: BuildContext): RetryPolicy[] {
  return entityRefs(ctx, ['retry']).map((ref) => buildRetry(ctx, ref));
}

function buildRetry(ctx: BuildContext, ref: EntityRef): RetryPolicy {
  const base = ['retry', ref.segment];
  const key = (name: string): string => `retry.${ref.display}.${name}`;
  const attemptsEntry = ctx.index.get([...base, 'attempts']);
  const attempts = readWithDefault(
    ctx,
    [...base, 'attempts'],
    key('attempts'),
    (entry, k) => asInt(entry, k, 1),
    1,
  );
  const delayMs = readOptional(ctx, [...base, 'delay'], key('delay'), (e, k) => asDuration(e, k));
  const backoffEntry = ctx.index.get([...base, 'backoff']);
  const backoff = readWithDefault(
    ctx,
    [...base, 'backoff'],
    key('backoff'),
    (e, k) => asEnum(e, k, ['fixed', 'exponential'] as const),
    'fixed' as const,
  );
  if (backoff === 'exponential' && delayMs === undefined) {
    fail(backoffEntry ?? marker(ctx, base), key('backoff'), EXPONENTIAL_NEEDS_DELAY);
  }
  const maxDelayMs = readOptional(ctx, [...base, 'max-delay'], key('max-delay'), (e, k) =>
    asDuration(e, k, 1),
  );
  const maxDelayEntry = ctx.index.get([...base, 'max-delay']);
  if (maxDelayMs !== undefined && delayMs !== undefined && maxDelayMs < delayMs) {
    fail(
      maxDelayEntry as Entry,
      key('max-delay'),
      'must not be shorter than `delay` (it is the upper bound of the growing delay)',
    );
  }
  if (maxDelayMs !== undefined && backoff === 'fixed' && maxDelayEntry !== undefined) {
    ctx.warnings.push(
      makeWarning(
        'has no effect with backoff "fixed" (the delay never grows); set backoff = "exponential" or remove it',
        entryWhere(maxDelayEntry, key('max-delay')),
      ),
    );
  }
  const retryOn = readOptional(ctx, [...base, 'retry-on'], key('retry-on'), asExitCodes);
  return {
    ...(ref.id !== undefined ? { id: ref.id } : {}),
    attempts,
    ...(attemptsEntry === undefined ? { attemptsImplicit: true } : {}),
    ...(delayMs !== undefined ? { delayMs } : {}),
    backoff,
    ...(maxDelayMs !== undefined ? { maxDelayMs } : {}),
    ...(retryOn !== undefined ? { retryOn } : {}),
  };
}

export function buildSyncs(ctx: BuildContext): SyncConfig[] {
  return entityRefs(ctx, ['sync']).map((ref) => buildSync(ctx, ref));
}

function buildSync(ctx: BuildContext, ref: EntityRef): SyncConfig {
  const base = ['sync', ref.segment];
  const key = (name: string): string => `sync.${ref.display}.${name}`;
  const exists = marker(ctx, base);
  if (ref.id === undefined) {
    return fail(
      exists,
      `sync.${ref.display}`,
      'every [[sync]] needs an `id`: rate-controller and async-accumulator attach to it with `sync-id`',
    );
  }
  const required = (name: string): Entry => {
    const entry = ctx.index.get([...base, name]);
    if (entry === undefined) {
      return fail(exists, `sync.${ref.id as string}`, `missing required key \`${name}\``);
    }
    return entry;
  };
  const backendEntry = required('backend');
  const backend = asEnum(backendEntry, key('backend'), ['redis'] as const);
  recordEntry(ctx, key('backend'), backendEntry);
  const urlEntry = required('url');
  const url = asNonEmptyString(urlEntry, key('url'));
  recordEntry(ctx, key('url'), urlEntry);
  const keyEntry = required('key');
  const syncKey = asNonEmptyString(keyEntry, key('key'));
  recordEntry(ctx, key('key'), keyEntry);
  const mode = readWithDefault(
    ctx,
    [...base, 'mode'],
    key('mode'),
    (e, k) => asEnum(e, k, ['accurate', 'loose'] as const),
    'accurate' as const,
  );
  return { id: ref.id, backend, url, key: syncKey, mode };
}

export function buildGroups(ctx: BuildContext, defaultGroup: string | undefined): GroupConfig[] {
  const prefix = ['rate-controller', 'groups'];
  return entityRefs(ctx, prefix).map((ref) => {
    const base = [...prefix, ref.segment];
    const key = (name: string): string => `rate-controller.groups.${ref.segment}.${name}`;
    const exists = marker(ctx, base);
    const concurrencyEntry = ctx.index.get([...base, 'concurrency']);
    if (concurrencyEntry === undefined) {
      return fail(
        exists,
        `rate-controller.groups.${ref.segment}`,
        'missing required key `concurrency`',
      );
    }
    const concurrency = asInt(concurrencyEntry, key('concurrency'), 1);
    recordEntry(ctx, key('concurrency'), concurrencyEntry);
    const match = readOptional(ctx, [...base, 'match'], key('match'), (entry, k) => {
      const globs = asStrings(entry);
      if (globs.some((glob) => glob === '')) return fail(entry, k, 'globs must not be empty');
      return globs;
    });
    if ((match === undefined || match.length === 0) && defaultGroup !== ref.segment) {
      fail(
        exists,
        `rate-controller.groups.${ref.segment}`,
        `has no \`match\` globs, so nothing can reach it; add \`match\`, or make it the \`default-group\``,
      );
    }
    const retryId = readOptional(ctx, [...base, 'retry-id'], key('retry-id'), asString);
    const args = readOptional(ctx, [...base, 'args'], key('args'), asStrings);
    return {
      name: ref.segment,
      match: match ?? [],
      concurrency,
      ...(retryId !== undefined ? { retryId } : {}),
      params: buildParamTable(ctx, [...base, 'params'], key('params')),
      args: args ?? [],
    };
  });
}

/** Read a `params` table: names are checked against the reserved ones. */
export function buildParamTable(
  ctx: BuildContext,
  path: readonly string[],
  display: string,
): Record<string, string> {
  const params = new Map<string, string>();
  for (const name of ctx.index.children(path)) {
    const entry = ctx.index.get([...path, name]) as Entry;
    checkParamName(entry, name, `${display}.${name}`);
    params.set(name, asString(entry));
    recordEntry(ctx, `${display}.${name}`, entry);
  }
  return Object.fromEntries(params);
}

export function checkParamName(entry: Entry, name: string, key: string): void {
  if (RESERVED_PARAM_NAMES.includes(name)) {
    fail(
      entry,
      key,
      `"${name}" is reserved: {name} and {1}...{9} are the input and its fields, so it cannot be a parameter name`,
    );
  }
  if (name === '') fail(entry, key, 'a parameter needs a name');
}
