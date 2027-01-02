// Shared plumbing for turning merged entries into a `ResolvedConfig`: reading a key while
// recording where its value came from.

import { isAnonymous, type Entry, type EntryIndex } from './entries.js';
import type { ConfigWarning } from './errors.js';
import { formatValue } from './format.js';
import type { SourceInfo } from './types.js';

export interface BuildContext {
  readonly index: EntryIndex;
  /** Filled while building; returned frozen-by-convention. */
  readonly sources: Record<string, SourceInfo>;
  readonly warnings: ConfigWarning[];
}

function formatReference(raw: string | readonly string[]): string {
  return typeof raw === 'string' ? raw : formatValue(raw);
}

export function recordEntry(ctx: BuildContext, display: string, entry: Entry): void {
  ctx.sources[display] = {
    source: entry.source,
    ...(entry.raw !== undefined ? { reference: formatReference(entry.raw) } : {}),
  };
}

export function recordDefault(ctx: BuildContext, display: string): void {
  ctx.sources[display] = { source: { kind: 'default' } };
}

/** Read an optional key; records its source when present. */
export function readOptional<T>(
  ctx: BuildContext,
  path: readonly string[],
  display: string,
  parse: (entry: Entry, key: string) => T,
): T | undefined {
  const entry = ctx.index.get(path);
  if (entry === undefined) return undefined;
  const value = parse(entry, display);
  recordEntry(ctx, display, entry);
  return value;
}

/** Read a key that has a built-in default; records `default` when it is absent. */
export function readWithDefault<T>(
  ctx: BuildContext,
  path: readonly string[],
  display: string,
  parse: (entry: Entry, key: string) => T,
  fallback: T,
): T {
  const value = readOptional(ctx, path, display, parse);
  if (value !== undefined) return value;
  recordDefault(ctx, display);
  return fallback;
}

export interface EntityRef {
  /** The path segment: the id, or an internal `#...` name for an entry without one. */
  readonly segment: string;
  /** What to call it in messages and source keys: the id, or `#1`, `#2`, ... */
  readonly display: string;
  readonly id?: string;
}

/** The entries of `[[retry]]` or `[[sync]]` (or the groups), in first-seen order. */
export function entityRefs(ctx: BuildContext, prefix: readonly string[]): EntityRef[] {
  let anonymous = 0;
  return ctx.index.children(prefix).map((segment) => {
    if (!isAnonymous(segment)) return { segment, display: segment, id: segment };
    anonymous += 1;
    return { segment, display: `#${String(anonymous)}` };
  });
}
