// Turns one parsed TOML table (or a flag-overrides object in the same layout) into flat entries,
// checking every key and type against the schema. This is where unknown keys are rejected.

import { ConfigError, type Where } from './errors.js';
import { type Entry, type Value } from './entries.js';
import type { Locator, LocatorPath } from './locate.js';
import {
  EXISTS,
  type EntriesSpec,
  type LeafSpec,
  type NamedSpec,
  type Spec,
  type TableSpec,
} from './schema.js';
import { nearestMatch } from './suggest.js';
import type { ValueSource } from './types.js';

export interface LayerContext {
  /** Distinguishes anonymous entries of different layers. */
  readonly layerId: string;
  readonly locate: Locator;
  readonly sourceAt: (loc: LocatorPath) => ValueSource;
  readonly whereAt: (loc: LocatorPath, key?: string) => Where;
}

/** Names of groups and ids of `[[retry]]`/`[[sync]]` entries: safe in env-variable names too. */
export const NAME_PATTERN = /^[A-Za-z0-9_][A-Za-z0-9_-]*$/;

export function isTable(value: unknown): value is Record<string, unknown> {
  return (
    value !== null && typeof value === 'object' && !Array.isArray(value) && !(value instanceof Date)
  );
}

/** `rate-controller.groups.video`, `retry[1].attempts`. */
export function formatLoc(loc: LocatorPath): string {
  return loc.reduce<string>((text, segment) => {
    if (typeof segment === 'number') return `${text}[${String(segment)}]`;
    return text === '' ? segment : `${text}.${segment}`;
  }, '');
}

function describeValue(value: unknown): string {
  if (typeof value === 'string') return `a string (${JSON.stringify(value)})`;
  if (typeof value === 'number') {
    return Number.isInteger(value) ? `an integer (${String(value)})` : `a float (${String(value)})`;
  }
  if (typeof value === 'bigint') return 'an integer that is too large';
  if (typeof value === 'boolean') return `a boolean (${String(value)})`;
  if (Array.isArray(value)) return 'an array';
  if (value instanceof Date) return 'a date';
  if (isTable(value)) return 'a table';
  return typeof value;
}

function typeError(ctx: LayerContext, loc: LocatorPath, expected: string, got: unknown): never {
  throw new ConfigError(`expected ${expected}, got ${describeValue(got)}`, {
    ...ctx.whereAt(loc, formatLoc(loc)),
  });
}

function isStringArray(value: unknown): value is string[] {
  return Array.isArray(value) && value.every((item) => typeof item === 'string');
}

function isIntArray(value: unknown): value is number[] {
  return Array.isArray(value) && value.every((item) => Number.isInteger(item));
}

function checkLeaf(spec: LeafSpec, value: unknown, ctx: LayerContext, loc: LocatorPath): Value {
  switch (spec.type) {
    case 'string':
      return typeof value === 'string' ? value : typeError(ctx, loc, 'a string', value);
    case 'int':
      return typeof value === 'number' && Number.isInteger(value)
        ? value
        : typeError(ctx, loc, 'an integer', value);
    case 'bool':
      return typeof value === 'boolean' ? value : typeError(ctx, loc, 'true or false', value);
    case 'string[]':
      return isStringArray(value) ? value : typeError(ctx, loc, 'an array of strings', value);
    case 'int[]':
      return isIntArray(value) ? value : typeError(ctx, loc, 'an array of integers', value);
    case 'string-or-list':
      if (typeof value === 'string') return [value];
      return isStringArray(value)
        ? value
        : typeError(ctx, loc, 'a string or an array of strings', value);
  }
}

function labelOf(loc: LocatorPath): string {
  const last = loc[loc.length - 1];
  const dotted = loc.filter((segment) => typeof segment === 'string').join('.');
  return typeof last === 'number' ? `[[${dotted}]]` : `[${dotted}]`;
}

function unknownKey(ctx: LayerContext, loc: LocatorPath, key: string, valid: string[]): never {
  const where = loc.length === 0 ? 'at the top level' : `in ${labelOf(loc)}`;
  const suggestion = nearestMatch(key, valid);
  const hint =
    suggestion === undefined
      ? `valid keys: ${valid.join(', ')}`
      : `did you mean \`${suggestion}\`?`;
  throw new ConfigError(`unknown key \`${key}\` ${where}; ${hint}`, {
    ...ctx.whereAt([...loc, key]),
  });
}

function flattenEntries(
  raw: unknown,
  spec: EntriesSpec,
  ctx: LayerContext,
  loc: LocatorPath,
  logical: readonly string[],
): Entry[] {
  if (!Array.isArray(raw) || !raw.every(isTable)) typeError(ctx, loc, 'an array of tables', raw);
  const seen = new Set<string>();
  return raw.flatMap((item, index) => {
    const itemLoc = [...loc, index];
    const id = item['id'];
    if (id !== undefined) checkName(id, ctx, [...itemLoc, 'id'], 'id');
    const segment = typeof id === 'string' ? id : `#${ctx.layerId}:${String(index)}`;
    if (typeof id === 'string') {
      if (seen.has(id)) {
        throw new ConfigError(
          `duplicate id ${JSON.stringify(id)}: every ${labelOf(itemLoc)} needs its own id`,
          {
            ...ctx.whereAt(itemLoc, formatLoc(itemLoc)),
          },
        );
      }
      seen.add(id);
    }
    const path = [...logical, segment];
    return [existsMarker(ctx, itemLoc, path), ...flattenTable(item, spec.of, ctx, itemLoc, path)];
  });
}

function flattenNamed(
  raw: unknown,
  spec: NamedSpec,
  ctx: LayerContext,
  loc: LocatorPath,
  logical: readonly string[],
): Entry[] {
  if (!isTable(raw)) typeError(ctx, loc, 'a table', raw);
  return Object.entries(raw).flatMap(([name, item]) => {
    const itemLoc = [...loc, name];
    checkName(name, ctx, itemLoc, 'name');
    if (!isTable(item)) typeError(ctx, itemLoc, 'a table', item);
    const path = [...logical, name];
    return [existsMarker(ctx, itemLoc, path), ...flattenTable(item, spec.of, ctx, itemLoc, path)];
  });
}

function checkName(value: unknown, ctx: LayerContext, loc: LocatorPath, what: string): void {
  if (typeof value !== 'string') typeError(ctx, loc, 'a string', value);
  if (!NAME_PATTERN.test(value)) {
    throw new ConfigError(
      `invalid ${what} ${JSON.stringify(value)}: use letters, digits, "_" and "-" (it appears in environment variable names)`,
      { ...ctx.whereAt(loc, formatLoc(loc)) },
    );
  }
}

function existsMarker(ctx: LayerContext, loc: LocatorPath, path: readonly string[]): Entry {
  return { path: [...path, EXISTS], value: true, source: ctx.sourceAt(loc) };
}

function flattenMap(
  raw: unknown,
  ctx: LayerContext,
  loc: LocatorPath,
  logical: readonly string[],
): Entry[] {
  if (!isTable(raw)) typeError(ctx, loc, 'a table', raw);
  return Object.entries(raw).map(([key, value]) => {
    const valueLoc = [...loc, key];
    if (typeof value !== 'string') typeError(ctx, valueLoc, 'a string', value);
    return { path: [...logical, key], value, source: ctx.sourceAt(valueLoc) };
  });
}

function flattenValue(
  spec: Spec,
  raw: unknown,
  ctx: LayerContext,
  loc: LocatorPath,
  logical: readonly string[],
): Entry[] {
  switch (spec.kind) {
    case 'leaf':
      return [{ path: logical, value: checkLeaf(spec, raw, ctx, loc), source: ctx.sourceAt(loc) }];
    case 'map':
      return flattenMap(raw, ctx, loc, logical);
    case 'table':
      if (!isTable(raw)) typeError(ctx, loc, 'a table', raw);
      return flattenTable(raw, spec, ctx, loc, logical);
    case 'named':
      return flattenNamed(raw, spec, ctx, loc, logical);
    case 'entries':
      return flattenEntries(raw, spec, ctx, loc, logical);
  }
}

/** Flatten `raw` (already known to be a table) against `spec`. */
export function flattenTable(
  raw: Record<string, unknown>,
  spec: TableSpec,
  ctx: LayerContext,
  loc: LocatorPath,
  logical: readonly string[],
): Entry[] {
  return Object.entries(raw).flatMap(([key, value]) => {
    const child = Object.hasOwn(spec.keys, key) ? spec.keys[key] : undefined;
    if (child === undefined) return unknownKey(ctx, loc, key, Object.keys(spec.keys));
    return flattenValue(child, value, ctx, [...loc, key], [...logical, key]);
  });
}
