// Turning the typed-but-unchecked value of an entry into a validated one, with an actionable
// error that points at the entry's file and line (or environment variable, or flag).

import type { Entry } from './entries.js';
import { ConfigError, type Where } from './errors.js';
import { parseDuration } from '../duration.js';
import type { RateLimit, ShellName } from './types.js';

export const SHELLS: readonly ShellName[] = [
  'none',
  'auto',
  'bash',
  'sh',
  'pwsh',
  'powershell',
  'cmd',
];

export function entryWhere(entry: Entry, key: string): Where {
  const { source } = entry;
  switch (source.kind) {
    case 'file':
    case 'env-file':
      return {
        file: source.file,
        ...(source.line !== undefined ? { line: source.line } : {}),
        key,
      };
    case 'env':
      return { variable: source.variable, key };
    case 'flag':
      return { flag: true, key };
    case 'default':
      return { key };
  }
}

export function fail(entry: Entry, key: string, detail: string): never {
  throw new ConfigError(detail, entryWhere(entry, key));
}

export function asString(entry: Entry): string {
  return entry.value as string;
}

export function asStrings(entry: Entry): readonly string[] {
  return entry.value as readonly string[];
}

export function asBoolean(entry: Entry): boolean {
  return entry.value as boolean;
}

export function asInt(entry: Entry, key: string, min: number): number {
  const value = entry.value as number;
  if (value < min) {
    return fail(entry, key, `must be at least ${String(min)}, got ${String(value)}`);
  }
  return value;
}

export function asNonEmptyString(entry: Entry, key: string): string {
  const value = asString(entry);
  return value.trim() === '' ? fail(entry, key, 'must not be empty') : value;
}

export function asDuration(entry: Entry, key: string, minMs = 0): number {
  const text = asString(entry);
  let ms: number;
  try {
    ms = parseDuration(text);
  } catch (error) {
    return fail(entry, key, error instanceof Error ? error.message : String(error));
  }
  if (ms < minMs) return fail(entry, key, `must be longer than 0 (got ${JSON.stringify(text)})`);
  return ms;
}

export function asEnum<T extends string>(entry: Entry, key: string, allowed: readonly T[]): T {
  const text = asString(entry);
  const found = allowed.find((candidate) => candidate === text);
  return (
    found ??
    fail(
      entry,
      key,
      `expected one of ${allowed.map((a) => `"${a}"`).join(', ')}, got ${JSON.stringify(text)}`,
    )
  );
}

const RATE = /^([1-9]\d*)\/(s|m)$/;

export function asRate(entry: Entry, key: string): RateLimit {
  const text = asString(entry);
  const match = RATE.exec(text);
  if (match === null) {
    return fail(
      entry,
      key,
      `expected "<n>/s" or "<n>/m" (for example "20/s"), got ${JSON.stringify(text)}`,
    );
  }
  return { count: Number(match[1]), unit: match[2] as 's' | 'm' };
}

export function asCommand(entry: Entry, key: string): readonly string[] {
  const command = asStrings(entry);
  if (command.length === 0 || (command[0] ?? '').trim() === '') {
    return fail(entry, key, 'must be a non-empty array whose first item is the program to run');
  }
  return command;
}

export function asExitCodes(entry: Entry, key: string): readonly number[] {
  const codes = entry.value as readonly number[];
  if (codes.length === 0) {
    return fail(entry, key, 'must not be empty; leave it out to retry on any non-zero exit code');
  }
  const bad = codes.find((code) => code < 1);
  if (bad !== undefined) {
    return fail(entry, key, `exit code ${String(bad)} is not a failure; use codes of 1 and above`);
  }
  return codes;
}
