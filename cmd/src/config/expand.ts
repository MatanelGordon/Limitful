// Load-time `${...}` injection and `env-file` loading, applied to the entries that won the merge.
// Only the winning value of a key is expanded, so a value overridden by a flag or a variable
// never needs the variables it mentions.

import type { Entry } from './entries.js';
import { ConfigError, type Where } from './errors.js';
import { parseEnvFile } from './envfile.js';
import { makeEnvLookup } from './envlookup.js';
import { pathFor, type Env, type Platform } from './files.js';
import { expandString, InterpolationError } from './interpolate.js';
import type { ConfigIo } from './io.js';
import { entryWhere } from './values.js';

export interface EnvFileVar {
  readonly name: string;
  readonly value: string;
  readonly file: string;
  readonly line: number;
}

export interface Expanded {
  readonly entries: readonly Entry[];
  /** Variables from `env-file`, later files overriding earlier ones. */
  readonly envFileVars: readonly EnvFileVar[];
  /** Absolute paths of the loaded env files. */
  readonly envFiles: readonly string[];
}

interface ExpandContext {
  readonly env: Env;
  readonly platform: Platform;
  readonly cwd: string;
  readonly io: ConfigIo;
}

function keyOf(entry: Entry): string {
  return entry.path.map((segment) => (segment.startsWith('#') ? 'retry entry' : segment)).join('.');
}

function expandValue(entry: Entry, lookup: (name: string) => string | undefined): Entry {
  const { value } = entry;
  if (entry.source.kind !== 'file') return entry;
  if (
    typeof value !== 'string' &&
    !(Array.isArray(value) && value.every((v) => typeof v === 'string'))
  ) {
    return entry;
  }
  const where: Where = entryWhere(entry, keyOf(entry));
  const expand = (text: string): { value: string; changed: boolean } => {
    try {
      return expandString(text, lookup);
    } catch (error) {
      if (error instanceof InterpolationError) {
        throw new ConfigError(error.message, where);
      }
      throw error;
    }
  };
  if (typeof value === 'string') {
    const result = expand(value);
    return result.changed ? { ...entry, value: result.value, raw: value } : entry;
  }
  const results = (value as readonly string[]).map(expand);
  if (!results.some((result) => result.changed)) return entry;
  return { ...entry, value: results.map((r) => r.value), raw: value };
}

/** Expand the `env-file` entry with the real environment only, resolve its paths, and read them. */
function loadEnvFiles(
  entries: readonly Entry[],
  context: ExpandContext,
): { entries: Entry[]; vars: EnvFileVar[]; files: string[] } {
  const p = pathFor(context.platform);
  const realLookup = makeEnvLookup(context.env, context.platform);
  const vars = new Map<string, EnvFileVar>();
  const files: string[] = [];
  const result = entries.map((entry) => {
    if (entry.path.length !== 1 || entry.path[0] !== 'env-file') return entry;
    const expanded = expandValue(entry, realLookup);
    const base = entry.source.kind === 'file' ? p.dirname(entry.source.file) : context.cwd;
    const paths = (expanded.value as readonly string[]).map((raw) => p.resolve(base, raw));
    for (const file of paths) {
      if (!context.io.exists(file)) {
        throw new ConfigError(`env-file not found: ${file}`, entryWhere(entry, 'env-file'));
      }
      files.push(file);
      const text = context.io.readFile(file);
      const parsed = parseEnvFile(text, file);
      const lines = text.split(/\r?\n/);
      for (const [name, value] of Object.entries(parsed)) {
        const line =
          lines.findIndex((l) => new RegExp(`^\\s*(export\\s+)?${name}\\s*=`).test(l)) + 1;
        vars.set(name, { name, value, file, line });
      }
    }
    return { ...expanded, value: paths };
  });
  return { entries: result, vars: [...vars.values()], files };
}

export function expandEntries(entries: readonly Entry[], context: ExpandContext): Expanded {
  const loaded = loadEnvFiles(entries, context);
  const realLookup = makeEnvLookup(context.env, context.platform);
  const fileVars = new Map(loaded.vars.map((v) => [v.name, v.value]));
  const lookup = (name: string): string | undefined => realLookup(name) ?? fileVars.get(name);
  const expanded = loaded.entries.map((entry) =>
    entry.path.length === 1 && entry.path[0] === 'env-file' ? entry : expandValue(entry, lookup),
  );
  return { entries: expanded, envFileVars: loaded.vars, envFiles: loaded.files };
}
