// Load-time `${...}` injection and `env-file` loading, applied to the entries that won the merge.
// Only the winning value of a key is expanded, so a value overridden by a flag or a variable
// never needs the variables it mentions.

import type { Entry } from './entries.js';
import { ConfigError, makeWarning, type ConfigWarning, type Where } from './errors.js';
import { parseEnvFile } from './envfile.js';
import { makeEnvLookup } from './envlookup.js';
import { pathFor, type Env, type Platform } from './files.js';
import { expandString, InterpolationError } from './interpolate.js';
import type { ConfigIo } from './io.js';
import { entryWhere } from './values.js';

export interface Expanded {
  readonly entries: readonly Entry[];
  /** Absolute paths of the loaded env files. They feed `${...}` injection and nothing else. */
  readonly envFiles: readonly string[];
  readonly warnings: readonly ConfigWarning[];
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

/**
 * Expand the `env-file` entry with the real environment only, resolve its paths, and read them.
 * The variables are only ever used for `${...}` injection: they never reach a spawned command.
 */
function loadEnvFiles(
  entries: readonly Entry[],
  context: ExpandContext,
): { entries: Entry[]; vars: ReadonlyMap<string, string>; files: string[] } {
  const p = pathFor(context.platform);
  const realLookup = makeEnvLookup(context.env, context.platform);
  const vars = new Map<string, string>();
  const files: string[] = [];
  const result = entries.map((entry) => {
    if (!isEnvFile(entry)) return entry;
    const expanded = expandValue(entry, realLookup);
    const base = entry.source.kind === 'file' ? p.dirname(entry.source.file) : context.cwd;
    const paths = (expanded.value as readonly string[]).map((raw) => p.resolve(base, raw));
    for (const file of paths) {
      if (!context.io.exists(file)) {
        throw new ConfigError(`env-file not found: ${file}`, entryWhere(entry, 'env-file'));
      }
      files.push(file);
      for (const [name, value] of Object.entries(parseEnvFile(context.io.readFile(file), file))) {
        vars.set(name, value);
      }
    }
    return { ...expanded, value: paths };
  });
  return { entries: result, vars, files };
}

function isEnvFile(entry: Entry): boolean {
  return entry.path.length === 1 && entry.path[0] === 'env-file';
}

function isSync(entry: Entry): boolean {
  return entry.path[0] === 'sync';
}

/** The ids that `[rate-controller]` or `[async-accumulator]` attach with `sync-id`. */
function attachedSyncs(entries: readonly Entry[]): ReadonlySet<string> {
  const ids = entries
    .filter(
      (entry) =>
        entry.path.length === 2 &&
        entry.path[1] === 'sync-id' &&
        (entry.path[0] === 'rate-controller' || entry.path[0] === 'async-accumulator'),
    )
    .map((entry) => entry.value);
  return new Set(ids.filter((id): id is string => typeof id === 'string'));
}

export function expandEntries(entries: readonly Entry[], context: ExpandContext): Expanded {
  const loaded = loadEnvFiles(entries, context);
  const realLookup = makeEnvLookup(context.env, context.platform);
  const lookup = (name: string): string | undefined => realLookup(name) ?? loaded.vars.get(name);
  const plain = loaded.entries.map((entry) =>
    isEnvFile(entry) || isSync(entry) ? entry : expandValue(entry, lookup),
  );
  // A sync nothing refers to may use variables this machine does not have (it may belong to a
  // profile or to another PC's setup), so it is expanded when possible and never fails loading.
  const attached = attachedSyncs(plain);
  const warnings: ConfigWarning[] = [];
  const expanded = plain.map((entry) => {
    if (!isSync(entry)) return entry;
    if (attached.has(entry.path[1] as string)) return expandValue(entry, lookup);
    try {
      return expandValue(entry, lookup);
    } catch (error) {
      if (!(error instanceof ConfigError)) throw error;
      warnings.push(
        makeWarning(
          `${error.detail} (left as written: this sync is not used)`,
          entryWhere(entry, keyOf(entry)),
        ),
      );
      return entry;
    }
  });
  return { entries: expanded, envFiles: loaded.files, warnings };
}
