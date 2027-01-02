// Reading one `limitful.toml` file: TOML parsing, strict key checking, and splitting the
// `[profiles.*]` tables from the top-level keys. Nothing is expanded or validated for value here.

import { parse, TomlError } from 'smol-toml';
import type { Entry } from './entries.js';
import { ConfigError } from './errors.js';
import { type LayerContext, flattenTable, formatLoc, isTable } from './flatten.js';
import { pathFor, type Platform } from './files.js';
import { buildLocator } from './locate.js';
import { FILE_SPEC, PROFILE_SPEC } from './schema.js';
import type { ValueSource } from './types.js';

export interface LoadedProfile {
  readonly name: string;
  readonly file: string;
  readonly entries: readonly Entry[];
  readonly extends?: { readonly name: string; readonly line?: number };
}

export interface LoadedFile {
  readonly path: string;
  /** Relative paths in the file resolve from here. */
  readonly dir: string;
  readonly top: readonly Entry[];
  readonly profiles: ReadonlyMap<string, LoadedProfile>;
}

function fileContext(file: string, text: string): LayerContext {
  const locate = buildLocator(text);
  return {
    layerId: file,
    locate,
    sourceAt: (loc): ValueSource => {
      const line = locate(loc);
      return line === undefined ? { kind: 'file', file } : { kind: 'file', file, line };
    },
    whereAt: (loc, key) => {
      const line = locate(loc);
      return {
        file,
        ...(line !== undefined ? { line } : {}),
        ...(key !== undefined ? { key } : {}),
      };
    },
  };
}

function parseToml(text: string, file: string): Record<string, unknown> {
  try {
    return parse(text);
  } catch (error) {
    if (error instanceof TomlError) {
      const detail = error.message.split('\n')[0] ?? error.message;
      throw new ConfigError(detail, { file, line: error.line });
    }
    throw error;
  }
}

function loadProfile(name: string, raw: unknown, file: string, ctx: LayerContext): LoadedProfile {
  const loc = ['profiles', name];
  if (!isTable(raw)) {
    throw new ConfigError('expected a table', { ...ctx.whereAt(loc, formatLoc(loc)) });
  }
  // A layer of its own: anonymous entries of a profile must not collide with the top level's.
  const layer: LayerContext = { ...ctx, layerId: `${file}#profile:${name}` };
  const all = flattenTable(raw, PROFILE_SPEC, layer, loc, []);
  const extendsEntry = all.find((entry) => entry.path[0] === 'extends');
  const entries = all.filter((entry) => entry.path[0] !== 'extends');
  const line = extendsEntry?.source.kind === 'file' ? extendsEntry.source.line : undefined;
  return {
    name,
    file,
    entries,
    ...(typeof extendsEntry?.value === 'string'
      ? { extends: { name: extendsEntry.value, ...(line !== undefined ? { line } : {}) } }
      : {}),
  };
}

/** Parse and structurally check one file. Throws `ConfigError` with file and line. */
export function parseConfigFile(text: string, file: string, platform: Platform): LoadedFile {
  const doc = parseToml(text, file);
  const ctx = fileContext(file, text);
  const { profiles: rawProfiles, ...rest } = doc;

  const top = flattenTable(rest, FILE_SPEC, ctx, [], []);
  const profiles = new Map<string, LoadedProfile>();
  if (rawProfiles !== undefined) {
    if (!isTable(rawProfiles)) {
      throw new ConfigError('expected a table', { ...ctx.whereAt(['profiles'], 'profiles') });
    }
    for (const [name, raw] of Object.entries(rawProfiles)) {
      profiles.set(name, loadProfile(name, raw, file, ctx));
    }
  }
  return { path: file, dir: pathFor(platform).dirname(file), top, profiles };
}
