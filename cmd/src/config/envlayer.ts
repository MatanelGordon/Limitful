// The environment layer of the precedence list: `LIMITFUL_<PATH_UPPER_SNAKE>` variables, one per
// key, with entries that have an id carrying the id in the name (`LIMITFUL_RETRY_PATIENT_ATTEMPTS`).
// Values are coerced to the key's type. Other `LIMITFUL_*` variables are not ours to judge
// (`LIMITFUL_INPUT`, `LIMITFUL_TEST_REDIS_URL`, ...) and are ignored.

import { EntryIndex, type Entry, type Value } from './entries.js';
import { ConfigError } from './errors.js';
import { envNames, makeEnvLookup, upperSnake } from './envlookup.js';
import type { Env, Platform } from './files.js';
import { EXISTS, FILE_SPEC, type LeafSpec, type Spec, type TableSpec } from './schema.js';
import { isAnonymous } from './entries.js';
import { makeWarning, type ConfigWarning } from './errors.js';

const PREFIX = 'LIMITFUL_';

function coerce(spec: LeafSpec, text: string, variable: string): Value {
  const bad = (expected: string): never => {
    throw new ConfigError(`expected ${expected}, got ${JSON.stringify(text)}`, { variable });
  };
  const list = (): string[] =>
    text
      .split(',')
      .map((item) => item.trim())
      .filter((item) => item !== '');
  switch (spec.type) {
    case 'string':
      return text;
    case 'int':
      return /^-?\d+$/.test(text) ? Number(text) : bad('an integer');
    case 'bool': {
      const lower = text.toLowerCase();
      if (lower === 'true') return true;
      if (lower === 'false') return false;
      return bad('true or false');
    }
    case 'string[]':
    case 'string-or-list':
      return list();
    case 'int[]': {
      const items = list();
      return items.every((item) => /^-?\d+$/.test(item))
        ? items.map(Number)
        : bad('a comma-separated list of integers');
    }
  }
}

interface Candidate {
  readonly path: readonly string[];
  readonly variable: string;
  readonly spec: LeafSpec;
}

/** Every variable that could set a key, given the entries and groups that already exist. */
function candidates(
  spec: Spec,
  path: readonly string[],
  names: readonly string[],
  index: EntryIndex,
): Candidate[] {
  switch (spec.kind) {
    case 'leaf':
      return spec.env === false ? [] : [{ path, variable: PREFIX + names.join('_'), spec }];
    case 'map':
      return [];
    case 'table':
      return tableCandidates(spec, path, names, index);
    case 'named':
    case 'entries':
      return index
        .children(path)
        .filter((segment) => !isAnonymous(segment))
        .flatMap((segment) =>
          tableCandidates(spec.of, [...path, segment], [...names, upperSnake(segment)], index),
        );
  }
}

function tableCandidates(
  spec: TableSpec,
  path: readonly string[],
  names: readonly string[],
  index: EntryIndex,
): Candidate[] {
  return Object.entries(spec.keys).flatMap(([key, child]) =>
    candidates(child, [...path, key], [...names, upperSnake(key)], index),
  );
}

const SYNC_KEYS = ['backend', 'url', 'key', 'mode'] as const;
const SYNC_NAME = /^LIMITFUL_SYNC_(.+)_(BACKEND|URL|KEY|MODE)$/;

/** Sync entries that exist only because `LIMITFUL_SYNC_<ID>_<KEY>` variables are set. */
function createdSyncs(env: Env, platform: Platform, index: EntryIndex): Entry[] {
  const known = new Set(
    index
      .children(['sync'])
      .filter((segment) => !isAnonymous(segment))
      .map(upperSnake),
  );
  const lookup = makeEnvLookup(env, platform);
  const found = new Map<string, Set<(typeof SYNC_KEYS)[number]>>();
  for (const name of envNames(env, platform)) {
    const match = SYNC_NAME.exec(name);
    if (match === null || known.has(match[1] as string)) continue;
    const variable = PREFIX + 'SYNC_' + (match[1] as string) + '_' + (match[2] as string);
    if ((lookup(variable) ?? '') === '') continue;
    const id = (match[1] as string).toLowerCase();
    const keys = found.get(id) ?? new Set();
    keys.add((match[2] as string).toLowerCase() as (typeof SYNC_KEYS)[number]);
    found.set(id, keys);
  }
  return [...found].flatMap(([id, keys]) => {
    const variable = (key: string): string =>
      `${PREFIX}SYNC_${upperSnake(id)}_${key.toUpperCase()}`;
    const present = SYNC_KEYS.filter((key) => keys.has(key));
    const first = present[0] ?? 'url';
    const entry = (key: string, value: Value, from: string = key): Entry => ({
      path: ['sync', id, key],
      value,
      source: { kind: 'env', variable: variable(from) },
    });
    return [
      entry(EXISTS, true, first),
      entry('id', id, first),
      // The only backend in v1, so naming it is optional when the sync is made from the environment.
      ...(keys.has('backend') ? [] : [entry('backend', 'redis', first)]),
      ...present.map((key) => entry(key, lookup(variable(key)) as string)),
    ];
  });
}

/**
 * Entries contributed by the environment. `known` holds the entries from files and flags, used
 * to learn which groups and ids exist.
 */
export function environmentEntries(env: Env, platform: Platform, known: readonly Entry[]): Entry[] {
  const index = new EntryIndex(known);
  const lookup = makeEnvLookup(env, platform);
  const fromKeys = tableCandidates(FILE_SPEC, [], [], index).flatMap((candidate): Entry[] => {
    const text = lookup(candidate.variable);
    if (text === undefined || text === '') return [];
    return [
      {
        path: candidate.path,
        value: coerce(candidate.spec, text, candidate.variable),
        source: { kind: 'env', variable: candidate.variable },
      },
    ];
  });
  return [...fromKeys, ...createdSyncs(env, platform, index)];
}

export interface EnvParam {
  /** The `<NAME>` of `LIMITFUL_PARAM_<NAME>`, as written. */
  readonly suffix: string;
  readonly value: string;
  readonly variable: string;
}

/** `LIMITFUL_PARAM_<NAME>` variables, in name order. */
export function environmentParams(env: Env, platform: Platform): EnvParam[] {
  const lookup = makeEnvLookup(env, platform);
  const prefix = `${PREFIX}PARAM_`;
  return envNames(env, platform)
    .filter((name) => name.startsWith(prefix) && name.length > prefix.length)
    .sort()
    .flatMap((variable) => {
      const value = lookup(variable);
      return value === undefined
        ? []
        : [{ suffix: variable.slice(prefix.length), value, variable }];
    });
}

/** `LIMITFUL_PROFILE`, when set and not empty. */
export function environmentProfile(env: Env, platform: Platform): string | undefined {
  const value = makeEnvLookup(env, platform)(`${PREFIX}PROFILE`);
  return value === undefined || value === '' ? undefined : value;
}

const ORPHAN_PATTERNS: readonly (readonly [RegExp, string])[] = [
  [/^LIMITFUL_RETRY_(.+)_(?:ATTEMPTS|DELAY|BACKOFF|MAX_DELAY|RETRY_ON)$/, '[[retry]] entry'],
  [
    /^LIMITFUL_RATE_CONTROLLER_GROUPS_(.+)_(?:MATCH|CONCURRENCY|RETRY_ID)$/,
    'rate-controller group',
  ],
];

/**
 * Variables that look like they set a key of a retry entry or a group, but name one that does
 * not exist. They do nothing, which would otherwise be silent (a typo in the id, say).
 */
export function environmentWarnings(
  env: Env,
  platform: Platform,
  known: readonly Entry[],
): ConfigWarning[] {
  const lookup = makeEnvLookup(env, platform);
  const accounted = new Set(
    tableCandidates(FILE_SPEC, [], [], new EntryIndex(known)).map(
      (candidate) => candidate.variable,
    ),
  );
  return envNames(env, platform)
    .sort()
    .flatMap((variable) => {
      if (accounted.has(variable) || (lookup(variable) ?? '') === '') return [];
      for (const [pattern, what] of ORPHAN_PATTERNS) {
        const match = pattern.exec(variable);
        if (match === null) continue;
        return [
          makeWarning(
            `ignored: no ${what} is named "${match[1] as string}" (names are matched ignoring case, with "-" written as "_")`,
            { variable },
          ),
        ];
      }
      return [];
    });
}
