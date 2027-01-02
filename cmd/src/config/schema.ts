// The shape of `limitful.toml`: which keys exist, and what type each value has. One description
// drives unknown-key detection, type checks, and the names of `LIMITFUL_*` environment variables.

export type LeafType = 'string' | 'int' | 'bool' | 'string[]' | 'int[]' | 'string-or-list';

export interface LeafSpec {
  readonly kind: 'leaf';
  readonly type: LeafType;
  /** False when the key cannot be set with an environment variable. Default true. */
  readonly env?: boolean;
}

/** A free-form table of strings: `[params]`, `[env]`. */
export interface MapSpec {
  readonly kind: 'map';
}

export interface TableSpec {
  readonly kind: 'table';
  readonly keys: Readonly<Record<string, Spec>>;
}

/** A table of tables whose names are chosen by the user: `[rate-controller.groups.<name>]`. */
export interface NamedSpec {
  readonly kind: 'named';
  readonly of: TableSpec;
}

/** An array of tables identified by `id`: `[[retry]]`, `[[sync]]`. */
export interface EntriesSpec {
  readonly kind: 'entries';
  readonly of: TableSpec;
}

export type Spec = LeafSpec | MapSpec | TableSpec | NamedSpec | EntriesSpec;

const leaf = (type: LeafType, env = true): LeafSpec => ({ kind: 'leaf', type, env });
const table = (keys: Readonly<Record<string, Spec>>): TableSpec => ({ kind: 'table', keys });

const GROUP = table({
  match: leaf('string[]'),
  concurrency: leaf('int'),
  'retry-id': leaf('string'),
  params: { kind: 'map' },
  args: leaf('string[]', false),
});

const RATE_CONTROLLER = table({
  concurrency: leaf('int'),
  rate: leaf('string'),
  command: leaf('string[]', false),
  'keep-going': leaf('bool'),
  stream: leaf('bool'),
  'retry-id': leaf('string'),
  'sync-id': leaf('string'),
  'default-group': leaf('string'),
  groups: { kind: 'named', of: GROUP },
});

const ASYNC_ACCUMULATOR = table({
  watch: leaf('string[]'),
  window: leaf('string'),
  max: leaf('int'),
  command: leaf('string[]', false),
  'retry-id': leaf('string'),
  'sync-id': leaf('string'),
});

const RETRY = table({
  id: leaf('string', false),
  attempts: leaf('int'),
  delay: leaf('string'),
  backoff: leaf('string'),
  'max-delay': leaf('string'),
  'retry-on': leaf('int[]'),
});

const SYNC = table({
  id: leaf('string', false),
  backend: leaf('string'),
  url: leaf('string'),
  key: leaf('string'),
  mode: leaf('string'),
});

/** Keys shared by the top level of a file and of a profile. */
const SHARED: Readonly<Record<string, Spec>> = {
  timeout: leaf('string'),
  shell: leaf('string'),
  'env-file': leaf('string-or-list'),
  env: { kind: 'map' },
  params: { kind: 'map' },
  machine: leaf('string'),
  'rate-controller': RATE_CONTROLLER,
  'async-accumulator': ASYNC_ACCUMULATOR,
  retry: { kind: 'entries', of: RETRY },
  sync: { kind: 'entries', of: SYNC },
};

/** The top level of a `limitful.toml` file, without its `profiles` table. */
export const FILE_SPEC = table(SHARED);

/** One `[profiles.<name>]` table: the same keys, plus `extends`. */
export const PROFILE_SPEC = table({ ...SHARED, extends: leaf('string', false) });

/** What the command-line flags can override: the file layout, with no profiles. */
export const OVERRIDES_SPEC = FILE_SPEC;

/** Marker entry that records that an entry or group exists even if it has no other key. */
export const EXISTS = '$exists';

/** Names that cannot be parameter names: the input, and its fields. */
export const RESERVED_PARAM_NAMES: readonly string[] = [
  'name',
  '1',
  '2',
  '3',
  '4',
  '5',
  '6',
  '7',
  '8',
  '9',
];
