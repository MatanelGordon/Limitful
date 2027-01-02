// Merged entries in, `ResolvedConfig` out: defaults, validation with actionable messages,
// cross-references (`retry-id`, `sync-id`, `default-group`), and the record of where each value
// came from.

import { EntryIndex, type Entry } from './entries.js';
import type { EnvFileVar } from './expand.js';
import {
  type BuildContext,
  readOptional,
  readWithDefault,
  recordDefault,
  recordEntry,
} from './buildcontext.js';
import {
  buildGroups,
  buildParamTable,
  buildRetries,
  buildSyncs,
  checkParamName,
} from './buildentities.js';
import { type ConfigWarning, makeWarning } from './errors.js';
import type { EnvParam } from './envlayer.js';
import { upperSnake } from './envlookup.js';
import { EXISTS } from './schema.js';
import type {
  AsyncAccumulatorConfig,
  ConfigSources,
  RateControllerConfig,
  ResolvedConfig,
  SyncConfig,
  ValueSource,
} from './types.js';
import {
  SHELLS,
  asBoolean,
  asCommand,
  asDuration,
  asInt,
  asNonEmptyString,
  asRate,
  asString,
  asStrings,
  asEnum,
  entryWhere,
  fail,
} from './values.js';

export interface BuildInput {
  readonly entries: readonly Entry[];
  readonly envFileVars: readonly EnvFileVar[];
  readonly envFiles: readonly string[];
  readonly envParams: readonly EnvParam[];
  /** The real environment, to keep env-file values from shadowing it. */
  readonly realEnv: (name: string) => string | undefined;
  readonly profile?: { readonly name: string; readonly source: ValueSource };
  /** Default for `machine` (the host name). */
  readonly machine: string;
}

export interface BuildResult {
  readonly config: ResolvedConfig;
  readonly sources: ConfigSources;
  readonly warnings: readonly ConfigWarning[];
}

const WINDOW_DEFAULT_MS = 200;

function checkReference(
  ctx: BuildContext,
  path: readonly string[],
  display: string,
  known: readonly string[],
  what: string,
  section: string,
): string | undefined {
  return readOptional(ctx, path, display, (entry, key) => {
    const id = asString(entry);
    if (known.includes(id)) return id;
    const list =
      known.length === 0
        ? `no ${section} is defined`
        : `known: ${known.map((k) => `"${k}"`).join(', ')}`;
    return fail(entry, key, `"${id}" matches no ${what} (${list})`);
  });
}

function buildRateController(
  ctx: BuildContext,
  retryIds: readonly string[],
  syncIds: readonly string[],
): RateControllerConfig {
  const base = ['rate-controller'];
  const key = (name: string): string => `rate-controller.${name}`;
  const concurrency = readWithDefault(
    ctx,
    [...base, 'concurrency'],
    key('concurrency'),
    (e, k) => asInt(e, k, 1),
    4,
  );
  const rate = readOptional(ctx, [...base, 'rate'], key('rate'), asRate);
  const command = readOptional(ctx, [...base, 'command'], key('command'), asCommand);
  const keepGoing = readWithDefault(
    ctx,
    [...base, 'keep-going'],
    key('keep-going'),
    asBoolean,
    false,
  );
  const stream = readWithDefault(ctx, [...base, 'stream'], key('stream'), asBoolean, false);
  const retryId = checkReference(
    ctx,
    [...base, 'retry-id'],
    key('retry-id'),
    retryIds,
    '[[retry]] entry',
    '[[retry]] entry',
  );
  const syncId = checkReference(
    ctx,
    [...base, 'sync-id'],
    key('sync-id'),
    syncIds,
    '[[sync]] entry',
    '[[sync]] entry',
  );
  const defaultGroupName = readOptional(
    ctx,
    [...base, 'default-group'],
    key('default-group'),
    asString,
  );
  const groups = buildGroups(ctx, defaultGroupName);
  if (defaultGroupName !== undefined && !groups.some((g) => g.name === defaultGroupName)) {
    const entry = ctx.index.get([...base, 'default-group']) as Entry;
    const list =
      groups.length === 0
        ? 'no groups are defined'
        : `known: ${groups.map((g) => `"${g.name}"`).join(', ')}`;
    fail(entry, key('default-group'), `"${defaultGroupName}" matches no group (${list})`);
  }
  for (const group of groups) {
    const entry = ctx.index.get([...base, 'groups', group.name, 'retry-id']);
    if (entry !== undefined && group.retryId !== undefined && !retryIds.includes(group.retryId)) {
      fail(
        entry,
        `rate-controller.groups.${group.name}.retry-id`,
        `"${group.retryId}" matches no [[retry]] entry (${retryIds.length === 0 ? 'no [[retry]] entry is defined' : `known: ${retryIds.map((k) => `"${k}"`).join(', ')}`})`,
      );
    }
  }
  return {
    concurrency,
    ...(rate !== undefined ? { rate } : {}),
    ...(command !== undefined ? { command } : {}),
    keepGoing,
    stream,
    ...(retryId !== undefined ? { retryId } : {}),
    ...(syncId !== undefined ? { syncId } : {}),
    ...(defaultGroupName !== undefined ? { defaultGroup: defaultGroupName } : {}),
    groups,
  };
}

function buildAccumulator(
  ctx: BuildContext,
  retryIds: readonly string[],
  syncIds: readonly string[],
): AsyncAccumulatorConfig {
  const base = ['async-accumulator'];
  const key = (name: string): string => `async-accumulator.${name}`;
  const watch = readWithDefault(
    ctx,
    [...base, 'watch'],
    key('watch'),
    (entry, k) => {
      const globs = asStrings(entry);
      return globs.some((glob) => glob === '') ? fail(entry, k, 'globs must not be empty') : globs;
    },
    [],
  );
  const windowMs = readWithDefault<number | 'off'>(
    ctx,
    [...base, 'window'],
    key('window'),
    (entry, k) => (asString(entry) === 'off' ? 'off' : asDuration(entry, k)),
    WINDOW_DEFAULT_MS,
  );
  const max = readWithDefault(ctx, [...base, 'max'], key('max'), (e, k) => asInt(e, k, 1), 1000);
  const command = readOptional(ctx, [...base, 'command'], key('command'), asCommand);
  const retryId = checkReference(
    ctx,
    [...base, 'retry-id'],
    key('retry-id'),
    retryIds,
    '[[retry]] entry',
    '[[retry]] entry',
  );
  const syncId = checkReference(
    ctx,
    [...base, 'sync-id'],
    key('sync-id'),
    syncIds,
    '[[sync]] entry',
    '[[sync]] entry',
  );
  return {
    watch,
    windowMs,
    max,
    ...(command !== undefined ? { command } : {}),
    ...(retryId !== undefined ? { retryId } : {}),
    ...(syncId !== undefined ? { syncId } : {}),
  };
}

function buildEnv(ctx: BuildContext, input: BuildInput): Record<string, string> {
  const env: Record<string, string> = {};
  // Real environment variables win over env-file values, so the latter are left out when the
  // real environment already has the name: the spawned command inherits it as it is.
  for (const variable of input.envFileVars) {
    if (input.realEnv(variable.name) !== undefined) continue;
    env[variable.name] = variable.value;
    ctx.sources[`env.${variable.name}`] = {
      source: { kind: 'env-file', file: variable.file, line: variable.line },
    };
  }
  for (const name of ctx.index.children(['env'])) {
    const entry = ctx.index.get(['env', name]) as Entry;
    if (name === '' || name.includes('=')) {
      fail(entry, `env.${name}`, 'an environment variable name must not be empty or contain "="');
    }
    env[name] = asString(entry);
    recordEntry(ctx, `env.${name}`, entry);
  }
  return env;
}

/** Map `LIMITFUL_PARAM_CRF` to the param it names, keeping the spelling used in the file. */
function buildEnvParams(
  ctx: BuildContext,
  input: BuildInput,
  known: readonly string[],
): Record<string, string> {
  const envParams: Record<string, string> = {};
  for (const { suffix, value, variable } of input.envParams) {
    const name =
      known.find((candidate) => upperSnake(candidate) === suffix) ?? suffix.toLowerCase();
    const carrier: Entry = { path: ['params', name], value, source: { kind: 'env', variable } };
    checkParamName(carrier, name, `params.${name}`);
    envParams[name] = value;
    ctx.sources[`params.${name}`] = { source: { kind: 'env', variable } };
  }
  return envParams;
}

function unusedSyncWarnings(
  ctx: BuildContext,
  syncs: readonly SyncConfig[],
  used: readonly (string | undefined)[],
): void {
  for (const sync of syncs) {
    if (used.includes(sync.id)) continue;
    const exists = ctx.index.get(['sync', sync.id, EXISTS]) as Entry;
    ctx.warnings.push(
      makeWarning(
        `sync "${sync.id}" is not used by [rate-controller] or [async-accumulator] (it may be used by a profile)`,
        entryWhere(exists, `sync.${sync.id}`),
      ),
    );
  }
}

export function buildConfig(input: BuildInput): BuildResult {
  const ctx: BuildContext = {
    index: new EntryIndex(input.entries),
    sources: {},
    warnings: [],
  };

  const retries = buildRetries(ctx);
  const syncs = buildSyncs(ctx);
  const retryIds = retries.flatMap((r) => (r.id === undefined ? [] : [r.id]));
  const syncIds = syncs.map((s) => s.id);

  const timeoutMs = readOptional(ctx, ['timeout'], 'timeout', (e, k) => asDuration(e, k, 1));
  const shell = readWithDefault(
    ctx,
    ['shell'],
    'shell',
    (e, k) => asEnum(e, k, SHELLS),
    'none' as const,
  );
  const machine = readWithDefault(ctx, ['machine'], 'machine', asNonEmptyString, input.machine);
  readOptional(ctx, ['env-file'], 'env-file', asStrings);

  const rateController = buildRateController(ctx, retryIds, syncIds);
  const asyncAccumulator = buildAccumulator(ctx, retryIds, syncIds);

  const env = buildEnv(ctx, input);
  const fileParams = buildParamTable(ctx, ['params'], 'params');
  const groupParamNames = rateController.groups.flatMap((g) => Object.keys(g.params));
  const envParams = buildEnvParams(ctx, input, [...Object.keys(fileParams), ...groupParamNames]);
  const params = { ...fileParams, ...envParams };

  unusedSyncWarnings(ctx, syncs, [rateController.syncId, asyncAccumulator.syncId]);

  if (input.profile !== undefined) {
    ctx.sources['profile'] = { source: input.profile.source };
  } else {
    recordDefault(ctx, 'profile');
  }

  const config: ResolvedConfig = {
    ...(input.profile !== undefined ? { profile: input.profile.name } : {}),
    ...(timeoutMs !== undefined ? { timeoutMs } : {}),
    shell,
    env,
    params,
    envParams,
    envFiles: input.envFiles,
    machine,
    rateController,
    asyncAccumulator,
    retries,
    syncs,
  };
  return { config, sources: ctx.sources, warnings: ctx.warnings };
}
