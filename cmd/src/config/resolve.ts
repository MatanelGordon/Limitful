// `resolveConfig`: find the files, read them, and merge the six layers of the README
// "Precedence" list into one `ResolvedConfig` plus a record of where each value came from.
//
//   flags > environment > selected profile > project file > per-user file > built-in defaults

import { hostname } from 'node:os';
import { buildConfig } from './build.js';
import {
  environmentEntries,
  environmentWarnings,
  environmentParams,
  environmentProfile,
} from './envlayer.js';
import { mergeEntries, type Entry } from './entries.js';
import { type ConfigWarning } from './errors.js';
import { expandEntries } from './expand.js';
import { flattenTable, type LayerContext } from './flatten.js';
import { findConfigFiles, type ConfigFiles, type Env, type Platform } from './files.js';
import { nodeIo, type ConfigIo } from './io.js';
import { parseConfigFile, type LoadedFile } from './load.js';
import { resolveProfileChain } from './profiles.js';
import { OVERRIDES_SPEC } from './schema.js';
import type { ConfigSources, ResolvedConfig, ValueSource } from './types.js';

/** Flag overrides, in the same layout as the TOML file: `{'rate-controller': {concurrency: 8}}`. */
export type RawConfigLayer = Readonly<Record<string, unknown>>;

export interface ResolveOptions {
  readonly cwd: string;
  /** The environment; this module never reads `process.env`. */
  readonly env: Env;
  /** `--profile`; wins over `LIMITFUL_PROFILE`. */
  readonly profile?: string;
  /** Command-line flags, as a layer in TOML key layout. Highest precedence. */
  readonly overrides?: RawConfigLayer;
  /** `--config <path>`: use this file instead of searching upwards from `cwd`. */
  readonly configPath?: string;
  /** Default for `machine`. Defaults to the host name. */
  readonly machine?: string;
  /** Defaults to the running platform; set it to test Windows paths elsewhere. */
  readonly platform?: Platform;
  /** File-system access. Defaults to the real one. */
  readonly io?: ConfigIo;
}

export interface Resolution {
  readonly config: ResolvedConfig;
  readonly sources: ConfigSources;
  readonly warnings: readonly ConfigWarning[];
  /** The files that were read. */
  readonly files: ConfigFiles;
}

const FLAG_CONTEXT: LayerContext = {
  layerId: 'flags',
  locate: () => undefined,
  sourceAt: (): ValueSource => ({ kind: 'flag' }),
  whereAt: (_loc, key) => ({ flag: true, ...(key !== undefined ? { key } : {}) }),
};

function flagEntries(overrides: RawConfigLayer | undefined): Entry[] {
  return overrides === undefined
    ? []
    : flattenTable({ ...overrides }, OVERRIDES_SPEC, FLAG_CONTEXT, [], []);
}

function readFile(
  path: string | undefined,
  platform: Platform,
  io: ConfigIo,
): LoadedFile | undefined {
  return path === undefined ? undefined : parseConfigFile(io.readFile(path), path, platform);
}

export function resolveConfig(options: ResolveOptions): Resolution {
  const platform = options.platform ?? process.platform;
  const io = options.io ?? nodeIo;
  const { cwd, env } = options;

  const files = findConfigFiles(cwd, env, platform, {
    exists: (candidate) => io.exists(candidate),
    ...(options.configPath !== undefined ? { configPath: options.configPath } : {}),
  });
  const user = readFile(files.user, platform, io);
  const project = readFile(files.project, platform, io);

  const envProfile = environmentProfile(env, platform);
  const profileName = options.profile ?? envProfile;
  const profileSource: ValueSource | undefined =
    options.profile !== undefined
      ? { kind: 'flag' }
      : envProfile !== undefined
        ? { kind: 'env', variable: 'LIMITFUL_PROFILE' }
        : undefined;
  const chain =
    profileName === undefined
      ? []
      : resolveProfileChain(
          profileName,
          {
            ...(project !== undefined ? { project } : {}),
            ...(user !== undefined ? { user } : {}),
          },
          options.profile !== undefined
            ? { flag: true, key: '--profile' }
            : { variable: 'LIMITFUL_PROFILE' },
        );

  const fromFiles = mergeEntries([
    user?.top ?? [],
    project?.top ?? [],
    ...chain.map((profile) => profile.entries),
  ]);
  const fromFlags = flagEntries(options.overrides);
  const fromEnv = environmentEntries(env, platform, [...fromFiles, ...fromFlags]);
  const orphanWarnings = environmentWarnings(env, platform, [...fromFiles, ...fromFlags]);
  const merged = mergeEntries([fromFiles, fromEnv, fromFlags]);

  const expanded = expandEntries(merged, { env, platform, cwd, io });
  const built = buildConfig({
    entries: expanded.entries,
    envFiles: expanded.envFiles,
    envParams: environmentParams(env, platform),
    ...(profileName !== undefined && profileSource !== undefined
      ? { profile: { name: profileName, source: profileSource } }
      : {}),
    machine: options.machine ?? hostname(),
  });
  return {
    ...built,
    warnings: [...orphanWarnings, ...expanded.warnings, ...built.warnings],
    files,
  };
}
