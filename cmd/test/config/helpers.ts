import { ConfigError } from '../../src/config/errors.js';
import type { ConfigIo } from '../../src/config/io.js';
import { resolveConfig, type ResolveOptions, type Resolution } from '../../src/config/resolve.js';

/** An in-memory file system: paths are used exactly as given. */
export function memoryIo(files: Readonly<Record<string, string>>): ConfigIo {
  return {
    exists: (path) => Object.hasOwn(files, path),
    readFile: (path) => {
      const text = files[path];
      if (text === undefined) throw new Error(`no such file: ${path}`);
      return text;
    },
  };
}

export const PROJECT = '/p/limitful.toml';
export const USER = '/home/ana/.config/limitful/limitful.toml';

export interface Scenario {
  /** Project file text. */
  readonly project?: string;
  /** Per-user file text. */
  readonly user?: string;
  /** Other files by absolute path. */
  readonly files?: Readonly<Record<string, string>>;
  readonly env?: Readonly<Record<string, string>>;
  readonly profile?: string;
  readonly overrides?: ResolveOptions['overrides'];
  readonly cwd?: string;
}

/** Resolve with an in-memory project file at `/p/limitful.toml` and user file under `/home/ana`. */
export function resolve(scenario: Scenario): Resolution {
  const files: Record<string, string> = { ...scenario.files };
  if (scenario.project !== undefined) files[PROJECT] = scenario.project;
  if (scenario.user !== undefined) files[USER] = scenario.user;
  return resolveConfig({
    cwd: scenario.cwd ?? '/p',
    env: { HOME: '/home/ana', ...scenario.env },
    platform: 'linux',
    machine: 'test-pc',
    io: memoryIo(files),
    ...(scenario.profile !== undefined ? { profile: scenario.profile } : {}),
    ...(scenario.overrides !== undefined ? { overrides: scenario.overrides } : {}),
  });
}

export function resolveError(scenario: Scenario): ConfigError {
  try {
    resolve(scenario);
  } catch (error) {
    if (error instanceof ConfigError) return error;
    throw error;
  }
  throw new Error('expected a ConfigError');
}
