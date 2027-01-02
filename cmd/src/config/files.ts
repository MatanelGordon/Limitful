// Where the configuration files live (README "The limitful.toml file").

import { statSync } from 'node:fs';
import path from 'node:path';
import { ConfigError } from './errors.js';

export type Platform = NodeJS.Platform;
export type Env = Readonly<Record<string, string | undefined>>;

export const CONFIG_FILE_NAME = 'limitful.toml';

/** `path.win32` for a Windows platform, `path.posix` for everything else. */
export function pathFor(platform: Platform): path.PlatformPath {
  return platform === 'win32' ? path.win32 : path.posix;
}

export function isFile(candidate: string): boolean {
  try {
    return statSync(candidate).isFile();
  } catch {
    return false;
  }
}

export interface ConfigFiles {
  readonly project?: string;
  readonly user?: string;
}

export interface FindOptions {
  /** Test seam: whether a file exists. Defaults to a real file-system check. */
  readonly exists?: (candidate: string) => boolean;
  /** An explicit file (`--config`): used instead of walking up from `cwd`. Must exist. */
  readonly configPath?: string;
}

/** `~/.config/limitful/limitful.toml`, or `%APPDATA%\limitful\limitful.toml` on Windows. */
export function userConfigPath(env: Env, platform: Platform): string | undefined {
  const p = pathFor(platform);
  if (platform === 'win32') {
    const appData =
      env.APPDATA ??
      (env.USERPROFILE === undefined ? undefined : p.join(env.USERPROFILE, 'AppData', 'Roaming'));
    return appData === undefined ? undefined : p.join(appData, 'limitful', CONFIG_FILE_NAME);
  }
  const home = env.HOME;
  return home === undefined || home === ''
    ? undefined
    : p.join(home, '.config', 'limitful', CONFIG_FILE_NAME);
}

/**
 * The nearest project `limitful.toml` (walking up from `cwd` to the root), and the per-user file
 * that sits underneath it. With `configPath` the explicit file replaces the walk; the per-user
 * file is still read underneath it.
 */
export function findConfigFiles(
  cwd: string,
  env: Env,
  platform: Platform,
  options: FindOptions = {},
): ConfigFiles {
  const exists = options.exists ?? isFile;
  const p = pathFor(platform);

  let project: string | undefined;
  if (options.configPath !== undefined) {
    project = p.resolve(cwd, options.configPath);
    if (!exists(project)) {
      throw new ConfigError(`config file not found: ${project}`, { flag: true, key: '--config' });
    }
  } else {
    let directory = p.resolve(cwd);
    for (;;) {
      const candidate = p.join(directory, CONFIG_FILE_NAME);
      if (exists(candidate)) {
        project = candidate;
        break;
      }
      const parent = p.dirname(directory);
      if (parent === directory) break;
      directory = parent;
    }
  }

  const userPath = userConfigPath(env, platform);
  const user =
    userPath !== undefined && userPath !== project && exists(userPath) ? userPath : undefined;
  return {
    ...(project !== undefined ? { project } : {}),
    ...(user !== undefined ? { user } : {}),
  };
}
