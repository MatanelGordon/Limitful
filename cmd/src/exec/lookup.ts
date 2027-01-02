// Finding an executable by name, the way cmd.exe does on Windows (PATH plus PATHEXT) and the
// way every other shell does elsewhere (PATH only). The current directory is never searched
// implicitly: `tool` does not run `.\tool.exe` behind the caller's back; write `.\tool`.

import { existsSync, statSync } from 'node:fs';
import path from 'node:path';
import { getEnv, type Env } from './env.js';

export interface LookupContext {
  readonly platform: NodeJS.Platform;
  readonly env: Env;
  readonly cwd: string;
  /** True for an existing regular file. Injected so the rules can be tested on any OS. */
  readonly isFile: (candidate: string) => boolean;
}

/** The real file system probe. */
export function isRegularFile(candidate: string): boolean {
  try {
    return existsSync(candidate) && statSync(candidate).isFile();
  } catch {
    return false;
  }
}

const DEFAULT_PATHEXT = '.COM;.EXE;.BAT;.CMD';

function pathApi(platform: NodeJS.Platform): path.PlatformPath {
  return platform === 'win32' ? path.win32 : path.posix;
}

function pathExtensions(ctx: LookupContext): string[] {
  const raw = getEnv(ctx.env, 'PATHEXT', ctx.platform) ?? DEFAULT_PATHEXT;
  return raw.split(';').filter((ext) => ext.length > 0);
}

export function searchDirectories(ctx: LookupContext): string[] {
  const raw = getEnv(ctx.env, 'PATH', ctx.platform) ?? '';
  const separator = ctx.platform === 'win32' ? ';' : ':';
  return raw
    .split(separator)
    .map((dir) => dir.replace(/^"(.*)"$/, '$1'))
    .filter((dir) => dir.length > 0);
}

/** The candidate file names for `name` inside one directory, in the order they are tried. */
function candidateNames(name: string, ctx: LookupContext): string[] {
  if (ctx.platform !== 'win32') return [name];
  const extensions = pathExtensions(ctx);
  const ext = pathApi(ctx.platform).extname(name).toUpperCase();
  const hasKnownExtension = extensions.some((known) => known.toUpperCase() === ext);
  if (hasKnownExtension) return [name];
  // `npm` must find `npm.cmd`, never the extensionless shell script that sits beside it.
  const withExtensions = extensions.map((known) => name + known);
  return ext === '' ? withExtensions : [...withExtensions, name];
}

/** The absolute path of the file `command` names, or undefined when there is none. */
export function findExecutable(command: string, ctx: LookupContext): string | undefined {
  const api = pathApi(ctx.platform);
  const hasDirectory =
    /[\\/]/.test(command) || (ctx.platform === 'win32' && /^[A-Za-z]:/.test(command));
  const directories = hasDirectory ? [''] : searchDirectories(ctx);
  for (const directory of directories) {
    for (const name of candidateNames(command, ctx)) {
      const candidate = hasDirectory ? api.resolve(ctx.cwd, name) : api.join(directory, name);
      if (ctx.isFile(candidate)) return candidate;
    }
  }
  return undefined;
}
