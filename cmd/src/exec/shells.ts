// Choosing and locating a shell for the opt-in `shell` mode.

import path from 'node:path';
import { getEnv } from './env.js';
import { findGitShell } from './gitbash.js';
import { findExecutable, isRegularFile, type LookupContext } from './lookup.js';
import type { ConcreteShell, PlanContext } from './types.js';

/** Shells named by `$SHELL` that are started as `sh` (same quoting rules, POSIX `-c`). */
const SH_FAMILY = new Set(['sh', 'zsh', 'dash', 'ash', 'ksh']);

function shellFromEnvironment(ctx: PlanContext): ConcreteShell | undefined {
  const value = getEnv(ctx.env, 'SHELL', ctx.platform);
  if (value === undefined || value === '') return undefined;
  const base = path
    .basename(value.replaceAll('\\', '/'))
    .replace(/\.exe$/i, '')
    .toLowerCase();
  if (base === 'bash') return 'bash';
  if (base === 'pwsh') return 'pwsh';
  if (base === 'powershell') return 'powershell';
  if (base === 'cmd') return 'cmd';
  return SH_FAMILY.has(base) ? 'sh' : undefined;
}

export function lookupContext(ctx: PlanContext): LookupContext {
  return {
    platform: ctx.platform,
    env: ctx.env,
    cwd: ctx.cwd,
    isFile: ctx.isFile ?? isRegularFile,
  };
}

/** `auto`: `$SHELL` if it names a known shell, else `pwsh` (if installed) or `cmd` on Windows, else `sh`. */
export function resolveAutoShell(ctx: PlanContext): ConcreteShell {
  const fromEnvironment = shellFromEnvironment(ctx);
  if (fromEnvironment !== undefined) return fromEnvironment;
  if (ctx.platform !== 'win32') return 'sh';
  return locateShell('pwsh', ctx).kind === 'found' ? 'pwsh' : 'cmd';
}

/**
 * The cmd.exe to start: `%ComSpec%`, else the one in `%SystemRoot%\System32`. Never a PATH
 * lookup, so a cmd.exe planted in a PATH folder is never run.
 */
export function cmdExePath(ctx: PlanContext): string {
  const comSpec = getEnv(ctx.env, 'ComSpec', 'win32');
  if (comSpec !== undefined && comSpec !== '') return comSpec;
  const root = getEnv(ctx.env, 'SystemRoot', 'win32') ?? 'C:\\Windows';
  return path.win32.join(root, 'System32', 'cmd.exe');
}

export type ShellLocation =
  | { readonly kind: 'found'; readonly file: string }
  | { readonly kind: 'missing'; readonly message: string };

const found = (file: string): ShellLocation => ({ kind: 'found', file });
const missing = (message: string): ShellLocation => ({ kind: 'missing', message });

function locateOnWindows(shell: ConcreteShell, ctx: PlanContext): ShellLocation {
  const lookup = lookupContext(ctx);
  switch (shell) {
    case 'cmd':
      return found(cmdExePath(ctx));
    case 'powershell': {
      const onPath = findExecutable('powershell', lookup);
      if (onPath !== undefined) return found(onPath);
      const root = getEnv(ctx.env, 'SystemRoot', 'win32') ?? 'C:\\Windows';
      const builtIn = path.win32.join(
        root,
        'System32',
        'WindowsPowerShell',
        'v1.0',
        'powershell.exe',
      );
      return lookup.isFile(builtIn)
        ? found(builtIn)
        : missing('Windows PowerShell (powershell.exe) was not found');
    }
    case 'pwsh': {
      const onPath = findExecutable('pwsh', lookup);
      if (onPath !== undefined) return found(onPath);
      const programs = getEnv(ctx.env, 'ProgramFiles', 'win32') ?? 'C:\\Program Files';
      const installed = path.win32.join(programs, 'PowerShell', '7', 'pwsh.exe');
      return lookup.isFile(installed)
        ? found(installed)
        : missing('PowerShell 7 (pwsh.exe) was not found on PATH');
    }
    case 'bash':
    case 'sh': {
      const git = findGitShell(shell, lookup);
      return git === undefined
        ? missing(
            `${shell} was not found: install Git for Windows (its bash is used, not the WSL launcher), or choose another shell`,
          )
        : found(git);
    }
  }
}

/** The binary for `shell`: an explicit path from `ctx.shellPaths`, else found by name. */
export function locateShell(shell: ConcreteShell, ctx: PlanContext): ShellLocation {
  const explicit = ctx.shellPaths?.[shell];
  if (explicit !== undefined) return found(explicit);
  if (ctx.platform === 'win32') return locateOnWindows(shell, ctx);
  if (shell === 'cmd' || shell === 'powershell') {
    return missing(`the "${shell}" shell exists only on Windows`);
  }
  // Elsewhere the name is enough: the system resolves it through PATH when starting.
  return found(shell);
}
