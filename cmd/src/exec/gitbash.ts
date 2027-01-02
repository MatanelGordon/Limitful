// Where bash lives on Windows. `C:\Windows\System32\bash.exe` is the WSL launcher, which runs a
// Linux distribution with a different file system view: it is never used. Git for Windows' bash
// is found next to `git.exe`, then in the well-known install folders, then on PATH.

import path from 'node:path';
import { getEnv } from './env.js';
import { findExecutable, searchDirectories, type LookupContext } from './lookup.js';

const win = path.win32;

function gitRoots(ctx: LookupContext): string[] {
  const roots: string[] = [];
  const git = findExecutable('git', ctx);
  if (git !== undefined) {
    // Git\cmd\git.exe, Git\bin\git.exe and Git\mingw64\bin\git.exe all lead to the Git folder.
    roots.push(win.dirname(win.dirname(git)), win.dirname(win.dirname(win.dirname(git))));
  }
  for (const variable of ['ProgramFiles', 'ProgramW6432', 'ProgramFiles(x86)']) {
    const base = getEnv(ctx.env, variable, 'win32');
    if (base !== undefined) roots.push(win.join(base, 'Git'));
  }
  const local = getEnv(ctx.env, 'LOCALAPPDATA', 'win32');
  if (local !== undefined) roots.push(win.join(local, 'Programs', 'Git'));
  return roots;
}

function isWslLauncher(candidate: string, ctx: LookupContext): boolean {
  const lower = candidate.toLowerCase();
  const systemRoot = (getEnv(ctx.env, 'SystemRoot', 'win32') ?? 'C:\\Windows').toLowerCase();
  return lower.startsWith(`${systemRoot}\\`) || lower.includes('\\windowsapps\\');
}

/** Git for Windows' `bash.exe` or `sh.exe`, or undefined when Git for Windows is not installed. */
export function findGitShell(name: 'bash' | 'sh', ctx: LookupContext): string | undefined {
  for (const root of gitRoots(ctx)) {
    for (const folder of ['bin', 'usr\\bin']) {
      const candidate = win.join(root, folder, `${name}.exe`);
      if (ctx.isFile(candidate)) return candidate;
    }
  }
  // Last resort: a bash on PATH that is not the WSL launcher (an MSYS2 or Cygwin install).
  for (const directory of searchDirectories(ctx)) {
    const candidate = win.join(directory, `${name}.exe`);
    if (ctx.isFile(candidate) && !isWslLauncher(candidate, ctx)) return candidate;
  }
  return undefined;
}
