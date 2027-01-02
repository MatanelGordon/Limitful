import { describe, expect, it } from 'vitest';
import { findExecutable } from '../../src/exec/lookup.js';
import { planProcess } from '../../src/exec/plan.js';
import type { PlanContext } from '../../src/exec/types.js';

// Pure tests: platform and file system are injected, so the Windows rules run on every OS.

const winFiles = (...files: string[]) => {
  const set = new Set(files.map((f) => f.toLowerCase()));
  return (path: string): boolean => set.has(path.toLowerCase());
};

const WIN_ENV = {
  PATH: 'C:\\bin;C:\\Program Files\\nodejs',
  PATHEXT: '.com;.exe;.bat;.cmd',
  ComSpec: 'C:\\Windows\\System32\\cmd.exe',
  SystemRoot: 'C:\\Windows',
  ProgramFiles: 'C:\\Program Files',
};

const win = (files: string[], extra: Partial<PlanContext> = {}): PlanContext => ({
  platform: 'win32',
  env: WIN_ENV,
  cwd: 'C:\\work',
  isFile: winFiles(...files),
  ...extra,
});

describe('findExecutable (Windows rules)', () => {
  const files = ['C:\\bin\\tool.exe', 'C:\\Program Files\\nodejs\\npm.cmd', 'C:\\work\\local.exe'];
  const find = (command: string) =>
    findExecutable(command, {
      platform: 'win32',
      env: WIN_ENV,
      cwd: 'C:\\work',
      isFile: winFiles(...files),
    });

  it('tries PATHEXT in PATH order', () => {
    expect(find('tool')).toBe('C:\\bin\\tool.exe');
    expect(find('npm')).toBe('C:\\Program Files\\nodejs\\npm.cmd');
  });

  it('accepts a name that already has a known extension', () => {
    expect(find('npm.cmd')).toBe('C:\\Program Files\\nodejs\\npm.cmd');
  });

  it('does not pick a file from the current directory without a path', () => {
    expect(find('local')).toBeUndefined();
  });

  it('resolves a relative path from the working directory and an absolute path as is', () => {
    expect(find('.\\local')).toBe('C:\\work\\local.exe');
    expect(find('C:\\bin\\tool')).toBe('C:\\bin\\tool.exe');
  });

  it('returns undefined when nothing matches', () => {
    expect(find('nope')).toBeUndefined();
  });
});

describe('planProcess: direct start', () => {
  it('starts a POSIX command with the exact arguments, no shell', () => {
    const plan = planProcess(
      { kind: 'argv', command: 'echo', args: ['a b', "c'd", '$HOME', ''] },
      { platform: 'linux', env: { PATH: '/bin' }, cwd: '/w' },
    );
    expect(plan).toMatchObject({ kind: 'spawn', file: 'echo', args: ['a b', "c'd", '$HOME', ''] });
  });

  it('starts a Windows .exe directly with exact arguments', () => {
    const plan = planProcess(
      { kind: 'argv', command: 'tool', args: ['a b', '50%', 'x"y'] },
      win(['C:\\bin\\tool.exe']),
    );
    expect(plan).toMatchObject({
      kind: 'spawn',
      file: 'C:\\bin\\tool.exe',
      args: ['a b', '50%', 'x"y'],
      windowsVerbatimArguments: false,
    });
  });

  it('routes a .cmd target through cmd.exe /d /s /c with quoted arguments', () => {
    const plan = planProcess(
      { kind: 'argv', command: 'npm', args: ['run', 'my script', '100%'] },
      win(['C:\\Program Files\\nodejs\\npm.cmd']),
    );
    expect(plan).toEqual(
      expect.objectContaining({
        kind: 'spawn',
        file: 'C:\\Windows\\System32\\cmd.exe',
        windowsVerbatimArguments: true,
        args: [
          '/d',
          '/s',
          '/v:off',
          '/c',
          '"' + '"C:\\Program Files\\nodejs\\npm.cmd" "run" "my script" "100"^%""' + '"',
        ],
      }),
    );
  });

  it('fails with 127 and names the command when it cannot be found', () => {
    const plan = planProcess({ kind: 'argv', command: 'nope', args: [] }, win([]));
    expect(plan).toMatchObject({ kind: 'error', code: 127 });
    if (plan.kind === 'error') expect(plan.message).toContain('nope');
  });

  it('fails with 126 instead of passing a different value to a .cmd target', () => {
    const plan = planProcess(
      { kind: 'argv', command: 'npm', args: ['a"b&c'] },
      win(['C:\\Program Files\\nodejs\\npm.cmd']),
    );
    expect(plan).toMatchObject({ kind: 'error', code: 126 });
    if (plan.kind === 'error') {
      expect(plan.message).toContain('npm');
      expect(plan.message).toContain('a\\"b&c');
    }
  });

  it('rejects an empty command', () => {
    expect(planProcess({ kind: 'argv', command: '', args: [] }, win([]))).toMatchObject({
      kind: 'error',
      code: 127,
    });
  });
});

describe('planProcess: opt-in shell', () => {
  it('runs a POSIX shell with -c and the whole string', () => {
    const plan = planProcess(
      { kind: 'shell', shell: 'bash', commandLine: 'echo "$X" | wc' },
      { platform: 'linux', env: {}, cwd: '/w' },
    );
    expect(plan).toMatchObject({ kind: 'spawn', file: 'bash', args: ['-c', 'echo "$X" | wc'] });
  });

  it('uses sh for sh', () => {
    const plan = planProcess(
      { kind: 'shell', shell: 'sh', commandLine: 'true' },
      { platform: 'linux', env: {}, cwd: '/w' },
    );
    expect(plan).toMatchObject({ kind: 'spawn', file: 'sh', args: ['-c', 'true'] });
  });

  it('runs PowerShell 7 with -NoProfile -NonInteractive -Command', () => {
    const plan = planProcess(
      { kind: 'shell', shell: 'pwsh', commandLine: 'Get-Item x' },
      win([], { shellPaths: { pwsh: 'C:\\pwsh7\\pwsh.exe' } }),
    );
    expect(plan).toMatchObject({
      kind: 'spawn',
      file: 'C:\\pwsh7\\pwsh.exe',
      args: expect.arrayContaining([
        '-NoLogo',
        '-NoProfile',
        '-NonInteractive',
        '-Command',
      ]) as unknown,
    });
  });

  it('finds Windows PowerShell 5 in its system folder', () => {
    const ps5 = 'C:\\Windows\\System32\\WindowsPowerShell\\v1.0\\powershell.exe';
    const plan = planProcess({ kind: 'shell', shell: 'powershell', commandLine: 'x' }, win([ps5]));
    expect(plan).toMatchObject({ kind: 'spawn', file: ps5 });
  });

  it('wraps PowerShell so the program exit code survives, keeping the command verbatim', () => {
    const plan = planProcess(
      { kind: 'shell', shell: 'powershell', commandLine: 'node x.js # note' },
      win([], { shellPaths: { powershell: 'C:\\ps5.exe' } }),
    );
    if (plan.kind !== 'spawn') throw new Error('expected a spawn plan');
    expect(plan.args.slice(0, 4)).toEqual(['-NoLogo', '-NoProfile', '-NonInteractive', '-Command']);
    const script = plan.args[4] ?? '';
    // Its own line, so a trailing comment cannot swallow the exit-code handling.
    expect(script.split('\n')).toContain('node x.js # note');
    expect(script).toContain('$limitfulCode');
    expect(script.indexOf('node x.js # note')).toBeLessThan(script.indexOf('exit $limitfulCode'));
  });

  it('runs cmd with /d /s /c and the line wrapped in quotes, verbatim', () => {
    const plan = planProcess(
      { kind: 'shell', shell: 'cmd', commandLine: 'dir "a b" | find "x"' },
      win([]),
    );
    expect(plan).toMatchObject({
      kind: 'spawn',
      file: 'C:\\Windows\\System32\\cmd.exe',
      windowsVerbatimArguments: true,
      args: ['/d', '/s', '/v:off', '/c', '"dir "a b" | find "x""'],
    });
  });

  it('stops Git Bash from rewriting path-like arguments and halving backslashes', () => {
    const ctx = win(['C:\\Program Files\\Git\\bin\\bash.exe'], {
      env: { ...WIN_ENV, PATH: 'C:\\Windows\\System32' },
    });
    const plan = planProcess(
      { kind: 'shell', shell: 'bash', commandLine: "echo '\\\\host\\share' a\\b" },
      ctx,
    );
    if (plan.kind !== 'spawn') throw new Error('expected a spawn plan');
    expect(plan.env).toMatchObject({ MSYS2_ARG_CONV_EXCL: '*', MSYS_NO_PATHCONV: '1' });
    // A run of n backslashes is sent as 2n-1: MSYS halves them (rounding up) on start.
    expect(plan.args).toEqual(['-c', "echo '\\\\\\host\\share' a\\b"]);
    const elsewhere = planProcess(
      { kind: 'shell', shell: 'bash', commandLine: 'echo a\\\\b' },
      { platform: 'linux', env: {}, cwd: '/w' },
    );
    if (elsewhere.kind !== 'spawn') throw new Error('expected a spawn plan');
    expect(elsewhere.args).toEqual(['-c', 'echo a\\\\b']);
    expect(elsewhere.env).not.toHaveProperty('MSYS2_ARG_CONV_EXCL');
  });

  it('prefers Git for Windows bash, next to git.exe, over the WSL launcher', () => {
    const files = [
      'C:\\Program Files\\Git\\cmd\\git.exe',
      'C:\\Program Files\\Git\\bin\\bash.exe',
      'C:\\Windows\\System32\\bash.exe',
    ];
    const ctx = win(files, {
      env: { ...WIN_ENV, PATH: 'C:\\Windows\\System32;C:\\Program Files\\Git\\cmd' },
    });
    const plan = planProcess({ kind: 'shell', shell: 'bash', commandLine: 'true' }, ctx);
    expect(plan).toMatchObject({ kind: 'spawn', file: 'C:\\Program Files\\Git\\bin\\bash.exe' });
  });

  it('falls back to the well-known Git folder and never picks System32 bash', () => {
    const viaFolder = planProcess(
      { kind: 'shell', shell: 'bash', commandLine: 'true' },
      win(['C:\\Program Files\\Git\\bin\\bash.exe', 'C:\\Windows\\System32\\bash.exe'], {
        env: { ...WIN_ENV, PATH: 'C:\\Windows\\System32' },
      }),
    );
    expect(viaFolder).toMatchObject({
      kind: 'spawn',
      file: 'C:\\Program Files\\Git\\bin\\bash.exe',
    });

    const onlyWsl = planProcess(
      { kind: 'shell', shell: 'bash', commandLine: 'true' },
      win(['C:\\Windows\\System32\\bash.exe'], {
        env: { ...WIN_ENV, PATH: 'C:\\Windows\\System32' },
      }),
    );
    expect(onlyWsl).toMatchObject({ kind: 'error', code: 127 });
    if (onlyWsl.kind === 'error') expect(onlyWsl.message).toMatch(/Git for Windows/);
  });

  it('refuses a cmd line that is too long, and a .cmd target line that is too long, with 126', () => {
    const long = 'x'.repeat(8100);
    expect(planProcess({ kind: 'shell', shell: 'cmd', commandLine: long }, win([]))).toMatchObject({
      kind: 'error',
      code: 126,
    });
    const batch = planProcess(
      { kind: 'argv', command: 'npm', args: [long] },
      win(['C:\\Program Files\\nodejs\\npm.cmd']),
    );
    expect(batch).toMatchObject({ kind: 'error', code: 126 });
    if (batch.kind === 'error') expect(batch.message).toMatch(/too long/);
  });

  it('rejects cmd and Windows PowerShell on other systems', () => {
    const plan = planProcess(
      { kind: 'shell', shell: 'cmd', commandLine: 'dir' },
      { platform: 'linux', env: {}, cwd: '/w' },
    );
    expect(plan).toMatchObject({ kind: 'error', code: 127 });
  });
});

describe('planProcess: shell auto', () => {
  const posix = (env: Record<string, string>): PlanContext => ({
    platform: 'linux',
    env,
    cwd: '/w',
  });
  const fileOf = (plan: ReturnType<typeof planProcess>): string =>
    plan.kind === 'spawn' ? plan.file : `error: ${plan.message}`;
  const spec = { kind: 'shell', shell: 'auto', commandLine: 'true' } as const;

  it('uses $SHELL when its basename is a known shell', () => {
    expect(fileOf(planProcess(spec, posix({ SHELL: '/usr/bin/bash' })))).toBe('bash');
    expect(fileOf(planProcess(spec, posix({ SHELL: '/bin/zsh' })))).toBe('sh');
  });

  it('ignores an unknown $SHELL and falls back to sh on POSIX', () => {
    expect(fileOf(planProcess(spec, posix({ SHELL: '/usr/bin/fish' })))).toBe('sh');
    expect(fileOf(planProcess(spec, posix({})))).toBe('sh');
  });

  it('prefers pwsh on Windows when it is on PATH, else cmd', () => {
    const withPwsh = win(['C:\\bin\\pwsh.exe']);
    expect(fileOf(planProcess(spec, withPwsh))).toBe('C:\\bin\\pwsh.exe');
    expect(fileOf(planProcess(spec, win([])))).toBe('C:\\Windows\\System32\\cmd.exe');
  });

  it('on Windows a POSIX-style $SHELL (Git Bash) selects Git bash by name', () => {
    const ctx = win(['C:\\Program Files\\Git\\bin\\bash.exe'], {
      env: { ...WIN_ENV, SHELL: '/usr/bin/bash' },
    });
    expect(fileOf(planProcess(spec, ctx))).toBe('C:\\Program Files\\Git\\bin\\bash.exe');
  });
});
