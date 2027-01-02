// planProcess: turn "what to run" into an exact spawn plan. Pure: the platform, the environment
// and the file system are inputs, so every rule is testable on any OS.
//
// No shell unless asked: arguments are never joined or re-parsed. The one unavoidable exception
// is a Windows `.cmd`/`.bat` target, which only cmd.exe can start; its command line is built so
// that each argument stays one argument, and a value that cannot be passed faithfully fails the
// plan instead of being changed (see wincmd.ts).

import { getEnv } from './env.js';
import { findExecutable } from './lookup.js';
import { lookupContext, locateShell, resolveAutoShell } from './shells.js';
import { buildCmdCommandLine } from './wincmd.js';
import type {
  ConcreteShell,
  PlanContext,
  PlanFailure,
  ProcessPlan,
  ProcessSpec,
  SpawnPlan,
} from './types.js';

const CMD_SWITCHES = ['/d', '/s', '/v:off', '/c'] as const;
const POWERSHELL_SWITCHES = ['-NoLogo', '-NoProfile', '-NonInteractive', '-Command'] as const;

const tooLong = (what: string, length: number): string =>
  `the ${what} command line is too long for cmd.exe (${String(length)} characters; the limit is 8191). ` +
  'Pass fewer or shorter values, or run an .exe directly';

const fail = (code: 126 | 127, message: string): PlanFailure => ({ kind: 'error', code, message });

function base(ctx: PlanContext, display: string) {
  return {
    kind: 'spawn',
    platform: ctx.platform,
    cwd: ctx.cwd,
    env: Object.fromEntries(
      Object.entries(ctx.env).filter((entry): entry is [string, string] => entry[1] !== undefined),
    ),
    stdinIsTTY: ctx.stdinIsTTY ?? process.stdin.isTTY,
    display,
  } as const;
}

/** A finished `cmd.exe /d /s /c "<line>"` start. `/s` strips exactly the outer quotes. */
function viaCmd(line: string, cmdFile: string, ctx: PlanContext, display: string): SpawnPlan {
  return {
    ...base(ctx, display),
    file: cmdFile,
    args: [...CMD_SWITCHES, `"${line}"`],
    windowsVerbatimArguments: true,
  };
}

function planDirect(command: string, args: readonly string[], ctx: PlanContext): ProcessPlan {
  if (command === '') return fail(127, 'no command to run: the command is empty');
  if (ctx.platform !== 'win32') {
    return { ...base(ctx, command), file: command, args, windowsVerbatimArguments: false };
  }
  const resolved = findExecutable(command, lookupContext(ctx));
  if (resolved === undefined) {
    return fail(127, `cannot run "${command}": command not found (looked on PATH with PATHEXT)`);
  }
  if (/\.(cmd|bat)$/i.test(resolved)) {
    const line = buildCmdCommandLine([resolved, ...args]);
    if (!line.ok) {
      return fail(
        126,
        `cannot run "${command}": ${line.reason}. Pass a simpler value, or choose a shell with --shell.`,
      );
    }
    if (line.value.length > CMD_LINE_LIMIT) {
      return fail(126, `cannot run "${command}": ${tooLong('batch file', line.value.length)}`);
    }
    const cmdFile = getEnv(ctx.env, 'ComSpec', 'win32') ?? 'cmd.exe';
    return viaCmd(line.value, cmdFile, ctx, command);
  }
  return { ...base(ctx, command), file: resolved, args, windowsVerbatimArguments: false };
}

/**
 * PowerShell ends `-Command` with exit code 1 whenever the last command failed, whatever code a
 * native program returned (Windows PowerShell 5.1 and PowerShell 7 alike). The wrapper hands the
 * program's own code back, so `retry-on` and the exit-code table mean the same in every shell:
 *  - the last statement succeeded: 0 (an earlier program's failure does not count);
 *  - it failed and PowerShell recorded an error (a failing cmdlet): 1;
 *  - it failed without an error record, so it was a program: that program's own code.
 * `$LASTEXITCODE` and `$Error` are cleared first so only this command line counts.
 */
export function withNativeExitCode(commandLine: string): string {
  return [
    '$global:LASTEXITCODE = $null',
    '$Error.Clear()',
    commandLine,
    '$limitfulOk = $?',
    '$limitfulCode = $LASTEXITCODE',
    'if ($limitfulOk) { exit 0 }',
    'if ($null -ne $limitfulCode -and $limitfulCode -ne 0 -and $Error.Count -eq 0) { exit $limitfulCode }',
    'exit 1',
  ].join('\n');
}

/**
 * Git for Windows' bash halves every run of backslashes it finds in its own command line
 * (rounding up: 2 become 1, 3 become 2), except before a double quote. A run of n is therefore
 * sent as 2n-1, which it turns back into n.
 */
export function forMsysCommandLine(commandLine: string): string {
  return commandLine.replace(/\\+(?!")/g, (run) => '\\'.repeat(2 * run.length - 1));
}

function shellArguments(
  shell: ConcreteShell,
  commandLine: string,
  windows: boolean,
): readonly string[] {
  switch (shell) {
    case 'bash':
    case 'sh':
      return ['-c', windows ? forMsysCommandLine(commandLine) : commandLine];
    case 'pwsh':
    case 'powershell':
      return [...POWERSHELL_SWITCHES, withNativeExitCode(commandLine)];
    case 'cmd':
      return [...CMD_SWITCHES, `"${commandLine}"`];
  }
}

/** cmd.exe refuses a command line longer than 8191 characters; stay clear of the edge. */
export const CMD_LINE_LIMIT = 8000;

/** Git Bash rewrites arguments that look like Unix paths (`/c/foo`, `--opt=/x`) unless told not to. */
const MSYS_NO_CONVERSION = { MSYS2_ARG_CONV_EXCL: '*', MSYS_NO_PATHCONV: '1' } as const;

function planShell(
  requested: Exclude<ProcessSpec & { kind: 'shell' }, never>['shell'],
  commandLine: string,
  ctx: PlanContext,
): ProcessPlan {
  const shell: ConcreteShell = requested === 'auto' ? resolveAutoShell(ctx) : requested;
  const location = locateShell(shell, ctx);
  if (location.kind === 'missing')
    return fail(127, `cannot run with shell "${shell}": ${location.message}`);
  if (shell === 'cmd' && commandLine.length > CMD_LINE_LIMIT) {
    return fail(126, tooLong('cmd', commandLine.length));
  }
  const plan = base(ctx, shell);
  const posixOnWindows = ctx.platform === 'win32' && (shell === 'bash' || shell === 'sh');
  return {
    ...plan,
    env: posixOnWindows ? { ...plan.env, ...MSYS_NO_CONVERSION } : plan.env,
    file: location.file,
    args: shellArguments(shell, commandLine, ctx.platform === 'win32'),
    windowsVerbatimArguments: shell === 'cmd',
  };
}

/** Decide how to start `spec`: a spawn plan, or the reason it cannot be started. */
export function planProcess(spec: ProcessSpec, ctx: PlanContext): ProcessPlan {
  return spec.kind === 'argv'
    ? planDirect(spec.command, spec.args, ctx)
    : planShell(spec.shell, spec.commandLine, ctx);
}
