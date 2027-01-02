// planProcess: turn "what to run" into an exact spawn plan. Pure: the platform, the environment
// and the file system are inputs, so every rule is testable on any OS.
//
// No shell unless asked: arguments are never joined or re-parsed. The one unavoidable exception
// is a Windows `.cmd`/`.bat` target, which only cmd.exe can start; its command line is built so
// that each argument stays one argument, and a value that cannot be passed faithfully fails the
// plan instead of being changed (see wincmd.ts).

import { escapeForShell, ShellEscapeError } from './escape.js';
import { findExecutable } from './lookup.js';
import { cmdExePath, lookupContext, locateShell, resolveAutoShell } from './shells.js';
import { buildCmdCommandLine } from './wincmd.js';
import type { ShellName } from '../config/types.js';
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

/** cmd.exe cannot start in a UNC directory: it silently falls back to C:\\Windows. */
export function uncProblem(cwd: string, command: string): string | undefined {
  return cwd.startsWith('\\\\')
    ? `cannot run "${command}": the working directory ${cwd} is a UNC path, which cmd.exe does not support (it would run in C:\\Windows instead); run from a drive letter or a mapped drive`
    : undefined;
}

const fail = (code: 126 | 127, message: string): PlanFailure => ({ kind: 'error', code, message });

function base(ctx: PlanContext, display: string, usesCmd = false) {
  return {
    kind: 'spawn',
    platform: ctx.platform,
    cwd: ctx.cwd,
    env: Object.fromEntries(
      Object.entries(ctx.env).filter((entry): entry is [string, string] => entry[1] !== undefined),
    ),
    stdinIsTTY: ctx.stdinIsTTY ?? process.stdin.isTTY,
    usesCmd,
    display,
  } as const;
}

/** A finished `cmd.exe /d /s /c "<line>"` start. `/s` strips exactly the outer quotes. */
function viaCmd(line: string, cmdFile: string, ctx: PlanContext, display: string): SpawnPlan {
  return {
    ...base(ctx, display, true),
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
    if (/%[^%]+%/.test(resolved)) {
      // The batch file reads its own location as %~dp0; a paired %name% in it would be expanded
      // a second time, so the file would not run where the caller pointed.
      return fail(
        126,
        `cannot run "${command}": its path contains a %name% pair, which cmd.exe would expand again`,
      );
    }
    const unc = uncProblem(ctx.cwd, command);
    if (unc !== undefined) return fail(126, unc);
    return viaCmd(line.value, cmdExePath(ctx), ctx, command);
  }
  return { ...base(ctx, command), file: resolved, args, windowsVerbatimArguments: false };
}

/**
 * PowerShell ends `-Command` with exit code 1 whenever the last command failed, whatever code a
 * native program returned (Windows PowerShell 5.1 and PowerShell 7 alike). The wrapper hands the
 * program's own code back, so `retry-on` and the exit-code table mean the same in every shell.
 *
 * What it reports: the command text runs unchanged, split before its last top-level statement.
 *  - the last statement succeeded: 0 (an earlier program's failure does not count);
 *  - it failed and added an error record (a failing cmdlet): 1;
 *  - it failed without adding one, and `$LASTEXITCODE` is set: that program's own code.
 * Known limits: a function or script block that fails inside reports 0 or 1, never a code;
 * `$ErrorActionPreference = 'Stop'` and `throw` end the script with 1; a parse error is 1. Plain
 * native commands as the last statement are the reliable case (as is `--shell pwsh`).
 *
 * The text travels as base64, so no character in it can break out of the wrapper.
 * `$LASTEXITCODE` and `$Error` are cleared first so only this command line counts.
 */
export function withNativeExitCode(commandLine: string): string {
  const encoded = Buffer.from(commandLine, 'utf8').toString('base64');
  return [
    '$global:LASTEXITCODE = $null',
    '$Error.Clear()',
    `$limitfulText = [System.Text.Encoding]::UTF8.GetString([System.Convert]::FromBase64String('${encoded}'))`,
    '$limitfulTokens = $null',
    '$limitfulParseErrors = $null',
    '$limitfulAst = [System.Management.Automation.Language.Parser]::ParseInput($limitfulText, [ref]$limitfulTokens, [ref]$limitfulParseErrors)',
    '$limitfulStatements = @($limitfulAst.EndBlock.Statements)',
    '$limitfulSplit = 0',
    'if (@($limitfulParseErrors).Count -eq 0 -and $limitfulStatements.Count -gt 0) { $limitfulSplit = $limitfulStatements[$limitfulStatements.Count - 1].Extent.StartOffset }',
    '$limitfulHead = $limitfulText.Substring(0, $limitfulSplit)',
    '$limitfulLast = $limitfulText.Substring($limitfulSplit)',
    'if ($limitfulHead.Trim().Length -gt 0) { Invoke-Expression $limitfulHead }',
    '$limitfulBefore = $null',
    'if ($Error.Count -gt 0) { $limitfulBefore = $Error[0] }',
    'Invoke-Expression ($limitfulLast + "`n" + \'$limitfulOk = $?; $limitfulCode = $LASTEXITCODE\')',
    '$limitfulAfter = $null',
    'if ($Error.Count -gt 0) { $limitfulAfter = $Error[0] }',
    // A program's stderr lines (2>&1) become error records of this type; they are not failures of a cmdlet.
    '$limitfulCmdletFailed = (-not [object]::ReferenceEquals($limitfulBefore, $limitfulAfter)) -and ($limitfulAfter.Exception -isnot [System.Management.Automation.RemoteException])',
    'if ($limitfulOk) { exit 0 }',
    'if (-not $limitfulCmdletFailed -and $null -ne $limitfulCode -and $limitfulCode -ne 0) { exit $limitfulCode }',
    'exit 1',
  ].join('\n');
}

/** Windows refuses a command line longer than 32767 characters; PowerShell's wrapper adds ~1.4k. */
const POWERSHELL_SCRIPT_LIMIT = 30_000;

/**
 * Git for Windows' bash parses its own command line and halves every run of backslashes that is
 * not followed by a double quote (rounding up: 2 become 1, 3 become 2). A run of n is therefore
 * sent as 2n-1, which it turns back into n. Runs before a double quote follow the C runtime
 * rules, as does a run at the very end, so they are left alone. That last part only holds when
 * Node wraps the text in quotes, which it does when the text contains a space: the leading
 * space added here guarantees it and is harmless to the shell.
 */
export function forMsysCommandLine(commandLine: string): string {
  const adjusted = commandLine.replace(/(\\+)([\s\S]?)/g, (_match, run: string, next: string) =>
    next === '"' || next === '' ? run + next : '\\'.repeat(2 * run.length - 1) + next,
  );
  return ` ${adjusted}`;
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
  const args = shellArguments(shell, commandLine, ctx.platform === 'win32');
  if (
    (shell === 'pwsh' || shell === 'powershell') &&
    (args[4] ?? '').length > POWERSHELL_SCRIPT_LIMIT
  ) {
    return fail(
      126,
      `the PowerShell command is too long to pass on a command line (${String(commandLine.length)} characters)`,
    );
  }
  if (shell === 'cmd') {
    const unc = uncProblem(ctx.cwd, 'cmd');
    if (unc !== undefined) return fail(126, unc);
  }
  const plan = base(ctx, shell, shell === 'cmd');
  const posixOnWindows = ctx.platform === 'win32' && (shell === 'bash' || shell === 'sh');
  return {
    ...plan,
    env: posixOnWindows ? { ...plan.env, ...MSYS_NO_CONVERSION } : plan.env,
    file: location.file,
    args,
    windowsVerbatimArguments: shell === 'cmd',
  };
}

/** Decide how to start `spec`: a spawn plan, or the reason it cannot be started. */
export function planProcess(spec: ProcessSpec, ctx: PlanContext): ProcessPlan {
  return spec.kind === 'argv'
    ? planDirect(spec.command, spec.args, ctx)
    : planShell(spec.shell, spec.commandLine, ctx);
}

/**
 * Build a shell command from values and plan it, in one step. `compose` receives an `escape`
 * function for the shell that will really run the command (`auto` is resolved first); a value
 * that shell cannot carry faithfully becomes the same 126 failure as any other command that
 * cannot be started, naming the value, instead of an exception.
 */
export function planShellCommand(
  shell: Exclude<ShellName, 'none'>,
  compose: (escape: (value: string) => string) => string,
  ctx: PlanContext,
): ProcessPlan {
  const concrete: ConcreteShell = shell === 'auto' ? resolveAutoShell(ctx) : shell;
  try {
    const commandLine = compose((value) => escapeForShell(concrete, value, ctx.platform));
    return planProcess({ kind: 'shell', shell: concrete, commandLine }, ctx);
  } catch (error) {
    if (error instanceof ShellEscapeError)
      return fail(126, `cannot run with shell "${concrete}": ${error.message}`);
    throw error;
  }
}
