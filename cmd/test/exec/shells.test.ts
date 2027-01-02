import { existsSync } from 'node:fs';
import path from 'node:path';
import { describe, expect, it } from 'vitest';
import { escapeForShell } from '../../src/exec/escape.js';
import { planProcess } from '../../src/exec/plan.js';
import { runProcess } from '../../src/exec/run.js';
import { locateShell } from '../../src/exec/shells.js';
import type { ConcreteShell, PlanContext } from '../../src/exec/types.js';
import { fixture, realContext, tempDir } from './helpers.js';

// Opt-in shell mode against the shells that are really installed. A shell that is not installed
// shows up as a skipped test with the reason in its name: set LIMITFUL_TEST_PWSH or
// LIMITFUL_TEST_GITBASH to point at one that is not on PATH.

const SHELLS: readonly ConcreteShell[] = ['bash', 'sh', 'pwsh', 'powershell', 'cmd'];

function contextFor(): PlanContext {
  const shellPaths: Partial<Record<ConcreteShell, string>> = {};
  const pwsh = process.env['LIMITFUL_TEST_PWSH'];
  const bash = process.env['LIMITFUL_TEST_GITBASH'];
  if (pwsh !== undefined && pwsh !== '') shellPaths.pwsh = pwsh;
  if (bash !== undefined && bash !== '') shellPaths.bash = bash;
  return realContext({ shellPaths });
}

async function isInstalled(shell: ConcreteShell): Promise<boolean> {
  const ctx = contextFor();
  if (locateShell(shell, ctx).kind === 'missing') return false;
  const plan = planProcess({ kind: 'shell', shell, commandLine: 'exit 0' }, ctx);
  const result = await runProcess(plan, { mode: 'capture' });
  return result.kind === 'exit' && result.code === 0;
}

const installed = new Map<ConcreteShell, boolean>();
for (const shell of SHELLS) installed.set(shell, await isInstalled(shell));

const VALUES = [
  'plain',
  'a b',
  "it's",
  'say "hi"',
  '100%',
  '%PATH%',
  '$HOME',
  '$(echo pwned)',
  '`echo pwned`',
  'a&b',
  'a|b',
  'a;b',
  'a^b',
  '!x!',
  '(x)',
  'a>b<c',
  '-dash-first',
  '--flag=value',
  '',
  'h\u00e9llo \u2603',
  'c:\\dir\\sub',
  'trailing\\',
  '\u2018curly\u2019 quotes',
  '*?[x]',
  '{}',
  '~',
  'line1\nline2',
  'cr\rhere',
  'C:\\Program Files\\',
  'a \\',
  ' \\',
  // Git Bash rewrites arguments that look like Unix paths unless told not to.
  '/c/foo',
  '--opt=/x',
  '/x',
  '-I/usr',
  '\\\\host\\share',
  // Git Bash halves runs of backslashes in the command line it is started with.
  'two\\\\slashes',
  'three\\\\\\slashes',
  'four\\\\\\\\slashes',
];

/**
 * The values each shell cannot carry faithfully, which `escapeForShell` must refuse (never
 * alter). Windows PowerShell 5.1 strips embedded double quotes and drops an empty string before
 * the program starts; cmd.exe cannot carry a double quote (it reads batch arguments twice) or a
 * line break. PowerShell 7 and the POSIX shells carry everything.
 */
const REFUSED: Record<ConcreteShell, readonly string[]> = {
  bash: process.platform === 'win32' ? ['cr\rhere'] : [],
  sh: process.platform === 'win32' ? ['cr\rhere'] : [],
  pwsh: [],
  powershell: ['say "hi"', '', 'C:\\Program Files\\', 'a \\', ' \\'],
  cmd: ['say "hi"', 'line1\nline2', 'cr\rhere'],
};

/** Each tries to write canary.txt in the working directory if it escapes its quoting. */
const INJECTIONS = [
  "x'; echo PWNED > canary.txt; '",
  'x"; echo PWNED > canary.txt; "',
  '$(echo PWNED > canary.txt)',
  '`echo PWNED > canary.txt`',
  'x & echo PWNED>canary.txt & y',
  'x | echo PWNED>canary.txt',
  'x; echo PWNED > canary.txt',
  '"^&echo PWNED^>canary.txt^&"',
  'x"^&echo PWNED^>canary.txt^&"y',
  'x\u2019; echo PWNED > canary.txt; \u2018',
  '%COMSPEC% /c echo PWNED>canary.txt',
];

/** A command line in the shell's own syntax that starts node on a fixture script. */
function commandLine(shell: ConcreteShell, script: string, values: readonly string[]): string {
  const esc = (value: string): string => escapeForShell(shell, value);
  const words = [esc(process.execPath), esc(fixture(script)), ...values.map(esc)].join(' ');
  // PowerShell treats a quoted first word as a string, not a command: `&` calls it.
  return shell === 'pwsh' || shell === 'powershell' ? `& ${words}` : words;
}

const refuses = (shell: ConcreteShell, value: string): boolean => {
  try {
    escapeForShell(shell, value);
    return false;
  } catch {
    return true;
  }
};

describe.each(SHELLS)('shell %s', (shell) => {
  const ready = installed.get(shell) === true;
  const maybe = ready ? it : it.skip;
  const note = ready ? '' : ` [skipped: ${shell} is not installed here]`;
  const run = async (line: string, cwd?: string) =>
    runProcess(planProcess({ kind: 'shell', shell, commandLine: line }, contextFor()), {
      mode: 'capture',
      ...(cwd === undefined ? {} : { cwd }),
    });

  it('refuses exactly the documented set of values, and nothing else', () => {
    const refused = VALUES.filter((value) => refuses(shell, value));
    expect(refused).toEqual(VALUES.filter((value) => REFUSED[shell].includes(value)));
    for (const value of REFUSED[shell]) expect(refuses(shell, value), value).toBe(true);
  });

  maybe(`delivers every other escaped input as one argument${note}`, async () => {
    const failures: string[] = [];
    for (const value of VALUES) {
      if (REFUSED[shell].includes(value)) continue;
      const result = await run(commandLine(shell, 'argdump.mjs', [value]));
      if (result.kind !== 'exit') {
        failures.push(`${JSON.stringify(value)} -> ${result.kind}`);
        continue;
      }
      const seen: unknown =
        result.stdout.length > 0 ? JSON.parse(result.stdout.toString('utf8')) : null;
      if (JSON.stringify(seen) !== JSON.stringify([value])) {
        failures.push(
          `${JSON.stringify(value)} -> ${JSON.stringify(seen)} stderr=${result.stderr.toString().slice(0, 120)}`,
        );
      }
    }
    expect(failures).toEqual([]);
  });

  maybe(`never lets an injection payload run a command${note}`, async () => {
    const cwd = tempDir();
    for (const payload of INJECTIONS) {
      if (refuses(shell, payload)) continue; // refused outright: nothing can run
      const result = await run(commandLine(shell, 'argdump.mjs', [payload]), cwd);
      if (result.kind !== 'exit') throw new Error(`${payload} -> ${result.kind}`);
      expect(JSON.parse(result.stdout.toString('utf8')), payload).toEqual([payload]);
    }
    expect(existsSync(path.join(cwd, 'canary.txt'))).toBe(false);
  });

  maybe(`passes several escaped inputs in one command${note}`, async () => {
    const values = ['a b', "it's", '$HOME', '100%'];
    const result = await run(commandLine(shell, 'argdump.mjs', values));
    if (result.kind !== 'exit') throw new Error(result.kind);
    expect(JSON.parse(result.stdout.toString('utf8'))).toEqual(values);
  });

  maybe(`passes the command's exit code through${note}`, async () => {
    for (const code of [0, 1, 42, 75]) {
      const result = await run(commandLine(shell, 'exit.mjs', [String(code)]));
      expect(result).toMatchObject({ kind: 'exit', code });
    }
  });

  maybe(`gives a command with shell syntax the whole string${note}`, async () => {
    // Pipes and && only make sense if the shell, not the tool, reads the string.
    const first = commandLine(shell, 'exit.mjs', ['0']);
    const joined =
      shell === 'powershell' || shell === 'pwsh' ? `${first}; ${first}` : `${first} && ${first}`;
    const result = await run(joined);
    expect(result).toMatchObject({ kind: 'exit', code: 0 });
  });
});

// PowerShell ends -Command with 1 for any failed last statement. The tool hands back the
// program's own code, but only when the last thing that ran was that program.
describe.each(['pwsh', 'powershell'] as const)('shell %s exit codes', (shell) => {
  const ready = installed.get(shell) === true;
  const maybe = ready ? it : it.skip;
  const note = ready ? '' : ` [skipped: ${shell} is not installed here]`;
  const exitWith = (code: number): string => commandLine(shell, 'exit.mjs', [String(code)]);
  const failingCmdlet = "Get-Item 'C:\\definitely\\not\\here\\limitful'";
  const run = (line: string) =>
    runProcess(planProcess({ kind: 'shell', shell, commandLine: line }, contextFor()), {
      mode: 'capture',
    });

  const cases: [string, () => string, number][] = [
    ['native 0 then a failing cmdlet is 1', () => `${exitWith(0)}; ${failingCmdlet}`, 1],
    ['native 3 then a succeeding cmdlet is 0', () => `${exitWith(3)}; Write-Output ok`, 0],
    ['native 3 then a failing cmdlet is 1', () => `${exitWith(3)}; ${failingCmdlet}`, 1],
    ['native 3 last is 3', () => `Write-Output ok; ${exitWith(3)}`, 3],
    ['native 75 last is 75 (retry-on 75)', () => exitWith(75), 75],
    ['native 0 last is 0', () => `${failingCmdlet}; ${exitWith(0)}`, 0],
    ['an explicit exit wins', () => 'exit 9', 9],
    ['a failing cmdlet alone is 1', () => failingCmdlet, 1],
    ['a trailing comment does not swallow the handling', () => `${exitWith(5)} # note`, 5],
    [
      'an earlier error does not hide the program exit code (7)',
      () => `Write-Error x; ${exitWith(7)}`,
      7,
    ],
    [
      'an earlier failing cmdlet does not hide it either',
      () => `${failingCmdlet}; ${exitWith(7)}`,
      7,
    ],
    ['a program with 2>&1 keeps its exit code', () => `${exitWith(7)} 2>&1`, 7],
    ['a multi-line command uses its last statement', () => `$a = 1\n${exitWith(4)}`, 4],
    ['an empty command is 0', () => '', 0],
    ['a throw is 1', () => 'throw "x"', 1],
  ];
  for (const [name, line, code] of cases) {
    maybe(`${name}${note}`, async () => {
      const result = await run(line());
      expect(result).toMatchObject({ kind: 'exit', code });
    });
  }
});

// Git Bash (MSYS) parses its own command line and halves runs of backslashes that are not
// followed by a double quote; the tool compensates. These matrices run every run length in every
// position through the real shell, for the command text and for values. Removing the
// compensation (forMsysCommandLine) makes them fail.
const RUNS = [0, 1, 2, 3, 4, 5, 6];
const CONTEXTS: Record<string, (b: string) => string> = {
  start: (b) => `${b}x`,
  middle: (b) => `a${b}b`,
  end: (b) => `a${b}`,
  beforeSpace: (b) => `a${b} b`,
  beforeDoubleQuote: (b) => `a${b}"b`,
  beforeDoubleQuoteAtEnd: (b) => `a${b}"`,
  beforeSingleQuote: (b) => `a${b}'b`,
};

describe.each(['bash', 'sh'] as const)('backslash runs through %s', (shell) => {
  const ready = installed.get(shell) === true;
  const maybe = ready ? it : it.skip;
  const note = ready ? '' : ` [skipped: ${shell} is not installed here]`;
  const run = (line: string) =>
    runProcess(planProcess({ kind: 'shell', shell, commandLine: line }, contextFor()), {
      mode: 'capture',
    });

  maybe(
    `delivers values with runs of 0..6 backslashes in every position exactly${note}`,
    async () => {
      const values = Object.values(CONTEXTS).flatMap((make) =>
        RUNS.map((n) => make('\\'.repeat(n))),
      );
      const result = await run(commandLine(shell, 'argdump.mjs', values));
      if (result.kind !== 'exit') throw new Error(result.kind);
      expect(JSON.parse(result.stdout.toString('utf8'))).toEqual(values);
    },
  );

  // Unquoted backslashes in the command text are bash syntax: a run of n before a character
  // leaves floor(n/2), and an odd run escapes that character; at the very end, ceil(n/2).
  maybe(
    `keeps runs of backslashes in the command text as bash itself would read them${note}`,
    async () => {
      for (const n of RUNS) {
        const bs = '\\'.repeat(n);
        const cases: [string, string][] = [
          [`printf %s a${bs}`, `a${'\\'.repeat(Math.ceil(n / 2))}`],
          [`printf %s a${bs}b`, `a${'\\'.repeat(Math.floor(n / 2))}b`],
          [`printf %s ${bs}b`, `${'\\'.repeat(Math.floor(n / 2))}b`],
        ];
        if (n % 2 === 0) cases.push([`printf %s a${bs}"b"`, `a${'\\'.repeat(n / 2)}b`]);
        for (const [line, expected] of cases) {
          const result = await run(line);
          if (result.kind !== 'exit') throw new Error(result.kind);
          expect(result.stdout.toString('utf8'), line).toBe(expected);
        }
      }
    },
  );
});

describe('bash on Windows is Git for Windows, not WSL', () => {
  const ready = process.platform === 'win32' && installed.get('bash') === true;
  (ready ? it : it.skip)('starts an MSYS bash', async () => {
    const plan = planProcess(
      { kind: 'shell', shell: 'bash', commandLine: 'uname -o' },
      contextFor(),
    );
    if (plan.kind === 'spawn') expect(plan.file.toLowerCase()).not.toContain('system32');
    const result = await runProcess(plan, { mode: 'capture' });
    if (result.kind !== 'exit') throw new Error(result.kind);
    expect(result.stdout.toString().trim()).toBe('Msys');
  });
});
