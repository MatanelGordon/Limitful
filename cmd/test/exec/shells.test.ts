import { describe, expect, it } from 'vitest';
import { escapeForShell } from '../../src/exec/escape.js';
import { planProcess } from '../../src/exec/plan.js';
import { runProcess } from '../../src/exec/run.js';
import { locateShell } from '../../src/exec/shells.js';
import type { ConcreteShell, PlanContext } from '../../src/exec/types.js';
import { fixture, realContext } from './helpers.js';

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

const exitZero: Record<ConcreteShell, string> = {
  bash: 'exit 0',
  sh: 'exit 0',
  pwsh: 'exit 0',
  powershell: 'exit 0',
  cmd: 'exit 0',
};

async function isInstalled(shell: ConcreteShell): Promise<boolean> {
  const ctx = contextFor();
  if (locateShell(shell, ctx).kind === 'missing') return false;
  const plan = planProcess({ kind: 'shell', shell, commandLine: exitZero[shell] }, ctx);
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
];

/** A command line in the shell's own syntax that starts node on the argdump fixture. */
function commandLine(shell: ConcreteShell, script: string, values: readonly string[]): string {
  const esc = (value: string): string => escapeForShell(shell, value);
  const words = [esc(process.execPath), esc(fixture(script)), ...values.map(esc)].join(' ');
  // PowerShell treats a quoted first word as a string, not a command: `&` calls it.
  return shell === 'pwsh' || shell === 'powershell' ? `& ${words}` : words;
}

/**
 * Values Windows PowerShell 5.1 itself cannot deliver to a native program: it strips embedded
 * double quotes and drops an empty string before the program starts (fixed in PowerShell 7.3+,
 * which `pwsh` covers). The shell's quoting is right; the loss happens after it. Pinned so a
 * change in behavior is noticed; the value is the argument the program actually receives.
 */
const KNOWN_LIMITS: Partial<Record<ConcreteShell, Partial<Record<string, string[]>>>> = {
  powershell: { 'say "hi"': ['say hi'], '': [] },
};

describe.each(SHELLS)('shell %s', (shell) => {
  const ready = installed.get(shell) === true;
  const maybe = ready ? it : it.skip;
  const note = ready ? '' : ` [skipped: ${shell} is not installed here]`;
  const run = async (line: string) =>
    runProcess(planProcess({ kind: 'shell', shell, commandLine: line }, contextFor()), {
      mode: 'capture',
    });

  maybe(`delivers every escaped input as one argument${note}`, async () => {
    const failures: string[] = [];
    for (const value of VALUES) {
      let line: string;
      try {
        line = commandLine(shell, 'argdump.mjs', [value]);
      } catch {
        continue; // refused by escapeForShell: covered in cmd specific tests
      }
      const result = await run(line);
      if (result.kind !== 'exit') {
        failures.push(`${JSON.stringify(value)} -> ${result.kind}`);
        continue;
      }
      const seen: unknown =
        result.stdout.length > 0 ? JSON.parse(result.stdout.toString('utf8')) : null;
      const expected = KNOWN_LIMITS[shell]?.[value] ?? [value];
      if (JSON.stringify(seen ?? []) !== JSON.stringify(expected)) {
        failures.push(
          `${JSON.stringify(value)} -> ${JSON.stringify(seen)} stderr=${result.stderr.toString().slice(0, 120)}`,
        );
      }
    }
    expect(failures).toEqual([]);
  });

  maybe(`passes several escaped inputs in one command${note}`, async () => {
    const values = ['a b', "it's", '$HOME', '100%'];
    const result = await run(commandLine(shell, 'argdump.mjs', values));
    if (result.kind !== 'exit') throw new Error(result.kind);
    expect(JSON.parse(result.stdout.toString('utf8'))).toEqual(values);
  });

  maybe(`passes the command's exit code through${note}`, async () => {
    for (const code of [0, 1, 42]) {
      const result = await run(commandLine(shell, 'exit.mjs', [String(code)]));
      expect(result).toMatchObject({ kind: 'exit', code });
    }
  });

  maybe(`gives a command with shell syntax the whole string${note}`, async () => {
    // Pipes and && only make sense if the shell, not the tool, reads the string.
    const first = commandLine(shell, 'exit.mjs', ['0']);
    const joined = shell === 'powershell' ? `${first}; ${first}` : `${first} && ${first}`;
    const result = await run(joined);
    expect(result).toMatchObject({ kind: 'exit', code: 0 });
  });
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
