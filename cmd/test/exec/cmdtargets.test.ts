import { existsSync, writeFileSync } from 'node:fs';
import path from 'node:path';
import { describe, expect, it } from 'vitest';
import { runProcess } from '../../src/exec/run.js';
import { fixture, plan, tempDir } from './helpers.js';

// Windows `.cmd`/`.bat` targets (npm, npx and every `node_modules/.bin/*` shim) cannot be started
// without cmd.exe. These tests run real batch files that forward their arguments three different
// ways and check that every value arrives as exactly one argument.

const windowsOnly = process.platform === 'win32' ? describe : describe.skip;

const VALUES = [
  'plain',
  'a b',
  "it's",
  'say "hi"',
  '100%',
  '%PATH%',
  'a%b%c',
  '$HOME',
  'a&b',
  'a|b',
  'a^b',
  '^',
  '!x!',
  ';',
  '(x)',
  'a>b<c',
  '',
  'h\u00e9llo \u2603',
  'c:\\dir\\sub',
  'trailing\\',
  'two trailing\\\\',
  'back\\"slash\\" pair',
  'say "hi" & more',
  'a,b',
  'a=b',
  '*?',
];

function writeBatch(dir: string, name: string, body: string): string {
  const file = path.join(dir, name);
  writeFileSync(file, `@echo off\r\n${body}\r\n`);
  return file;
}

function batchFiles(): {
  star: string;
  numbered: string;
  tilde: string;
  marker: string;
  dir: string;
} {
  const dir = tempDir();
  const node = `"${process.execPath}" "${fixture('argdump.mjs')}"`;
  const nine = [1, 2, 3, 4, 5, 6, 7, 8, 9];
  return {
    dir,
    marker: path.join(dir, 'marker.txt'),
    star: writeBatch(dir, 'star.cmd', `${node} %*`),
    numbered: writeBatch(
      dir,
      'numbered.cmd',
      `${node} ${nine.map((n) => `%${String(n)}`).join(' ')}`,
    ),
    tilde: writeBatch(dir, 'tilde.cmd', `${node} ${nine.map((n) => `"%~${String(n)}"`).join(' ')}`),
  };
}

async function argumentsSeen(file: string, values: string[]): Promise<unknown> {
  const result = await runProcess(plan({ kind: 'argv', command: file, args: values }), {
    mode: 'capture',
  });
  if (result.kind !== 'exit') {
    throw new Error(`${result.kind}: ${result.kind === 'spawn_error' ? result.message : ''}`);
  }
  expect(result.stderr.toString()).toBe('');
  return JSON.parse(result.stdout.toString('utf8'));
}

function chunks<T>(items: readonly T[], size: number): T[][] {
  const out: T[][] = [];
  for (let i = 0; i < items.length; i += size) out.push(items.slice(i, i + size));
  return out;
}

windowsOnly('Windows .cmd targets', () => {
  it('keeps every value one argument when the batch file forwards %*', async () => {
    const { star } = batchFiles();
    expect(await argumentsSeen(star, VALUES)).toEqual(VALUES);
  });

  it('keeps every value one argument through %1..%9', async () => {
    const { numbered } = batchFiles();
    for (const group of chunks(VALUES, 9)) {
      expect(await argumentsSeen(numbered, group)).toEqual(group);
    }
  });

  it('keeps every value one argument through "%~1".."%~9"', async () => {
    const { tilde } = batchFiles();
    for (const group of chunks(VALUES, 9)) {
      // The batch file always passes nine arguments; unused ones are empty strings.
      const padded = [...group, ...Array<string>(9 - group.length).fill('')];
      expect(await argumentsSeen(tilde, group)).toEqual(padded);
    }
  });

  it('starts a .cmd found by bare name through PATH and PATHEXT, in a folder with a space', async () => {
    const { dir } = batchFiles();
    expect(dir).toContain(' ');
    const env = { ...process.env, PATH: `${dir};${process.env['PATH'] ?? ''}` };
    const found = plan({ kind: 'argv', command: 'star', args: ['a b', '50%'] }, { env });
    expect(found.kind).toBe('spawn');
    const result = await runProcess(found, { mode: 'capture' });
    if (result.kind !== 'exit') throw new Error(result.kind);
    expect(JSON.parse(result.stdout.toString())).toEqual(['a b', '50%']);
  });

  it('never expands %VAR% from the environment, even one that is defined', async () => {
    const { star } = batchFiles();
    const result = await runProcess(
      plan({ kind: 'argv', command: star, args: ['%LIMITFUL_T4B_SECRET%'] }),
      {
        mode: 'capture',
        env: { LIMITFUL_T4B_SECRET: 'leaked' },
      },
    );
    if (result.kind !== 'exit') throw new Error(result.kind);
    expect(JSON.parse(result.stdout.toString())).toEqual(['%LIMITFUL_T4B_SECRET%']);
  });

  it('passes the exit code of the batch file through', async () => {
    const dir = tempDir();
    const file = writeBatch(dir, 'fail.cmd', 'exit /b 42');
    const result = await runProcess(plan({ kind: 'argv', command: file, args: [] }), {
      mode: 'capture',
    });
    expect(result).toMatchObject({ kind: 'exit', code: 42 });
  });

  it('refuses values that cmd.exe would read as commands, and starts nothing', async () => {
    const dir = tempDir();
    const marker = path.join(dir, 'ran.txt');
    const file = writeBatch(dir, 'mark.cmd', `echo started> "${marker}"`);
    for (const value of ['a"b&echo pwned>x.txt', 'a"b', 'line\nbreak', 'a"b|c"d']) {
      const result = await runProcess(plan({ kind: 'argv', command: file, args: [value] }), {
        mode: 'capture',
      });
      expect(result).toMatchObject({ kind: 'spawn_error', code: 126 });
      if (result.kind === 'spawn_error') expect(result.message).toContain('mark.cmd');
    }
    expect(existsSync(marker)).toBe(false);
  });

  it('runs a real npm shim (npm is a .cmd) and a local .bin shim', async () => {
    const npm = await runProcess(plan({ kind: 'argv', command: 'npm', args: ['--version'] }), {
      mode: 'capture',
    });
    if (npm.kind !== 'exit') throw new Error(npm.kind === 'spawn_error' ? npm.message : npm.kind);
    expect(npm.code).toBe(0);
    expect(npm.stdout.toString()).toMatch(/^\d+\.\d+\.\d+/);

    const bin = path.resolve(
      fixture('argdump.mjs'),
      '..',
      '..',
      '..',
      '..',
      'node_modules',
      '.bin',
    );
    const env = { ...process.env, PATH: `${bin};${process.env['PATH'] ?? ''}` };
    const tsc = await runProcess(
      plan({ kind: 'argv', command: 'tsc', args: ['--version'] }, { env }),
      {
        mode: 'capture',
      },
    );
    if (tsc.kind !== 'exit') throw new Error(tsc.kind === 'spawn_error' ? tsc.message : tsc.kind);
    expect(tsc.code).toBe(0);
    expect(tsc.stdout.toString()).toMatch(/Version \d/);
  });
});
