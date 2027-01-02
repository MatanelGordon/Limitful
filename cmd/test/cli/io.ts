// A capturing CliIo for tests, and a temporary project directory with a limitful.toml in it.

import { mkdirSync, mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import path from 'node:path';
import { PassThrough } from 'node:stream';
import { afterEach } from 'vitest';
import type { CliIo } from '../../src/commands/index.js';

export interface Captured {
  readonly io: CliIo;
  readonly stdout: () => string;
  readonly stderr: () => string;
  readonly abort: () => void;
}

export interface IoOptions {
  readonly env?: Readonly<Record<string, string | undefined>>;
  readonly cwd?: string;
  readonly now?: () => number;
}

export function captureIo(options: IoOptions = {}): Captured {
  let out = '';
  let err = '';
  const controller = new AbortController();
  const io: CliIo = {
    stdout: {
      write: (text) => {
        out += text;
      },
    },
    stderr: {
      write: (text) => {
        err += text;
      },
    },
    stdin: new PassThrough(),
    env: options.env ?? {},
    cwd: options.cwd ?? process.cwd(),
    now: options.now ?? (() => 0),
    signal: controller.signal,
  };
  return {
    io,
    stdout: () => out,
    stderr: () => err,
    abort: () => {
      controller.abort();
    },
  };
}

const created: string[] = [];

afterEach(() => {
  for (const dir of created.splice(0)) rmSync(dir, { recursive: true, force: true });
});

export interface Project {
  /** The project directory (real, so it works with the real file system). */
  readonly dir: string;
  /** Environment that keeps the per-user file out of the way. */
  readonly env: Record<string, string>;
  readonly file: string;
}

/** A temp directory holding `limitful.toml` with the given text (and any extra files). */
export function makeProject(toml: string, extra: Readonly<Record<string, string>> = {}): Project {
  const root = mkdtempSync(path.join(tmpdir(), 'limitful-cli-'));
  created.push(root);
  const dir = path.join(root, 'project');
  const home = path.join(root, 'home');
  mkdirSync(dir);
  mkdirSync(home);
  const file = path.join(dir, 'limitful.toml');
  writeFileSync(file, toml, 'utf8');
  for (const [name, text] of Object.entries(extra)) writeFileSync(path.join(dir, name), text);
  return { dir, file, env: { HOME: home, APPDATA: home, USERPROFILE: home } };
}
