import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { afterAll } from 'vitest';
import { planProcess } from '../../src/exec/plan.js';
import type {
  OutputSinks,
  PlanContext,
  ProcessPlan,
  ProcessSpec,
  Timers,
} from '../../src/exec/types.js';

export const fixture = (name: string): string =>
  fileURLToPath(new URL(`../fixtures/proc/${name}`, import.meta.url));

export const realContext = (extra: Partial<PlanContext> = {}): PlanContext => ({
  platform: process.platform,
  env: process.env,
  cwd: process.cwd(),
  ...extra,
});

export const plan = (spec: ProcessSpec, extra: Partial<PlanContext> = {}): ProcessPlan =>
  planProcess(spec, realContext(extra));

/** A plan that runs a fixture script with the current node. */
export const nodePlan = (script: string, ...args: string[]): ProcessPlan =>
  plan({ kind: 'argv', command: process.execPath, args: [fixture(script), ...args] });

/** A temporary directory removed when the test file ends. `name` is joined to keep spaces in paths. */
const made: string[] = [];
export function tempDir(prefix = 'limitful exec '): string {
  const dir = mkdtempSync(path.join(tmpdir(), prefix));
  made.push(dir);
  return dir;
}
afterAll(() => {
  for (const dir of made.splice(0)) rmSync(dir, { recursive: true, force: true });
});

export async function waitFor<T>(
  probe: () => T | undefined | false,
  what: string,
  limitMs = 20_000,
): Promise<T> {
  const start = Date.now();
  for (;;) {
    const value = probe();
    if (value !== undefined && value !== false) return value;
    if (Date.now() - start > limitMs) throw new Error(`timed out waiting for ${what}`);
    await new Promise((resolve) => setTimeout(resolve, 15));
  }
}

export function isAlive(pid: number): boolean {
  try {
    process.kill(pid, 0);
    return true;
  } catch (error) {
    return (error as NodeJS.ErrnoException).code === 'EPERM';
  }
}

export const waitUntilGone = (pid: number, what: string): Promise<true> =>
  waitFor(() => !isAlive(pid) || undefined, `${what} (pid ${String(pid)}) to exit`).then(
    () => true,
  );

export function killQuietly(pid: number): void {
  try {
    process.kill(pid, 'SIGKILL');
  } catch {
    // already gone
  }
}

/** Timers that only run when the test says so; `now` advances by `tick` per call. */
export function fakeTimers(tick = 5) {
  let clock = 0;
  const pending: { ms: number; fn: () => void; live: boolean }[] = [];
  const timers: Timers = {
    now: () => (clock += tick),
    after(ms, fn) {
      const entry = { ms, fn, live: true };
      pending.push(entry);
      return () => {
        entry.live = false;
      };
    },
  };
  return {
    timers,
    /** Delays of the timers that are still armed. */
    armed: () => pending.filter((p) => p.live).map((p) => p.ms),
    /** Run the first armed timer with this delay. */
    fire(ms: number) {
      const entry = pending.find((p) => p.live && p.ms === ms);
      if (entry === undefined) throw new Error(`no armed timer for ${String(ms)} ms`);
      entry.live = false;
      entry.fn();
    },
  };
}

export function memorySinks() {
  const out: Buffer[] = [];
  const err: Buffer[] = [];
  const sink = (into: Buffer[]) => ({
    write(chunk: string | Uint8Array, callback?: (error?: Error | null) => void) {
      into.push(Buffer.from(chunk));
      callback?.(null);
      return true;
    },
  });
  const sinks: OutputSinks = { stdout: sink(out), stderr: sink(err) };
  return {
    sinks,
    stdout: () => Buffer.concat(out).toString('utf8'),
    stderr: () => Buffer.concat(err).toString('utf8'),
  };
}
