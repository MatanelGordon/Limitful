// Ending a process and everything it started.
//
// POSIX: the command is started as a process-group leader (`detached`), so one signal to the
// negative pid reaches the whole tree. SIGTERM first, SIGKILL after a grace period.
// Windows: there are no groups; `taskkill /PID <pid> /T /F` walks and ends the tree. It is
// forceful from the start on purpose: a console program has no window to receive the polite
// request (`taskkill` without /F fails with "can only be terminated forcefully"), so a grace
// period would only delay the same result.

import { spawn, type ChildProcess } from 'node:child_process';
import path from 'node:path';
import type { Timers } from './types.js';

export interface KillTarget {
  readonly child: ChildProcess;
  readonly platform: NodeJS.Platform;
  /** The command is a process-group leader (POSIX only). */
  readonly groupLeader: boolean;
  readonly graceMs: number;
  readonly timers: Timers;
  /** True once the command has exited. */
  readonly hasExited: () => boolean;
}

function signalQuietly(send: () => void): void {
  try {
    send();
  } catch (error) {
    // ESRCH: it is already gone, which is what we wanted.
    if ((error as NodeJS.ErrnoException).code !== 'ESRCH') throw error;
  }
}

function killPosix(target: KillTarget): void {
  const pid = target.child.pid;
  if (pid === undefined) return;
  const send = (signal: NodeJS.Signals): void => {
    signalQuietly(() => {
      if (target.groupLeader) process.kill(-pid, signal);
      else target.child.kill(signal);
    });
  };
  send('SIGTERM');
  // Stragglers that ignore SIGTERM are forced once the grace period is over. A group is
  // swept even when its leader already left; a lone child only if it is still running.
  target.timers.after(target.graceMs, () => {
    if (target.groupLeader || !target.hasExited()) send('SIGKILL');
  });
}

function taskkillPath(): string {
  const root = process.env['SystemRoot'] ?? process.env['SYSTEMROOT'] ?? 'C:\\Windows';
  return path.win32.join(root, 'System32', 'taskkill.exe');
}

function killWindows(target: KillTarget): void {
  const pid = target.child.pid;
  if (pid === undefined) return;
  const fallback = (): void => {
    if (!target.hasExited()) target.child.kill();
  };
  const killer = spawn(taskkillPath(), ['/PID', String(pid), '/T', '/F'], {
    stdio: 'ignore',
    windowsHide: true,
  });
  killer.on('error', fallback);
  killer.on('exit', (code) => {
    // 128: the process was already gone. Anything else while it still runs: end it alone.
    if (code !== 0 && code !== 128) fallback();
  });
}

/** Ask the tree to end. Returns at once; the caller waits for the command's own exit. */
export function killTree(target: KillTarget): void {
  if (target.platform === 'win32') killWindows(target);
  else killPosix(target);
}
