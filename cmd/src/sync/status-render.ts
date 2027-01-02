// The text `limitful status` prints for one sync (README "Seeing the shared limit"). Pure: it takes
// the sync and what was read from the backend. Durations are measured on the backend's own clock
// (`snapshot.now`), so a machine whose clock is off does not skew them.

import type { SyncConfig } from '../config/index.js';
import { divideLimit, machineOf } from './share.js';
import type { SyncSnapshot } from './types.js';

const two = (value: number): string => String(value).padStart(2, '0');

/** How long a claim has run: `0m41s`, `4m12s`, `1h02m05s`. */
export function formatAge(ms: number): string {
  const total = Math.max(0, Math.floor(ms / 1000));
  const hours = Math.floor(total / 3600);
  const minutes = Math.floor((total % 3600) / 60);
  const seconds = total % 60;
  return hours > 0
    ? `${String(hours)}h${two(minutes)}m${two(seconds)}s`
    : `${String(minutes)}m${two(seconds)}s`;
}

/** How long ago a machine was last seen: `2s`, or `1m05s` from a minute on. */
export function formatSeen(ms: number): string {
  const total = Math.max(0, Math.floor(ms / 1000));
  return total < 60 ? `${String(total)}s` : formatAge(ms);
}

interface Machine {
  readonly name: string;
  readonly running: number;
  readonly oldest: number | undefined;
  readonly lastSeen: number | undefined;
  /** The live processes of this machine (`<machine>/<instance>`). */
  readonly processes: readonly string[];
}

function collectMachines(snapshot: SyncSnapshot): Machine[] {
  const byName = new Map<
    string,
    { running: number; oldest?: number; lastSeen?: number; processes: string[] }
  >();
  const entry = (name: string) => {
    let value = byName.get(name);
    if (value === undefined) {
      value = { running: 0, processes: [] };
      byName.set(name, value);
    }
    return value;
  };
  for (const member of snapshot.members) {
    const machine = entry(machineOf(member.name));
    machine.processes.push(member.name);
    machine.lastSeen = Math.max(machine.lastSeen ?? member.lastSeen, member.lastSeen);
  }
  for (const claim of snapshot.claims) {
    const machine = entry(machineOf(claim.owner));
    machine.running += 1;
    machine.oldest = Math.min(machine.oldest ?? claim.startedAt, claim.startedAt);
  }
  return [...byName].map(([name, value]) => ({
    name,
    running: value.running,
    oldest: value.oldest,
    lastSeen: value.lastSeen,
    processes: value.processes,
  }));
}

const byName = (a: { name: string }, b: { name: string }): number => a.name.localeCompare(b.name);

function groupLines(
  snapshot: SyncSnapshot,
  describe: (name: string, limit: number, inUse: number) => string,
): string[] {
  const groups = [...(snapshot.meta?.groups ?? [])].sort(
    (a, b) => (snapshot.groupUse[b.name] ?? 0) - (snapshot.groupUse[a.name] ?? 0) || byName(a, b),
  );
  const width = Math.max(0, ...groups.map((group) => group.name.length));
  return groups.map(
    (group) =>
      `  group ${group.name.padEnd(width)}    ${describe(group.name, group.limit, snapshot.groupUse[group.name] ?? 0)}`,
  );
}

function head(sync: SyncConfig, idWidth: number, tail: string): string {
  return `sync ${sync.id.padEnd(idWidth)} key: ${sync.key}   mode: ${sync.mode}   ${tail}`;
}

function seenText(machine: Machine, now: number): string {
  return `(live, last seen ${formatSeen(now - (machine.lastSeen ?? now))} ago)`;
}

function renderLoose(sync: SyncConfig, snapshot: SyncSnapshot, idWidth: number): string[] {
  const machines = collectMachines(snapshot)
    .filter((machine) => machine.lastSeen !== undefined)
    .sort(byName);
  const limit = snapshot.meta?.limit;
  const live = snapshot.members.map((member) => member.name);
  const width = Math.max(0, ...machines.map((machine) => machine.name.length));
  const limitText = limit === undefined ? 'not recorded yet' : String(limit);
  return [
    head(sync, idWidth, `limit: ${limitText}   machines: ${String(machines.length)}`),
    ...groupLines(snapshot, (_, groupLimit) => `limit ${String(groupLimit)}`),
    ...machines.map((machine) => {
      const share =
        limit === undefined
          ? ''
          : `share ${String(
              machine.processes.reduce((total, name) => total + divideLimit(limit, live, name), 0),
            )}   `;
      return `  ${machine.name.padEnd(width)}   ${share}${seenText(machine, snapshot.now)}`;
    }),
  ];
}

function renderBatch(sync: SyncConfig, snapshot: SyncSnapshot, idWidth: number): string[] {
  const holders = collectMachines(snapshot)
    .filter((machine) => machine.running > 0)
    .sort(byName)
    .map(
      (machine) =>
        `${machine.name} (${formatAge(snapshot.now - (machine.oldest ?? snapshot.now))})`,
    );
  return [head(sync, idWidth, `held by: ${holders.length === 0 ? 'nobody' : holders.join(', ')}`)];
}

function renderAccurate(sync: SyncConfig, snapshot: SyncSnapshot, idWidth: number): string[] {
  const machines = collectMachines(snapshot).sort((a, b) => b.running - a.running || byName(a, b));
  const width = Math.max(0, ...machines.map((machine) => machine.name.length));
  const limitText = snapshot.meta === undefined ? 'not recorded yet' : String(snapshot.meta.limit);
  return [
    head(sync, idWidth, `limit: ${limitText}   in use: ${String(snapshot.claims.length)}`),
    ...groupLines(snapshot, (_, limit, inUse) => `${String(inUse)} of ${String(limit)}`),
    ...machines.map((machine) => {
      const name = `  ${machine.name.padEnd(width)}   ${String(machine.running)} running`;
      const oldest =
        machine.oldest === undefined ? '' : `   oldest ${formatAge(snapshot.now - machine.oldest)}`;
      const note =
        machine.lastSeen === undefined
          ? '   (no heartbeat)'
          : machine.running === 0
            ? `   ${seenText(machine, snapshot.now)}`
            : '';
      return `${name}${oldest}${note}`;
    }),
  ];
}

/** The lines for one sync. `idWidth` is the longest sync id, so the `key:` columns line up. */
export function renderSync(sync: SyncConfig, snapshot: SyncSnapshot, idWidth: number): string[] {
  if (sync.mode === 'loose') return renderLoose(sync, snapshot, idWidth);
  if (snapshot.meta?.kind === 'batch') return renderBatch(sync, snapshot, idWidth);
  return renderAccurate(sync, snapshot, idWidth);
}
