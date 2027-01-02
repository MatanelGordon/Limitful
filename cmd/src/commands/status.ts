// `limitful status`: show each sync of the selected profile, its shared limit and who is using it.
// It only reads Redis, and never joins a sync. Exit 0 when it could read, 2 when no sync is
// configured on this machine, 1 when Redis could not be reached. The url is never printed.

import { resolveConfig, type SyncConfig } from '../config/index.js';
import { classifyFailure } from '../sync/failure.js';
import { openReader, type SyncReader } from '../sync/index.js';
import { renderSync } from '../sync/status-render.js';
import { EXIT, type CommandHandler } from './context.js';

export interface StatusDeps {
  /** Opens a read-only view of one sync; tests pass a memory-backed one. */
  readonly openReader: (sync: SyncConfig) => SyncReader;
}

/** A `${...}` that expansion left alone: the sync is declared but not set up on this machine. */
function unresolved(text: string): boolean {
  return /(?<!\$)\$\{/.test(text);
}

export function createStatus(deps: StatusDeps): CommandHandler {
  return async (input) => {
    const { stdout, stderr } = input.io;
    const { parsed } = input;
    const resolution = resolveConfig({
      cwd: input.cwd,
      env: input.env,
      overrides: parsed.overrides,
      ...(parsed.profile !== undefined ? { profile: parsed.profile } : {}),
    });
    // `status` is about the syncs themselves, so "nothing uses this sync" and "a variable in its url
    // is unset" (both warnings about a `sync.*` key) are not news here: it prints the second one itself.
    for (const warning of resolution.warnings) {
      if (warning.key?.startsWith('sync.') === true) continue;
      stderr.write(`limitful: warning: ${warning.message}\n`);
    }
    const syncs = resolution.config.syncs;
    if (syncs.length === 0) {
      stderr.write(
        'limitful: no [[sync]] is configured, so there is no shared limit to show. Add one to limitful.toml (see `limitful config`).\n',
      );
      return EXIT.usage;
    }

    const idWidth = Math.max(...syncs.map((sync) => sync.id.length));
    let read = 0;
    let unreachable = 0;
    for (const sync of syncs) {
      if (unresolved(sync.url) || unresolved(sync.key)) {
        stdout.write(
          `sync ${sync.id.padEnd(idWidth)} key: ${sync.key} (url not set on this machine)\n`,
        );
        continue;
      }
      let reader: SyncReader | undefined;
      try {
        // Opening can fail too (a bad url); that is this sync's problem, not the run's.
        reader = deps.openReader(sync);
        const snapshot = await reader.read();
        stdout.write(`${renderSync(sync, snapshot, idWidth).join('\n')}\n`);
        read += 1;
      } catch (error) {
        stdout.write(
          `sync ${sync.id.padEnd(idWidth)} key: ${sync.key}   mode: ${sync.mode}   unreachable: ${classifyFailure(error)}\n`,
        );
        unreachable += 1;
      } finally {
        await reader?.close();
      }
    }

    if (unreachable > 0) return EXIT.failed;
    if (read === 0) {
      stderr.write(
        'limitful: no sync is set up on this machine: every [[sync]] still has an unset ${...} in its url or key.\n',
      );
      return EXIT.usage;
    }
    return EXIT.ok;
  };
}

export const runStatus = createStatus({ openReader: (sync) => openReader(sync) });
