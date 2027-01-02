// The flags that are also configuration keys, as a config layer in `limitful.toml` layout for
// `resolveConfig` (highest precedence). Which table a flag lands in depends on the command:
// `rate-controller` for `each`, `async-accumulator` for `batch`, the top level for `retry`.

import { formatDuration, type RawConfigLayer } from '../config/index.js';
import type { CommandName, ParsedFlags } from './types.js';

type Layer = Record<string, unknown>;

function put(target: Layer, key: string, value: unknown): void {
  if (value !== undefined) target[key] = value;
}

function eachTable(flags: ParsedFlags): Layer {
  const table: Layer = {};
  put(table, 'concurrency', flags.concurrency);
  put(table, 'rate', flags.rate);
  put(table, 'keep-going', flags.keepGoing);
  put(table, 'stream', flags.stream);
  put(table, 'retry-id', flags.retryId);
  put(table, 'sync-id', flags.syncId);
  return table;
}

function batchTable(flags: ParsedFlags): Layer {
  const table: Layer = {};
  put(table, 'watch', flags.watch === undefined ? undefined : [...flags.watch]);
  put(table, 'window', flags.window === 'off' ? 'off' : durationText(flags.window));
  put(table, 'max', flags.max);
  put(table, 'retry-id', flags.retryId);
  put(table, 'sync-id', flags.syncId);
  return table;
}

function durationText(ms: number | undefined): string | undefined {
  return ms === undefined ? undefined : formatDuration(ms);
}

export function buildOverrides(command: CommandName, flags: ParsedFlags): RawConfigLayer {
  const layer: Layer = {};
  const runs = command === 'each' || command === 'batch' || command === 'retry';
  if (runs) {
    put(layer, 'timeout', durationText(flags.timeoutMs));
    put(layer, 'shell', flags.shell);
  }
  const table =
    command === 'each' ? eachTable(flags) : command === 'batch' ? batchTable(flags) : {};
  if (Object.keys(table).length > 0) {
    layer[command === 'each' ? 'rate-controller' : 'async-accumulator'] = table;
  }
  return layer;
}

export function buildRetryFlags(flags: ParsedFlags): {
  attempts?: number;
  delayMs?: number;
  backoff?: 'fixed' | 'exponential';
  maxDelayMs?: number;
  retryOn?: readonly number[];
} {
  return {
    ...(flags.attempts !== undefined ? { attempts: flags.attempts } : {}),
    ...(flags.delayMs !== undefined ? { delayMs: flags.delayMs } : {}),
    ...(flags.backoff !== undefined ? { backoff: flags.backoff } : {}),
    ...(flags.maxDelayMs !== undefined ? { maxDelayMs: flags.maxDelayMs } : {}),
    ...(flags.retryOn !== undefined ? { retryOn: flags.retryOn } : {}),
  };
}
