// `limitful config`: the resolved configuration as text, with the source of every value.
//
// What it must never do is leak a secret, because people paste this output into chats and
// issues: a value that came from `${...}` injection is shown as the reference, a sync `url` is
// `<hidden>`, and the values of `env` and of the env-file are never printed.

import { formatDuration } from '../duration.js';
import { formatValue } from './format.js';
import type {
  AsyncAccumulatorConfig,
  ConfigSources,
  RateControllerConfig,
  ResolvedConfig,
  RetryPolicy,
  SourceInfo,
  SyncConfig,
  ValueSource,
} from './types.js';

const HIDDEN = '<hidden>';

function describeSource(source: ValueSource): string {
  switch (source.kind) {
    case 'file':
      return source.line === undefined ? source.file : `${source.file}:${String(source.line)}`;
    case 'env-file':
      return `env-file ${source.file}${source.line === undefined ? '' : `:${String(source.line)}`}`;
    case 'env':
      return `env ${source.variable}`;
    case 'flag':
      return 'command line';
    case 'default':
      return 'default';
  }
}

class Printer {
  private readonly lines: string[] = [];

  constructor(private readonly sources: ConfigSources) {}

  heading(indent: number, key: string): void {
    this.lines.push(`${' '.repeat(indent)}${key}:`);
  }

  /** One `key: value  (source)` line; a recorded `${...}` reference replaces the value. */
  value(
    indent: number,
    key: string,
    sourceKey: string,
    value: string,
    mode: 'show' | 'hide' = 'show',
  ): void {
    const info: SourceInfo | undefined = this.sources[sourceKey];
    const shown = info?.reference !== undefined ? info.reference : mode === 'hide' ? HIDDEN : value;
    const origin = info === undefined ? 'unknown' : describeSource(info.source);
    this.lines.push(`${' '.repeat(indent)}${key}: ${shown}  (${origin})`);
  }

  /** A value that is never shown, not even as its reference. */
  hidden(indent: number, key: string, sourceKey: string): void {
    const info: SourceInfo | undefined = this.sources[sourceKey];
    const origin = info === undefined ? 'unknown' : describeSource(info.source);
    this.lines.push(`${' '.repeat(indent)}${key}: ${HIDDEN}  (${origin})`);
  }

  has(sourceKey: string): boolean {
    return this.sources[sourceKey] !== undefined;
  }

  kindOf(sourceKey: string): ValueSource['kind'] | undefined {
    return this.sources[sourceKey]?.source.kind;
  }

  toString(): string {
    return `${this.lines.join('\n')}\n`;
  }
}

function printRateController(out: Printer, rc: RateControllerConfig): void {
  const p = 'rate-controller';
  out.heading(0, p);
  out.value(2, 'concurrency', `${p}.concurrency`, String(rc.concurrency));
  if (rc.rate !== undefined)
    out.value(2, 'rate', `${p}.rate`, formatValue(`${String(rc.rate.count)}/${rc.rate.unit}`));
  if (rc.command !== undefined) out.value(2, 'command', `${p}.command`, formatValue(rc.command));
  out.value(2, 'keep-going', `${p}.keep-going`, String(rc.keepGoing));
  out.value(2, 'stream', `${p}.stream`, String(rc.stream));
  if (rc.retryId !== undefined) out.value(2, 'retry-id', `${p}.retry-id`, formatValue(rc.retryId));
  if (rc.syncId !== undefined) out.value(2, 'sync-id', `${p}.sync-id`, formatValue(rc.syncId));
  if (rc.defaultGroup !== undefined)
    out.value(2, 'default-group', `${p}.default-group`, formatValue(rc.defaultGroup));
  if (rc.groups.length === 0) return;
  out.heading(2, 'groups');
  for (const group of rc.groups) {
    const g = `${p}.groups.${group.name}`;
    out.heading(4, group.name);
    if (out.has(`${g}.match`)) out.value(6, 'match', `${g}.match`, formatValue(group.match));
    out.value(6, 'concurrency', `${g}.concurrency`, String(group.concurrency));
    if (group.retryId !== undefined)
      out.value(6, 'retry-id', `${g}.retry-id`, formatValue(group.retryId));
    printParams(out, 6, group.params, `${g}.params`);
    if (out.has(`${g}.args`)) out.value(6, 'args', `${g}.args`, formatValue(group.args));
  }
}

function printParams(
  out: Printer,
  indent: number,
  params: Readonly<Record<string, string>>,
  prefix: string,
): void {
  const names = Object.keys(params).sort();
  if (names.length === 0) return;
  out.heading(indent, 'params');
  for (const name of names) {
    const key = `${prefix}.${name}`;
    const fromEnvironment = out.kindOf(key) === 'env';
    out.value(indent + 2, name, key, formatValue(params[name]), fromEnvironment ? 'hide' : 'show');
  }
}

function printAccumulator(out: Printer, ac: AsyncAccumulatorConfig): void {
  const p = 'async-accumulator';
  out.heading(0, p);
  out.value(2, 'watch', `${p}.watch`, formatValue(ac.watch));
  out.value(
    2,
    'window',
    `${p}.window`,
    ac.windowMs === 'off' ? formatValue('off') : formatValue(formatDuration(ac.windowMs)),
  );
  out.value(2, 'max', `${p}.max`, String(ac.max));
  if (ac.command !== undefined) out.value(2, 'command', `${p}.command`, formatValue(ac.command));
  if (ac.retryId !== undefined) out.value(2, 'retry-id', `${p}.retry-id`, formatValue(ac.retryId));
  if (ac.syncId !== undefined) out.value(2, 'sync-id', `${p}.sync-id`, formatValue(ac.syncId));
}

function printRetries(out: Printer, retries: readonly RetryPolicy[]): void {
  if (retries.length === 0) return;
  out.heading(0, 'retry');
  let anonymous = 0;
  for (const retry of retries) {
    let display = retry.id;
    if (display === undefined) {
      anonymous += 1;
      display = `#${String(anonymous)}`;
    }
    const p = `retry.${display}`;
    out.heading(2, display);
    out.value(4, 'attempts', `${p}.attempts`, String(retry.attempts));
    if (retry.delayMs !== undefined)
      out.value(4, 'delay', `${p}.delay`, formatValue(formatDuration(retry.delayMs)));
    out.value(4, 'backoff', `${p}.backoff`, formatValue(retry.backoff));
    if (retry.maxDelayMs !== undefined)
      out.value(4, 'max-delay', `${p}.max-delay`, formatValue(formatDuration(retry.maxDelayMs)));
    if (retry.retryOn !== undefined)
      out.value(4, 'retry-on', `${p}.retry-on`, `[${retry.retryOn.join(', ')}]`);
  }
}

function printSyncs(out: Printer, syncs: readonly SyncConfig[]): void {
  if (syncs.length === 0) return;
  out.heading(0, 'sync');
  for (const sync of syncs) {
    const p = `sync.${sync.id}`;
    out.heading(2, sync.id);
    out.value(4, 'backend', `${p}.backend`, formatValue(sync.backend));
    // The url holds credentials: never printed, not even as its reference.
    out.hidden(4, 'url', `${p}.url`);
    out.value(4, 'key', `${p}.key`, formatValue(sync.key));
    out.value(4, 'mode', `${p}.mode`, formatValue(sync.mode));
  }
}

/** The resolved configuration and where each value came from, in a fixed order. */
export function renderConfig(config: ResolvedConfig, sources: ConfigSources): string {
  const out = new Printer(sources);
  if (config.profile === undefined) out.value(0, 'profile', 'profile', '(none)');
  else out.value(0, 'profile', 'profile', formatValue(config.profile));
  if (config.timeoutMs !== undefined)
    out.value(0, 'timeout', 'timeout', formatValue(formatDuration(config.timeoutMs)));
  out.value(0, 'shell', 'shell', formatValue(config.shell));
  out.value(0, 'machine', 'machine', formatValue(config.machine));
  if (config.envFiles !== undefined && config.envFiles.length > 0) {
    out.value(0, 'env-file', 'env-file', formatValue(config.envFiles));
  }
  const envNames = Object.keys(config.env).sort();
  if (envNames.length > 0) {
    out.heading(0, 'env');
    for (const name of envNames) out.value(2, name, `env.${name}`, HIDDEN, 'hide');
  }
  printParams(out, 0, config.params, 'params');
  printRateController(out, config.rateController);
  printAccumulator(out, config.asyncAccumulator);
  printRetries(out, config.retries);
  printSyncs(out, config.syncs);
  return out.toString();
}
