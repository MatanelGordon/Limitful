// The internal form of configuration while layers are merged: a flat list of leaf entries, each
// with the path it sits at and where it came from. Merging layers is then "later entry wins".

import type { ValueSource } from './types.js';

export type Value = string | number | boolean | readonly string[] | readonly number[];

export interface Entry {
  /** `['rate-controller', 'concurrency']`, `['retry', 'patient', 'attempts']`, `['params', 'crf']`. */
  readonly path: readonly string[];
  readonly value: Value;
  readonly source: ValueSource;
  /** The text before `${...}` injection, when injection changed it. */
  readonly raw?: string | readonly string[];
}

const SEPARATOR = '\u0000';

export function pathKey(path: readonly string[]): string {
  return path.join(SEPARATOR);
}

/** Later entries replace earlier ones at the same path; first-seen order is kept. */
export function mergeEntries(layers: readonly (readonly Entry[])[]): Entry[] {
  const merged = new Map<string, Entry>();
  for (const layer of layers) {
    for (const entry of layer) merged.set(pathKey(entry.path), entry);
  }
  return [...merged.values()];
}

/** Read access to a merged entry list. */
export class EntryIndex {
  private readonly byPath: ReadonlyMap<string, Entry>;

  constructor(readonly entries: readonly Entry[]) {
    this.byPath = new Map(entries.map((entry) => [pathKey(entry.path), entry]));
  }

  get(path: readonly string[]): Entry | undefined {
    return this.byPath.get(pathKey(path));
  }

  /** The distinct next segments below `prefix`, in first-seen order. */
  children(prefix: readonly string[]): string[] {
    const seen = new Set<string>();
    for (const { path } of this.entries) {
      if (path.length <= prefix.length) continue;
      if (prefix.every((segment, index) => path[index] === segment)) {
        seen.add(path[prefix.length] as string);
      }
    }
    return [...seen];
  }
}

/** A segment given to an `[[retry]]` entry without an id. */
export function isAnonymous(segment: string): boolean {
  return segment.startsWith('#');
}
