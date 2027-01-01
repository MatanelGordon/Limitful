/** Something a {@link Heap} can hold. Only the heap changes `index`. */
export type HeapEntry = {
  /** Position in the heap, or -1 while it is not in one. */
  index: number;
};

/** Keeps the entry that goes first at hand, and can remove any other one cheaply. */
export class Heap<Entry extends HeapEntry> {
  readonly #entries: Entry[] = [];
  readonly #isBefore: (a: Entry, b: Entry) => boolean;

  constructor(isBefore: (a: Entry, b: Entry) => boolean) {
    this.#isBefore = isBefore;
  }

  get size(): number {
    return this.#entries.length;
  }

  get first(): Entry | undefined {
    return this.#entries[0];
  }

  add(entry: Entry): void {
    entry.index = this.#entries.length;
    this.#entries.push(entry);
    this.#up(entry);
  }

  /** Returns false if the entry was not in the heap. */
  remove(entry: Entry): boolean {
    if (entry.index < 0) return false;
    const last = this.#entries.pop() as Entry;
    if (last !== entry) {
      last.index = entry.index;
      this.#entries[last.index] = last;
      this.#up(last);
      this.#down(last);
    }
    entry.index = -1;
    return true;
  }

  clear(): void {
    for (const entry of this.#entries) entry.index = -1;
    this.#entries.length = 0;
  }

  #up(entry: Entry): void {
    while (entry.index > 0) {
      const parent = this.#entries[(entry.index - 1) >> 1] as Entry;
      if (!this.#isBefore(entry, parent)) return;
      this.#swap(entry, parent);
    }
  }

  #down(entry: Entry): void {
    for (;;) {
      const left = this.#entries[entry.index * 2 + 1];
      const right = this.#entries[entry.index * 2 + 2];
      const child =
        left !== undefined && right !== undefined && this.#isBefore(right, left)
          ? right
          : left;
      if (child === undefined || !this.#isBefore(child, entry)) return;
      this.#swap(child, entry);
    }
  }

  #swap(a: Entry, b: Entry): void {
    const index = a.index;
    a.index = b.index;
    b.index = index;
    this.#entries[a.index] = a;
    this.#entries[b.index] = b;
  }
}
