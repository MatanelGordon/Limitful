/** Remembers the latest entries and forgets the oldest ones, so its size is bounded. */
export class RecentMap<Value> {
  readonly #capacity: number;
  readonly #entries = new Map<string, Value>();

  constructor(capacity: number) {
    this.#capacity = capacity;
  }

  copy(): RecentMap<Value> {
    const copy = new RecentMap<Value>(this.#capacity);
    for (const [key, value] of this.#entries) copy.#entries.set(key, value);
    return copy;
  }

  values(): Iterable<Value> {
    return this.#entries.values();
  }

  get(key: string): Value | undefined {
    return this.#entries.get(key);
  }

  set(key: string, value: Value): void {
    this.#entries.set(key, value);
    if (this.#entries.size > this.#capacity) {
      for (const oldest of this.#entries.keys()) {
        this.#entries.delete(oldest);
        break;
      }
    }
  }

  delete(key: string): void {
    this.#entries.delete(key);
  }
}
