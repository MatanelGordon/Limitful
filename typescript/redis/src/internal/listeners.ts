/** Callbacks that are told to ask a limit again. They take turns at being the first. */
export class Listeners {
  readonly #entries = new Set<Readonly<{ listener: () => void }>>();

  get size(): number {
    return this.#entries.size;
  }

  add(listener: () => void): () => void {
    const entry = { listener };
    this.#entries.add(entry);
    return () => {
      this.#entries.delete(entry);
    };
  }

  signal(): void {
    const entries = Array.from(this.#entries);
    const [first] = entries;
    if (first === undefined) return;
    this.#entries.delete(first);
    this.#entries.add(first);
    for (const { listener } of entries) listener();
  }
}
