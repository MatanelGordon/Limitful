/** How many scopes may exist before unused ones are looked for. */
const FIRST_SWEEP = 64;

/**
 * Creates scopes by name on first use. A dynamic set of names does not grow
 * forever, because idle scopes are dropped and made again when needed.
 */
export class ScopeMap<
  Scope extends Readonly<{ isIdle: boolean; dispose(): void }>,
> {
  readonly #create: (name: string) => Scope;
  readonly #scopes = new Map<string, Scope>();
  #sweepAt = FIRST_SWEEP;

  constructor(create: (name: string) => Scope) {
    this.#create = create;
  }

  get(name: string): Scope {
    const known = this.#scopes.get(name);
    if (known !== undefined) return known;
    if (this.#scopes.size >= this.#sweepAt) this.#sweep();
    const scope = this.#create(name);
    this.#scopes.set(name, scope);
    return scope;
  }

  all(): readonly Scope[] {
    return Array.from(this.#scopes.values());
  }

  #sweep(): void {
    for (const [name, scope] of this.#scopes) {
      if (!scope.isIdle) continue;
      this.#scopes.delete(name);
      scope.dispose();
    }
    this.#sweepAt = Math.max(FIRST_SWEEP, this.#scopes.size * 2);
  }
}
