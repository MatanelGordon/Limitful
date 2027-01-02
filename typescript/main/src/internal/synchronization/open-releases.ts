import type { SynchronizationScope } from "../../synchronization/types.js";

/** Gives up one open release. It then calls `remove` with itself. */
type GiveUp = () => void;

/** The open releases of one scope, each set the oldest first. */
export type ScopeReleases = Readonly<{
  /** Of claims the backend surely holds. */
  held: Set<GiveUp>;
  maybeHeld: Set<GiveUp>;
}>;

export const openCountOf = ({ held, maybeHeld }: ScopeReleases): number =>
  held.size + maybeHeld.size;

/**
 * Counts the open releases per scope. With more than `mostKept` of them, the
 * scope with the most gives one up: first one of a claim the backend never
 * confirmed, then the oldest. So a scope with few keeps its own.
 */
export class OpenReleases {
  readonly #mostKept: number;
  readonly #scopes = new WeakMap<SynchronizationScope, ScopeReleases>();
  /**
   * The scopes with open releases by how many they have, each set in the order
   * they got there. A count only ever changes by one, so the largest is found
   * without looking through the scopes.
   */
  readonly #bySize = new Map<number, Set<ScopeReleases>>();
  #largest = 0;
  #total = 0;

  constructor(mostKept: number) {
    this.#mostKept = mostKept;
  }

  of(scope: SynchronizationScope): ScopeReleases {
    let releases = this.#scopes.get(scope);
    if (releases === undefined) {
      releases = { held: new Set(), maybeHeld: new Set() };
      this.#scopes.set(scope, releases);
    }
    return releases;
  }

  add(releases: ScopeReleases, isHeld: boolean, giveUp: GiveUp): void {
    const before = openCountOf(releases);
    (isHeld ? releases.held : releases.maybeHeld).add(giveUp);
    this.#total++;
    this.#move(releases, before, before + 1);
    if (this.#total <= this.#mostKept) return;
    const [largest] = this.#bySize.get(this.#largest) ?? [];
    if (largest === undefined) return;
    const { held, maybeHeld } = largest;
    const [victim] = maybeHeld.size > 0 ? maybeHeld : held;
    victim?.();
  }

  remove(releases: ScopeReleases, giveUp: GiveUp): void {
    const before = openCountOf(releases);
    if (!releases.held.delete(giveUp) && !releases.maybeHeld.delete(giveUp)) {
      return;
    }
    this.#total--;
    this.#move(releases, before, before - 1);
  }

  #move(releases: ScopeReleases, from: number, to: number): void {
    const left = this.#bySize.get(from);
    left?.delete(releases);
    if (left?.size === 0) this.#bySize.delete(from);
    if (to > 0) {
      const joined = this.#bySize.get(to);
      if (joined === undefined) this.#bySize.set(to, new Set([releases]));
      else joined.add(releases);
    }
    if (to > this.#largest || !this.#bySize.has(this.#largest)) {
      this.#largest = to;
    }
  }
}
