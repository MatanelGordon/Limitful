import type {
  ClaimDecision,
  Duration,
  GrantedClaim,
  InMemorySynchronization,
  SynchronizationClaim,
} from "limitful";
import { Listeners } from "./listeners.js";
import type { Membership } from "./membership.js";

/** In-memory limits, divided by a number of processes that is sampled now and then. */
export class LooseScopes {
  readonly #membership: Membership;
  readonly #local: InMemorySynchronization;
  readonly #resampleEvery: Duration;
  readonly #shareListeners = new Listeners();
  #sample: Readonly<{ instances: number; at: number }> | undefined;
  #isClosed = false;

  constructor(
    membership: Membership,
    local: InMemorySynchronization,
    resampleEvery: Duration,
  ) {
    this.#membership = membership;
    this.#local = local;
    this.#resampleEvery = resampleEvery;
  }

  get instances(): number | undefined {
    return this.#sample?.instances;
  }

  async claim(
    name: string,
    request: SynchronizationClaim,
  ): Promise<ClaimDecision | undefined> {
    await this.#membership.ready();
    if (this.#isClosed) return undefined;
    const before = this.instances;
    this.#resampleIfDue();
    // A share that has grown is news to every waiting job, not just this one.
    if ((this.instances ?? 0) < (before ?? 0)) this.#shareListeners.signal();
    const answer = await this.#local
      .scope(name)
      .claim(request, { signal: NEVER });
    const decision = answer.orThrow();
    if (decision.type === "granted") {
      const coordinated = this.#membership.health === "healthy";
      return { type: "granted", claim: { ...decision.claim, coordinated } };
    }
    // The next sample may leave more room than is known now.
    const untilSample = this.#dueAt - this.#now;
    const { retry } = decision;
    const delay =
      retry.type === "after" ? Math.min(retry.delay, untilSample) : untilSample;
    return {
      type: "denied",
      retry: { type: "after", delay: Math.max(1, delay) as Duration },
    };
  }

  async release(name: string, claim: GrantedClaim): Promise<void> {
    await this.#local.scope(name).release(claim, { signal: NEVER });
  }

  onChange(name: string, listener: () => void): () => void {
    const stopLocal = this.#local.scope(name).onChange(listener);
    const stopShare = this.#shareListeners.add(listener);
    return () => {
      stopLocal();
      stopShare();
    };
  }

  healthChanged(): void {
    // Back from an outage, the divisor of before it is no longer worth keeping.
    if (this.#membership.health === "healthy") this.#resample();
    this.#shareListeners.signal();
  }

  async close(): Promise<void> {
    this.#isClosed = true;
    await this.#local.close();
  }

  get #now(): number {
    return this.#membership.connection.clock.now();
  }

  get #dueAt(): number {
    return (this.#sample?.at ?? this.#now) + this.#resampleEvery;
  }

  #resampleIfDue(): void {
    if (this.#sample === undefined || this.#now >= this.#dueAt) {
      this.#resample();
    }
  }

  #resample(): void {
    const { health, instances } = this.#membership;
    if (instances === undefined) return;
    // While Redis is away, the share of this process may only shrink.
    const atLeast = health === "healthy" ? 1 : (this.instances ?? 1);
    this.#sample = { instances: Math.max(instances, atLeast), at: this.#now };
  }
}

/** Local answers are immediate, so there is nothing to abort. */
const NEVER = new AbortController().signal;
