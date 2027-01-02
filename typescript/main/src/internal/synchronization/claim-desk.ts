import type { Clock } from "../../clock.js";
import type { Duration } from "../../duration.js";
import { createInMemorySynchronization } from "../../synchronization/in-memory.js";
import type {
  ClaimDecision,
  ClaimIdentity,
  CoordinatedSnapshot,
  GrantedClaim,
  InMemoryScope,
  SynchronizationClaim,
  SynchronizationScope,
} from "../../synchronization/types.js";
import type { Effects } from "../effects.js";
import type { Job } from "../job.js";
import type { EventBody } from "../reporter.js";
import { readDecision, readRelease } from "./read-answer.js";

/** Connects a scheduler to a synchronization scope. */
export type ClaimSource = Readonly<{
  scope: SynchronizationScope;
  clock: Clock;
  /** A concurrency claim ends with its task. A spent rate credit never comes back. */
  heldWhileRunning: boolean;
  describe: (
    identity: ClaimIdentity,
    job: Readonly<{ cost: number }>,
    lane: number,
  ) => SynchronizationClaim;
}>;

type Hooks = Readonly<{
  /** A denied claim may succeed now. */
  onCapacity: () => void;
  announce: (event: EventBody) => void;
}>;

type Answer<Value> =
  | Readonly<{ ok: true; value: Value }>
  | Readonly<{ ok: false; error: unknown }>;

/** A grant together with the request behind it, because the scope may return any claim. */
export type Grant = Readonly<{
  request: SynchronizationClaim;
  claim: GrantedClaim;
}>;

/** What the scope, or the local share in its place, decided about a job. */
export type Permission =
  | Readonly<{ type: "granted"; grant: Grant }>
  | Extract<ClaimDecision, Readonly<{ type: "denied" }>>;

/** Nothing stands in the way of asking again at once. */
const ASK_AGAIN: Permission = {
  type: "denied",
  retry: { type: "after", delay: 0 as Duration },
};

/**
 * Asks a scope for permission and gives it back, whatever the scope does.
 *
 * A scope is user code. If it throws, rejects or answers nonsense, a local
 * share of the limit decides instead, so a lost scope never stops work. The
 * share counts every grant of the scope too, which is why it can take over at
 * any time.
 */
export class ClaimDesk {
  /** Jobs the scope is deciding on, also if their caller has left. */
  readonly deciding = new Set<Job>();
  readonly #source: ClaimSource;
  readonly #controllerId: string;
  readonly #effects: Effects;
  readonly #hooks: Hooks;
  readonly #local: InMemoryScope;
  readonly #stopping = new AbortController();
  readonly #stopListening: () => void;
  #reservations = 0;
  #releasing = 0;
  /** Counts the times capacity may have become free. */
  #signals = 0;
  /** The scope failed the last time it was asked. */
  #isBroken = false;
  #lastSeen: CoordinatedSnapshot;
  #announcedHealth: CoordinatedSnapshot["health"];

  constructor(
    source: ClaimSource,
    controllerId: string,
    effects: Effects,
    hooks: Hooks,
  ) {
    const { clock, scope } = source;
    this.#source = source;
    this.#controllerId = controllerId;
    this.#effects = effects;
    this.#hooks = hooks;
    this.#lastSeen = {
      type: "coordinated",
      mode: scope.mode,
      health: "healthy",
      instances: undefined,
    };
    this.#local = createInMemorySynchronization({
      clock,
      share: (limit) => limit / (this.#look().instances ?? 1),
    }).scope("local share");
    this.#announcedHealth = this.snapshot().health;
    const onSignal = (): void => {
      this.#signals++;
      this.#announceHealth();
      hooks.onCapacity();
    };
    this.#local.onChange(onSignal);
    this.#stopListening = scope.onChange(onSignal);
  }

  /** True while the scope owes an answer. */
  get isBusy(): boolean {
    return this.deciding.size > 0 || this.#releasing > 0;
  }

  highestPendingCost(lane: number): number {
    let highest = 0;
    for (const job of this.deciding) {
      if (!job.settled && job.request.lane === lane) {
        highest = Math.max(highest, job.cost);
      }
    }
    return highest;
  }

  snapshot(): CoordinatedSnapshot {
    const { health, instances, mode } = this.#look();
    return Object.freeze({
      type: "coordinated",
      mode,
      health: this.#isBroken ? "degraded" : health,
      instances,
    });
  }

  /** Asks for permission to start `job`. `settle` is called exactly once, later. */
  request(job: Job, settle: (permission: Permission) => void): void {
    this.deciding.add(job);
    this.#effects.push(() => {
      const signals = this.#signals;
      const permission = job.settled
        ? Promise.resolve(ASK_AGAIN)
        : this.#decide(this.#describe(job));
      void permission.then((it) => {
        this.deciding.delete(job);
        // A signal that overtook the denial would otherwise be missed for good.
        const isOutdated = it.type === "denied" && this.#signals !== signals;
        settle(isOutdated ? ASK_AGAIN : it);
      });
    });
  }

  /** Gives a grant back. `done` is called once nothing is held any longer. */
  giveBack(grant: Grant, done: () => void): void {
    this.#releasing++;
    this.#effects.push(() => {
      void this.#release(grant).then(() => {
        this.#releasing--;
        done();
      });
    });
  }

  /** Tells the scope that the answers it still owes are of no use. */
  stop(): void {
    this.#stopping.abort();
  }

  /** Tells the scope that the rule of this controller has changed or is gone. */
  forgetRule(): void {
    this.#effects.push(() => {
      try {
        this.#source.scope.forgetRule(this.#controllerId);
      } catch (error) {
        this.#fail("forget-rule", error);
      }
    });
  }

  disconnect(): void {
    this.forgetRule();
    this.#effects.push(() => {
      try {
        this.#stopListening();
      } catch (error) {
        this.#fail("disconnect", error);
      }
    });
  }

  #describe(job: Job): SynchronizationClaim {
    const identity = {
      controllerId: this.#controllerId,
      jobId: job.id,
      reservation: ++this.#reservations,
    };
    return this.#source.describe(identity, job, job.request.lane);
  }

  async #decide(request: SynchronizationClaim): Promise<Permission> {
    const { signal } = this.#stopping;
    const answer = await attempt(
      () => this.#source.scope.claim(request, { signal }),
      readDecision,
    );
    if (answer.ok) {
      this.#setBroken(false);
      if (answer.value.type === "denied") return answer.value;
      const { claim } = answer.value;
      this.#local.adopt({ request, coordinated: claim.coordinated });
      return { type: "granted", grant: { request, claim } };
    }
    const grant = { request, claim: { request, coordinated: false } };
    if (!signal.aborted) {
      this.#fail("claim", answer.error);
      this.#setBroken(true);
      const local = readDecision(await this.#local.claim(request, { signal }));
      if (local.type === "granted") {
        return { type: "granted", grant };
      }
      // The scope may have granted the claim before it failed.
      await this.#release(grant);
      return local;
    }
    await this.#release(grant);
    return ASK_AGAIN;
  }

  async #release({ claim, request }: Grant): Promise<void> {
    const { signal } = new AbortController();
    // Releasing what is not held is harmless, so nobody has to know who granted it.
    void this.#local.release({ request, coordinated: false }, { signal });
    const answer = await attempt(
      () => this.#source.scope.release(claim, { signal }),
      readRelease,
    );
    if (!answer.ok) this.#fail("release", answer.error);
  }

  #setBroken(isBroken: boolean): void {
    if (this.#isBroken === isBroken) return;
    this.#isBroken = isBroken;
    this.#announceHealth();
  }

  #announceHealth(): void {
    const { health, instances } = this.snapshot();
    if (health === this.#announcedHealth) return;
    this.#announcedHealth = health;
    this.#hooks.announce({
      type:
        health === "degraded"
          ? "synchronization-degraded"
          : "synchronization-recovered",
      instances,
    });
  }

  #fail(
    operation: "claim" | "release" | "forget-rule" | "disconnect",
    error: unknown,
  ): void {
    this.#hooks.announce({ type: "synchronization-failed", operation, error });
  }

  /** What the scope says about itself, or what it said last if it cannot. */
  #look(): CoordinatedSnapshot {
    try {
      const { health, instances } = this.#source.scope.snapshot();
      this.#lastSeen = {
        ...this.#lastSeen,
        health: health === "healthy" ? "healthy" : "degraded",
        instances:
          Number.isFinite(instances) && Number(instances) >= 1
            ? instances
            : undefined,
      };
    } catch {
      this.#lastSeen = { ...this.#lastSeen, health: "degraded" };
    }
    return this.#lastSeen;
  }
}

async function attempt<Value>(
  call: () => PromiseLike<unknown>,
  read: (answer: unknown) => Value,
): Promise<Answer<Value>> {
  try {
    return { ok: true, value: read(await call()) };
  } catch (error) {
    return { ok: false, error };
  }
}
