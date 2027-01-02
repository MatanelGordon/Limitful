import type { Clock, ClockTimer } from "../../clock.js";
import type { Duration } from "../../duration.js";
import type {
  ClaimDecision,
  ClaimIdentity,
  CoordinatedSnapshot,
  GrantedClaim,
  SynchronizationClaim,
  SynchronizationScope,
} from "../../synchronization/types.js";
import type { Effects } from "../effects.js";
import type { Job } from "../job.js";
import type { EventBody } from "../reporter.js";
import {
  ClaimReturns,
  createOpenReturns,
  mayAsk,
  type OpenReturns,
  returnsOf,
} from "./claim-returns.js";
import { LocalLimit } from "./local-limit.js";
import { readDecision, readRelease, SHORTEST_DELAY } from "./read-answer.js";
import { ignoreRejection } from "../user-values.js";

/** Connects a scheduler to a synchronization scope. */
export type ClaimSource = Readonly<{
  scope: SynchronizationScope;
  clock: Clock;
  /** A concurrency claim ends with its task. A spent rate credit never comes back. */
  heldWhileRunning: boolean;
  /** The `controllerId` of every claim. No other scheduler may have the same one. */
  claimantId: string;
  /** Shared by controllers that belong together. */
  openReturns?: OpenReturns | undefined;
  /** How many processes shared the limit when someone last knew. */
  lastInstances?: number | undefined;
  describe: (
    identity: ClaimIdentity,
    job: Readonly<{ cost: number }>,
    lane: number,
  ) => SynchronizationClaim;
}>;

type Hooks = Readonly<{
  /** A denied claim may succeed now. */
  onCapacity: () => void;
  /** The scope owes one answer less. */
  onAnswer: () => void;
  announce: (event: EventBody) => void;
}>;

type Answer<Value> =
  | Readonly<{ ok: true; value: Value }>
  | Readonly<{ ok: false; error: unknown }>;

/** A grant together with the request behind it, because the scope may return any claim. */
export type Grant = Readonly<{
  request: SynchronizationClaim;
  /** What to release. Undefined if the scope has never heard of it. */
  claim: GrantedClaim | undefined;
}>;

/** What the scope, or the local share in its place, decided about a job. */
export type Permission =
  | Readonly<{ type: "granted"; grant: Grant }>
  | Extract<ClaimDecision, Readonly<{ type: "denied" }>>;

const askAgainAfter = (delay: number): Permission => ({
  type: "denied",
  retry: { type: "after", delay: delay as Duration },
});

/** Nothing stands in the way of asking again at once. */
const ASK_AGAIN = askAgainAfter(0);

/** How long closing, and a job that may only start at once, wait for an answer. */
export const LONGEST_WAIT = 2_000;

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
  readonly #effects: Effects;
  readonly #hooks: Hooks;
  readonly #local: LocalLimit;
  readonly #returns: ClaimReturns;
  /** Of this controller and those that belong to it. */
  readonly #openReturns: OpenReturns;
  /** Of everyone among them who uses the same scope. */
  readonly #scopeReturns: ReturnType<typeof returnsOf>;
  readonly #stopping = new AbortController();
  /** Aborts when nobody waits any longer for the releases under way. */
  #releasing = new AbortController();
  /** Claims without an answer. */
  readonly #asked = new Set<SynchronizationClaim>();
  readonly #stopListening: () => void;
  #reservations = 0;
  /** Grants to give back once the current state change is complete. */
  #unsent = 0;
  #waitTimer: ClockTimer | undefined;
  #isFinished = false;
  /** Counts the times capacity may have become free. */
  #signals = 0;
  /** Denials in a row that a signal had overtaken. */
  #outdated = 0;
  /** The scope failed the last time it was asked. */
  #isBroken = false;
  /** The last claim was decided without asking, because too many releases are open. */
  #isNotAsking = false;
  #lastSeen: CoordinatedSnapshot;
  #announcedHealth: CoordinatedSnapshot["health"];

  constructor(source: ClaimSource, effects: Effects, hooks: Hooks) {
    const { clock, scope } = source;
    this.#source = source;
    this.#effects = effects;
    this.#hooks = hooks;
    this.#lastSeen = {
      type: "coordinated",
      mode: scope.mode,
      health: "healthy",
      instances: source.lastInstances,
    };
    this.#local = new LocalLimit(
      (limit) => limit / (this.#look().instances ?? 1),
    );
    this.#openReturns = source.openReturns ?? createOpenReturns(false);
    this.#scopeReturns = returnsOf(this.#openReturns, scope);
    this.#returns = new ClaimReturns({
      clock,
      all: this.#openReturns,
      scope: this.#scopeReturns,
      release: async (claim) => {
        const { signal } = this.#releasing;
        readRelease(await scope.release(claim, { signal }));
      },
      onFailure: (error) => this.#fail("release", error),
      onHealth: () => {
        // With nothing of its own open, it is no longer a reason not to ask.
        if (this.#returns.openCount === 0) this.#isNotAsking = false;
        this.#announceHealth();
      },
      onAnswer: hooks.onAnswer,
    });
    this.#announcedHealth = this.snapshot().health;
    this.#local.onChange(() => this.#onSignal(false));
    this.#stopListening = ignoreRejection(
      scope.onChange(() =>
        // Scopes also signal because of what this controller gives back. That
        // says nothing about the backend, and happens all the time.
        this.#onSignal(!this.#returns.isAsking),
      ),
    );
  }

  #onSignal(isNews: boolean): void {
    this.#signals++;
    const { health } = this.#lastSeen;
    this.#announceHealth();
    const isBack = health === "degraded" && this.#lastSeen.health === "healthy";
    if (isNews || isBack) this.#returns.hurry();
    this.#hooks.onCapacity();
  }

  /** True while the scope owes an answer to a claim, or a grant is about to be given back. */
  get isDeciding(): boolean {
    return this.deciding.size > 0 || this.#unsent > 0;
  }

  /** What the scope said last, without asking it again. */
  get lastInstances(): number | undefined {
    return this.#lastSeen.instances;
  }

  /** When a new local share would allow nothing that this one does not. */
  freshAt(now: number): number {
    return this.#local.freshAt(now);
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
      health:
        this.#isBroken || this.#isNotAsking || this.#returns.openCount > 0
          ? "degraded"
          : health,
      instances,
    });
  }

  /** Asks for permission to start `job`. `settle` is called exactly once, later. */
  request(job: Job, settle: (permission: Permission) => void): void {
    this.deciding.add(job);
    this.#effects.push(() => {
      const signals = this.#signals;
      const outdated = this.#outdated;
      const permission = job.settled
        ? Promise.resolve(ASK_AGAIN)
        : this.#decide(this.#describe(job));
      void permission.then((it) => {
        this.deciding.delete(job);
        // A signal that overtook the denial would otherwise be missed for good.
        const isOutdated = it.type === "denied" && this.#signals !== signals;
        this.#outdated = isOutdated ? outdated + 1 : 0;
        // Some scopes signal with every denial. Asking those at once never ends.
        const delay = outdated === 0 ? 0 : SHORTEST_DELAY;
        settle(isOutdated ? askAgainAfter(delay) : it);
      });
    });
  }

  giveBack(grant: Grant): void {
    this.#unsent++;
    this.#effects.push(() => {
      this.#unsent--;
      this.#release(grant);
    });
  }

  /**
   * Called when no job is left. Returns true once the scope has answered
   * everything, or has taken too long. Until then, `onAnswer` follows.
   */
  finish(): boolean {
    if (this.#isFinished) return true;
    const isPatient = this.#openReturns.isPatient;
    if (
      !this.isDeciding &&
      (isPatient ? this.#returns.isSettled : this.#returns.finish())
    ) {
      this.#giveUp();
      return true;
    }
    if (isPatient) return false;
    this.#waitTimer ??= this.#source.clock.setTimer(() => {
      this.#giveUp();
      this.#hooks.onAnswer();
    }, LONGEST_WAIT);
    return false;
  }

  /** From here on, an answer that is still missing counts as a failure. */
  #giveUp(): void {
    this.#isFinished = true;
    this.#waitTimer?.cancel();
    this.#returns.stop();
    this.stop();
    this.#releasing.abort();
    // What is given back from now on still has to reach the scope.
    this.#releasing = new AbortController();
    for (const request of this.#asked) {
      this.#release({ request, claim: { request, coordinated: false } });
    }
  }

  /** Tells the scope that the answers it still owes are of no use. */
  stop(): void {
    this.#stopping.abort();
  }

  /** Leaves the scope, which then no longer counts the rule of this controller. */
  disconnect(): void {
    const { claimantId, scope } = this.#source;
    this.#tell("forget-rule", () => scope.forgetRule(claimantId));
    this.#tell("disconnect", this.#stopListening);
  }

  #tell(operation: "forget-rule" | "disconnect", call: () => unknown): void {
    const fail = (error: unknown): void => this.#fail(operation, error);
    this.#effects.push(() => {
      try {
        // A type check lets an async method pass for a `void` one.
        const returned = call();
        if (returned instanceof Promise) returned.catch(fail);
      } catch (error) {
        fail(error);
      }
    });
  }

  #describe(job: Job): SynchronizationClaim {
    const identity = {
      controllerId: this.#source.claimantId,
      jobId: job.id,
      reservation: ++this.#reservations,
    };
    return this.#source.describe(identity, job, job.request.lane);
  }

  async #decide(request: SynchronizationClaim): Promise<Permission> {
    const { signal } = this.#stopping;
    if (!mayAsk(this.#scopeReturns)) {
      this.#isNotAsking = true;
      this.#announceHealth();
      return this.#decideLocally(request, undefined);
    }
    this.#asked.add(request);
    const answer = await attempt(
      () => this.#source.scope.claim(request, { signal }),
      readDecision,
    );
    this.#asked.delete(request);
    if (answer.ok) {
      this.#isBroken = false;
      this.#isNotAsking = false;
      this.#announceHealth();
      // Remembers how many processes there are, for when the scope is lost.
      this.#look();
      if (answer.value.type === "denied") return answer.value;
      const { claim } = answer.value;
      const { coordinated } = claim;
      this.#local.adopt({ request, coordinated }, this.#source.clock.now());
      return { type: "granted", grant: { request, claim } };
    }
    // The scope may have granted the claim before it failed.
    const claim = { request, coordinated: false };
    if (signal.aborted) {
      this.#release({ request, claim });
      return ASK_AGAIN;
    }
    this.#fail("claim", answer.error);
    this.#isBroken = true;
    this.#announceHealth();
    return this.#decideLocally(request, claim);
  }

  #decideLocally(
    request: SynchronizationClaim,
    claim: GrantedClaim | undefined,
  ): Permission {
    const local = this.#local.claim(request, this.#source.clock.now());
    if (local.type === "granted") {
      return { type: "granted", grant: { request, claim } };
    }
    this.#release({ request, claim });
    return local;
  }

  #release({ claim, request }: Grant): void {
    // Releasing what is not held is harmless, so nobody has to know who granted it.
    this.#local.release({ request, coordinated: false });
    if (claim === undefined) this.#hooks.onAnswer();
    else void this.#returns.giveBack(claim);
  }

  /** For a scope that was degraded already, when nobody could listen yet. */
  announceStart(): void {
    if (this.#announcedHealth === "healthy") return;
    this.#announcedHealth = "healthy";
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
      const { health, instances } = ignoreRejection(
        this.#source.scope.snapshot(),
      );
      const isKnown = Number.isFinite(instances) && Number(instances) >= 1;
      this.#lastSeen = {
        ...this.#lastSeen,
        health: health === "healthy" ? "healthy" : "degraded",
        // In an outage a scope may no longer know it, and the share needs it.
        instances: isKnown ? instances : this.#lastSeen.instances,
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
