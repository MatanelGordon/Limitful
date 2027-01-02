import type { Gate } from "../gate.js";
import { Heap, type HeapEntry } from "../heap.js";
import { nextSequence } from "../job.js";
import type { Lane } from "../lane.js";
import type { Scheduler } from "../scheduler.js";
import type { GateTrial } from "../start-order.js";

/** So many slots go by priority before one goes to the group with the oldest job. */
const TURNS_BY_PRIORITY = 7;

/** A group in line for a slot, ranked by one of its queued jobs. */
type Candidate = HeapEntry & {
  readonly member: Member;
  band: number;
  sequence: number;
};

/**
 * One concurrency limit across the schedulers of many groups.
 *
 * A queued job that its own group would let start puts the group in line. Each
 * free slot then goes to one group at a time: the one whose first job has the
 * highest priority, and among those the one that has waited longest. Neither a
 * start nor a submission looks at groups that are not in line.
 */
export class GlobalLimit {
  readonly concurrency: number;
  readonly #byPriority = new Heap<Candidate>((a, b) =>
    a.band === b.band ? a.sequence < b.sequence : a.band > b.band,
  );
  readonly #byAge = new Heap<Candidate>((a, b) => a.sequence < b.sequence);
  #running = 0;
  /** The group that may take a slot now. */
  #turn: Member | undefined;
  /** Turns by priority since the last fair one. A start that did not happen is taken back. */
  #turnsSinceFair = 0;
  #scheduled = false;

  constructor(concurrency: number) {
    this.concurrency = concurrency;
  }

  /** Whether a new job may start without overtaking a queued one. */
  get isOpen(): boolean {
    return this.#hasSlot && this.#byAge.size === 0;
  }

  get #isFairTurn(): boolean {
    return this.#turnsSinceFair >= TURNS_BY_PRIORITY;
  }

  get #hasSlot(): boolean {
    return this.#running < this.concurrency;
  }

  /** Adds a group. `policy` is its own limit. */
  join(policy: Gate): Member {
    return new Member(this, policy);
  }

  isTurnOf(member: Member): boolean {
    return this.#turn === member && this.#hasSlot;
  }

  /** Puts a group in line, or updates its place. */
  enter(member: Member): void {
    if (!this.#rank(member)) return;
    if (this.#hasSlot) this.#schedule();
  }

  leave(member: Member): void {
    this.#byPriority.remove(member.highest);
    this.#byAge.remove(member.oldest);
  }

  /** Returns how this changed the count of turns, for `undo`. */
  take(member: Member): number {
    this.#running++;
    if (this.#turn !== member) return 0;
    this.#turn = undefined;
    const step = this.#isFairTurn ? -TURNS_BY_PRIORITY : 1;
    this.#turnsSinceFair += step;
    return step;
  }

  /** A start that did not happen, because a synchronization scope took its time and said no. */
  undo(member: Member, step: number): void {
    this.#turnsSinceFair -= step;
    // A slow scope held a slot for nothing, so everyone who waits by now goes first.
    member.notBefore = nextSequence();
    this.giveBack(member);
  }

  giveBack(member: Member): void {
    this.#running--;
    // Its own queue may want the slot, and must not lose it to a newer call.
    this.#rank(member);
    if (this.#byAge.size > 0) this.#schedule();
  }

  /** Ranks a group by its queued jobs as they are now. False if it has none that could start. */
  #rank(member: Member): boolean {
    const { lane } = member;
    const highest = lane.highest();
    const oldest = lane.oldest();
    if (highest === undefined || oldest === undefined) {
      this.leave(member);
      return false;
    }
    place(this.#byPriority, member.highest, highest, member.notBefore);
    place(this.#byAge, member.oldest, oldest, member.notBefore);
    return true;
  }

  /** The next group in line. Jobs may have left since it was ranked. */
  #next(): Member | undefined {
    const line = this.#isFairTurn ? this.#byAge : this.#byPriority;
    for (;;) {
      const first = line.first;
      if (first === undefined) return undefined;
      const { band, sequence } = first;
      if (
        this.#rank(first.member) &&
        first.band === band &&
        first.sequence === sequence
      ) {
        return first.member;
      }
    }
  }

  /** In a microtask, so that all groups that became ready together are in line. */
  #schedule(): void {
    if (this.#scheduled) return;
    this.#scheduled = true;
    queueMicrotask(() => {
      try {
        this.#handOut();
      } finally {
        this.#scheduled = false;
        // Only a clock that threw leaves work behind.
        if (this.#hasSlot && this.#byAge.size > 0) this.#schedule();
      }
    });
  }

  #handOut(): void {
    while (this.#hasSlot) {
      const member = this.#next();
      if (member === undefined) return;
      // It enters again if it wants more than this one slot.
      this.leave(member);
      this.#turn = member;
      try {
        member.wake();
      } finally {
        this.#turn = undefined;
      }
    }
  }
}

/** The gate of one group: its own limit, and then the global one. */
export class Member implements Gate {
  readonly highest: Candidate;
  readonly oldest: Candidate;
  readonly #limit: GlobalLimit;
  readonly #policy: Gate;
  #scheduler: Scheduler | undefined;
  /** The place in line after a denial, which even older jobs of this group do not get ahead of. */
  notBefore = 0;
  /** What each start that is not certain yet did to the count of turns. */
  readonly #unconfirmed: { readonly at: number; readonly step: number }[] = [];

  constructor(limit: GlobalLimit, policy: Gate) {
    this.#limit = limit;
    this.#policy = policy;
    this.highest = { member: this, index: -1, band: 0, sequence: 0 };
    this.oldest = { member: this, index: -1, band: 0, sequence: 0 };
  }

  get lane(): Lane {
    return this.#scheduler?.lanes[0] as Lane;
  }

  /** Called once, before the scheduler gets its first job. */
  attach(scheduler: Scheduler): void {
    this.#scheduler = scheduler;
  }

  wake(): void {
    this.#scheduler?.wake();
  }

  leave(): void {
    this.#limit.leave(this);
  }

  /** With jobs queued, the scheduler only asks about one of them. Otherwise it asks about a new one. */
  eligibleAt(lane: number, cost: number, now: number): number {
    const at = this.#policy.eligibleAt(lane, cost, now);
    if (this.lane.queued === 0) {
      return at > now || this.#limit.isOpen ? at : Infinity;
    }
    if (at > now || this.lane.blockedUntil(cost) > now) {
      this.#limit.leave(this);
      return at;
    }
    if (this.#limit.isTurnOf(this)) return at;
    this.#limit.enter(this);
    return Infinity;
  }

  /** When a slot will be free is not known, so the own limit only gives the earliest time. */
  trial(now: number, atCeiling?: boolean): GateTrial | undefined {
    const trial = atCeiling ? this.#policy.trial?.(now, true) : undefined;
    return (
      trial && {
        isLowerBound: true,
        eligibleAt: (cost, at) => trial.eligibleAt(cost, at),
        spend: (cost, at) => trial.spend(cost, at),
      }
    );
  }

  reserve(lane: number, cost: number, now: number): void {
    this.#policy.reserve(lane, cost, now);
    this.#unconfirmed.push({ at: now, step: this.#limit.take(this) });
  }

  confirm(lane: number, cost: number, reservedAt: number): void {
    this.#policy.confirm(lane, cost, reservedAt);
    this.#stepAt(reservedAt);
    this.notBefore = 0;
  }

  rollback(lane: number, cost: number, reservedAt: number): void {
    this.#policy.rollback(lane, cost, reservedAt);
    this.#limit.undo(this, this.#stepAt(reservedAt));
  }

  /** Forgets a start that is decided. Answers mostly come in the order of the claims. */
  #stepAt(reservedAt: number): number {
    const index = this.#unconfirmed.findIndex(({ at }) => at === reservedAt);
    const [start] = index < 0 ? [] : this.#unconfirmed.splice(index, 1);
    return start?.step ?? 0;
  }

  release(lane: number, cost: number): void {
    this.#policy.release(lane, cost);
    this.#limit.giveBack(this);
  }
}

/** Puts a candidate where `job` ranks it, unless it is there already. */
function place(
  heap: Heap<Candidate>,
  candidate: Candidate,
  job: Readonly<{ band: number; sequence: number }>,
  notBefore: number,
): void {
  const { band } = job;
  const sequence = Math.max(job.sequence, notBefore);
  if (candidate.index >= 0) {
    if (candidate.band === band && candidate.sequence === sequence) return;
    heap.remove(candidate);
  }
  candidate.band = band;
  candidate.sequence = sequence;
  heap.add(candidate);
}
