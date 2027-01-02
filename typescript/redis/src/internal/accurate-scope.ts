import type {
  ClaimDecision,
  ClaimIdentity,
  Duration,
  GrantedClaim,
  InMemoryScope,
  SynchronizationClaim,
} from "limitful";
import type { RedisAdapter, RedisReply } from "../adapter.js";
import { callRedis } from "./call.js";
import { Listeners } from "./listeners.js";
import type { Membership } from "./membership.js";
import { RecentMap } from "./recent-map.js";
import { valueOf } from "./results.js";
import { encodeRule, memoryOf } from "./rule-wire.js";
import { CLAIM, HOLD, RELEASE } from "./scripts/claims.js";
import { RATE } from "./scripts/rate.js";
import type { RedisScript } from "./scripts/script.js";

type ThroughputClaim = Extract<
  SynchronizationClaim,
  Readonly<{ type: "throughput" }>
>;
type ConcurrencyClaim = Exclude<SynchronizationClaim, ThroughputClaim>;
type Denial = Extract<ClaimDecision, Readonly<{ type: "denied" }>>;

type Entry = readonly [id: string, request: SynchronizationClaim];

/** A start that Redis has not counted yet, and the local time of it. */
type Uncounted = Readonly<{ request: ThroughputClaim; at: number }>;

export type AccurateScopeOptions = Readonly<{
  name: string;
  membership: Membership;
  adapter: RedisAdapter;
  timeout: Duration;
  /** The longest a denied claim waits before it asks again. */
  recheckEvery: Duration;
  /** Enforces the share of this process while Redis is away. */
  local: InMemoryScope;
}>;

const REMEMBERED_DENIALS = 1_024;
const REMEMBERED_CONTROLLERS = 1_024;
/** Keeps one script call short, because Redis does nothing else meanwhile. */
const BATCH = 500;
/*
 * Batches on their way at the same time. With many of them, as with many busy
 * groups, more are sent at once so that their leases are extended in time, but
 * never so many that a recovery floods Redis.
 */
const FEWEST_PARALLEL_BATCHES = 4;
const MOST_PARALLEL_BATCHES = 32;
/** How many calls in a row one of them should have to make, at most. */
const CALLS_IN_A_ROW = 16;

type UsedRule = Readonly<{ wire: string; epoch: number }>;

/** One limit that Redis keeps. Every start is a claim that one atomic script grants. */
export class AccurateScope {
  readonly #options: AccurateScopeOptions;
  readonly #listeners = new Listeners();
  readonly #stopLocal: () => void;
  /** Running tasks. Their leases are extended with every heartbeat. */
  readonly #held = new Map<string, GrantedClaim>();
  /** Claims that Redis may still hold although they are over. */
  readonly #removals = new Map<string, SynchronizationClaim>();
  readonly #uncounted = new Map<string, Uncounted>();
  /** Those of them that did not happen after all. */
  readonly #returned = new WeakSet<Uncounted>();
  /** Granted locally, and never mentioned to Redis. */
  readonly #unsent = new Set<string>();
  readonly #denials = new RecentMap<Denial>(REMEMBERED_DENIALS);
  readonly #working = new Set<Promise<unknown>>();
  /** The newest rule of every open controller. Heartbeats extend their leases. */
  readonly #rules = new Map<string, UsedRule>();
  /** Controllers that have closed. A claim of theirs may still be under way. */
  readonly #gone = new RecentMap<true>(REMEMBERED_CONTROLLERS);
  /** The ones whose rule Redis may still have. */
  readonly #unforgotten = new Set<string>();
  /** A claim was denied since listeners were last told to ask again. */
  #isAwaited = false;
  #isClosed = false;

  constructor(options: AccurateScopeOptions) {
    this.#options = options;
    this.#stopLocal = options.local.onChange(() => this.#listeners.signal());
  }

  /** True if nobody would notice that this object is replaced by a new one. */
  get isIdle(): boolean {
    return (
      this.#listeners.size === 0 &&
      this.#held.size === 0 &&
      this.#removals.size === 0 &&
      this.#uncounted.size === 0 &&
      this.#rules.size === 0 &&
      this.#unforgotten.size === 0 &&
      this.#working.size === 0
    );
  }

  /** Undefined if the provider was closed before an answer came. */
  claim(request: SynchronizationClaim): Promise<ClaimDecision | undefined> {
    return this.#track(this.#decide(request));
  }

  async release(claim: GrantedClaim): Promise<void> {
    const { request } = claim;
    const id = this.#idOf(request.identity);
    void this.#options.local.release(claim, { signal: NEVER });
    this.#takeBackUncounted(id);
    const wasHeld = this.#held.delete(id);
    if (this.#unsent.delete(id)) return;
    if (request.type !== "throughput" && !wasHeld) return;
    this.#removals.set(id, request);
    // While closing, `close` removes it.
    if (!this.#isClosed) await this.#track(this.#removeNow([[id, request]]));
  }

  onChange(listener: () => void): () => void {
    return this.#listeners.add(listener);
  }

  forgetRule(controllerId: string): void {
    this.#gone.set(controllerId, true);
    this.#options.local.forgetRule(controllerId);
    if (this.#rules.delete(controllerId)) this.#removeRule(controllerId);
  }

  /** Until Redis knows, the rule counts to the end of its lease. */
  #removeRule(controllerId: string): void {
    this.#unforgotten.add(controllerId);
    void this.#track(this.#tell(() => this.#removeRules()));
  }

  /** Listeners ask again, because what they know about the limit is outdated. */
  healthChanged(): void {
    this.#listeners.signal();
  }

  /** Tells Redis what ended or started while a recovery was finishing. */
  catchUp(): Promise<void> {
    const unsaid =
      this.#removals.size + this.#unsent.size + this.#unforgotten.size;
    if (this.#isClosed || !this.#isHealthy || unsaid === 0) {
      return Promise.resolve();
    }
    return this.#track(this.#tell(() => this.#sendUnsaid()));
  }

  synchronize(): Promise<void> {
    return this.#track(this.#reconcile());
  }

  /** True if this process has starts that Redis does not know of. */
  get hasUncounted(): boolean {
    return this.#uncounted.size > 0;
  }

  /** Grants nothing from now on. What Redis has to hear waits for `close`. */
  shut(): void {
    this.#isClosed = true;
    this.#listeners.signal();
  }

  /**
   * Counts the starts that Redis does not know of, even if no recovery has run,
   * or only half of one. Rejects if Redis could not be told. Call `shut` first,
   * and `close` afterwards.
   */
  async countAtClose(): Promise<void> {
    await Promise.allSettled(Array.from(this.#working));
    await this.#countStarts();
  }

  /** Gives back every claim. Rejects if Redis could not be told. */
  async close(): Promise<void> {
    await Promise.allSettled(Array.from(this.#working));
    this.#stopLocal();
    for (const [id, { request }] of this.#held) {
      if (!this.#unsent.has(id)) this.#removals.set(id, request);
    }
    this.#unsent.clear();
    this.#held.clear();
    this.#uncounted.clear();
    await this.#remove(Array.from(this.#removals));
    for (const controllerId of this.#rules.keys()) {
      this.#unforgotten.add(controllerId);
    }
    this.#rules.clear();
    await this.#removeRules();
  }

  /** Forgets a scope that {@link isIdle}. */
  dispose(): void {
    this.#stopLocal();
  }

  get #isHealthy(): boolean {
    return this.#options.membership.health === "healthy";
  }

  async #decide(
    request: SynchronizationClaim,
  ): Promise<ClaimDecision | undefined> {
    const { membership } = this.#options;
    const id = this.#idOf(request.identity);
    const askedAt = membership.connection.clock.now();
    let wasSent = false;
    for (;;) {
      const isSettled = await membership.settled(askedAt);
      if (this.#isClosed) break;
      const held = this.#held.get(id);
      if (held !== undefined) return { type: "granted", claim: held };
      const denial = this.#denials.get(id);
      if (denial !== undefined) return denial;
      if (!isSettled || !this.#isHealthy) {
        return this.#decideLocally(id, request, wasSent);
      }

      const { generation } = membership;
      wasSent = true;
      try {
        const denied = await this.#ask(id, request);
        if (this.#isClosed) break;
        return denied === undefined
          ? this.#accept(id, request)
          : this.#deny(id, denied);
      } catch (cause) {
        // Asking again with the same identity cannot take anything twice.
        membership.lost(cause, generation);
      }
    }
    if (wasSent) this.#removals.set(id, request);
    return undefined;
  }

  /** Sends starts with their rule. Epoch 0 means that the controller is gone. */
  async #rateWithRule(
    operation: "claim" | "record",
    { epoch, identity, rule }: ThroughputClaim,
    operands: readonly string[],
  ): Promise<RedisReply> {
    const { controllerId } = identity;
    const wire = encodeRule(rule);
    const wasGone = this.#gone.get(controllerId) ?? false;
    if (!wasGone && epoch > (this.#rules.get(controllerId)?.epoch ?? 0)) {
      this.#rules.set(controllerId, { wire, epoch });
    }
    try {
      return await this.#rate(operation, [
        this.#userOf(controllerId),
        String(wasGone ? 0 : epoch),
        wire,
        ...operands,
      ]);
    } finally {
      // Over another connection, this call may have come after `forget`.
      if (!wasGone && this.#gone.get(controllerId)) {
        this.#removeRule(controllerId);
      }
    }
  }

  /** Resolves to the denial, or to undefined for a grant. */
  async #ask(
    id: string,
    request: SynchronizationClaim,
  ): Promise<Denial["retry"] | undefined> {
    if (request.type === "throughput") {
      const reply = (await this.#rateWithRule("claim", request, [
        id,
        String(request.cost),
      ])) as readonly RedisReply[];
      if (Number(reply[0]) === 1) return undefined;
      const wait = Number(reply[1]);
      return wait < 0 ? { type: "when-signalled" } : after(wait);
    }
    const limits =
      request.type === "concurrency"
        ? [request.limit]
        : [request.limit, request.globalLimit ?? -1];
    const reply = await this.#run(CLAIM, this.#keysOf(request), [
      this.#lease,
      id,
      ...limits.map(String),
    ]);
    return Number(reply) === 1 ? undefined : after(this.#options.recheckEvery);
  }

  #accept(id: string, request: SynchronizationClaim): ClaimDecision {
    const claim = Object.freeze({ request, coordinated: true });
    if (request.type !== "throughput") this.#held.set(id, claim);
    // If Redis is lost, the local share has to know what already runs.
    this.#options.local.adopt(claim);
    return { type: "granted", claim };
  }

  #deny(id: string, retry: Denial["retry"]): Denial {
    const denial = { type: "denied", retry } as const;
    this.#denials.set(id, denial);
    this.#isAwaited = true;
    return denial;
  }

  async #decideLocally(
    id: string,
    request: SynchronizationClaim,
    wasSent: boolean,
  ): Promise<ClaimDecision> {
    const claim = Object.freeze({ request, coordinated: false });
    // Registered before the first await, so a recovery cannot miss it.
    if (request.type === "throughput") {
      const at = this.#options.membership.connection.clock.now();
      this.#uncounted.set(id, { request, at });
    } else {
      this.#held.set(id, claim);
    }
    if (!wasSent) this.#unsent.add(id);
    const answer = await this.#options.local.claim(request, { signal: NEVER });
    const decision = valueOf(answer);
    if (decision.type === "granted") {
      this.#forgetOldStarts();
      return { type: "granted", claim };
    }
    this.#held.delete(id);
    this.#takeBackUncounted(id);
    this.#unsent.delete(id);
    // Redis may have granted it before the answer got lost.
    if (wasSent) this.#removals.set(id, request);
    return decision;
  }

  /** A start that did not happen is not counted, or taken back if it just was. */
  #takeBackUncounted(id: string): void {
    const start = this.#uncounted.get(id);
    if (start === undefined) return;
    this.#returned.add(start);
    this.#uncounted.delete(id);
  }

  /** Starts that no longer matter to the rule need no counting. */
  #forgetOldStarts(): void {
    const now = this.#options.membership.connection.clock.now();
    for (const [id, { at, request }] of this.#uncounted) {
      if (at + memoryOf(request.rule) > now) return;
      this.#uncounted.delete(id);
      this.#unsent.delete(id);
    }
  }

  async #removeNow(entries: readonly Entry[]): Promise<void> {
    await this.#tell(() => this.#remove(entries));
  }

  /** Sends what may let others start. While Redis is away, that is left to the recovery. */
  async #tell(send: () => Promise<void>): Promise<void> {
    const { membership } = this.#options;
    if (!this.#isHealthy) return;
    const { generation } = membership;
    try {
      await send();
    } catch (cause) {
      membership.lost(cause, generation);
      return;
    }
    this.#signalWaiting();
  }

  #signalWaiting(): void {
    if (!this.#isAwaited) return;
    this.#isAwaited = false;
    this.#listeners.signal();
  }

  async #reconcile(): Promise<void> {
    await this.#remove(Array.from(this.#removals));
    await this.#extendLeases(Array.from(this.#held.keys()));
    await this.#countStarts();
    await this.#removeRules();
    await this.#extendRules();
    // What ended while its lease was being extended.
    await this.#remove(Array.from(this.#removals));
    // Another process may have returned credits or changed the rule, and there
    // is no message about it. So waiting jobs ask again once per heartbeat.
    this.#signalWaiting();
  }

  /** Sends only what Redis has not heard of. */
  async #sendUnsaid(): Promise<void> {
    await this.#remove(Array.from(this.#removals));
    await this.#extendLeases(Array.from(this.#unsent));
    await this.#countStarts();
    await this.#removeRules();
  }

  /** Removes these claims. They leave `#removals` only when Redis has confirmed. */
  async #remove(entries: readonly Entry[]): Promise<void> {
    await this.#inBatches(entries, async (batch) => {
      const [[, first]] = batch as [[string, SynchronizationClaim]];
      if (first.type === "throughput") {
        const operands = batch.flatMap(([id, request]) => [
          id,
          String((request as ThroughputClaim).cost),
        ]);
        await this.#rate("refund", operands);
      } else {
        const ids = batch.map(([id]) => id);
        await this.#run(RELEASE, this.#keysOf(first), ids);
      }
      for (const [id] of batch) this.#removals.delete(id);
    });
  }

  async #extendLeases(ids: readonly string[]): Promise<void> {
    const held = ids.flatMap((id): Entry[] => {
      const claim = this.#held.get(id);
      return claim === undefined ? [] : [[id, claim.request]];
    });
    await this.#inBatches(held, async (batch) => {
      const [[, first]] = batch as [[string, ConcurrencyClaim]];
      for (const [id] of batch) this.#unsent.delete(id);
      try {
        await this.#run(HOLD, this.#keysOf(first), [
          this.#lease,
          ...batch.map(([id]) => id),
        ]);
      } finally {
        // Redis may have extended it after it was removed.
        for (const [id, request] of batch) {
          if (!this.#held.has(id)) this.#removals.set(id, request);
        }
      }
    });
  }

  async #extendRules(): Promise<void> {
    const rules = Array.from(this.#rules);
    while (rules.length > 0) {
      const batch = rules.splice(0, BATCH);
      const operands = batch.flatMap(([controllerId, { epoch, wire }]) => [
        this.#userOf(controllerId),
        String(epoch),
        wire,
      ]);
      await this.#rate("touch", operands);
    }
  }

  async #removeRules(): Promise<void> {
    const gone = Array.from(this.#unforgotten);
    while (gone.length > 0) {
      const batch = gone.splice(0, BATCH);
      await this.#rate(
        "forget",
        batch.map((controllerId) => this.#userOf(controllerId)),
      );
      for (const controllerId of batch) this.#unforgotten.delete(controllerId);
    }
  }

  async #countStarts(): Promise<void> {
    this.#forgetOldStarts();
    // As they are now, because others change the map while Redis is told.
    const sent = new Map(this.#uncounted);
    const starts = Array.from(
      sent,
      ([id, { request }]) => [id, request] as const,
    );
    await this.#inBatches(starts, async (batch) => {
      const [[, first]] = batch as [[string, ThroughputClaim]];
      const now = this.#options.membership.connection.clock.now();
      const operands = batch.flatMap(([id, request]) => {
        const { at } = sent.get(id) as Uncounted;
        const { cost } = request as ThroughputClaim;
        return [id, String(cost), String(Math.max(0, now - at))];
      });
      for (const [id] of batch) this.#unsent.delete(id);
      await this.#rateWithRule("record", first, operands);
      for (const [id, request] of batch) {
        // Gone from the map is not enough: a catch-up and a heartbeat may both
        // count a start, and the second must not take it back.
        this.#uncounted.delete(id);
        if (this.#returned.has(sent.get(id) as Uncounted)) {
          this.#removals.set(id, request);
        }
      }
    });
  }

  /** Calls `send` with entries that fit in one script call: the same keys and rule. */
  async #inBatches(
    entries: readonly Entry[],
    send: (batch: readonly Entry[]) => Promise<void>,
  ): Promise<void> {
    const open = new Map<string, Entry[]>();
    const sending: (readonly Entry[])[] = [];
    for (const entry of entries) {
      const [, request] = entry;
      const target =
        request.type === "throughput"
          ? `rate ${request.identity.controllerId} ${request.epoch} ${encodeRule(request.rule)}`
          : this.#keysOf(request).join(" ");
      let batch = open.get(target);
      if (batch === undefined || batch.length === BATCH) {
        batch = [];
        open.set(target, batch);
        sending.push(batch);
      }
      batch.push(entry);
    }
    const atOnce = Math.min(
      MOST_PARALLEL_BATCHES,
      Math.max(
        FEWEST_PARALLEL_BATCHES,
        Math.ceil(sending.length / CALLS_IN_A_ROW),
      ),
    );
    while (sending.length > 0) {
      const outcomes = await Promise.allSettled(
        sending.splice(0, atOnce).map(send),
      );
      for (const outcome of outcomes) {
        if (outcome.status === "rejected") throw outcome.reason;
      }
    }
  }

  #rate(
    operation: "claim" | "record" | "refund" | "touch" | "forget",
    operands: readonly string[],
  ): Promise<RedisReply> {
    const { membership, name } = this.#options;
    return this.#run(RATE, membership.keys.rate(name), [
      operation,
      this.#lease,
      ...operands,
    ]);
  }

  #run(
    script: RedisScript,
    keys: readonly string[],
    args: readonly string[],
  ): Promise<RedisReply> {
    const { adapter, membership, timeout } = this.#options;
    return callRedis(
      { adapter, clock: membership.connection.clock, timeout },
      { script, keys, args },
    );
  }

  get #lease(): string {
    return String(this.#options.membership.staleAfter);
  }

  #keysOf(request: ConcurrencyClaim): readonly string[] {
    const { membership, name } = this.#options;
    return request.type === "concurrency"
      ? membership.keys.claims(name)
      : membership.keys.groupedClaims(name, request.group);
  }

  /** Controllers of other processes may have the same ID. */
  #userOf(controllerId: string): string {
    return `${this.#options.membership.instanceId}|${controllerId}`;
  }

  #idOf({ controllerId, reservation }: ClaimIdentity): string {
    return `${this.#options.membership.instanceId}|${reservation}|${controllerId}`;
  }

  #track<T>(work: Promise<T>): Promise<T> {
    this.#working.add(work);
    const done = () => this.#working.delete(work);
    work.then(done, done);
    return work;
  }
}

const after = (delay: number): Denial["retry"] => ({
  type: "after",
  delay: Math.max(1, delay) as Duration,
});

/** Local answers are immediate, so there is nothing to abort. */
const NEVER = new AbortController().signal;
