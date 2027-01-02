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

/** A start that Redis may not know about. */
type Uncounted = Readonly<{
  request: ThroughputClaim;
  /** Local time of the start. */
  at: number;
  /** It was sent, so Redis may have counted it although no answer came. */
  wasSent: boolean;
}>;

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
/** Keeps one script call short, because Redis does nothing else meanwhile. */
const BATCH = 500;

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
  readonly #denials = new RecentMap<Denial>(REMEMBERED_DENIALS);
  readonly #working = new Set<Promise<unknown>>();
  /** The newest rule this process uses. Heartbeats keep it in force. */
  #rule: (UsedRule & Readonly<{ usedAt: number }>) | undefined;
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
    if (request.type === "throughput") {
      const uncounted = this.#uncounted.get(id);
      this.#uncounted.delete(id);
      if (uncounted !== undefined && !uncounted.wasSent) return;
    } else if (!this.#held.delete(id)) {
      return;
    }
    this.#removals.set(id, request);
    // While closing, `close` removes it.
    if (!this.#isClosed) await this.#track(this.#removeNow([[id, request]]));
  }

  onChange(listener: () => void): () => void {
    const stop = this.#listeners.add(listener);
    return () => {
      stop();
      // The last controller is gone. The next one counts epochs from 1 again.
      if (this.#listeners.size === 0) this.#rule = undefined;
    };
  }

  /** Listeners ask again, because what they know about the limit is outdated. */
  healthChanged(): void {
    this.#listeners.signal();
    if (this.#isHealthy && this.#removals.size > 0) {
      void this.#track(this.#removeNow(Array.from(this.#removals)));
    }
  }

  synchronize(): Promise<void> {
    return this.#track(this.#reconcile());
  }

  /** Gives back every claim. Rejects if Redis could not be told. */
  async close(): Promise<void> {
    this.#isClosed = true;
    this.#listeners.signal();
    await Promise.allSettled(Array.from(this.#working));
    this.#stopLocal();
    for (const [id, { request }] of this.#held) this.#removals.set(id, request);
    this.#held.clear();
    this.#uncounted.clear();
    await this.#remove(Array.from(this.#removals));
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
    let wasSent = false;
    for (;;) {
      await membership.ready();
      if (this.#isClosed) break;
      const held = this.#held.get(id);
      if (held !== undefined) return { type: "granted", claim: held };
      const denial = this.#denials.get(id);
      if (denial !== undefined) return denial;
      if (!this.#isHealthy) return this.#decideLocally(id, request, wasSent);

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

  /** An older rule counts again when the newest one was not used for a lease. */
  #remember(rule: UsedRule): void {
    const { connection, staleAfter } = this.#options.membership;
    const usedAt = connection.clock.now();
    const newest = this.#rule;
    const isOld =
      newest !== undefined &&
      rule.epoch < newest.epoch &&
      usedAt - newest.usedAt <= staleAfter;
    if (!isOld) this.#rule = { ...rule, usedAt };
  }

  /** Resolves to the denial, or to undefined for a grant. */
  async #ask(
    id: string,
    request: SynchronizationClaim,
  ): Promise<Denial["retry"] | undefined> {
    if (request.type === "throughput") {
      const rule = { wire: encodeRule(request.rule), epoch: request.epoch };
      this.#remember(rule);
      const reply = (await this.#rate("claim", rule, [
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
      this.#uncounted.set(id, { request, at, wasSent });
    } else {
      this.#held.set(id, claim);
    }
    const answer = await this.#options.local.claim(request, { signal: NEVER });
    const decision = answer.ok ? answer.value : undefined;
    if (decision?.type === "granted") {
      this.#forgetOldStarts();
      return { type: "granted", claim };
    }
    this.#held.delete(id);
    this.#uncounted.delete(id);
    // Redis may have granted it before the answer got lost.
    if (wasSent) this.#removals.set(id, request);
    return answer.ok ? (decision as Denial) : answer.orThrow();
  }

  /** Starts that no longer matter to the rule need no counting. */
  #forgetOldStarts(): void {
    const now = this.#options.membership.connection.clock.now();
    for (const [id, { at, request }] of this.#uncounted) {
      if (at + memoryOf(request.rule) > now) return;
      this.#uncounted.delete(id);
    }
  }

  async #removeNow(entries: readonly Entry[]): Promise<void> {
    const { membership } = this.#options;
    // Otherwise the recovery removes them.
    if (!this.#isHealthy) return;
    const { generation } = membership;
    try {
      await this.#remove(entries);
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
    await this.#extendLeases();
    await this.#countStarts();
    if (this.#rule !== undefined) await this.#rate("touch", this.#rule, []);
    // What ended while its lease was being extended.
    await this.#remove(Array.from(this.#removals));
    // Another process may have returned credits or changed the rule, and there
    // is no message about it. So waiting jobs ask again once per heartbeat.
    this.#signalWaiting();
  }

  /** Removes these claims. They leave `#removals` only when Redis has confirmed. */
  async #remove(entries: readonly Entry[]): Promise<void> {
    await this.#inBatches(entries, async (batch) => {
      const [[, first]] = batch as [[string, SynchronizationClaim]];
      if (first.type === "throughput") {
        const rule = { wire: encodeRule(first.rule), epoch: first.epoch };
        const operands = batch.flatMap(([id, request]) => [
          id,
          String((request as ThroughputClaim).cost),
        ]);
        await this.#rate("refund", rule, operands);
      } else {
        const ids = batch.map(([id]) => id);
        await this.#run(RELEASE, this.#keysOf(first), ids);
      }
      for (const [id] of batch) this.#removals.delete(id);
    });
  }

  async #extendLeases(): Promise<void> {
    const held = Array.from(
      this.#held,
      ([id, { request }]) => [id, request] as const,
    );
    await this.#inBatches(held, async (batch) => {
      const [[, first]] = batch as [[string, ConcurrencyClaim]];
      const ids = batch.map(([id]) => id);
      await this.#run(HOLD, this.#keysOf(first), [this.#lease, ...ids]);
      for (const [id, request] of batch) {
        if (!this.#held.has(id)) this.#removals.set(id, request);
      }
    });
  }

  async #countStarts(): Promise<void> {
    this.#forgetOldStarts();
    const starts = Array.from(
      this.#uncounted,
      ([id, { request }]) => [id, request] as const,
    );
    await this.#inBatches(starts, async (batch) => {
      const [[, first]] = batch as [[string, ThroughputClaim]];
      const rule = { wire: encodeRule(first.rule), epoch: first.epoch };
      const now = this.#options.membership.connection.clock.now();
      const operands = batch.flatMap(([id, request]) => {
        const { at } = this.#uncounted.get(id) ?? { at: now };
        const { cost } = request as ThroughputClaim;
        return [id, String(cost), String(Math.max(0, now - at))];
      });
      await this.#rate("record", rule, operands);
      for (const [id, request] of batch) {
        if (!this.#uncounted.delete(id)) this.#removals.set(id, request);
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
          ? `rate ${request.epoch} ${encodeRule(request.rule)}`
          : this.#keysOf(request).join(" ");
      let batch = open.get(target);
      if (batch === undefined || batch.length === BATCH) {
        batch = [];
        open.set(target, batch);
        sending.push(batch);
      }
      batch.push(entry);
    }
    const outcomes = await Promise.allSettled(sending.map(send));
    for (const outcome of outcomes) {
      if (outcome.status === "rejected") throw outcome.reason;
    }
  }

  #rate(
    operation: "claim" | "record" | "refund" | "touch",
    { epoch, wire }: Readonly<{ wire: string; epoch: number }>,
    operands: readonly string[],
  ): Promise<RedisReply> {
    const { membership, name } = this.#options;
    return this.#run(RATE, membership.keys.rate(name), [
      operation,
      String(epoch),
      wire,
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
