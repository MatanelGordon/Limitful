import type {
  ClockTimer,
  Duration,
  LimitfulPromise,
  LimitfulResult,
  SynchronizationHealth,
} from "limitful";
import type { RedisReply } from "../adapter.js";
import type {
  RedisCloseError,
  RedisHealthcheck,
  RedisHealthEvent,
  RedisHealthSnapshot,
} from "../healthcheck.js";
import { callRedis, type Connection } from "./call.js";
import { EventHub } from "./event-hub.js";
import { type Keys, keysFor } from "./keys.js";
import { fail, succeed, toLimitfulPromise } from "./results.js";
import { HEARTBEAT, LEAVE } from "./scripts/membership.js";

/** A synchronizer that uses this membership. */
export interface Participant {
  /**
   * Brings Redis in line with what this process holds. Runs with every
   * heartbeat, and before a recovery is complete. Rejects if Redis fails.
   */
  synchronize(): Promise<void>;
  /** The health has changed. */
  healthChanged(): void;
}

export type MembershipOptions = Readonly<{
  connection: Connection;
  keyPrefix: string;
  instanceId: string;
  heartbeatEvery: Duration;
  staleAfter: Duration;
  onListenerError: ((error: unknown) => void) | undefined;
}>;

/** How soon a lost backend is tried again. */
const RETRY_LOST_AFTER = 1_000;

/**
 * The health of Redis as this process sees it, and its place among its peers.
 *
 * `healthy` becomes `degraded` with the first failed call of anyone. The way
 * back is one heartbeat in which every participant reconciles its state.
 */
export class Membership implements RedisHealthcheck {
  readonly connection: Connection;
  readonly heartbeatEvery: Duration;
  readonly staleAfter: Duration;
  readonly instanceId: string;
  readonly keys: Keys;
  readonly #events: EventHub<RedisHealthEvent>;
  readonly #participants = new Set<Participant>();
  #health: SynchronizationHealth = "healthy";
  #instances: number | undefined;
  /** Rises with every change of health, so that late failures are told apart. */
  #generation = 0;
  #beat: Promise<void> | undefined;
  #timer: ClockTimer | undefined;
  /** Claims wait for this: the first heartbeat, or a recovery in progress. */
  #settling: Promise<void> | undefined;
  #isStarted = false;
  #closed: LimitfulPromise<void, RedisCloseError> | undefined;

  constructor(options: MembershipOptions) {
    this.connection = options.connection;
    this.heartbeatEvery = options.heartbeatEvery;
    this.staleAfter = options.staleAfter;
    this.instanceId = options.instanceId;
    this.keys = keysFor(options.keyPrefix);
    this.#events = new EventHub(options.onListenerError);
  }

  get health(): SynchronizationHealth {
    return this.#closed === undefined ? this.#health : "degraded";
  }

  get instances(): number | undefined {
    return this.#instances;
  }

  get generation(): number {
    return this.#generation;
  }

  /** Joins on first use, and then waits while the health is being settled. */
  async ready(): Promise<void> {
    if (!this.#isStarted && this.#closed === undefined) {
      this.#isStarted = true;
      this.#settling = this.#startBeat();
    }
    while (this.#settling !== undefined) await this.#settling;
  }

  /** Reports a failed call that was sent in `generation`. */
  lost(cause: unknown, generation: number): void {
    if (this.health === "degraded" || generation !== this.#generation) return;
    this.#changeHealth("degraded");
    this.#emit({ type: "degraded", cause, instances: this.#instances });
    if (this.#beat === undefined) this.#schedule();
  }

  join(participant: Participant): () => void {
    this.#participants.add(participant);
    return () => {
      this.#participants.delete(participant);
    };
  }

  snapshot(): RedisHealthSnapshot {
    return Object.freeze({
      state: this.#closed === undefined ? "open" : "closed",
      health: this.health,
      instanceId: this.instanceId,
      instances: this.#instances,
    });
  }

  subscribe(listener: (event: RedisHealthEvent) => void): () => void {
    return this.#events.subscribe(listener);
  }

  close(): LimitfulPromise<void, RedisCloseError> {
    this.#closed ??= toLimitfulPromise(this.#leave());
    return this.#closed;
  }

  #startBeat(): Promise<void> {
    const beat = this.#runBeat().finally(() => {
      this.#beat = undefined;
      this.#settling = undefined;
      this.#schedule();
    });
    this.#beat = beat;
    return beat;
  }

  async #runBeat(): Promise<void> {
    const generation = this.#generation;
    const isRecovering = this.#health === "degraded";
    try {
      const reply = (await callRedis(this.connection, {
        script: HEARTBEAT,
        keys: [this.keys.members],
        args: [this.instanceId, String(this.staleAfter)],
      })) as readonly RedisReply[];
      const count = Number(reply[0]);
      this.#announceEvicted(reply.slice(1));
      this.#count(count);
      // Nothing new starts until Redis knows what is running.
      if (isRecovering) this.#settling = this.#beat;
      await this.#synchronize();
      if (!isRecovering || this.#closed !== undefined) return;
      this.#changeHealth("healthy", count);
      this.#emit({ type: "recovered", instances: this.#instances });
    } catch (cause) {
      this.lost(cause, generation);
    }
  }

  async #synchronize(): Promise<void> {
    const outcomes = await Promise.allSettled(
      Array.from(this.#participants, (it) => it.synchronize()),
    );
    for (const outcome of outcomes) {
      if (outcome.status === "rejected") throw outcome.reason;
    }
  }

  #changeHealth(health: SynchronizationHealth, count?: number): void {
    this.#health = health;
    this.#generation++;
    if (count !== undefined) this.#count(count);
    for (const participant of Array.from(this.#participants)) {
      participant.healthChanged();
    }
  }

  /** While degraded, a count may only shrink the share of this process. */
  #count(count: number): void {
    const before = this.#instances;
    const instances =
      this.#health === "degraded" ? Math.max(count, before ?? 1) : count;
    if (instances === before) return;
    this.#instances = instances;
    this.#emit({ type: "instances-changed", instances });
  }

  #announceEvicted(evicted: readonly RedisReply[]): void {
    for (const instance of evicted) {
      this.#emit({
        type: "peer-evicted",
        instanceId: textOf(instance),
        instances: this.#instances,
      });
    }
  }

  #schedule(): void {
    this.#timer?.cancel();
    if (this.#closed !== undefined) return;
    const delay =
      this.#health === "healthy"
        ? this.heartbeatEvery
        : Math.min(this.heartbeatEvery, RETRY_LOST_AFTER);
    this.#timer = this.connection.clock.setTimer(
      () => void this.#startBeat(),
      delay,
      { background: true },
    );
  }

  async #leave(): Promise<LimitfulResult<void, RedisCloseError>> {
    this.#timer?.cancel();
    // A heartbeat that arrives after the goodbye would join again.
    await this.#beat;
    this.#timer?.cancel();
    for (const participant of Array.from(this.#participants)) {
      participant.healthChanged();
    }
    if (!this.#isStarted) return succeed(undefined);
    try {
      await callRedis(this.connection, {
        script: LEAVE,
        keys: [this.keys.members],
        args: [this.instanceId],
      });
      return succeed(undefined);
    } catch (cause) {
      return fail({ type: "synchronization-close-failed", cause });
    }
  }

  #emit(event: WithoutTime<RedisHealthEvent>): void {
    const occurredAt = this.connection.clock.now();
    this.#events.emit({ ...event, occurredAt });
  }
}

type WithoutTime<Event> = Event extends unknown
  ? Omit<Event, "occurredAt">
  : never;

const decoder = new TextDecoder();

const textOf = (reply: RedisReply): string =>
  reply instanceof Uint8Array ? decoder.decode(reply) : String(reply);
