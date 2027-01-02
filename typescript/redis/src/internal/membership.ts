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
import { callRedis, type Connection, setDeadline } from "./call.js";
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
  /** The first heartbeat, until it is answered. */
  #joining: Promise<void> | undefined;
  /** The heartbeat that is bringing Redis up to date after an outage. */
  #recovering: Promise<void> | undefined;
  #isStarted = false;
  #hasJoined = false;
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

  get isClosed(): boolean {
    return this.#closed !== undefined;
  }

  /**
   * Joins on first use, and waits for the answer. Resolves to false if that
   * took longer than one call may take, counted from `since`.
   */
  joined(since: number): Promise<boolean> {
    return this.#waitFor(() => this.#joining, since);
  }

  /** The same, and also waits for a recovery in progress. */
  settled(since: number): Promise<boolean> {
    return this.#waitFor(() => this.#joining ?? this.#recovering, since);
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

  async #waitFor(
    pending: () => Promise<void> | undefined,
    since: number,
  ): Promise<boolean> {
    if (!this.#isStarted && this.#closed === undefined) {
      this.#isStarted = true;
      this.#joining = this.#startBeat();
    }
    const { clock, timeout } = this.connection;
    for (let work = pending(); work !== undefined; work = pending()) {
      const left = Math.max(0, since + timeout - clock.now());
      const isInTime = await new Promise<boolean>((resolve) => {
        const cancel = setDeadline(clock, left, () => resolve(false));
        // A heartbeat never rejects.
        void work?.then(() => {
          cancel();
          resolve(true);
        });
      });
      if (!isInTime) return false;
    }
    return true;
  }

  #startBeat(): Promise<void> {
    const beat = this.#runBeat().finally(() => {
      this.#beat = undefined;
      this.#joining = undefined;
      this.#recovering = undefined;
      this.#schedule();
    });
    this.#beat = beat;
    return beat;
  }

  async #runBeat(): Promise<void> {
    let generation = this.#generation;
    try {
      const reply = (await callRedis(this.connection, {
        script: HEARTBEAT,
        keys: [this.keys.members],
        args: [this.instanceId, String(this.staleAfter)],
      })) as readonly RedisReply[];
      const count = Number(reply[0]);
      if (this.#hasJoined && Number(reply[1]) === 1) {
        // Its claims are probably gone too, so this is an outage like any other.
        const cause = new Error(
          "Redis no longer knew this process. It lost data, or this process was silent for longer than staleAfter.",
        );
        this.lost(cause, generation);
        generation = this.#generation;
      }
      this.#hasJoined = true;
      const isRecovering = this.#health === "degraded";
      this.#count(count);
      this.#announceEvicted(reply.slice(2));
      // Nothing new starts until Redis knows what is running.
      if (isRecovering) this.#recovering = this.#beat;
      await this.#synchronize();
      if (!isRecovering || this.#closed !== undefined) return;
      // Other processes may not be back yet. So a lower count than before the
      // outage waits for the next heartbeat.
      this.#changeHealth("healthy");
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

  #changeHealth(health: SynchronizationHealth): void {
    this.#health = health;
    this.#generation++;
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
