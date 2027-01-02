import {
  createInMemorySynchronization,
  type GrantedClaim,
  type InMemoryScope,
  type ThroughputRule,
} from "limitful";
import { valueOf } from "../../../main/test/support/synchronization-conformance.js";
import type { VirtualClock } from "../../../main/test/support/virtual-clock.js";
import type {
  RedisAdapter,
  RedisOperation,
  RedisReply,
} from "../../src/adapter.js";

const { signal } = new AbortController();

/**
 * Redis in memory. It runs Limitful's scripts by name, on its own server time.
 * The real scripts are tested in `test/integration`.
 */
export class FakeRedis {
  readonly #clock: VirtualClock;
  /** Sorted sets by key. */
  readonly sets = new Map<string, Map<string, number>>();
  readonly #rates = new Map<string, InMemoryScope>();
  /** Starts that the rates were asked for, by ID. */
  readonly #starts = new Map<string, GrantedClaim>();
  readonly calls: RedisOperation[] = [];
  /** How far the server's clock is ahead of every process. */
  serverOffset = 3_600_000;
  isDown = false;
  /** Runs the script but never answers, like a connection that breaks midway. */
  losesAnswers = false;
  latency = 0;

  constructor(clock: VirtualClock) {
    this.#clock = clock;
  }

  get now(): number {
    return this.#clock.now() + this.serverOffset;
  }

  /** Loses all data, like `FLUSHALL` or a restart without persistence. */
  flushAll(): void {
    this.sets.clear();
    this.#rates.clear();
    this.#starts.clear();
  }

  /** Names of the scripts that were called, in order. */
  get names(): string[] {
    return this.calls.map(({ script }) => script.name);
  }

  members(prefix = "limitful"): string[] {
    return [...(this.sets.get(`${prefix}:members`)?.keys() ?? [])];
  }

  /** One connection. Each process of a test has its own. */
  adapter(): RedisAdapter & { isDown: boolean } {
    const connection = {
      isDown: false,
      execute: async (
        operation: RedisOperation,
        options: Readonly<{ signal: AbortSignal }>,
      ): Promise<RedisReply> => {
        this.calls.push(operation);
        if (this.isDown || connection.isDown) {
          throw new Error("connection refused");
        }
        if (this.latency > 0) {
          await new Promise<void>((resolve) => {
            this.#clock.setTimer(resolve, this.latency);
          });
          if (options.signal.aborted) throw options.signal.reason;
        }
        const reply = await this.#run(operation);
        if (this.losesAnswers) return new Promise(() => undefined);
        return reply;
      },
    };
    return connection;
  }

  #set(key: string): Map<string, number> {
    const known = this.sets.get(key) ?? new Map<string, number>();
    this.sets.set(key, known);
    return known;
  }

  #expire(key: string): Map<string, number> {
    const claims = this.#set(key);
    for (const [member, ends] of claims) {
      if (ends <= this.now) claims.delete(member);
    }
    return claims;
  }

  async #run({ script, keys, args }: RedisOperation): Promise<RedisReply> {
    const [first = "", second = ""] = args;
    switch (script.name) {
      case "heartbeat": {
        const members = this.#set(keys[0] as string);
        const isNew = members.has(first) ? 0 : 1;
        members.set(first, this.now);
        const dead = [...members].filter(
          ([, at]) => at < this.now - Number(second),
        );
        for (const [member] of dead) members.delete(member);
        return [members.size, isNew, ...dead.map(([member]) => member)];
      }
      case "leave":
        return Number(this.#set(keys[0] as string).delete(first));
      case "claim": {
        const limits = args.slice(2).map(Number);
        const claims = keys.map((key) => this.#expire(key));
        const isFull = claims.some((set, index) => {
          const limit = limits[index] as number;
          return limit >= 0 && !set.has(second) && set.size >= limit;
        });
        if (isFull) return 0;
        for (const set of claims) set.set(second, this.now + Number(first));
        return 1;
      }
      case "hold":
        for (const key of keys) {
          for (const member of args.slice(1)) {
            this.#expire(key).set(member, this.now + Number(first));
          }
        }
        return args.length - 1;
      case "release":
        for (const key of keys) {
          for (const member of args) this.#set(key).delete(member);
        }
        return args.length;
      case "rate":
        return this.#rate(keys[0] as string, args);
      default:
        throw new Error(`ERR unknown script ${script.name}`);
    }
  }

  async #rate(key: string, args: readonly string[]): Promise<RedisReply> {
    const [operation, , ...rest] = args;
    const limit =
      this.#rates.get(key) ??
      createInMemorySynchronization({
        clock: {
          now: () => this.now,
          setTimer: (callback, delay) => this.#clock.setTimer(callback, delay),
        },
      }).scope("rate");
    this.#rates.set(key, limit);
    switch (operation) {
      case "claim": {
        const { request } = claimOf(...(rest as ClaimOperands));
        if (rest[1] === "0") limit.forgetRule(rest[0] as string);
        this.#starts.set(rest[3] as string, { request, coordinated: true });
        const decision = valueOf(await limit.claim(request, { signal }));
        if (decision.type === "granted") return [1, 0];
        return [0, decision.retry.type === "after" ? decision.retry.delay : -1];
      }
      case "record": {
        const [controller = "", epoch = "", wire = "", ...starts] = rest;
        for (const [id = "", cost = ""] of chunk(starts, 3)) {
          const start = claimOf(controller, epoch, wire, id, cost);
          this.#starts.set(id, start);
          limit.adopt(start);
        }
        break;
      }
      case "refund":
        for (const [id = ""] of chunk(rest, 2)) {
          const start = this.#starts.get(id);
          if (start !== undefined) void limit.release(start, { signal });
        }
        break;
      case "forget":
        for (const controller of rest) limit.forgetRule(controller);
        break;
    }
    return [1, 0];
  }
}

const claimOf = (
  controllerId: string,
  epoch: string,
  wire: string,
  id: string,
  cost: string,
): GrantedClaim => {
  return {
    coordinated: true,
    request: {
      type: "throughput",
      // Claims are told apart by their ID. Only rules need the controller.
      identity: { controllerId, jobId: id, reservation: id as never },
      cost: Number(cost),
      rule: decodeRule(wire),
      epoch: Number(epoch),
    },
  };
};

/** The inverse of `encodeRule`. */
function decodeRule(wire: string): ThroughputRule {
  const [kind, limit, per, capacity, initialTokens, spacing, smooth, ...rest] =
    wire.split("|");
  const [type, quotaCapacity, initialCredits, credits, every] = rest;
  return {
    limit: Number(limit),
    per: Number(per),
    strategy:
      kind === "token"
        ? {
            type: "token-bucket",
            capacity: Number(capacity),
            initialTokens: Number(initialTokens),
          }
        : { type: `${kind}-window` },
    minimumStartSpacing: Number(spacing),
    smooth: smooth === "1",
    ...(type === "none"
      ? {}
      : {
          quota: {
            type,
            capacity: Number(quotaCapacity),
            initialCredits: Number(initialCredits),
            credits: Number(credits),
            every: Number(every),
          },
        }),
  } as ThroughputRule;
}

type ClaimOperands = [string, string, string, string, string];

const chunk = (list: readonly string[], size: number): string[][] =>
  Array.from({ length: list.length / size }, (_, index) =>
    list.slice(index * size, (index + 1) * size),
  );
