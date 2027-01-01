import {
  createInMemorySynchronization,
  type GrantedClaim,
  type InMemoryScope,
  type ThroughputRule,
} from "limitful";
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
        members.set(first, this.now);
        const dead = [...members].filter(
          ([, at]) => at < this.now - Number(second),
        );
        for (const [member] of dead) members.delete(member);
        return [members.size, ...dead.map(([member]) => member)];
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

  /** Knows sliding windows only. */
  async #rate(key: string, args: readonly string[]): Promise<RedisReply> {
    const [operation, epoch, wire = "", , ...operands] = args;
    const limit =
      this.#rates.get(key) ??
      createInMemorySynchronization({
        clock: {
          now: () => this.now,
          setTimer: (callback, delay) => this.#clock.setTimer(callback, delay),
        },
      }).scope("rate");
    this.#rates.set(key, limit);
    const [, max, per] = wire.split("|").map(Number);
    const claimOf = (id: string, cost: string): GrantedClaim => ({
      coordinated: true,
      request: {
        type: "throughput",
        identity: { controllerId: id, jobId: id, reservation: 1 },
        cost: Number(cost),
        rule: {
          limit: max,
          per,
          strategy: { type: "sliding-window" },
        } as ThroughputRule,
        epoch: Number(epoch),
      },
    });
    const [id = "", cost = ""] = operands;
    if (operation === "claim") {
      const { request } = claimOf(id, cost);
      const decision = (await limit.claim(request, { signal })).orThrow();
      if (decision.type === "granted") return [1, 0];
      return [0, decision.retry.type === "after" ? decision.retry.delay : -1];
    }
    const size = operation === "record" ? 3 : 2;
    for (let index = 0; index < operands.length; index += size) {
      const claim = claimOf(
        operands[index] as string,
        operands[index + 1] as string,
      );
      if (operation === "record") limit.adopt(claim);
      if (operation === "refund") void limit.release(claim, { signal });
    }
    return [1, 0];
  }
}
