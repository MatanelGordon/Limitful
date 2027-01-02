import type { RedisScript } from "./internal/scripts/script.js";

export type { RedisScript } from "./internal/scripts/script.js";

/** One atomic step: a Limitful script with its keys and arguments. */
export type RedisOperation = Readonly<{
  script: RedisScript;
  /** Never empty. On Redis Cluster all of them are in the same hash slot. */
  keys: readonly string[];
  args: readonly string[];
}>;

/** What Redis answers. Bulk strings may also arrive as buffers. */
export type RedisReply =
  string | number | bigint | Uint8Array | null | readonly RedisReply[];

/**
 * Connects Limitful to the Redis client of your application. Limitful never
 * opens, configures or closes a connection.
 *
 * Most applications use `createNodeRedisAdapter`, `createIoredisAdapter` or
 * {@link createRedisAdapter} instead of implementing this.
 */
export interface RedisAdapter {
  /**
   * Runs the script once and resolves to its reply. It must reject when Redis
   * answers with an error or cannot be reached.
   *
   * `signal` aborts when Limitful no longer waits. A script that is still
   * unsent should then be dropped.
   */
  execute(
    operation: RedisOperation,
    options: Readonly<{ signal: AbortSignal }>,
  ): Promise<RedisReply>;
}

export type RedisSendOptions = Readonly<{
  /** Aborts when Limitful no longer waits for the reply. */
  signal: AbortSignal;
  /** The key to route by on Redis Cluster. */
  key: string;
}>;

export type RedisAdapterOptions = Readonly<{
  /** Sends one raw command, such as `["EVALSHA", ...]`, and resolves to its reply. */
  send: (
    command: readonly string[],
    options: RedisSendOptions,
  ) => Promise<unknown>;
}>;

/** Creates an adapter for any client that can send a raw command. */
export function createRedisAdapter({
  send,
}: RedisAdapterOptions): RedisAdapter {
  if (typeof send !== "function") {
    throw new TypeError(`send must be a function. Received ${typeof send}.`);
  }
  return Object.freeze<RedisAdapter>({
    async execute({ script, keys, args }, { signal }) {
      const operands = [String(keys.length), ...keys, ...args];
      const options = { signal, key: keys[0] as string };
      try {
        return (await send(
          ["EVALSHA", script.sha1, ...operands],
          options,
        )) as RedisReply;
      } catch (error) {
        if (!isMissingScript(error) || signal.aborted) throw error;
      }
      // Redis did not run anything, so this cannot do the work twice. It also
      // caches the script for the next call.
      return (await send(
        ["EVAL", script.source, ...operands],
        options,
      )) as RedisReply;
    },
  });
}

const isMissingScript = (error: unknown): boolean =>
  error instanceof Error && error.message.includes("NOSCRIPT");
