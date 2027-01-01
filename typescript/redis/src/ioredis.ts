import { createRedisAdapter, type RedisAdapter } from "./adapter.js";

/** The part of an `ioredis` client or cluster that Limitful uses. */
export interface IoredisClient {
  call(command: string, args: string[]): Promise<unknown>;
}

/** Uses a client or cluster made with the `ioredis` package. Close it yourself. */
export const createIoredisAdapter = (client: IoredisClient): RedisAdapter =>
  createRedisAdapter({
    send: ([command = "", ...args]) => client.call(command, args),
  });
