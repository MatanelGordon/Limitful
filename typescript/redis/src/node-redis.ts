import { createRedisAdapter, type RedisAdapter } from "./adapter.js";

type SendOptions = { abortSignal?: AbortSignal };

/** The part of a `redis` (node-redis) client that Limitful uses. */
export interface NodeRedisClient {
  sendCommand(args: readonly string[], options?: SendOptions): Promise<unknown>;
}

/** The part of a `redis` (node-redis) cluster that Limitful uses. */
export interface NodeRedisCluster {
  sendCommand(
    firstKey: string,
    isReadonly: boolean,
    args: string[],
    options?: SendOptions,
  ): Promise<unknown>;
}

/** Uses a client or a client pool made with the `redis` package. Connect and close it yourself. */
export const createNodeRedisAdapter = (client: NodeRedisClient): RedisAdapter =>
  createRedisAdapter({
    send: (command, { signal }) =>
      client.sendCommand(command, { abortSignal: signal }),
  });

/** Uses a cluster made with the `redis` package. Connect and close it yourself. */
export const createNodeRedisClusterAdapter = (
  cluster: NodeRedisCluster,
): RedisAdapter =>
  createRedisAdapter({
    send: (command, { key, signal }) =>
      cluster.sendCommand(key, false, [...command], { abortSignal: signal }),
  });
