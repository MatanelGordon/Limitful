/**
 * Shares Limitful limits between processes through Redis.
 *
 * @packageDocumentation
 */

export type {
  RedisAdapter,
  RedisAdapterOptions,
  RedisOperation,
  RedisReply,
  RedisScript,
  RedisSendOptions,
} from "./adapter.js";
export { createRedisAdapter } from "./adapter.js";
export type {
  RedisCloseError,
  RedisHealthcheck,
  RedisHealthcheckOptions,
  RedisHealthEvent,
  RedisHealthSnapshot,
} from "./healthcheck.js";
export { createRedisHealthcheck } from "./healthcheck.js";
export type { OutageOptions } from "./internal/provider-options.js";
export type {
  LooseRedisSynchronization,
  LooseRedisSynchronizationOptions,
} from "./loose-redis-synchronization.js";
export { createLooseRedisSynchronization } from "./loose-redis-synchronization.js";
export type {
  RedisSynchronization,
  RedisSynchronizationOptions,
} from "./redis-synchronization.js";
export { createRedisSynchronization } from "./redis-synchronization.js";
