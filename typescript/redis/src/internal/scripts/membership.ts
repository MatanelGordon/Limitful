import { defineScript } from "./script.js";

/**
 * Joins or refreshes this process and removes stale ones, in one sorted set.
 * The score is the server time of the last heartbeat, in milliseconds.
 *
 * KEYS: members. ARGV: instance, stale time in ms.
 * Returns the live count, 1 if this process was not in the set, and then the
 * removed instances.
 */
export const HEARTBEAT = defineScript(
  "heartbeat",
  "549dc556c17480a92f2f2bfe0e9bce8df491a148",
  `
local clock = redis.call('TIME')
local now = clock[1] * 1000 + math.floor(clock[2] / 1000)
local stale = tonumber(ARGV[2])
local isNew = redis.call('ZADD', KEYS[1], string.format('%.0f', now), ARGV[1])
local cutoff = string.format('%.0f', now - stale)
local dead = redis.call('ZRANGEBYSCORE', KEYS[1], '-inf', '(' .. cutoff)
if #dead > 0 then
  redis.call('ZREMRANGEBYSCORE', KEYS[1], '-inf', '(' .. cutoff)
end
redis.call('PEXPIRE', KEYS[1], string.format('%.0f', stale * 2))
local reply = { redis.call('ZCARD', KEYS[1]), isNew }
for _, instance in ipairs(dead) do
  reply[#reply + 1] = instance
end
return reply
`,
);

/** Removes this process. KEYS: members. ARGV: instance. */
export const LEAVE = defineScript(
  "leave",
  "1e47337cf850e18b1d7c020b36c73226b97592de",
  `return redis.call('ZREM', KEYS[1], ARGV[1])`,
);
