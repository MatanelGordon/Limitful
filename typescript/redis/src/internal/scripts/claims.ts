import { defineScript } from "./script.js";

/*
 * Claims of one limit are a sorted set. The member identifies the claim and its
 * owner, and the score is the server time at which its lease ends. A live owner
 * extends its leases with every heartbeat, so a dead one frees its claims
 * without anybody having to know which keys it used.
 *
 * A grouped claim is a member of two sets: one for the group and one for all
 * groups of the scope. Both keys carry the same hash tag.
 */

/** Shared by the scripts below: server time, and a write that keeps the key alive. */
const PRELUDE = `
local clock = redis.call('TIME')
local now = clock[1] * 1000 + math.floor(clock[2] / 1000)
local lease = tonumber(ARGV[1])
local ends = string.format('%.0f', now + lease)
local function hold(key, member)
  redis.call('ZADD', key, ends, member)
end
local function expire(key)
  redis.call('ZREMRANGEBYSCORE', key, '-inf', string.format('%.0f', now))
end
local function keep(key)
  if redis.call('PTTL', key) < lease then
    redis.call('PEXPIRE', key, string.format('%.0f', lease))
  end
end
`;

/**
 * KEYS: one or two claim sets. ARGV: lease in ms, member, then one limit per
 * key (-1 for none). Returns 1 when granted and 0 when a limit is reached.
 */
export const CLAIM = defineScript(
  "claim",
  "d18b9f59099432c7d62179d80909a63f561d354b",
  `${PRELUDE}
local member = ARGV[2]
for index, key in ipairs(KEYS) do
  expire(key)
  local limit = tonumber(ARGV[index + 2])
  if limit >= 0 and not redis.call('ZSCORE', key, member)
    and redis.call('ZCARD', key) >= limit then
    return 0
  end
end
for _, key in ipairs(KEYS) do
  hold(key, member)
  keep(key)
end
return 1
`,
);

/**
 * Records claims that are known to be running, also above the limit, and
 * extends their leases. KEYS: one or two claim sets. ARGV: lease in ms, members.
 */
export const HOLD = defineScript(
  "hold",
  "5fe4451dfe3304299130100441d873c28eeec90c",
  `${PRELUDE}
for _, key in ipairs(KEYS) do
  expire(key)
  for index = 2, #ARGV do
    hold(key, ARGV[index])
  end
  keep(key)
end
return #ARGV - 1
`,
);

/** Removes exactly these claims. KEYS: one or two claim sets. ARGV: members. */
export const RELEASE = defineScript(
  "release",
  "7259eab0c5828ec5406994a5fce70a7d84305422",
  `
local removed = 0
for _, key in ipairs(KEYS) do
  for _, member in ipairs(ARGV) do
    removed = removed + redis.call('ZREM', key, member)
  end
end
return removed
`,
);
