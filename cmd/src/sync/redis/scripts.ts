// The Lua scripts. Every state change is one script, so it is atomic. Counting is by set members
// (claim names), never INCR or DECR (D-082): a repeated add or remove of a known name changes nothing.
//
// Slotting (D-087): all keys of one sync are `limitful:{<key>}:...`, so they share a hash slot.
// - claim and release: the keys they touch are passed as KEYS (members, claims, meta, rate, group).
// - beat, reconcile, leave: also visit the group sets, whose names come from the `meta` hash. Those
//   keys are built in the script from the same `limitful:{<key>}:` prefix, so they are in the same
//   slot as the declared KEYS; this is deliberate and the only place keys are built in a script.
// Time is Redis `TIME`. A script also accepts an explicit `now` (milliseconds), used only by tests
// to be deterministic on a real server: -1 means "use TIME".

import { createHash } from 'node:crypto';

export interface Script {
  readonly body: string;
  readonly sha: string;
}

const PRELUDE = `
local function now_ms(arg)
  local n = tonumber(arg)
  if n ~= nil and n >= 0 then return n end
  local t = redis.call('TIME')
  return tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
end

local function owned_by_any(claim, members)
  for _, m in ipairs(members) do
    if string.sub(claim, 1, #m + 1) == m .. '/' then return true end
  end
  return false
end

local function sweep(key, live)
  for _, c in ipairs(redis.call('ZRANGE', key, 0, -1)) do
    if not owned_by_any(c, live) then redis.call('ZREM', key, c) end
  end
end

local function group_keys(prefix, meta)
  local keys = {}
  local flat = redis.call('HGETALL', meta)
  for i = 1, #flat, 2 do
    if string.sub(flat[i], 1, 6) == 'group:' then keys[#keys + 1] = prefix .. flat[i] end
  end
  return keys
end

local function write_meta(meta, argv, first, last)
  redis.call('HSET', meta, 'kind', argv[first], 'limit', argv[first + 1])
  for i = first + 2, last, 2 do
    redis.call('HSET', meta, 'group:' .. argv[i], argv[i + 1])
  end
end

-- Remove stale members, then every claim whose owner is not a live member. Returns the live names.
local function prune(prefix, members, claims, meta, now, stale)
  redis.call('ZREMRANGEBYSCORE', members, '-inf', now - stale)
  local live = redis.call('ZRANGE', members, 0, -1)
  sweep(claims, live)
  for _, key in ipairs(group_keys(prefix, meta)) do sweep(key, live) end
  return live
end

local function remove_owned(key, owned)
  for _, c in ipairs(redis.call('ZRANGE', key, 0, -1)) do
    if string.sub(c, 1, #owned) == owned then redis.call('ZREM', key, c) end
  end
end
`;

function script(body: string): Script {
  const full = `${PRELUDE}\n${body}`;
  return { body: full, sha: createHash('sha1').update(full).digest('hex') };
}

/**
 * Heartbeat: refresh this process's membership, write the limits if given, prune the stale.
 * KEYS: members, claims, meta. ARGV: prefix, now, self, staleMs, hasMeta, kind, limit, (group, limit)*
 * Returns the live member names.
 */
export const BEAT = script(`
local now = now_ms(ARGV[2])
redis.call('ZADD', KEYS[1], now, ARGV[3])
redis.call('PEXPIRE', KEYS[1], tonumber(ARGV[4]) * 10)
if ARGV[5] == '1' then write_meta(KEYS[3], ARGV, 6, #ARGV) end
return prune(ARGV[1], KEYS[1], KEYS[2], KEYS[3], now, tonumber(ARGV[4]))
`);

/** The live names, changing nothing. KEYS: members. ARGV: now, staleMs. */
export const SAMPLE = script(`
local now = now_ms(ARGV[1])
return redis.call('ZRANGEBYSCORE', KEYS[1], '(' .. string.format('%.0f', now - tonumber(ARGV[2])), '+inf')
`);

/**
 * One atomic claim: the global ceiling, the group ceiling and the start rate are checked and the
 * claim added to every set, or nothing changes. Repeating a claim that exists is a grant.
 * KEYS: members, claims, meta, rate, group (or claims again when there is no group).
 * ARGV: now, self, claimName, globalLimit, groupLimit (-1: none), groupName, rateCount (0: none),
 *       ratePerMs, kind, staleMs, rateEntry (unique per start, so a claim id used again after its
 *       release still counts as a second start).
 * Returns {1, 0} granted, or {0, retryAfterMs} (0 when the backend cannot say).
 */
export const CLAIM = script(`
local now = now_ms(ARGV[1])
if redis.call('ZSCORE', KEYS[2], ARGV[3]) then return {1, 0} end
redis.call('ZADD', KEYS[1], now, ARGV[2])
redis.call('PEXPIRE', KEYS[1], tonumber(ARGV[10]) * 10)
if redis.call('ZCARD', KEYS[2]) >= tonumber(ARGV[4]) then return {0, 0} end
local glimit = tonumber(ARGV[5])
if glimit >= 0 and redis.call('ZCARD', KEYS[5]) >= glimit then return {0, 0} end
local rcount = tonumber(ARGV[7])
if rcount > 0 then
  local per = tonumber(ARGV[8])
  redis.call('ZREMRANGEBYSCORE', KEYS[4], '-inf', now - per)
  if redis.call('ZCARD', KEYS[4]) >= rcount then
    local oldest = redis.call('ZRANGE', KEYS[4], 0, 0, 'WITHSCORES')
    return {0, math.max(1, tonumber(oldest[2]) + per - now)}
  end
  redis.call('ZADD', KEYS[4], now, ARGV[11])
  redis.call('PEXPIRE', KEYS[4], per * 2)
end
redis.call('ZADD', KEYS[2], now, ARGV[3])
if glimit >= 0 then
  redis.call('ZADD', KEYS[5], now, ARGV[3])
  redis.call('HSET', KEYS[3], 'group:' .. ARGV[6], ARGV[5])
end
redis.call('HSET', KEYS[3], 'kind', ARGV[9], 'limit', ARGV[4])
return {1, 0}
`);

/** Remove one claim, from the global set and the group set. KEYS: claims, group (or claims). ARGV: claimName. */
export const RELEASE = script(`
redis.call('ZREM', KEYS[1], ARGV[1])
redis.call('ZREM', KEYS[2], ARGV[1])
return 1
`);

/**
 * Make this process's claims exactly the given list: remove every claim it owns, add the given ones
 * back with their original age, rejoin, prune. KEYS: members, claims, meta.
 * ARGV: prefix, now, self, staleMs, hasMeta, metaLength, (meta items)*, then (claimName, group, ageMs)*
 * Returns the live member names.
 */
export const RECONCILE = script(`
local prefix = ARGV[1]
local now = now_ms(ARGV[2])
local metaLen = tonumber(ARGV[6])
redis.call('ZADD', KEYS[1], now, ARGV[3])
redis.call('PEXPIRE', KEYS[1], tonumber(ARGV[4]) * 10)
if ARGV[5] == '1' then write_meta(KEYS[3], ARGV, 7, 6 + metaLen) end
local owned = ARGV[3] .. '/'
remove_owned(KEYS[2], owned)
for _, key in ipairs(group_keys(prefix, KEYS[3])) do remove_owned(key, owned) end
for i = 7 + metaLen, #ARGV, 3 do
  local started = now - tonumber(ARGV[i + 2])
  redis.call('ZADD', KEYS[2], started, ARGV[i])
  if ARGV[i + 1] ~= '' then redis.call('ZADD', prefix .. 'group:' .. ARGV[i + 1], started, ARGV[i]) end
end
return prune(prefix, KEYS[1], KEYS[2], KEYS[3], now, tonumber(ARGV[4]))
`);

/** Clean shutdown: remove this process's claims and membership. KEYS: members, claims, meta. ARGV: prefix, self. */
export const LEAVE = script(`
local owned = ARGV[2] .. '/'
remove_owned(KEYS[2], owned)
for _, key in ipairs(group_keys(ARGV[1], KEYS[3])) do remove_owned(key, owned) end
redis.call('ZREM', KEYS[1], ARGV[2])
if redis.call('ZCARD', KEYS[1]) == 0 and redis.call('ZCARD', KEYS[2]) == 0 then redis.call('DEL', KEYS[3]) end
return 1
`);

/**
 * Everything \`status\` shows, read only. KEYS: members, claims, meta. ARGV: prefix, now, staleMs.
 * Returns {now, {name, seen, ...}, {claim, startedAt, ...}, {field, value, ...}, {group, count, ...}}.
 */
export const READ = script(`
local now = now_ms(ARGV[2])
local cutoff = string.format('%.0f', now - tonumber(ARGV[3]))
local members = redis.call('ZRANGEBYSCORE', KEYS[1], '(' .. cutoff, '+inf', 'WITHSCORES')
local claims = redis.call('ZRANGE', KEYS[2], 0, -1, 'WITHSCORES')
local meta = redis.call('HGETALL', KEYS[3])
local counts = {}
for _, key in ipairs(group_keys(ARGV[1], KEYS[3])) do
  counts[#counts + 1] = string.sub(key, #ARGV[1] + #'group:' + 1)
  counts[#counts + 1] = redis.call('ZCARD', key)
end
return {now, members, claims, meta, counts}
`);
