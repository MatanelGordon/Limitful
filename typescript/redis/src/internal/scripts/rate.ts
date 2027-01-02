import { RATE_RULES } from "./rate-rules.js";
import { RATE_STATE } from "./rate-state.js";
import { RATE_WINDOWS } from "./rate-windows.js";
import { defineScript } from "./script.js";

/**
 * Every operation on a shared throughput limit.
 *
 * KEYS: state hash, reservation log, rules hash. They share a hash tag.
 * ARGV: operation, lease in ms, then what the operation needs:
 * - `claim`, controller, epoch, rule, id, cost: returns {1, 0} when granted, or
 *   {0, wait in ms}. A wait of -1 means that time alone will not free credits.
 * - `record`, controller, epoch, rule, then id, cost, age in ms per start:
 *   counts starts that already happened, also above the limit.
 * - `refund`, then id, cost per start: takes back starts that did not happen.
 * - `touch`, then controller, epoch, rule each: these controllers are alive.
 * - `forget`, then the controllers that are gone.
 *
 * The rules hash has the newest rule of every live controller and the end of
 * its lease. A start needs the consent of every distinct rule in it, and spends
 * its cost under all of them. Epoch 0 stands for a controller that is gone,
 * whose rule is not added.
 *
 * The state hash has one field per distinct rule in force, `rule|` and its text,
 * with the numbers of that rule. The last one stays when its controller leaves.
 * A rule with a quota has no more of it left than any other rule with that quota,
 * in force or gone. What a rule that goes has spent stays with those in force. If
 * there is none, it is kept in a field \`quota|\` and the quota until it is whole
 * again, and the next rule with that quota takes it over.
 *
 * Times are the server time in microseconds, plus an `offset` that grows when
 * the server clock is set back by more than a lease. A jump forward of more than
 * a lease takes that back first, so setting the clock right frees nothing.
 *
 * The log is a sorted set by these times. It makes repeats
 * harmless and is the sliding window of every rule. Its members are
 * `s|cost|id` for a start, and `m|cost|time` for older starts that were merged.
 * `used` of a rule is a sum over the log that saves reading all of it for every
 * start. What leaves the log is added to `past`, because a rule with a longer
 * period may count it again.
 */
export const RATE = defineScript(
  "rate",
  "c784b414933e247d7b54f290e8d78e707e149472",
  [
    RATE_STATE,
    RATE_WINDOWS,
    RATE_RULES,
    `local function member(id, cost) return 's|' .. cost .. '|' .. id end

-- When a cost fits in a full sliding window.
local function roomAt(rule, credits, total)
  -- A start costs at least 1, so no more of them are needed.
  local raw = redis.call('ZRANGEBYSCORE', LOG, '(' .. text(rule.edge), '+inf',
    'WITHSCORES', 'LIMIT', 0, math.ceil(total + credits - rule.limit) + 8)
  local oldest = {}
  for index = 1, #raw, 2 do
    oldest[#oldest + 1] = { at = tonumber(raw[index + 1]),
      cost = creditsOf(rule, raw[index]) }
  end
  for _, it in ipairs(rule.holds) do
    if it.at > rule.edge then oldest[#oldest + 1] = it end
  end
  table.sort(oldest, function(a, b) return a.at < b.at end)
  local at = 0
  for _, it in ipairs(oldest) do
    total, at = total - it.cost, it.at + rule.per
    if total <= 1e-9 or total + credits <= rule.limit + 1e-9 then break end
  end
  return at
end

-- The time at which a rule allows the start, 0 for now, or nil if time will not
-- help. A cost that can never fit at once starts when nothing else counts.
local function eligible(rule, cost)
  local credits, at = charge(rule, cost), 0
  if rule.kind == 'token' then
    at = rule.full - (rule.capacity - credits) * rule.perToken
  else
    local total = rule.used + heldBy(rule)
    if total > 1e-9 and total + credits > rule.limit + 1e-9 then
      at = rule.kind == 'fixed' and rule.start + rule.per
        or roomAt(rule, credits, total)
    end
  end
  -- A microsecond absorbs rounding, which is far smaller.
  if rule.kind == 'token' and at <= now + 1 then at = 0 end
  if rule.paced > now + 1 then at = math.max(at, rule.paced) end
  local wanted = rule.quota ~= 'none' and math.min(cost, rule.quotaMost)
  if wanted and wanted > rule.balance then
    if rule.quota == 'manual' then return nil end
    local times = rule.quota == 'reset' and 1
      or math.ceil((wanted - rule.balance) / rule.quotaCredits)
    at = math.max(at, rule.applied + times * rule.quotaEvery)
  end
  return math.max(at, rule.blocked, state.last + rule.spacing)
end

-- The time that a start counts as for smooth pacing. One that is late by less
-- than a timer step counts as on time, so the steps do not add up. One that is
-- later is not caught up. But if several starts fit in a step, those of one
-- step may follow at once, or there could never be more than one per timer.
local function paceFrom(rule, pause, at)
  local late = at - rule.paced
  if late >= -1 and late < TIMER_STEP then return rule.paced end
  return late > 0 and pause < TIMER_STEP and at - TIMER_STEP or at
end

local function spend(rule, cost, at)
  local credits = charge(rule, cost)
  if rule.kind == 'token' then
    rule.full = math.max(rule.full, at) + credits * rule.perToken
  elseif counts(rule, at) then
    rule.used = rule.used + credits
  end
  if rule.quota ~= 'none'
    and (rule.quota ~= 'reset' or at >= rule.applied) then
    rule.balance = rule.balance
      - math.min(cost, math.max(rule.quotaMost, rule.balance))
  end
  if rule.smooth then
    local pause = credits * rule.perToken
    rule.paced = math.max(rule.paced, paceFrom(rule, pause, at) + pause)
  end
  -- Kept as a time, so that a changed rule cannot cut the pause short.
  local pause = rule.spacing
  if credits < cost then
    pause = math.max(pause, cost * rule.perToken)
    if rule.quota == 'refill' or rule.quota == 'reset' then
      pause = math.max(pause, cost / rule.quotaCredits * rule.quotaEvery)
    end
  end
  rule.blocked = math.max(rule.blocked, at + pause)
end

local function start(id, cost, at)
  for _, rule in pairs(inForce) do spend(rule, cost, at) end
  if at >= state.last then state.last, state.lastCost = at, cost end
  redis.call('ZADD', LOG, text(at), member(id, text(cost)))
end

-- Calls 'visit' with the credits and time of every start since 'from'.
local function eachStart(rule, from, visit, most)
  local starts = redis.call('ZRANGEBYSCORE', LOG, text(from), '+inf',
    'WITHSCORES')
  for index = 1, #starts, 2 do
    visit(creditsOf(rule, starts[index], most), tonumber(starts[index + 1]))
  end
end

-- Credits that would have overflowed do not come back. So both refunds leave at
-- least what the later starts took from a limit that was full at that time.

local function refundTokens(rule, credits, at)
  local least = 0
  eachStart(rule, at, function(other, time)
    least = math.max(least, time) + other * rule.perToken
  end)
  rule.full = math.max(rule.full - credits * rule.perToken, least)
end

local function refundRefills(rule, credits, at)
  local missing, last = 0, at
  local function refillUntil(time)
    local times = math.floor((time - rule.applied) / rule.quotaEvery)
      - math.floor((last - rule.applied) / rule.quotaEvery)
    missing = math.max(0, missing - times * rule.quotaCredits)
    last = time
  end
  eachStart(rule, at, function(other, time)
    refillUntil(time)
    missing = missing + other
  end, rule.quotaMost)
  refillUntil(now)
  local before = rule.quotaCapacity - rule.balance
  rule.balance = rule.quotaCapacity - math.max(before - credits, missing)
end

-- What was spent under an earlier rule is part of the current numbers already.
local function refund(rule, cost, at)
  local credits = charge(rule, cost)
  if rule.kind == 'token' then
    if at > rule.filled then refundTokens(rule, credits, at) end
  elseif counts(rule, at) then
    rule.used = math.max(0, rule.used - credits)
  end
  if rule.quota == 'none' or at <= rule.quoted then return end
  local taken = math.min(cost, rule.quotaMost)
  if rule.quota == 'refill' then
    refundRefills(rule, taken, at)
  elseif rule.quota == 'manual' or at >= rule.applied then
    rule.balance = math.min(rule.quotaCapacity, rule.balance + taken)
  end
end

local reply = { 1, 0 }
if operation == 'claim' then
  local id, cost = ARGV[6], tonumber(ARGV[7])
  if not redis.call('ZSCORE', LOG, member(id, text(cost))) then
    local at, isHopeless = 0, false
    for _, rule in pairs(inForce) do
      local eligibleAt = eligible(rule, cost)
      if eligibleAt then at = math.max(at, eligibleAt)
      else isHopeless = true end
    end
    if isHopeless then
      reply = { 0, -1 }
    elseif at > now then
      -- Less than a microsecond is rounding, and not a reason to wait longer.
      reply = { 0, math.ceil((at - now - 1) / 1000) }
    else
      start(id, cost, now)
    end
  end
elseif operation == 'record' then
  for index = 6, #ARGV, 3 do
    local id, cost = ARGV[index], tonumber(ARGV[index + 1])
    if not redis.call('ZSCORE', LOG, member(id, text(cost))) then
      start(id, cost, now - math.floor(tonumber(ARGV[index + 2]) * 1000))
    end
  end
elseif operation == 'refund' then
  for index = 3, #ARGV, 2 do
    local cost = tonumber(ARGV[index + 1])
    local entry = member(ARGV[index], text(cost))
    local at = redis.call('ZSCORE', LOG, entry)
    if at then
      redis.call('ZREM', LOG, entry)
      for _, rule in pairs(inForce) do refund(rule, cost, tonumber(at)) end
    end
  end
end

local forgotten = now - REMEMBERED
for _, rule in pairs(inForce) do
  if rule.kind == 'sliding' then
    forgotten = math.min(forgotten, rule.edge)
  elseif rule.kind == 'fixed' then
    forgotten = math.min(forgotten, rule.start - 1)
  end
end
local excess = redis.call('ZCOUNT', LOG, '-inf', text(forgotten)) - KEPT
if excess > 0 then
  local old = redis.call('ZRANGE', LOG, 0, excess - 1, 'WITHSCORES')
  for index = 1, #old, 2 do
    state.past = state.past + tonumber(string.match(old[index], '^%a|([^|]+)|'))
    state.pastAt = tonumber(old[index + 1])
  end
  redis.call('ZREMRANGEBYRANK', LOG, 0, excess - 1)
end

-- State that is gone must be worth the same as state that is there.
local lasts = math.max(lease, REMEMBERED)
local fields = {}
for _, name in ipairs(SHARED) do
  fields[#fields + 1] = name
  fields[#fields + 1] = text(state[name])
end
for wire, rule in pairs(inForce) do
  local values = {}
  for _, name in ipairs(OWN) do values[#values + 1] = text(rule[name]) end
  for _, it in ipairs(rule.holds) do
    -- A longer period may count these again too.
    if it.at > forgotten then
      values[#values + 1] = text(it.at)
      values[#values + 1] = text(it.cost)
    end
  end
  fields[#fields + 1] = 'rule|' .. wire
  fields[#fields + 1] = table.concat(values, ' ')
  lasts = math.max(lasts, rule.per, rule.spacing, rule.paced + TIMER_STEP - now,
    rule.blocked - now)
  if rule.kind == 'token' then lasts = math.max(lasts, rule.full - now) end
  if rule.quota == 'refill' then
    lasts = math.max(lasts, rule.quotaEvery
      * math.ceil((rule.quotaCapacity - rule.balance) / rule.quotaCredits))
  elseif rule.quota == 'reset' then
    lasts = math.max(lasts, rule.quotaEvery)
  end
end
for quota, rule in pairs(spent) do
  advanceQuota(rule)
  local whole = rule.quota == 'reset' and rule.quotaCredits or rule.quotaInitial
  if rule.balance >= whole then
    redis.call('HDEL', STATE, 'quota|' .. quota)
  else
    fields[#fields + 1] = 'quota|' .. quota
    fields[#fields + 1] = text(rule.balance) .. ' ' .. text(rule.applied)
      .. ' ' .. rule.wire
    -- A manual quota never comes back by itself, as while it is in force.
    if rule.quota ~= 'manual' then
      local times = rule.quota == 'reset' and 1
        or math.ceil((whole - rule.balance) / rule.quotaCredits)
      lasts = math.max(lasts, rule.applied + times * rule.quotaEvery - now)
    end
  end
end
redis.call('HSET', STATE, unpack(fields))

-- Setting a clock right that was set back must not end the keys early.
local ttl = text(math.ceil((lasts + state.offset) / 1000) + 1)
for _, key in ipairs(KEYS) do redis.call('PEXPIRE', key, ttl) end
return reply`,
  ].join("\n"),
);
