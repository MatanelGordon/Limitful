import { defineScript } from "./script.js";

/**
 * Every operation on a shared throughput limit.
 *
 * KEYS: state hash, reservation log. They share a hash tag.
 * ARGV: operation, epoch, rule, lease in ms, then operands:
 * - `claim`, id, cost: returns {1, 0} when granted, or {0, wait in ms}. A wait
 *   of -1 means that time alone will not free the credits.
 * - `record`, then id, cost, age in ms per start: counts starts that already
 *   happened, also above the limit.
 * - `refund`, then id, cost per start: takes back starts that did not happen.
 * - `touch`: a live process still uses this rule.
 *
 * The log is a sorted set of reservations by server time in microseconds. It
 * makes repeats harmless and is the sliding window. `used` in the state is a
 * sum over the log that saves reading all of it for every start.
 *
 * One rule governs the scope at a time. A newer epoch replaces it at once. Any
 * other rule replaces it only when no live process uses it any more, so an
 * outdated process cannot raise the limit.
 */
export const RATE = defineScript(
  "rate",
  "0588ee9f2120862896c199107d9b1859e713f76a",
  `
local STATE, LOG = KEYS[1], KEYS[2]
local operation, epoch, wire = ARGV[1], tonumber(ARGV[2]), ARGV[3]
local lease = tonumber(ARGV[4]) * 1000
-- How long a reservation is remembered after it stopped counting.
local REMEMBERED = 10 * 1000 * 1000

local clock = redis.call('TIME')
local now = clock[1] * 1000000 + clock[2]

local function text(number) return string.format('%.17g', number) end

local function parse(rule)
  local part = {}
  for value in string.gmatch(rule, '[^|]+') do part[#part + 1] = value end
  local number = function(index) return tonumber(part[index]) end
  return {
    kind = part[1], limit = number(2), per = number(3) * 1000,
    capacity = number(4), initial = number(5),
    spacing = number(6) * 1000, smooth = part[7] == '1',
    quota = part[8], quotaCapacity = number(9), quotaInitial = number(10),
    quotaCredits = number(11), quotaEvery = number(12) * 1000,
  }
end

local FIELDS = { 'epoch', 'seen', 'time', 'start', 'used', 'held', 'edge',
  'full', 'tip', 'last', 'paced', 'balance', 'applied' }

local function load()
  local raw = redis.call('HMGET', STATE, 'rule', unpack(FIELDS))
  if not raw[1] then return nil end
  local state = { rule = raw[1] }
  for index, field in ipairs(FIELDS) do
    state[field] = tonumber(raw[index + 1])
  end
  return state
end

local state = load()
if state then
  if state.time - now > lease then
    -- The server clock moved far back. Waiting for it would stop all starts.
    redis.call('DEL', STATE, LOG)
    state = nil
  else
    now = math.max(now, state.time)
  end
end

local function perToken(rule) return rule.per / rule.limit end

-- Whether a start at this time still counts in the window.
local function counts(rule, at)
  if rule.kind == 'fixed' then return at >= state.start end
  return at > state.edge
end

-- Applies what happened to the window through time alone.
local function advanceWindow(rule)
  if rule.kind == 'fixed' then
    while now >= state.start + rule.per do
      local windows = math.floor((now - state.start) / rule.per)
      state.start = state.start + math.max(1, windows) * rule.per
      state.used, state.held = 0, 0
    end
  elseif rule.kind == 'sliding' then
    local edge = now - rule.per
    if edge > state.edge then
      local expired = redis.call('ZRANGEBYSCORE', LOG,
        '(' .. text(state.edge), text(edge))
      for _, entry in ipairs(expired) do
        state.used = state.used - tonumber(string.match(entry, '^%a|(%d+)|'))
      end
      state.edge = edge
    end
  end
end

-- Applies the refills and resets that are due.
local function advanceQuota(rule)
  if rule.quota == 'refill' or rule.quota == 'reset' then
    while now >= state.applied + rule.quotaEvery do
      local times = math.max(1,
        math.floor((now - state.applied) / rule.quotaEvery))
      state.applied = state.applied + times * rule.quotaEvery
      if rule.quota == 'reset' then
        state.balance = rule.quotaCredits
      else
        state.balance = math.min(rule.quotaCapacity,
          state.balance + times * rule.quotaCredits)
      end
    end
  end
end

local function available(rule)
  if rule.kind == 'token' then
    local filling = state.full - now
    -- A microsecond absorbs rounding, which is far smaller.
    if filling <= 1 then return rule.capacity end
    return math.max(0, rule.capacity - filling / perToken(rule))
  end
  return math.max(0, rule.limit - state.used - state.held)
end

local function startQuota(rule)
  state.applied = now
  state.balance = rule.quota == 'reset' and rule.quotaCredits
    or rule.quotaInitial
end

local function begin(rule)
  state = { start = now, used = 0, held = 0, edge = now - rule.per,
    full = now + (rule.capacity - rule.initial) * perToken(rule),
    tip = 0, last = 0, paced = 0 }
  redis.call('DEL', LOG)
  startQuota(rule)
end

-- Makes credits of the sliding window unavailable until one period has passed.
-- Credits held by an earlier change keep their time.
local function holdSliding(missing)
  local entries = redis.call('ZRANGEBYSCORE', LOG,
    '(' .. text(state.edge), '+inf', 'WITHSCORES')
  for index = 1, #entries, 2 do
    local cost = string.match(entries[index], '^h|(%d+)|')
    if cost then
      cost = tonumber(cost)
      local kept = math.min(cost, missing)
      missing = missing - kept
      if kept < cost then
        redis.call('ZREM', LOG, entries[index])
        if kept > 0 then
          redis.call('ZADD', LOG, entries[index + 1],
            'h|' .. text(kept) .. '|' .. entries[index + 1])
        end
      end
      state.used = state.used - cost + kept
    end
  end
  if missing > 0 then
    redis.call('ZADD', LOG, text(now), 'h|' .. text(missing) .. '|' .. text(now))
    state.used = state.used + missing
  end
end

local function heldSliding()
  local held = 0
  local entries = redis.call('ZRANGEBYSCORE', LOG,
    '(' .. text(state.edge), '+inf')
  for _, entry in ipairs(entries) do
    held = held + tonumber(string.match(entry, '^h|(%d+)|') or 0)
  end
  return held
end

-- Starts already made keep counting, and a higher limit gives no credit for
-- time that has passed.
local function change(old, rule)
  advanceWindow(old)
  advanceQuota(old)
  local open = available(old)
  local spent
  if old.kind == 'token' then
    spent = old.capacity - open
  elseif old.kind == 'sliding' then
    spent = state.used - heldSliding()
  else
    spent = state.used
  end
  if rule.kind == 'token' then
    local tokens = math.min(open, rule.capacity)
    state.full = now + (rule.capacity - tokens) * perToken(rule)
    state.tip, state.used, state.held = 0, 0, 0
  else
    if old.kind ~= rule.kind then
      -- Only how much was spent is known, and not when. All of it is held.
      state.start, state.used, state.held, state.edge = now, 0, 0, now - 1
      -- The clock may have stood still since the last start.
      for _, entry in ipairs(redis.call('ZRANGEBYSCORE', LOG, text(now), '+inf')) do
        redis.call('ZADD', LOG, text(now - 1), entry)
      end
    end
    advanceWindow(rule)
    local known = state.used
    if rule.kind == 'sliding' then known = known - heldSliding() end
    spent = math.max(spent, known)
    open = math.floor(math.min(open, rule.limit - spent) + 1e-9)
    local missing = math.max(0, rule.limit - known - math.max(0, open))
    if rule.kind == 'sliding' then
      holdSliding(missing)
    else
      state.held = missing
    end
  end
  if rule.quota == 'none' then return end
  if old.quota == 'none' then
    startQuota(rule)
    return
  end
  state.balance = math.min(state.balance, rule.quotaCapacity)
  if rule.quota ~= old.quota or rule.quotaEvery ~= old.quotaEvery then
    state.applied = now
  end
end

if operation == 'touch' and (not state or state.rule ~= wire) then
  return { 0, 0 }
end

local governing
if not state then
  governing = parse(wire)
  begin(governing)
  state.rule, state.epoch, state.seen = wire, epoch, now
elseif state.rule == wire then
  governing = parse(wire)
  state.epoch, state.seen = math.max(state.epoch, epoch), now
elseif epoch > state.epoch or now - state.seen > lease then
  governing = parse(wire)
  change(parse(state.rule), governing)
  state.rule, state.epoch, state.seen = wire, epoch, now
else
  governing = parse(state.rule)
end
state.time = now
advanceWindow(governing)
advanceQuota(governing)

local function member(id, cost) return 's|' .. cost .. '|' .. id end

-- The time at which the start fits, 0 for now, or nil if time will not help.
local function eligible(cost)
  local rule, at = governing, 0
  if rule.kind == 'token' then
    at = state.full - (rule.capacity - cost) * perToken(rule)
    -- A microsecond absorbs rounding, which is far smaller.
    if at <= now + 1 then at = 0 end
  else
    local total = state.used + state.held
    if total > 0 and total + cost > rule.limit then
      if rule.kind == 'fixed' then
        at = state.start + rule.per
      else
        local oldest = redis.call('ZRANGEBYSCORE', LOG,
          '(' .. text(state.edge), '+inf', 'WITHSCORES',
          'LIMIT', 0, total + cost - rule.limit)
        for index = 1, #oldest, 2 do
          total = total - tonumber(string.match(oldest[index], '^%a|(%d+)|'))
          at = tonumber(oldest[index + 1]) + rule.per
          if total <= 0 or total + cost <= rule.limit then break end
        end
      end
    end
  end
  local missing = rule.quota == 'none' and 0 or cost - state.balance
  if missing > 0 then
    if rule.quota == 'refill' then
      at = math.max(at, state.applied
        + math.ceil(missing / rule.quotaCredits) * rule.quotaEvery)
    elseif rule.quota == 'reset' and cost <= rule.quotaCredits then
      at = math.max(at, state.applied + rule.quotaEvery)
    else
      return nil
    end
  end
  return math.max(at, state.paced, state.last + rule.spacing)
end

local function spend(id, cost, at)
  local rule = governing
  if rule.kind == 'token' then
    local refill = cost * perToken(rule)
    state.full = math.max(state.full, at) + refill
    state.tip = at + refill
  elseif counts(rule, at) then
    state.used = state.used + cost
  end
  if rule.quota ~= 'none'
    and (rule.quota ~= 'reset' or at >= state.applied) then
    state.balance = state.balance - cost
  end
  state.last = math.max(state.last, at)
  -- Kept as a time, so that a changed rule cannot cut the pause short.
  local pause = math.max(rule.spacing, rule.smooth and cost * perToken(rule) or 0)
  state.paced = math.max(state.paced, at + pause)
  redis.call('ZADD', LOG, text(at), member(id, text(cost)))
end

local function refund(id, cost)
  local rule, entry = governing, member(id, text(cost))
  local at = redis.call('ZSCORE', LOG, entry)
  if not at then return end
  at = tonumber(at)
  redis.call('ZREM', LOG, entry)
  if rule.kind == 'token' then
    -- Tokens that would have overflowed a full bucket do not come back.
    local refill = cost * perToken(rule)
    local latest = state.tip == at + refill
    state.full = math.max(state.full - refill, latest and 0 or state.tip)
  elseif counts(rule, at) then
    state.used = math.max(0, state.used - cost)
  end
  if rule.quota ~= 'none'
    and (rule.quota ~= 'reset' or at >= state.applied) then
    state.balance = math.min(rule.quotaCapacity, state.balance + cost)
  end
end

local reply = { 1, 0 }
if operation == 'claim' then
  local id, cost = ARGV[5], tonumber(ARGV[6])
  if not redis.call('ZSCORE', LOG, member(id, text(cost))) then
    local at = eligible(cost)
    if at == nil then
      reply = { 0, -1 }
    elseif at > now then
      -- Less than a microsecond is rounding, and not a reason to wait longer.
      reply = { 0, math.ceil((at - now - 1) / 1000) }
    else
      spend(id, cost, now)
    end
  end
elseif operation == 'record' then
  for index = 5, #ARGV, 3 do
    local id, cost = ARGV[index], tonumber(ARGV[index + 1])
    if not redis.call('ZSCORE', LOG, member(id, text(cost))) then
      spend(id, cost, now - math.floor(tonumber(ARGV[index + 2]) * 1000))
    end
  end
elseif operation == 'refund' then
  for index = 5, #ARGV, 2 do refund(ARGV[index], tonumber(ARGV[index + 1])) end
end

local forgotten = now - REMEMBERED
if governing.kind == 'sliding' then
  forgotten = math.min(forgotten, state.edge)
elseif governing.kind == 'fixed' then
  forgotten = math.min(forgotten, state.start - 1)
end
redis.call('ZREMRANGEBYSCORE', LOG, '-inf', text(forgotten))

local fields = { 'rule', state.rule }
for _, field in ipairs(FIELDS) do
  fields[#fields + 1] = field
  fields[#fields + 1] = text(state[field])
end
redis.call('HSET', STATE, unpack(fields))

-- State that is gone must be worth the same as state that is there.
local lasts = math.max(lease, governing.per, governing.spacing,
  state.paced - now, REMEMBERED)
if governing.kind == 'token' then
  lasts = math.max(lasts, state.full - now)
end
if governing.quota == 'refill' then
  lasts = math.max(lasts, governing.quotaEvery
    * math.ceil((governing.quotaCapacity - state.balance)
      / governing.quotaCredits))
elseif governing.quota == 'reset' then
  lasts = math.max(lasts, governing.quotaEvery)
end
local ttl = text(math.ceil(lasts / 1000) + 1)
redis.call('PEXPIRE', STATE, ttl)
redis.call('PEXPIRE', LOG, ttl)
return reply
`,
);
