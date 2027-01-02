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
 * - `forget`, then controller, epoch each: these rules no longer apply.
 *
 * The log is a sorted set by server time in microseconds. It makes repeats
 * harmless and is the sliding window. Its members are `s|cost|id` for a start,
 * `h|cost|time` for credits that a changed rule holds back, and `m|cost|time`
 * for older starts that were merged. `used` in the state is a sum over the log
 * that saves reading all of it for every start. What leaves the log is added to
 * `past`, because a rule with a longer period may count it again.
 *
 * The rules hash has the newest rule of every live controller and the end of
 * its lease. The strictest of them decides. Epoch 0 stands for a controller
 * that is gone, whose rule is not added.
 */
export const RATE = defineScript(
  "rate",
  "1f307450f5ba0d864aa3af9d840d890f7d70b4ce",
  `
local STATE, LOG = KEYS[1], KEYS[2]
local RULES = KEYS[3]
local operation, lease = ARGV[1], tonumber(ARGV[2]) * 1000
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
    perMs = number(3), spacingMs = number(6), everyMs = number(12),
    capacity = number(4), initial = number(5),
    spacing = number(6) * 1000, smooth = part[7] == '1',
    quota = part[8], quotaCapacity = number(9), quotaInitial = number(10),
    quotaCredits = number(11), quotaEvery = number(12) * 1000,
  }
end

local FIELDS = { 'checked', 'time', 'start', 'used', 'held', 'edge', 'full',
  'filled', 'last', 'paced', 'balance', 'applied', 'quoted', 'past', 'pastAt' }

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
        state.used = state.used - tonumber(string.match(entry, '^%a|([^|]+)|'))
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

-- The highest cost that can start at once.
local function most(rule)
  local cost = rule.kind == 'token' and rule.capacity or rule.limit
  if rule.quota ~= 'none' then cost = math.min(cost, rule.quotaCapacity) end
  return cost
end

-- The strictest rule lets the fewest jobs of cost 1 start over time, and among
-- equal ones the fewest at once. The same as isStricter in the limitful package.
local function strictness(rule)
  local speed = math.min(rule.limit / rule.perMs, 1 / rule.spacingMs)
  if rule.quota == 'refill' or rule.quota == 'reset' then
    speed = math.min(speed, rule.quotaCredits / rule.everyMs)
  end
  local paced = rule.smooth or rule.spacing > 0
  return speed, paced and 1 or most(rule)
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
  state.applied, state.quoted = now, now
  state.balance = rule.quota == 'reset' and rule.quotaCredits
    or rule.quotaInitial
end

local function begin(rule)
  state = { start = now, used = 0, held = 0, edge = now - rule.per,
    full = now + (rule.capacity - rule.initial) * perToken(rule),
    filled = now, last = 0, paced = 0, past = 0, pastAt = 0 }
  redis.call('DEL', LOG)
  startQuota(rule)
end

-- Makes credits of the sliding window unavailable until one period has passed.
-- Credits held by an earlier change keep their time.
local function holdSliding(missing)
  local entries = redis.call('ZRANGEBYSCORE', LOG,
    '(' .. text(state.edge), '+inf', 'WITHSCORES')
  for index = 1, #entries, 2 do
    local cost = string.match(entries[index], '^h|([^|]+)|')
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
    held = held + tonumber(string.match(entry, '^h|([^|]+)|') or 0)
  end
  return held
end

-- The clock may have stood still since the last start. This moves that start to
-- the time before the change that happens now.
local function closeLog()
  for _, entry in ipairs(redis.call('ZRANGEBYSCORE', LOG, text(now), '+inf')) do
    redis.call('ZADD', LOG, text(now - 1), entry)
  end
end

-- Sets the window of a rule with another kind or period. Starts that had stopped
-- counting may count again.
local function countAgain(since)
  if state.past > 0 and state.pastAt > since then
    redis.call('ZADD', LOG, text(state.pastAt),
      'm|' .. text(state.past) .. '|' .. text(state.pastAt))
    state.past = 0
  end
  state.used = 0
  local entries = redis.call('ZRANGEBYSCORE', LOG, '(' .. text(since), '+inf')
  for _, entry in ipairs(entries) do
    state.used = state.used + tonumber(string.match(entry, '^%a|([^|]+)|'))
  end
end

-- Credits are only held back in the window that they were held in.
local function dropHeld()
  for _, entry in ipairs(redis.call('ZRANGEBYSCORE', LOG, '-inf', '+inf')) do
    if string.sub(entry, 1, 2) == 'h|' then redis.call('ZREM', LOG, entry) end
  end
end

-- Starts already made keep counting, and a higher limit gives no credit for
-- time that has passed.
local function change(old, rule)
  closeLog()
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
  if old.kind == 'sliding' and rule.kind ~= 'sliding' then dropHeld() end
  if rule.kind == 'token' then
    if old.kind ~= 'token' or old.limit ~= rule.limit or old.per ~= rule.per
      or old.capacity ~= rule.capacity then
      local tokens = math.min(open, rule.capacity)
      state.full = now + (rule.capacity - tokens) * perToken(rule)
      state.filled = now
    end
    state.used, state.held = 0, 0
  else
    if rule.kind == 'sliding' then
      if old.kind ~= 'sliding' or rule.per > old.per then
        state.edge, state.held = now - rule.per, 0
        countAgain(state.edge)
      end
    elseif old.kind ~= 'fixed' or rule.per > old.per then
      if old.kind ~= 'fixed' then state.start = now end
      countAgain(now - rule.per)
    end
    advanceWindow(rule)
    local known = state.used
    if rule.kind == 'sliding' then known = known - heldSliding() end
    spent = math.max(spent, known)
    open = math.min(open, rule.limit - spent)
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
    state.applied, state.quoted = now, now
  elseif rule.quotaCapacity ~= old.quotaCapacity
    or rule.quotaCredits ~= old.quotaCredits then
    state.quoted = now
  end
end

-- A rule that is less strict than the one in force changes nothing. This is the
-- common case, and then the other rules need not be read.
local haveRulesChanged = false

local function isStricter(wire)
  if not state or wire == state.rule then return false end
  local speed, cost = strictness(parse(wire))
  local speedInForce, costInForce = strictness(parse(state.rule))
  return speed < speedInForce or (speed == speedInForce and cost < costInForce)
end

-- Adds the rule of a live controller, or extends its lease.
local function keep(controller, epoch, wire, isLeaseExtended)
  if epoch == 0 then return end
  local known = redis.call('HGET', RULES, controller)
  if known then
    local knownEpoch, knownWire = string.match(known, '^(%d+)|%d+|(.*)$')
    if tonumber(knownEpoch) >= epoch then
      if not isLeaseExtended then return end
      epoch, wire = tonumber(knownEpoch), knownWire
    elseif state and knownWire == state.rule and wire ~= knownWire then
      haveRulesChanged = true
    end
  end
  haveRulesChanged = haveRulesChanged or isStricter(wire)
  redis.call('HSET', RULES, controller, string.format('%d|%.0f|%s', epoch,
    now + lease, wire))
end

-- The strictest rule of all live controllers, or nil if there is none. Among
-- equally strict ones, the rule in force stays.
local function strictest()
  local best, bestSpeed, bestCost
  local all = redis.call('HGETALL', RULES)
  for index = 1, #all, 2 do
    local ends, wire = string.match(all[index + 1], '^%d+|(%d+)|(.*)$')
    if tonumber(ends) < now then
      redis.call('HDEL', RULES, all[index])
    elseif wire ~= best then
      local speed, cost = strictness(parse(wire))
      if not best or speed < bestSpeed
        or (speed == bestSpeed and (cost < bestCost
          or (cost == bestCost and state and wire == state.rule))) then
        best, bestSpeed, bestCost = wire, speed, cost
      end
    end
  end
  return best
end

local offered
if operation == 'claim' or operation == 'record' then
  offered = ARGV[5]
  keep(ARGV[3], tonumber(ARGV[4]), offered, false)
elseif operation == 'touch' then
  for index = 3, #ARGV, 3 do
    keep(ARGV[index], tonumber(ARGV[index + 1]), ARGV[index + 2], true)
  end
elseif operation == 'forget' then
  for index = 3, #ARGV, 2 do
    local known = redis.call('HGET', RULES, ARGV[index])
    -- A newer rule may have overtaken this call.
    local epoch, wire = string.match(known or '', '^(%d+)|%d+|(.*)$')
    if epoch and tonumber(epoch) <= tonumber(ARGV[index + 1]) then
      redis.call('HDEL', RULES, ARGV[index])
      -- The next start decides, because it may bring the rule that follows.
      if state and wire == state.rule then state.checked = 0 end
    end
  end
end

-- Looking for expired leases now and then is enough. Credits are given back
-- under the rule that took them, so that is not the time to look.
local isCheckDue = state and operation ~= 'forget' and operation ~= 'refund'
  and (now - state.checked) * 4 >= lease
if state and (haveRulesChanged or isCheckDue) then
  local wire = strictest()
  if wire and wire ~= state.rule then
    change(parse(state.rule), parse(wire))
    state.rule = wire
  end
  state.checked = now
elseif not state and offered then
  local wire = strictest() or offered
  begin(parse(wire))
  state.rule, state.checked = wire, now
end
if not state then
  redis.call('PEXPIRE', RULES, ARGV[2])
  return { 1, 0 }
end
local governing = parse(state.rule)
state.time = now
advanceWindow(governing)
advanceQuota(governing)

local function member(id, cost) return 's|' .. cost .. '|' .. id end

-- The time at which the start fits, 0 for now, or nil if time will not help. A
-- cost that can never fit at once starts when nothing else counts.
local function eligible(cost)
  local rule, at = governing, 0
  if rule.kind == 'token' then
    at = state.full
      - math.max(0, rule.capacity - cost) * perToken(rule)
    -- A microsecond absorbs rounding, which is far smaller.
    if at <= now + 1 then at = 0 end
  else
    local total = state.used + state.held
    if total > 0 and total + cost > rule.limit + 1e-9 then
      if rule.kind == 'fixed' then
        at = state.start + rule.per
      else
        local oldest = redis.call('ZRANGEBYSCORE', LOG,
          '(' .. text(state.edge), '+inf', 'WITHSCORES',
          'LIMIT', 0, math.ceil(total + cost - rule.limit) + 8)
        for index = 1, #oldest, 2 do
          total = total - tonumber(string.match(oldest[index], '^%a|([^|]+)|'))
          at = tonumber(oldest[index + 1]) + rule.per
          if total <= 0 or total + cost <= rule.limit + 1e-9 then break end
        end
      end
    end
  end
  if rule.quota ~= 'none' then
    local needed = math.min(cost, rule.quotaCapacity)
    if rule.quota == 'reset' then
      needed = math.min(needed, rule.quotaCredits)
    end
    local missing = needed - state.balance
    if missing > 0 then
      if rule.quota == 'manual' then return nil end
      local times = rule.quota == 'reset' and 1
        or math.ceil(missing / rule.quotaCredits)
      at = math.max(at, state.applied + times * rule.quotaEvery)
    end
  end
  return math.max(at, state.paced, state.last + rule.spacing)
end

local function spend(id, cost, at)
  local rule = governing
  if rule.kind == 'token' then
    state.full = math.max(state.full, at) + cost * perToken(rule)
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
  if cost > most(rule)
    or (rule.quota == 'reset' and cost > rule.quotaCredits) then
    -- What does not fit at once is paid for with time.
    pause = math.max(pause, cost * perToken(rule))
    if rule.quota == 'refill' or rule.quota == 'reset' then
      pause = math.max(pause, cost / rule.quotaCredits * rule.quotaEvery)
    end
  end
  state.paced = math.max(state.paced, at + pause)
  redis.call('ZADD', LOG, text(at), member(id, text(cost)))
end

-- Calls 'visit' with the cost and time of every start since 'from'.
local function eachStart(from, visit)
  local starts = redis.call('ZRANGEBYSCORE', LOG, text(from), '+inf',
    'WITHSCORES')
  for index = 1, #starts, 2 do
    local cost = string.match(starts[index], '^s|(%d+)|')
    if cost then visit(tonumber(cost), tonumber(starts[index + 1])) end
  end
end

-- Credits that would have overflowed do not come back. So both refunds leave at
-- least what the later starts took from a limit that was full at that time.

local function refundTokens(cost, at)
  local least, speed = 0, perToken(governing)
  eachStart(at, function(other, time)
    least = math.max(least, time) + other * speed
  end)
  state.full = math.max(state.full - cost * speed, least)
end

local function refundRefills(cost, at)
  local every, credits = governing.quotaEvery, governing.quotaCredits
  local missing, last = 0, at
  local function refillUntil(time)
    local times = math.floor((time - state.applied) / every)
      - math.floor((last - state.applied) / every)
    missing = math.max(0, missing - times * credits)
    last = time
  end
  eachStart(at, function(other, time)
    refillUntil(time)
    missing = missing + other
  end)
  refillUntil(now)
  local before = governing.quotaCapacity - state.balance
  state.balance = governing.quotaCapacity - math.max(before - cost, missing)
end

local function refund(id, cost)
  local rule, entry = governing, member(id, text(cost))
  local at = redis.call('ZSCORE', LOG, entry)
  if not at then return end
  at = tonumber(at)
  redis.call('ZREM', LOG, entry)
  -- What was spent under another rule is already part of the current state.
  if rule.kind == 'token' then
    if at >= state.filled then refundTokens(cost, at) end
  elseif counts(rule, at) then
    state.used = math.max(0, state.used - cost)
  end
  if rule.quota ~= 'none' and at >= state.quoted then
    if rule.quota == 'refill' then
      refundRefills(cost, at)
    elseif rule.quota == 'manual' or at >= state.applied then
      state.balance = math.min(rule.quotaCapacity, state.balance + cost)
    end
  end
end

local reply = { 1, 0 }
if operation == 'claim' then
  local id, cost = ARGV[6], tonumber(ARGV[7])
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
  for index = 6, #ARGV, 3 do
    local id, cost = ARGV[index], tonumber(ARGV[index + 1])
    if not redis.call('ZSCORE', LOG, member(id, text(cost))) then
      spend(id, cost, now - math.floor(tonumber(ARGV[index + 2]) * 1000))
    end
  end
elseif operation == 'refund' then
  for index = 3, #ARGV, 2 do refund(ARGV[index], tonumber(ARGV[index + 1])) end
end

local forgotten = now - REMEMBERED
if governing.kind == 'sliding' then
  forgotten = math.min(forgotten, state.edge)
elseif governing.kind == 'fixed' then
  forgotten = math.min(forgotten, state.start - 1)
end
local old = redis.call('ZRANGEBYSCORE', LOG, '-inf', text(forgotten),
  'WITHSCORES')
for index = 1, #old, 2 do
  local cost = string.match(old[index], '^[sm]|([^|]+)|')
  if cost then
    state.past = state.past + tonumber(cost)
    state.pastAt = tonumber(old[index + 1])
  end
end
if #old > 0 then
  redis.call('ZREMRANGEBYSCORE', LOG, '-inf', text(forgotten))
end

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
redis.call('PEXPIRE', RULES, ttl)
return reply
`,
);
