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
 * the server clock is set back by more than a lease.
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
  "f719848b611238413cde968a133a1f8f8d1ef77d",
  `
local STATE, LOG, RULES = KEYS[1], KEYS[2], KEYS[3]
local operation, lease = ARGV[1], tonumber(ARGV[2]) * 1000
-- How long a reservation is remembered after it stopped counting.
local REMEMBERED = 10 * 1000 * 1000
-- So many of them keep their exact time longer, for a rule with a longer period.
local KEPT = 64
-- Timers of processes fire at whole milliseconds.
local TIMER_STEP = 1000

local clock = redis.call('TIME')
local now = clock[1] * 1000000 + clock[2]

local function text(number) return string.format('%.17g', number) end

-- Longer than anyone waits, about 30 years. A longer duration would overflow
-- the numbers here, and what is made of inf or NaN decides nothing.
local LONGEST = 1e12

-- A rule as its text says it. 'most' is the highest cost that can start at once.
local function parse(wire)
  local part = {}
  for value in string.gmatch(wire, '[^|]+') do part[#part + 1] = value end
  local number = function(index) return tonumber(part[index]) end
  local micros = function(index)
    return math.min(number(index), LONGEST) * 1000
  end
  local rule = {
    wire = wire,
    kind = part[1], limit = number(2), per = micros(3),
    capacity = number(4), initial = number(5),
    spacing = micros(6), smooth = part[7] == '1',
    quota = part[8], quotaCapacity = number(9), quotaInitial = number(10),
    quotaCredits = number(11), quotaEvery = micros(12),
  }
  rule.perToken = rule.per / rule.limit
  rule.most = rule.kind == 'token' and rule.capacity or rule.limit
  if rule.quota ~= 'none' then
    rule.quotaMost = rule.quota == 'reset'
      and math.min(rule.quotaCapacity, rule.quotaCredits) or rule.quotaCapacity
    rule.most = math.min(rule.most, rule.quotaMost)
  end
  return rule
end

-- What the state has once, and what it has for every rule. 'held' is for fixed
-- windows. Sliding ones have a list of 'holds', each with a time and credits.
local SHARED = { 'time', 'offset', 'checked', 'last', 'lastCost', 'past',
  'pastAt' }
local OWN = { 'order', 'start', 'used', 'held', 'edge', 'full', 'filled',
  'paced', 'blocked', 'balance', 'applied', 'quoted' }

-- The rules in force, by their text. Each is a parsed rule with its numbers.
-- 'spent' has the quotas of rules that are gone, each as the rule that had it.
local state, inForce, spent = nil, {}, {}

-- Names a quota. The initial credits do not matter once it is in use.
local function quotaOf(rule)
  return table.concat({ rule.quota, rule.quotaCapacity, rule.quotaCredits,
    rule.quotaEvery }, '|')
end

local function load()
  local raw = redis.call('HGETALL', STATE)
  if #raw == 0 then return end
  state = {}
  for index = 1, #raw, 2 do
    local wire = string.match(raw[index], '^rule|(.*)$')
    if wire then
      local rule, values = parse(wire), {}
      for value in string.gmatch(raw[index + 1], '%S+') do
        values[#values + 1] = tonumber(value)
      end
      for position, name in ipairs(OWN) do rule[name] = values[position] end
      rule.holds = {}
      for position = #OWN + 1, #values, 2 do
        rule.holds[#rule.holds + 1] = { at = values[position],
          cost = values[position + 1] }
      end
      inForce[wire] = rule
    elseif string.match(raw[index], '^quota|') then
      local balance, applied, text = string.match(raw[index + 1],
        '^(%S+) (%S+) (.*)$')
      local rule = parse(text)
      rule.balance, rule.applied = tonumber(balance), tonumber(applied)
      spent[quotaOf(rule)] = rule
    else
      state[raw[index]] = tonumber(raw[index + 1])
    end
  end
end

load()
-- The time of a scope never goes back, or starts that were counted would be
-- free again. A server clock that is a little behind is waited for.
if state then
  now = now + state.offset
  if state.time - now > lease then
    -- It moved far back. Waiting would stop all starts, so the difference is
    -- added from now on.
    state.offset = state.offset + state.time - now
  end
  now = math.max(now, state.time)
end

-- A cost that can never fit the limit at once takes all of it, and is paid for
-- with time. A quota counts up to 'quotaMost', however small the limit is.
local function charge(rule, cost) return math.min(cost, rule.most) end

local function creditsOf(rule, entry, most)
  local kind, cost = string.match(entry, '^(%a)|([^|]+)|')
  cost = tonumber(cost)
  return kind == 's' and math.min(cost, most or rule.most) or cost
end

-- Credits of the logged starts between two times, given as Redis wants them.
local function sumLog(rule, from, to)
  local sum = 0
  for _, entry in ipairs(redis.call('ZRANGEBYSCORE', LOG, from, to)) do
    sum = sum + creditsOf(rule, entry)
  end
  return sum
end

-- Whether a start at this time still counts in the window.
local function counts(rule, at)
  if rule.kind == 'fixed' then return at >= rule.start end
  return at > rule.edge
end

-- Credits that a change holds back.
local function heldBy(rule)
  if rule.kind ~= 'sliding' then return rule.held end
  local held = 0
  for _, hold in ipairs(rule.holds) do
    if hold.at > rule.edge then held = held + hold.cost end
  end
  return held
end

local function roll(rule)
  local windows = math.floor((now - rule.start) / rule.per)
  rule.start = rule.start + math.max(1, windows) * rule.per
  rule.used, rule.held = 0, 0
end

-- Applies the refills and resets that are due.
local function advanceQuota(rule)
  if rule.quota ~= 'refill' and rule.quota ~= 'reset' then return end
  while now >= rule.applied + rule.quotaEvery do
    local times = math.max(1,
      math.floor((now - rule.applied) / rule.quotaEvery))
    rule.applied = rule.applied + times * rule.quotaEvery
    if rule.quota == 'reset' then
      rule.balance = rule.quotaCredits
    else
      rule.balance = math.min(rule.quotaCapacity,
        rule.balance + times * rule.quotaCredits)
    end
  end
end

-- Applies what happened to a rule through time alone.
local function advance(rule)
  if rule.kind == 'fixed' then
    while now >= rule.start + rule.per do roll(rule) end
  elseif rule.kind == 'sliding' then
    local edge = now - rule.per
    if edge > rule.edge then
      rule.used = rule.used
        - sumLog(rule, '(' .. text(rule.edge), text(edge))
      rule.edge = edge
    end
  end
  advanceQuota(rule)
end

-- Credits that the strategy could spend now.
local function available(rule)
  if rule.kind == 'token' then
    local filling = rule.full - now
    -- A microsecond absorbs rounding, which is far smaller.
    if filling <= 1 then return rule.capacity end
    return math.max(0, rule.capacity - filling / rule.perToken)
  end
  return math.max(0, rule.limit - rule.used - heldBy(rule))
end

local function startQuota(rule)
  rule.applied = now
  rule.balance = rule.quota == 'reset' and rule.quotaCredits
    or rule.quotaInitial
end

-- A rule for which nothing has happened yet. 'filled' and 'quoted' are the times
-- of the last starts that its bucket and its quota do not know.
local function fresh(wire)
  local rule = parse(wire)
  rule.order, rule.start, rule.used, rule.held = 1, now, 0, 0
  rule.edge, rule.holds = now - rule.per, {}
  rule.full = now + (rule.capacity - rule.initial) * rule.perToken
  rule.filled, rule.quoted, rule.paced, rule.blocked = 0, 0, 0, 0
  startQuota(rule)
  return rule
end

-- Starts that had stopped counting may count again under a longer period.
local function recall(since)
  if state.past > 0 and state.pastAt > since then
    redis.call('ZADD', LOG, text(state.pastAt),
      'm|' .. text(state.past) .. '|' .. text(state.pastAt))
    state.past = 0
  end
end

-- Counts the starts of the last period in the window of a new rule.
local function countStarts(rule, old)
  local since = now - rule.per
  recall(since)
  rule.used, rule.held, rule.edge = 0, 0, since
  if rule.kind == 'sliding' then
    rule.used = sumLog(rule, '(' .. text(since), '+inf')
    rule.holds = old.kind == 'sliding' and old.holds or {}
  elseif old.kind ~= 'fixed' or rule.per > old.per then
    rule.start = old.kind == 'fixed' and old.start or now
    rule.used = sumLog(rule, '(' .. text(since), '+inf')
  else
    rule.start = old.start
    while now >= rule.start + rule.per do roll(rule) end
    rule.used = rule.start == old.start and old.used
      or sumLog(rule, text(rule.start), '+inf')
  end
end

-- Makes credits unavailable until one period has passed. Credits that an
-- earlier change holds back keep their time.
local function hold(rule, credits)
  if rule.kind == 'fixed' then
    rule.held = credits
    return
  end
  local holds = {}
  for _, it in ipairs(rule.holds) do
    if it.at > rule.edge and credits > 0 then
      local kept = math.min(it.cost, credits)
      credits = credits - kept
      holds[#holds + 1] = { at = it.at, cost = kept }
    end
  end
  if credits > 0 then holds[#holds + 1] = { at = now, cost = credits } end
  rule.holds = holds
end

-- When a bucket is full that takes over from a window, with every earlier start
-- counted as one, made with the last of them. The in-memory limit merges starts
-- of long ago and of earlier windows, so it never has more than this leaves.
local function refilledAt(rule)
  local total, last = state.past, state.pastAt
  local entries = redis.call('ZRANGEBYSCORE', LOG, '-inf', '+inf', 'WITHSCORES')
  for index = 1, #entries, 2 do
    total = total + tonumber(string.match(entries[index], '^%a|([^|]+)|'))
    last = math.max(last, tonumber(entries[index + 1]))
  end
  return last + total * rule.perToken
end

-- Starts to enforce a rule after another one. Starts already made keep counting,
-- and a higher limit gives no credit for time that has passed. If others still
-- have the old rule, earlier starts are only given back to that one.
local function continueAs(old, wire, isShared)
  local rule = fresh(wire)
  rule.filled, rule.quoted = state.last, state.last
  local open = available(old)
  local isSameBucket = rule.kind == 'token' and old.kind == 'token'
    and old.perToken == rule.perToken and old.per == rule.per
    and old.capacity == rule.capacity
  if isSameBucket then
    rule.full = old.full
    if not isShared then rule.filled = old.filled end
  elseif rule.kind == 'token' then
    rule.full = now
      + (rule.capacity - math.min(open, rule.capacity)) * rule.perToken
    -- A bucket hands over its tokens, so its starts are paid for already.
    -- The starts can add up to far more than the bucket ever lacked, so at
    -- most it begins empty, as in memory.
    if old.kind ~= 'token' then
      local empty = now + rule.capacity * rule.perToken
      rule.full = math.max(rule.full, math.min(refilledAt(rule), empty))
    end
  else
    local spent = old.kind == 'token' and old.capacity - open or old.used
    countStarts(rule, old)
    open = math.min(open, rule.limit - math.max(spent, rule.used))
    hold(rule, math.max(0, rule.limit - rule.used - math.max(0, open)))
  end
  rule.blocked = old.blocked
  -- The last start is paced as if the new rule had been in force.
  if rule.smooth and state.last > 0 then
    rule.paced = state.last + charge(old, state.lastCost) * rule.perToken
  end
  if rule.quota == 'none' or old.quota == 'none' then return rule end
  rule.balance = math.min(old.balance, rule.quotaCapacity)
  if rule.quota == old.quota and rule.quotaEvery == old.quotaEvery then
    rule.applied = old.applied
    if not isShared and rule.quotaCapacity == old.quotaCapacity
      and rule.quotaCredits == old.quotaCredits then
      rule.quoted = old.quoted
    end
  end
  return rule
end

-- How many live controllers have each rule. Reading them takes time, so it is
-- done at most once, and only if a rule may come or go. Ends expired leases.
local users = nil

local function countUsers()
  if users then return users end
  users = {}
  local all = redis.call('HGETALL', RULES)
  for index = 1, #all, 2 do
    local ends, wire = string.match(all[index + 1], '^%d+|(%d+)|(.*)$')
    if tonumber(ends) < now then
      redis.call('HDEL', RULES, all[index])
    else
      users[wire] = (users[wire] or 0) + 1
    end
  end
  if state then state.checked = now end
  return users
end

-- Lowers a rule to what another one of the same quota has left, and if that one
-- is 'gone', keeps the later reset, unless a 'new' rule has more left than it.
local function lower(rule, other, gone)
  advanceQuota(rule)
  advanceQuota(other)
  local isLess = other.balance < rule.balance
  local applied = isLess and other.applied or rule.applied
  if gone and rule.quota ~= 'manual' and not (isLess and gone == 'new') then
    applied = math.max(rule.applied, other.applied)
  end
  if isLess or applied ~= rule.applied then
    -- Earlier starts are not part of it, so a refund must not add to it.
    rule.balance = math.min(rule.balance, other.balance)
    rule.applied, rule.quoted = applied, state.last
  end
end

-- The rules in force that have this quota.
local function sharing(quota)
  local rules = {}
  for _, rule in pairs(inForce) do
    if rule.quota ~= 'none' and quotaOf(rule) == quota then
      rules[#rules + 1] = rule
    end
  end
  return rules
end

-- Keeps what a rule that goes has spent of its quota. The rules in force with
-- that quota go on with it. Without one, it is kept for the next that comes.
local function leave(rule)
  if rule.quota == 'none' then return end
  local quota = quotaOf(rule)
  local rules = sharing(quota)
  for _, other in ipairs(rules) do lower(other, rule, 'gone') end
  if #rules > 0 then return end
  local known = spent[quota]
  if known then lower(rule, known, 'gone') end
  spent[quota] = rule
end

-- A new rule has no more left of its quota than a rule that is in force, or one
-- that went before it.
local function takeOver(rule)
  if rule.quota == 'none' then return end
  local quota = quotaOf(rule)
  for _, other in ipairs(sharing(quota)) do lower(rule, other) end
  local gone = spent[quota]
  if not gone then return end
  lower(rule, gone, 'new')
  spent[quota] = nil
  redis.call('HDEL', STATE, 'quota|' .. quota)
end

-- Ends the rules that no live controller has. If that is all of them, they
-- stay, because the starts that were made would be forgotten with them.
local function dropUnused()
  local unused, isAnyUsed = {}, false
  for wire in pairs(inForce) do
    if (users[wire] or 0) > 0 then isAnyUsed = true
    else unused[#unused + 1] = wire end
  end
  if not isAnyUsed then return end
  for _, wire in ipairs(unused) do
    local rule = inForce[wire]
    inForce[wire] = nil
    redis.call('HDEL', STATE, 'rule|' .. wire)
    leave(rule)
  end
end

-- The rule that allows the least now, and the oldest of equal ones.
local function tightest()
  local best, least
  for _, rule in pairs(inForce) do
    local credits = math.floor(available(rule) + 1e-9)
    if rule.quota ~= 'none' then credits = math.min(credits, rule.balance) end
    if not best or credits < least
      or (credits == least and rule.order < best.order) then
      best, least = rule, credits
    end
  end
  return best
end

-- Enforces a rule that is not in force yet. It follows the previous rule of its
-- controller, or for a new controller the one that allows the least.
local function enforce(wire, previous)
  local newest = 0
  for _, rule in pairs(inForce) do
    advance(rule)
    newest = math.max(newest, rule.order)
  end
  local old = previous and inForce[previous]
  local leaving = old and 1 or 0
  old = old or tightest()
  local rule = continueAs(old, wire, (users[old.wire] or 0) > leaving)
  takeOver(rule)
  rule.order = newest + 1
  inForce[wire] = rule
end

local function readUser(controller)
  local known = redis.call('HGET', RULES, controller)
  local epoch, ends, wire = string.match(known or '', '^(%d+)|(%d+)|(.*)$')
  if not epoch or tonumber(ends) < now then return 0, nil end
  return tonumber(epoch), wire
end

-- Adds the rule of a live controller, or extends its lease.
local function keep(controller, epoch, wire, isLeaseExtended)
  if epoch == 0 then return end
  local knownEpoch, previous = readUser(controller)
  if knownEpoch >= epoch then
    if not isLeaseExtended then return end
    epoch, wire = knownEpoch, previous
  end
  local isNew = state and not inForce[wire]
  if isNew or (previous and previous ~= wire) then countUsers() end
  if isNew then enforce(wire, previous) end
  redis.call('HSET', RULES, controller, string.format('%d|%.0f|%s', epoch,
    now + lease, wire))
  if users and previous ~= wire then
    if previous then users[previous] = users[previous] - 1 end
    users[wire] = (users[wire] or 0) + 1
  end
  if state and users then dropUnused() end
end

-- The rule of a controller that is gone goes too, unless it is the last one.
local function forget(controller)
  local _, wire = readUser(controller)
  if wire and state and next(inForce, next(inForce)) then
    countUsers()
    users[wire] = users[wire] - 1
    dropUnused()
  end
  redis.call('HDEL', RULES, controller)
end

if operation == 'claim' or operation == 'record' then
  keep(ARGV[3], tonumber(ARGV[4]), ARGV[5], false)
  if not state then
    state = { time = now, offset = 0, checked = now, last = 0, lastCost = 0,
      past = 0, pastAt = 0 }
    redis.call('DEL', LOG)
    for wire, count in pairs(countUsers()) do
      if count > 0 then inForce[wire] = fresh(wire) end
    end
    if not next(inForce) then inForce[ARGV[5]] = fresh(ARGV[5]) end
  end
elseif operation == 'touch' then
  for index = 3, #ARGV, 3 do
    keep(ARGV[index], tonumber(ARGV[index + 1]), ARGV[index + 2], true)
  end
elseif operation == 'forget' then
  for index = 3, #ARGV do forget(ARGV[index]) end
end
if not state then
  redis.call('PEXPIRE', RULES, ARGV[2])
  return { 1, 0 }
end

-- Looking for expired leases now and then is enough.
if (now - state.checked) * 4 >= lease then
  countUsers()
  dropUnused()
end
state.time = now
for _, rule in pairs(inForce) do advance(rule) end

local function member(id, cost) return 's|' .. cost .. '|' .. id end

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

local ttl = text(math.ceil(lasts / 1000) + 1)
for _, key in ipairs(KEYS) do redis.call('PEXPIRE', key, ttl) end
return reply
`,
);
