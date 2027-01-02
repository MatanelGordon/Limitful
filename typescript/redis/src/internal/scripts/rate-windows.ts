/**
 * The second part of the throughput script: what one rule has left, and how it
 * takes over from another one.
 */
export const RATE_WINDOWS = `-- Whether a start at this time still counts in the window.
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
`;
