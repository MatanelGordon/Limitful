/**
 * The third part of the throughput script: which rules are in force, and what
 * they share of their quotas.
 */
export const RATE_RULES = `-- How many live controllers have each rule. Reading them takes time, so it is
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
state.time, state.raw = now, server
for _, rule in pairs(inForce) do advance(rule) end
`;
