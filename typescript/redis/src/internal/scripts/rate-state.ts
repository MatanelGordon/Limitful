/**
 * The first part of the throughput script, see `rate.ts`: its arguments, the
 * rules as their texts say them, the stored state and the time of the scope.
 */
export const RATE_STATE = `local STATE, LOG, RULES = KEYS[1], KEYS[2], KEYS[3]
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
  'pastAt', 'raw' }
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
-- What the server clock says. 'now' is the time of the scope.
local server = now
-- The time of a scope never goes back, or starts that were counted would be
-- free again. A server clock that is a little behind is waited for.
if state then
  -- After the clock was set back, a jump forward of more than a lease is it
  -- being set right again, so what was added is taken back first. Calls are
  -- never that far apart while a controller of the scope is alive.
  local jumped = server - (state.raw or server)
  if jumped > lease then state.offset = math.max(0, state.offset - jumped) end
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
`;
