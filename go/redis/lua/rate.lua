-- Every operation on one shared rate.
--
-- KEYS: state, log of reservations, and the claims of all groups if a start
-- also takes a slot. They carry the same hash tag.
-- ARGV: operation, lease, epoch, kind, limit, period, bucket capacity, ceiling
-- of slots (-1 for none), then operands. Every time is in microseconds.
-- * claim, member, cost: returns {1, 0} when granted, {0, wait} when the
--   credits are spent, and {0, -1} when the slots are taken.
-- * record, then member, cost, age per start: counts starts that have already
--   happened, also above the limit.
-- * refund, then member, cost per start: takes back starts that never happened.
-- * hold, members: extends the slots of running work.
-- * touch: a live instance still uses this configuration.
--
-- The log is a sorted set of reservations by server time. It makes a repeated
-- claim harmless and is the sliding window. `used` is the sum over the part of
-- it that counts, so that a claim need not read all of it. A token bucket is
-- kept as the tokens it `owed` at `time`: absolute times are too large to add
-- up small refills exactly.
local STATE, LOG, SLOTS = KEYS[1], KEYS[2], KEYS[3]
local operation, lease, epoch = ARGV[1], tonumber(ARGV[2]), tonumber(ARGV[3])
local asked = {
  kind = ARGV[4], limit = tonumber(ARGV[5]), per = tonumber(ARGV[6]),
  capacity = tonumber(ARGV[7]), ceiling = tonumber(ARGV[8]),
}
local FIRST = 9
-- How long a reservation that no longer counts is remembered for a repeat.
local REMEMBERED = 10 * 1000 * 1000

local function text(number) return string.format('%.17g', number) end

local now = server_time()

local FIELDS = { 'epoch', 'limit', 'per', 'capacity', 'ceiling', 'seen',
  'time', 'start', 'used', 'edge', 'owed', 'since', 'tip', 'last' }

local function load()
  local raw = redis.call('HMGET', STATE, 'kind', unpack(FIELDS))
  if not raw[1] then return nil end
  local loaded = { kind = raw[1] }
  for index, field in ipairs(FIELDS) do
    loaded[field] = tonumber(raw[index + 1])
  end
  return loaded
end

local state = load()
if state then
  if state.time - now > lease then
    -- The server's clock moved far back. Waiting for it would stop all starts.
    redis.call('DEL', STATE, LOG)
    state = nil
  else
    now = math.max(now, state.time)
  end
end

local function per_token() return state.per / state.limit end

local function cost_of(entry) return tonumber(string.match(entry, '^(%d+)|')) end

-- Applies what time alone did since the last operation.
local function advance()
  local refill = (now - state.time) / per_token()
  state.time = now
  if state.kind == 'fixed' then
    if now >= state.start + state.per then
      local windows = math.floor((now - state.start) / state.per)
      state.start = state.start + windows * state.per
      state.used = 0
    end
  elseif state.kind == 'sliding' then
    local edge = now - state.per
    if edge > state.edge then
      for _, entry in ipairs(redis.call('ZRANGEBYSCORE', LOG, '(' .. text(state.edge), text(edge))) do
        state.used = state.used - cost_of(entry)
      end
      state.edge = edge
    end
  elseif state.owed > 0 then
    if refill >= state.owed then
      state.since = now - (refill - state.owed) * per_token()
    end
    state.owed = math.max(0, state.owed - refill)
    state.tip = math.max(0, state.tip - refill)
  end
end

local function available()
  if state.kind == 'bucket' then
    return state.capacity - state.owed
  end
  return state.limit - state.used
end

-- Whether anything that was spent still counts.
local function in_debt()
  if state.kind == 'bucket' then return state.owed > 0 end
  return state.used > 0
end

local function configure()
  for name, value in pairs(asked) do state[name] = value end
  state.epoch, state.seen = epoch, now
end

local function begin()
  -- The bucket has been full since ever, for starts that are recorded late.
  state = { time = now, start = now, used = 0, edge = now - asked.per,
    owed = 0, since = 0, tip = 0, last = 0 }
  redis.call('DEL', LOG)
  configure()
end

-- Counts credits as spent just now although no claim took them.
local function withhold(credits)
  if credits <= 0 then return end
  state.used = state.used + credits
  redis.call('ZADD', LOG, text(now), whole(credits) .. '|withheld at epoch ' .. whole(epoch))
end

-- Takes over the asked configuration. Starts that were made keep counting.
local function change()
  local open = available()
  local keeps = state.kind == asked.kind and state.per == asked.per
  local raise = epoch > state.epoch and asked.limit - state.limit or 0
  configure()
  if state.kind == 'bucket' then
    local tokens = math.max(0, math.min(open, state.capacity))
    state.owed, state.since, state.tip = state.capacity - tokens, now, 0
  elseif not keeps then
    -- The old log does not say what counts in the new window. Whatever was not
    -- available counts as spent just now.
    redis.call('DEL', LOG)
    state.start, state.edge, state.used = now, now - state.per, 0
    withhold(math.ceil(state.limit - open))
  else
    -- A raised limit gives no credit for time that has already passed.
    withhold(raise)
  end
end

-- One configuration is in force. A newer epoch replaces it at once. An older
-- one waits until no live instance has used the newer one for the length of a
-- lease and nothing it counts is left, so that an outdated instance cannot
-- raise the limit. Different configurations of one epoch take turns: each claim
-- is decided by its own.
if not state then
  if operation == 'touch' then return { 0, 0 } end
  begin()
else
  local same = state.epoch == epoch
  for name, value in pairs(asked) do same = same and state[name] == value end
  advance()
  if same or epoch < state.epoch and operation == 'hold' then
    state.seen = now
  elseif epoch > state.epoch or epoch == state.epoch and operation == 'claim'
    or epoch < state.epoch and now - state.seen > lease and not in_debt() then
    change()
  end
end

local function entry_of(member, cost) return whole(cost) .. '|' .. member end

-- The time at which the cost fits: in the past if it does now.
local function eligible(cost)
  if state.kind == 'bucket' then
    local missing = cost - available()
    -- The margin absorbs rounding, which is far smaller.
    return missing > 1e-6 and now + missing * per_token() or now
  end
  local total = state.used
  -- A cost above a limit that was lowered starts alone, instead of never.
  if total <= 0 or total + cost <= state.limit then return now end
  if state.kind == 'fixed' then return state.start + state.per end
  local at = now
  local oldest = redis.call('ZRANGEBYSCORE', LOG, '(' .. text(state.edge), '+inf',
    'WITHSCORES', 'LIMIT', 0, whole(total + cost - state.limit))
  for index = 1, #oldest, 2 do
    total = total - cost_of(oldest[index])
    at = tonumber(oldest[index + 1]) + state.per
    if total <= 0 or total + cost <= state.limit then break end
  end
  return at
end

local function counts(at)
  if state.kind == 'fixed' then return at >= state.start end
  return at > state.edge
end

local function spend(member, cost, at)
  if state.kind == 'bucket' then
    if state.owed > 0 then
      state.owed = state.owed + cost
    elseif at == now then
      state.owed = cost
    else
      -- What was spent in the past has been refilling since.
      state.since = math.max(state.since, at) + cost * per_token()
      state.owed = math.max(0, (state.since - now) / per_token())
    end
    state.tip, state.last = math.min(cost, state.owed), at
  elseif counts(at) then
    state.used = state.used + cost
  end
  redis.call('ZADD', LOG, text(at), entry_of(member, cost))
end

local function refund(member, cost)
  local entry = entry_of(member, cost)
  local score = redis.call('ZSCORE', LOG, entry)
  if not score then return end
  local at = tonumber(score)
  redis.call('ZREM', LOG, entry)
  if state.kind == 'bucket' then
    -- Tokens that would have overflowed a full bucket do not come back: the
    -- latest start still owes what it took.
    if at == state.last then state.tip = 0 end
    state.owed = math.max(state.tip, state.owed - cost)
  elseif counts(at) then
    state.used = math.max(0, state.used - cost)
  end
end

local function hold(member)
  redis.call('ZADD', SLOTS, whole(now + lease), member)
  redis.call('PEXPIRE', SLOTS, whole(math.ceil(lease / 1000)))
end

local function slot_is_free(member)
  redis.call('ZREMRANGEBYSCORE', SLOTS, '-inf', whole(now))
  local ceiling = asked.ceiling
  if state.ceiling >= 0 then ceiling = math.min(ceiling, state.ceiling) end
  return redis.call('ZSCORE', SLOTS, member) or redis.call('ZCARD', SLOTS) < ceiling
end

local reply = { 1, 0 }
if operation == 'claim' then
  local member, cost = ARGV[FIRST], tonumber(ARGV[FIRST + 1])
  if not redis.call('ZSCORE', LOG, entry_of(member, cost)) then
    local wait = eligible(cost) - now
    if wait > 0 then
      reply = { 0, math.ceil(wait) }
    elseif SLOTS and not slot_is_free(member) then
      reply = { 0, -1 }
    else
      spend(member, cost, now)
    end
  end
  if SLOTS and reply[1] == 1 then hold(member) end
elseif operation == 'record' then
  for index = FIRST, #ARGV, 3 do
    local member, cost = ARGV[index], tonumber(ARGV[index + 1])
    if not redis.call('ZSCORE', LOG, entry_of(member, cost)) then
      spend(member, cost, now - tonumber(ARGV[index + 2]))
    end
  end
elseif operation == 'refund' then
  for index = FIRST, #ARGV, 2 do
    refund(ARGV[index], tonumber(ARGV[index + 1]))
    if SLOTS then redis.call('ZREM', SLOTS, ARGV[index]) end
  end
elseif operation == 'hold' then
  for index = FIRST, #ARGV do hold(ARGV[index]) end
end

local forgotten = now - REMEMBERED
if state.kind == 'sliding' then
  forgotten = math.min(forgotten, state.edge)
elseif state.kind == 'fixed' then
  forgotten = math.min(forgotten, state.start - 1)
end
redis.call('ZREMRANGEBYSCORE', LOG, '-inf', text(forgotten))

local saved = { 'kind', state.kind }
for _, field in ipairs(FIELDS) do
  saved[#saved + 1] = field
  saved[#saved + 1] = text(state[field])
end
redis.call('HSET', STATE, unpack(saved))

-- State that is gone must be worth the same as state that is there.
local lasts = math.max(lease, state.per, REMEMBERED)
if state.kind == 'bucket' then lasts = math.max(lasts, state.owed * per_token()) end
local ttl = whole(math.ceil(lasts / 1000) + 1)
redis.call('PEXPIRE', STATE, ttl)
redis.call('PEXPIRE', LOG, ttl)
return reply
