-- The concurrency claims of one limit are a sorted set. A member names a claim
-- and its owner, and its score is the server time at which the claim lapses. A
-- live owner extends its claims with every heartbeat, so the claims of a dead
-- one disappear without anybody knowing which keys it used.
--
-- KEYS: configuration in force, claims of the group, claims of all groups (if
-- there are groups). They carry the same hash tag.
-- ARGV: operation, lease in microseconds, epoch, limit, ceiling across groups
-- (-1 for none), then members:
-- * claim, one member: returns 1 when granted and 0 when a limit is reached.
-- * hold: extends claims whose work is running. It records them even above the
--   limit, because running work cannot be undone.
-- * touch, no member: a live instance still uses this configuration.
local CONFIG = KEYS[1]
local operation, lease, epoch = ARGV[1], tonumber(ARGV[2]), tonumber(ARGV[3])
local limits = { tonumber(ARGV[4]), tonumber(ARGV[5]) }
local FIRST = 6
local now = server_time()
local ttl = whole(math.ceil(lease / 1000))

-- One configuration is in force. A newer epoch replaces it at once. Any other
-- one waits until no live instance has used it for the length of a lease, and
-- until then only makes its own claims stricter. An older epoch also waits
-- until the group holds no slot.
local stored = redis.call('HMGET', CONFIG, 'epoch', 'limit', 'ceiling')
local current = { tonumber(stored[2]), tonumber(stored[3]) }
local in_force = tonumber(stored[1])
local same = in_force == epoch and current[1] == limits[1] and current[2] == limits[2]
if not in_force or epoch > in_force then
  redis.call('HSET', CONFIG, 'epoch', whole(epoch), 'limit', whole(limits[1]), 'ceiling', whole(limits[2]))
  same = true
end
if same then
  redis.call('PEXPIRE', CONFIG, ttl)
else
  for index = 1, 2 do
    if limits[index] < 0 then
      limits[index] = current[index]
    elseif current[index] >= 0 then
      limits[index] = math.min(limits[index], current[index])
    end
  end
end
if epoch < (in_force or epoch) then
  redis.call('ZREMRANGEBYSCORE', KEYS[2], '-inf', whole(now))
  if redis.call('ZCARD', KEYS[2]) > 0 then redis.call('PEXPIRE', CONFIG, ttl) end
end
if operation == 'touch' then
  return 1
end

for index = 2, #KEYS do
  redis.call('ZREMRANGEBYSCORE', KEYS[index], '-inf', whole(now))
  local limit = limits[index - 1]
  if operation == 'claim' and limit >= 0
    and not redis.call('ZSCORE', KEYS[index], ARGV[FIRST])
    and redis.call('ZCARD', KEYS[index]) >= limit then
    return 0
  end
end
for index = 2, #KEYS do
  for member = FIRST, #ARGV do
    redis.call('ZADD', KEYS[index], whole(now + lease), ARGV[member])
  end
  redis.call('PEXPIRE', KEYS[index], ttl)
end
return 1
