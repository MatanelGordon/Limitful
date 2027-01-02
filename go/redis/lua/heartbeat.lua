-- Joins or refreshes one instance and removes the stale ones.
-- KEYS: members. ARGV: instance, staleness threshold in microseconds.
-- Returns the number of live instances.
local now, stale = server_time(), tonumber(ARGV[2])
redis.call('ZADD', KEYS[1], whole(now), ARGV[1])
redis.call('ZREMRANGEBYSCORE', KEYS[1], '-inf', '(' .. whole(now - stale))
redis.call('PEXPIRE', KEYS[1], whole(2 * stale / 1000))
return redis.call('ZCARD', KEYS[1])
