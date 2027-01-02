-- Removes exactly these members, never anybody else's.
-- KEYS: sorted sets. ARGV: members.
for _, key in ipairs(KEYS) do
  for _, member in ipairs(ARGV) do
    redis.call('ZREM', key, member)
  end
end
return 1
