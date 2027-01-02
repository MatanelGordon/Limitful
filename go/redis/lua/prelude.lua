-- Time always comes from the server. Comparing the clocks of two instances
-- would let the faster one evict the slower one.
local function server_time()
  local clock = redis.call('TIME')
  return clock[1] * 1000000 + clock[2]
end

-- Lua prints large numbers in a short form that loses digits.
local function whole(number)
  return string.format('%.0f', number)
end
