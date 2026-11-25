-- KEYS[1] issue hash  KEYS[2] index of issues (zset by creation time)
-- ARGV[1] issue id  ARGV[2..] field, value, field, value, ...
if redis.call('EXISTS', KEYS[1]) == 1 then
  return {'exists'}
end
local t = redis.call('TIME')
local now = t[1] .. string.format('%06d', tonumber(t[2]))
local args = {}
for i = 2, #ARGV do
  args[#args + 1] = ARGV[i]
end
redis.call('HSET', KEYS[1], 'status', 'open', 'seq', 0, 'created_at', now, unpack(args))
redis.call('ZADD', KEYS[2], now, ARGV[1])
return {'ok'}
