-- Close an issue. Because scripts run one at a time, every apply or withdraw
-- either finished before this script ran or will see status = closed.
-- KEYS[1] issue hash  KEYS[2] idempotency hash  ARGV[1] seconds to keep idempotency keys
local status = redis.call('HGET', KEYS[1], 'status')
if not status then
  return {'no_issue'}
end
if status == 'open' then
  local t = redis.call('TIME')
  local now = t[1] .. string.format('%06d', tonumber(t[2]))
  redis.call('HSET', KEYS[1], 'status', 'closed', 'closed_at', now)
  redis.call('EXPIRE', KEYS[2], ARGV[1])
end
-- Return the snapshot from the same atomic step, so the close response shows
-- exactly the state at the moment of closing.
local out = {'ok'}
for _, x in ipairs(redis.call('HGETALL', KEYS[1])) do
  out[#out + 1] = x
end
return out
