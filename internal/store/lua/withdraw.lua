-- Withdraw an accepted application exactly once and give its units back.
-- KEYS[1] application hash  KEYS[2] issue hash  KEYS[3] per-PAN open amount hash
-- KEYS[4] client master hash of the caller
-- ARGV[1] caller client_code  ARGV[2] per-request nonce (makes a network retry safe)
local a = redis.call('HMGET', KEYS[1], 'client', 'status', 'category', 'lines',
  'total_units', 'amount', 'withdrawn_by', 'seq', 'pan_masked', 'created_at', 'withdrawn_at')
-- Unknown application and "not yours" look identical on purpose.
if not a[1] or a[1] ~= ARGV[1] then
  return {'not_found'}
end
local function body(withdrawn_at)
  return {'ok', a[3], a[4], a[5], a[6], tostring(a[8]), a[9], a[10], withdrawn_at}
end
if a[2] ~= 'accepted' and a[7] == ARGV[2] then
  return body(a[11]) -- the same request again (its first reply was lost): same answer
end
if redis.call('HGET', KEYS[2], 'status') ~= 'open' then
  return {'declined', 'issue_closed'}
end
if a[2] ~= 'accepted' then
  return {'declined', 'already_withdrawn'}
end
local pan_ref = redis.call('HGET', KEYS[4], 'pan_ref')
if not pan_ref then
  return {'not_found'}
end

-- All checks passed: only writes below.
local t = redis.call('TIME')
local now = t[1] .. string.format('%06d', tonumber(t[2]))
redis.call('HSET', KEYS[1], 'status', 'withdrawn', 'withdrawn_at', now, 'withdrawn_by', ARGV[2])
redis.call('HINCRBY', KEYS[2], 'c:' .. a[3] .. ':acc', -tonumber(a[5]))
for series, units in string.gmatch(a[4], '([^:,]+):(%d+)') do
  redis.call('HINCRBY', KEYS[2], 's:' .. series .. ':acc', -tonumber(units))
end
redis.call('HINCRBY', KEYS[3], a[3] .. '|' .. pan_ref, '-' .. a[6])
redis.call('HINCRBY', KEYS[2], 'm:wd', 1)
return body(now)
