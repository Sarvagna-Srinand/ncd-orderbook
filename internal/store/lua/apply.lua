-- The atomic allotment decision. Redis runs one script at a time, so this whole
-- script is one serializable transaction: nothing else can read or write
-- between its first line and its last.
--
-- RULE: every read and every check happens before the first write. Lua scripts
-- have no rollback, so "all or nothing" is achieved by deciding first and
-- writing only once the answer is "accept".
--
-- KEYS[1] client master hash      KEYS[4] per-PAN open amount hash (this issue)
-- KEYS[2] issue hash              KEYS[5] new application hash
-- KEYS[3] idempotency hash        KEYS[6] applications index (zset by sequence)
-- ARGV[1] client_code  ARGV[2] idempotency key  ARGV[3] body hash
-- ARGV[4] application id proposed by this request
-- ARGV[5] lines as "S1:20,S2:30" (request order)
-- ARGV[6] total units  ARGV[7] amount in paise  ARGV[8] number of lines
-- ARGV[9..] series code, units, series code, units, ...
local client = redis.call('HMGET', KEYS[1], 'pan_ref', 'pan_masked', 'category')
if not client[1] then
  return {'no_client'}
end
local pan_ref, masked, cat = client[1], client[2], client[3]

-- 1. Idempotency comes first, so a retry of an accepted request still gets its
--    original answer after the category sold out or the issue closed.
local idem_field = ARGV[1] .. '|' .. ARGV[2]
local prev = redis.call('HGET', KEYS[3], idem_field)
if prev then
  local sep = string.find(prev, '|', 1, true)
  local prev_hash = string.sub(prev, 1, sep - 1)
  local prev_app = string.sub(prev, sep + 1)
  if prev_hash ~= ARGV[3] then
    redis.call('HINCRBY', KEYS[2], 'm:dec:idempotency_conflict', 1)
    return {'declined', 'idempotency_conflict', '', cat}
  end
  if prev_app == ARGV[4] then
    -- Our own earlier attempt committed but its reply was lost on the wire.
    return {'accepted_retry', prev_app}
  end
  redis.call('HINCRBY', KEYS[2], 'm:dec:idempotent_replay', 1)
  return {'replay', prev_app}
end

-- 2. Read everything the decision needs in one go.
local total = tonumber(ARGV[6])
local amount = tonumber(ARGV[7])
local n = tonumber(ARGV[8])
local fields = {'status', 'c:' .. cat .. ':quota', 'c:' .. cat .. ':acc', 'c:' .. cat .. ':panlimit'}
for i = 1, n do
  local s = ARGV[8 + 2 * i - 1]
  fields[#fields + 1] = 's:' .. s .. ':cap'
  fields[#fields + 1] = 's:' .. s .. ':acc'
end
local v = redis.call('HMGET', KEYS[2], unpack(fields))
if not v[1] then
  return {'no_issue'}
end
for i = 1, n do
  if not v[4 + 2 * i - 1] then
    return {'unknown_series', ARGV[8 + 2 * i - 1]}
  end
end

local function decline(reason, detail)
  redis.call('HINCRBY', KEYS[2], 'm:dec:' .. reason, 1)
  return {'declined', reason, detail or '', cat}
end

-- 3. Checks, in a fixed order.
if v[1] ~= 'open' then
  return decline('issue_closed')
end

local pan_field = cat .. '|' .. pan_ref
local pan_limit = v[4] and tonumber(v[4])
if pan_limit then
  local open_amount = tonumber(redis.call('HGET', KEYS[4], pan_field) or '0')
  if open_amount + amount > pan_limit then
    return decline('pan_limit_exceeded')
  end
end

-- A category the issue does not define has quota 0, so it is always exhausted.
local quota = tonumber(v[2] or '0')
local accepted = tonumber(v[3] or '0')
if accepted + total > quota then
  return decline('category_exhausted')
end

local short = {}
for i = 1, n do
  local cap = tonumber(v[4 + 2 * i - 1])
  local s_acc = tonumber(v[4 + 2 * i] or '0')
  if s_acc + tonumber(ARGV[8 + 2 * i]) > cap then
    short[#short + 1] = ARGV[8 + 2 * i - 1]
  end
end
if #short > 0 then
  return decline('series_exhausted', table.concat(short, ','))
end

-- 4. Commit. Nothing below can fail a check; it only writes.
local t = redis.call('TIME')
local now = t[1] .. string.format('%06d', tonumber(t[2]))
local seq = redis.call('HINCRBY', KEYS[2], 'seq', 1)
redis.call('HINCRBY', KEYS[2], 'c:' .. cat .. ':acc', ARGV[6])
for i = 1, n do
  redis.call('HINCRBY', KEYS[2], 's:' .. ARGV[8 + 2 * i - 1] .. ':acc', ARGV[8 + 2 * i])
end
redis.call('HINCRBY', KEYS[4], pan_field, ARGV[7])
redis.call('HSET', KEYS[5],
  'client', ARGV[1], 'pan_masked', masked, 'category', cat, 'lines', ARGV[5],
  'total_units', ARGV[6], 'amount', ARGV[7], 'seq', seq, 'status', 'accepted',
  'created_at', now)
redis.call('HSET', KEYS[3], idem_field, ARGV[3] .. '|' .. ARGV[4])
redis.call('ZADD', KEYS[6], seq, ARGV[4])
redis.call('HINCRBY', KEYS[2], 'm:acc:' .. cat, 1)
return {'accepted', tostring(seq), now, masked, cat}
