-- The client master is immutable: same data again is fine, different data is a conflict.
-- The PAN itself is never stored: only a keyed hash (pan_ref) and the masked form.
-- KEYS[1] client hash  ARGV[1] pan_ref  ARGV[2] pan_masked  ARGV[3] category
local cur = redis.call('HMGET', KEYS[1], 'pan_ref', 'category')
if cur[1] then
  if cur[1] == ARGV[1] and cur[2] == ARGV[3] then
    return {'exists'}
  end
  return {'conflict'}
end
redis.call('HSET', KEYS[1], 'pan_ref', ARGV[1], 'pan_masked', ARGV[2], 'category', ARGV[3])
return {'created'}
