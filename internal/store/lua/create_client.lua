-- The client master is immutable: same data again is fine, different data is a conflict.
-- KEYS[1] client hash  ARGV[1] pan  ARGV[2] pan_ref (SHA-256 of the PAN)  ARGV[3] pan_masked  ARGV[4] category
local cur = redis.call('HMGET', KEYS[1], 'pan', 'category')
if cur[1] then
  if cur[1] == ARGV[1] and cur[2] == ARGV[4] then
    return {'exists'}
  end
  return {'conflict'}
end
redis.call('HSET', KEYS[1], 'pan', ARGV[1], 'pan_ref', ARGV[2], 'pan_masked', ARGV[3], 'category', ARGV[4])
return {'created'}
