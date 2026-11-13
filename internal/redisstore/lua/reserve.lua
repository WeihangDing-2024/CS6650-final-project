-- reserve.lua: atomic stock deduction (spec owner: B, design_docs/redis-keys.md).
-- Safe to call any number of times for the same order_id.
--
-- KEYS[1] stock:<sku_id>   (STRING int)
-- KEYS[2] buyers:<sku_id>  (SET of user_id)
-- KEYS[3] order:<order_id> (STRING status: reserved | released | confirmed)
-- ARGV[1] user_id
--
-- Returns {result, current_status}

-- 1. Already deducted for this order (a retry)? Change nothing.
--    Must come before step 2, or a retry looks like the same user buying twice.
local status = redis.call('GET', KEYS[3])
if status == 'reserved' or status == 'confirmed' then
  return {'ALREADY_RESERVED', status}
end
-- 2. One per user per sku.
if redis.call('SISMEMBER', KEYS[2], ARGV[1]) == 1 then
  return {'LIMIT_EXCEEDED', ''}
end
-- 3. Stock. Missing key = the sku was never seeded.
local stock = redis.call('GET', KEYS[1])
if not stock then
  return {'SKU_NOT_FOUND', ''}
end
if tonumber(stock) <= 0 then
  return {'SOLD_OUT', ''}
end
-- 4. All checks passed: write all three places at once.
redis.call('DECR', KEYS[1])
redis.call('SADD', KEYS[2], ARGV[1])
redis.call('SET', KEYS[3], 'reserved')
return {'OK', 'reserved'}
