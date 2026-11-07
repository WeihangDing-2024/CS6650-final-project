-- reserve.lua: the atomic inventory deduction (Lucidchart "Lua script").
-- Called by Inventory. Safe to call any number of times for the same order.
--
-- KEYS[1] stock:<sku_id>       KEYS[2] reserved:<sku_id>
-- KEYS[3] buyers:<sku_id>      KEYS[4] order:<order_id>
-- ARGV[1] order_id   ARGV[2] user_id   ARGV[3] now (unix ms)

-- 1. Already deducted for this order (e.g. Order API retried after a timeout)?
--    Change nothing. Must come before step 2, or a retry looks like a 2nd buy.
if redis.call('SISMEMBER', KEYS[2], ARGV[1]) == 1 then
  return 'ALREADY_RESERVED'
end
-- 2. Per-user purchase limit: one ticket per user per sku.
if redis.call('SISMEMBER', KEYS[3], ARGV[2]) == 1 then
  return 'LIMIT_EXCEEDED'
end
-- 3. Stock check. A missing key means the seed script never loaded this sku.
local stock = redis.call('GET', KEYS[1])
if not stock then
  return 'SKU_NOT_FOUND'
end
if tonumber(stock) <= 0 then
  return 'SOLD_OUT'
end
-- 4. All checks passed: write all four places in one step.
redis.call('DECR', KEYS[1])
redis.call('SADD', KEYS[2], ARGV[1])
redis.call('SADD', KEYS[3], ARGV[2])
redis.call('HSET', KEYS[4], 'status', 'RESERVED', 'updated_at', ARGV[3])
return 'OK'
