---@diagnostic disable: undefined-global
-- (redis, KEYS and ARGV are provided by Redis when it runs the script.)
--
-- reserve.lua: atomic stock deduction for one order (design_docs/redis-keys.md).
-- Redis runs the whole script without interleaving any other command, which is
-- what prevents oversell. Safe to call any number of times for the same order.
--
-- KEYS[1] stock:{sku_id}    String, remaining stock
-- KEYS[2] buyers:{sku_id}   Set of user_id who already bought this sku
-- KEYS[3] order:{order_id}  Hash: status, sku_id, user_id, reserved_at
-- ARGV[1] sku_id   ARGV[2] user_id   ARGV[3] now (Unix ms)
--
-- Returns {result, status, reserved_at}:
--   {'OK', 'reserved', <now>}                       stock deducted by this call
--   {'ALREADY_RESERVED', <status>, <reserved_at>}   deducted by an earlier call; nothing changed
--   {'LIMIT_EXCEEDED', '', ''} / {'SKU_NOT_FOUND', '', ''} / {'SOLD_OUT', '', ''}

-- 1. Already deducted for this order (a retry)? Change nothing.
--    Must run before step 2, or a retry would look like the same user buying twice.
local order = redis.call('HMGET', KEYS[3], 'status', 'reserved_at')
local status = order[1]
if status == 'reserved' or status == 'confirmed' then
  return {'ALREADY_RESERVED', status, order[2] or ''}
end

-- 2. One per user per sku.
if redis.call('SISMEMBER', KEYS[2], ARGV[2]) == 1 then
  return {'LIMIT_EXCEEDED', '', ''}
end

-- 3. Stock. A missing key means the sku was never seeded.
local stock = redis.call('GET', KEYS[1])
if not stock then
  return {'SKU_NOT_FOUND', '', ''}
end
if tonumber(stock) <= 0 then
  return {'SOLD_OUT', '', ''}
end

-- 4. All checks passed: write all three places at once.
--    If the order was released before, HSET overwrites every field.
redis.call('DECR', KEYS[1])
redis.call('SADD', KEYS[2], ARGV[2])
redis.call('HSET', KEYS[3],
  'status', 'reserved',
  'sku_id', ARGV[1],
  'user_id', ARGV[2],
  'reserved_at', ARGV[3])
return {'OK', 'reserved', ARGV[3]}
