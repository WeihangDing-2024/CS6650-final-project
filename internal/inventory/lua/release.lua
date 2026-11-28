---@diagnostic disable: undefined-global
-- (redis, KEYS and ARGV are provided by Redis when it runs the script.)
--
-- release.lua: give back the stock of one order after its OrderReserved
-- message definitely did not reach RabbitMQ (design_docs/redis-keys.md).
--
-- Only an order still in 'reserved' is released, and only once. Without this
-- check a late release could undo an order the Worker already confirmed, or
-- a double release could add the stock back twice; both would oversell.
--
-- KEYS[1] stock:{sku_id}    KEYS[2] buyers:{sku_id}    KEYS[3] order:{order_id}
-- ARGV[1] sku_id   ARGV[2] user_id
--
-- Returns:
--   'RELEASED'      stock given back, status is now 'released'
--   'NOT_RESERVED'  status is not 'reserved' (or the order belongs to another
--                   sku/user); nothing changed

local order = redis.call('HMGET', KEYS[3], 'status', 'sku_id', 'user_id')
if order[1] ~= 'reserved' or order[2] ~= ARGV[1] or order[3] ~= ARGV[2] then
  return 'NOT_RESERVED'
end

redis.call('INCR', KEYS[1])
redis.call('SREM', KEYS[2], ARGV[2])
-- sku_id, user_id and reserved_at stay, for debugging.
redis.call('HSET', KEYS[3], 'status', 'released')
return 'RELEASED'
