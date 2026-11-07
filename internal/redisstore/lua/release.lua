-- release.lua: undo reserve.lua (Lucidchart "roll back changes in redis").
-- Called by Inventory when publishing to the MQ fails. Idempotent.
--
-- KEYS[1] stock:<sku_id>       KEYS[2] reserved:<sku_id>
-- KEYS[3] buyers:<sku_id>      KEYS[4] order:<order_id>
-- ARGV[1] order_id   ARGV[2] user_id   ARGV[3] now (unix ms)
if redis.call('SREM', KEYS[2], ARGV[1]) == 0 then
  return 'NOT_RESERVED'
end
redis.call('INCR', KEYS[1])
redis.call('SREM', KEYS[3], ARGV[2])
redis.call('HSET', KEYS[4], 'status', 'RELEASED', 'updated_at', ARGV[3])
return 'RELEASED'
