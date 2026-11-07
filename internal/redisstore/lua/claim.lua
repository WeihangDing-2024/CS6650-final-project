-- claim.lua: idempotency check + create the order record, atomically.
-- Called by Order API on every POST /orders.
--
-- KEYS[1] idem:<user_id>:<idempotency_key>
-- KEYS[2] order:<new_order_id>
-- ARGV[1] new order_id   ARGV[2] sku_id   ARGV[3] user_id
-- ARGV[4] request hash   ARGV[5] now (unix ms)   ARGV[6] idem TTL (seconds)
--
-- Returns {1, order_id} when this key is new (order created as PENDING),
--         {0, order_id} when the key was seen before (the old order_id).
local existing = redis.call('GET', KEYS[1])
if existing then
  return {0, existing}
end
redis.call('SET', KEYS[1], ARGV[1], 'EX', ARGV[6])
redis.call('HSET', KEYS[2],
  'order_id', ARGV[1], 'sku_id', ARGV[2], 'user_id', ARGV[3],
  'req_hash', ARGV[4], 'status', 'PENDING',
  'created_at', ARGV[5], 'updated_at', ARGV[5])
return {1, ARGV[1]}
