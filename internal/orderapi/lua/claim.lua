-- claim.lua: Order API's idempotency check (owner: A). Atomic.
-- Key layout: design_docs/order-api-redis-keys.md
--
-- KEYS[1] idem:<user_id>:<idempotency_key>   (HASH)
-- ARGV[1] candidate order_id   ARGV[2] request hash
-- ARGV[3] now (unix ms)        ARGV[4] TTL (seconds)
--
-- Returns {1, order_id, req_hash, ""}     the key is new; the candidate id is now bound to it
--         {0, order_id, req_hash, result} the key was seen before; result is the remembered
--                                         rejection (SOLD_OUT / LIMIT_EXCEEDED / SKU_NOT_FOUND) or ""
local old = redis.call('HMGET', KEYS[1], 'order_id', 'req_hash', 'result')
if old[1] then
  return {0, old[1], old[2] or '', old[3] or ''}
end
redis.call('HSET', KEYS[1], 'order_id', ARGV[1], 'req_hash', ARGV[2], 'created_at', ARGV[3])
redis.call('EXPIRE', KEYS[1], ARGV[4])
return {1, ARGV[1], ARGV[2], ''}
