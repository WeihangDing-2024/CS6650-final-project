-- claim.lua: Order API's idempotency check (owner: A). Atomic.
-- Key layout: design_docs/order-api-redis-keys.md
--
-- KEYS[1] idem:<user_id>:<idempotency_key>       (HASH, expires after IDEM_TTL)
-- KEYS[2] inflight:<user_id>:<idempotency_key>   (STRING, the in-flight lock)
-- ARGV[1] candidate order_id   ARGV[2] request hash
-- ARGV[3] now (unix ms)        ARGV[4] TTL (seconds)
-- ARGV[5] lock token (unique per request)   ARGV[6] lock TTL (ms)
--
-- Returns {is_new, order_id, req_hash, result, lock}
--   is_new  1: the key is new; the candidate id is now bound to it
--           0: the key was seen before; order_id / req_hash / result are the stored ones
--   result  the remembered rejection (SOLD_OUT / LIMIT_EXCEEDED / SKU_NOT_FOUND) or ""
--   lock    1: this request holds the in-flight lock and may call Inventory
--           0: no lock needed (different body -> 422, or a remembered rejection)
--          -1: another request with this key holds the lock right now
--
-- The lock means at most one request per key talks to Inventory at a time, so
-- two retries of one order can never publish and roll back concurrently.
local old = redis.call('HMGET', KEYS[1], 'order_id', 'req_hash', 'result')
if old[1] then
  local hash, result = old[2] or '', old[3] or ''
  if hash ~= ARGV[2] or result ~= '' then
    return {0, old[1], hash, result, 0}
  end
  if not redis.call('SET', KEYS[2], ARGV[5], 'NX', 'PX', ARGV[6]) then
    return {0, old[1], hash, '', -1}
  end
  return {0, old[1], hash, '', 1}
end

-- New key. The lock TTL (seconds) is far shorter than IDEM_TTL (hours), so no
-- live lock can exist for a key without a record: take it unconditionally.
redis.call('HSET', KEYS[1], 'order_id', ARGV[1], 'req_hash', ARGV[2], 'created_at', ARGV[3])
redis.call('EXPIRE', KEYS[1], ARGV[4])
redis.call('SET', KEYS[2], ARGV[5], 'PX', ARGV[6])
return {1, ARGV[1], ARGV[2], '', 1}
