-- release.lua: roll back reserve.lua when publishing to the MQ explicitly
-- FAILED (spec owner: B). Never call it on a confirm timeout: the message may
-- already be queued, and giving the ticket back would oversell.
--
-- KEYS / ARGV: same as reserve.lua
--
-- Guarded by the order's status so a second call can't add stock back twice.
-- Returns 'RELEASED' or 'NOT_RESERVED'.
if redis.call('GET', KEYS[3]) ~= 'reserved' then
  return 'NOT_RESERVED'
end
redis.call('INCR', KEYS[1])
redis.call('SREM', KEYS[2], ARGV[1])
redis.call('SET', KEYS[3], 'released')
return 'RELEASED'
