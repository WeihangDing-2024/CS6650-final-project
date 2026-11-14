# Redis keys used by the Order API (owner: A)

[redis-keys.md](redis-keys.md) says "the rate-limit and idempotency keys are defined by A" —
this is that document. `stock:`, `buyers:` and `order:` are defined in redis-keys.md and not
repeated here. All key names come from `internal/redisstore`; services never build them by hand.

## Keys

| Key | Type | Value | Written by | Expires |
|---|---|---|---|---|
| `idem:{user_id}:{idempotency_key}` | Hash | What this idempotency key is bound to; fields below | Order API | `IDEM_TTL` (default 24h) |
| `ratelimit:{unix_second}` | String (int) | Requests admitted in that second; only when `RATE_LIMIT_MODE=redis` | Order API (`INCR`) | 2 s |

Of B's keys, the Order API only **reads** one field: `HGET order:{order_id} status`
(`order:{order_id}` is a Hash, see redis-keys.md and design-decisions.md R4). It uses it to decide
whether a retry must call Inventory again, to check the status after a timeout, and for
`GET /orders/{id}`. It never writes `stock:`, `buyers:` or `order:`.

### Fields of `idem:{user_id}:{idempotency_key}`

| Field | Example | Meaning |
|---|---|---|
| `order_id` | `019a6f1e-…` | The order this key maps to; every retry uses it |
| `req_hash` | `a3f9…` | Fingerprint of the first request's body; same key with another body → 422 |
| `result` | `SOLD_OUT` | The error_code if the first attempt was rejected, so retries are answered without calling Inventory. Absent otherwise |
| `created_at` | Unix ms | |

**Why scoped by user_id:** two users' clients could generate the same key by chance; scoping makes that harmless.

**Why rejections are stored here and not in `order:`:** redis-keys.md says sold out and limit
exceeded "are not order states and create no order", so they live only on A's idempotency
record and never touch B's keys.

## Idempotency script `claim.lua` (atomic)

`KEYS = [idem:{user_id}:{key}]`, `ARGV = [candidate order_id, req_hash, now_ms, ttl_seconds]`

1. Read `order_id`, `req_hash`, `result`. If present → return `{0, order_id, req_hash, result}` and change nothing.
2. Otherwise write `order_id`, `req_hash`, `created_at`, set the TTL, and return `{1, candidate order_id, req_hash, ""}`.

Reading and writing happen in one script, so two concurrent requests with the same key can never create two orders.
