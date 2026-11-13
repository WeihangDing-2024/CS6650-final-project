# Redis keys used by the Order API (owner: A)

[redis-keys.md](redis-keys.md) says "the rate-limit and idempotency keys are defined by A" —
this is that document. `stock:`, `buyers:` and `order:` are defined in redis-keys.md and not
repeated here. All key names come from `internal/redisstore`; services never build them by hand.

## Keys

| Key | Type | Value | Written by | Expires |
|---|---|---|---|---|
| `idem:{user_id}:{idempotency_key}` | Hash | What this idempotency key is bound to; fields below | Order API | `IDEM_TTL` (default 24h) |
| `ratelimit:{unix_second}` | String (int) | Requests admitted in that second; only when `RATE_LIMIT_MODE=redis` | Order API (`INCR`) | 2 s |

Of B's keys, the Order API only **reads** `order:{order_id}`: to decide whether a retry must call
Inventory again, to check the status after a timeout, and for `GET /orders/{id}`.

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

## Correctness check (the oversell metric)

Under redis-keys.md every successful reserve adds exactly one user to `buyers` and takes exactly
one unit of `stock`, and a rollback undoes both. So at all times:

```
stock:{sku_id} + SCARD buyers:{sku_id} == initial stock
stock:{sku_id} >= 0
```

`redisstore.Store.Check(sku)` returns both numbers. Once the MQ has drained,
`SCARD buyers:{sku_id}` should also equal the number of rows for that sku in Postgres — the check
C's reconciliation script performs.

## One difference from redis-keys.md (B, please confirm)

The rollback in redis-keys.md has no guard: if the same order were rolled back twice (e.g.
Inventory retrying its rollback), the stock would be added back twice and later oversold.
`internal/redisstore/lua/release.lua` adds one: **it only rolls back while `order:{order_id}`
is `reserved`**, and otherwise does nothing and returns `NOT_RESERVED`. Every other step matches
redis-keys.md exactly.

`internal/redisstore/lua/reserve.lua` and `release.lua` follow redis-keys.md so that the tests and
`cmd/inventory-stub` can run. B owns them and can use them as they are or replace them.
