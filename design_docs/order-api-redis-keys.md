# Redis keys used by the Order API (owner: A)

[redis-keys.md](redis-keys.md) says "the rate-limit and idempotency keys are defined by A" —
this is that document. `stock:`, `buyers:` and `order:` are defined in redis-keys.md and not
repeated here. In the Order API all key names come from `internal/orderapi/store.go` (`IdemKey`, `InflightKey`,
`RateKey`, `OrderKey`, wrapping `internal/rediskeys`); the rest of its code never builds them by hand.

## Keys

| Key | Type | Value | Written by | Expires |
|---|---|---|---|---|
| `idem:{user_id}:{idempotency_key}` | Hash | What this idempotency key is bound to; fields below | Order API | `IDEM_TTL` (default 24h) |
| `inflight:{user_id}:{idempotency_key}` | String | Token of the request currently calling Inventory with this key (the in-flight lock) | Order API (`claim.lua`, freed by `release`) | `IDEM_LOCK_TTL` (default `INVENTORY_TIMEOUT` + 1s) |
| `ratelimit:{unix_second}` | String (int) | Requests admitted in that second; only when `RATE_LIMIT_MODE=redis` | Order API (`INCR`) | 2 s |

Of B's keys, the Order API only **reads** one field: `HGET order:{order_id} status`
(`order:{order_id}` is a Hash, see redis-keys.md and design-decisions.md R4). It uses it to decide
whether a retry must call Inventory again, to check the status after a timeout, and for
`GET /orders/{id}`. It never writes `stock:`, `buyers:` or `order:`.

**What happens after `IDEM_TTL` (24h):** the record is deleted, so a request with the same key is
treated as new and gets a new order_id. That is long after the sale, and the 1-per-user limit in
Inventory still rejects a second purchase, so it cannot create a duplicate order.

### `ratelimit:{unix_second}` — a fixed one-second window

Each request does `INCR ratelimit:<current second>` and is admitted while the count is at most
`RATE_LIMIT_RPS`; the next second starts a new key at 0. All Order API instances share the key,
so the limit is for the whole cluster. Two known inaccuracies, which matter when measuring the
local-vs-distributed experiment:

- **Window edges:** up to `RATE_LIMIT_RPS` can pass at the end of one second and again at the start
  of the next, so a short burst of up to 2× the limit can get through around the boundary.
- **Clock skew:** each instance picks "the current second" from its own clock. If the clocks differ,
  instances count into different keys for a moment, and the cluster total drifts slightly.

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

`KEYS = [idem:{user_id}:{key}, inflight:{user_id}:{key}]`,
`ARGV = [candidate order_id, req_hash, now_ms, ttl_seconds, lock_token, lock_ttl_ms]`

Returns `{is_new, order_id, req_hash, result, lock}`; `lock` is `1` (this request holds the lock),
`0` (no Inventory call needed, so no lock) or `-1` (another request holds it).

1. Read `order_id`, `req_hash`, `result`. If present:
   - different `req_hash` or a remembered `result` → return `{0, order_id, req_hash, result, 0}`; the
     request is answered (422 or the remembered error) without Inventory.
   - otherwise `SET inflight:… <token> NX PX <lock_ttl>`: taken → `{0, …, 1}`; already held → `{0, …, -1}`.
2. Otherwise write `order_id`, `req_hash`, `created_at`, set the TTL, take the lock, and return
   `{1, candidate order_id, req_hash, "", 1}`.

Reading and writing happen in one script, so two concurrent requests with the same key can never
create two orders, and never both call Inventory.

**Freeing the lock:** a second small script deletes `inflight:…` only if it still holds this
request's token. If the lock had expired and another request took it, a plain `DEL` would remove
theirs. The token is the request's own candidate order_id (unique per request).
