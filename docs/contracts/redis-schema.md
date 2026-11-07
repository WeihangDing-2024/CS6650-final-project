# Redis structure (owner: A, shared with B)

Status: **draft v1** — this fills in the Lucidchart's "redis 存储结构 tbd" box.
Code: `internal/redisstore` (key helpers + the three Lua scripts). **Never build
key strings by hand in a service; call `redisstore.StockKey(...)` etc.**

One Redis instance (the proposal: "one Redis avoids consensus; Redis down =
sale stops"). Config in `infra/redis/redis.conf` (AOF everysec, `noeviction`).

## Keys

`<x>` is a placeholder, not literal braces.

| Key | Type | Value | Written by | Read by | TTL |
|-----|------|-------|-----------|---------|-----|
| `stock:<sku_id>` | STRING (int) | remaining tickets (库存计数) | seed script; `reserve.lua` DECR; `release.lua` INCR | Inventory | none |
| `reserved:<sku_id>` | SET | `order_id`s that took a ticket (已预留的订单集合) | `reserve.lua` SADD; `release.lua` SREM | Inventory, reconciliation | none |
| `buyers:<sku_id>` | SET | `user_id`s that bought this SKU (已购用户集合) — the 1-per-user limit | `reserve.lua` SADD; `release.lua` SREM | Inventory | none |
| `order:<order_id>` | HASH | one order's state (订单状态), fields below | `claim.lua` (create), `reserve.lua`, `release.lua`, Order API, Inventory, Worker | Order API, `GET /orders/{id}` | none during the sale |
| `idem:<user_id>:<idempotency_key>` | STRING | the `order_id` this key created | `claim.lua` (SET … EX) | Order API | `IDEM_TTL` (24h) |
| `ratelimit:<unix_second>` | STRING (int) | requests admitted in that second, only when `RATE_LIMIT_MODE=redis` | Order API (INCR) | Order API | 2 s |

Why the idempotency key is scoped by `user_id`: two fans' clients could
generate the same key; scoping makes a collision harmless.

Why IDs are restricted to `[A-Za-z0-9_-]`: `:` is the key separator, so a
`user_id` like `a:b` could forge someone else's `idem:` key.

### `order:<order_id>` fields

| Field | Example | Set by |
|-------|---------|--------|
| `order_id` | `01a1b754-2da5-74ce-…` (UUIDv7) | claim |
| `sku_id` | `concert-1` | claim |
| `user_id` | `alice` | claim |
| `req_hash` | `a3f9…` (sha256 prefix of the body) | claim — detects key reuse with a different body |
| `status` | see below | everyone, as the order moves |
| `reason` | `SOLD_OUT` | Order API, only with `REJECTED` |
| `created_at`, `updated_at` | Unix ms | claim / every status change |

## Order states

```
              claim.lua              reserve.lua OK          publish OK
  (new key) ───────────► PENDING ───────────────► RESERVED ─────────────► QUEUED ──► CONFIRMED
                            │                        │  publish failed        │  (Worker wrote DB)
                            │ SOLD_OUT / LIMIT /     ▼  release.lua           ▼
                            │ SKU_NOT_FOUND       RELEASED                  FAILED
                            ▼                     (retry with same key       (DLQ)
                         REJECTED                  goes round again)
```

| Status | Who sets it | Stock taken? | Fan sees |
|--------|-------------|--------------|----------|
| `PENDING` | Order API (`claim.lua`) | no | nothing yet / 503 on timeout |
| `RESERVED` | Inventory (`reserve.lua`) | yes | — (transient) |
| `QUEUED` | Inventory, after publish | yes | **202 success** ("point that user receives success message") |
| `CONFIRMED` | Worker, after the Postgres insert | yes | 202 on replay; `GET` shows CONFIRMED |
| `REJECTED` | Order API | no | 404 / 409 |
| `RELEASED` | Inventory (`release.lua`) | no (given back) | 503, retry with same key |
| `FAILED` | Worker, when the message hits the DLQ | yes ⚠️ | 500 |

⚠️ `FAILED` still holds a ticket. Whether to release it (run `release.lua`
from the DLQ consumer) is open — see "Open questions".

## Lua scripts

All three are in `internal/redisstore/lua/` and run atomically inside Redis,
so no other command can interleave — that is what prevents oversell.

### `claim.lua` — Order API's idempotency check

`KEYS = [idem:<user>:<key>, order:<new_id>]`, `ARGV = [new_id, sku_id, user_id, req_hash, now_ms, ttl_s]`

1. `GET idem` — exists? return `{0, old_order_id}`.
2. Otherwise `SET idem new_id EX ttl` and `HSET order:<new_id> … status PENDING`, return `{1, new_id}`.

Doing both in one script means two concurrent requests with the same key can
never create two orders.

### `reserve.lua` — Inventory's atomic deduct (from the Lucidchart)

`KEYS = [stock:<sku>, reserved:<sku>, buyers:<sku>, order:<id>]`, `ARGV = [order_id, user_id, now_ms]`

1. `order_id ∈ reserved`? → `ALREADY_RESERVED`, change nothing (a retry).
2. `user_id ∈ buyers`? → `LIMIT_EXCEEDED`. *Must come after step 1*, or a
   retry of the same order would look like the same user buying twice.
3. `stock` missing → `SKU_NOT_FOUND`; `stock ≤ 0` → `SOLD_OUT`.
4. `DECR stock`, `SADD reserved order_id`, `SADD buyers user_id`,
   `HSET order status RESERVED` → `OK`.

### `release.lua` — rollback when the MQ publish fails

Same keys/args. `SREM reserved order_id` returned 0 → `NOT_RESERVED` (already
released; idempotent). Otherwise `INCR stock`, `SREM buyers user_id`,
`HSET order status RELEASED` → `RELEASED`.

## Correctness invariant (for the oversell metric)

For every SKU, at any moment:

```
stock:<sku>  +  SCARD reserved:<sku>  ==  initial stock
SCARD reserved:<sku>  ==  SCARD buyers:<sku>
stock:<sku>  >=  0
```

`redisstore.Store.Check(sku)` returns the three numbers. After the queue
drains, `SCARD reserved:<sku>` should also equal
`SELECT count(*) FROM orders WHERE sku_id = …` — that is C's reconciliation
check, and it is also the exact recovery formula from the Lucidchart's
Question box (initial stock − orders in DB), so no periodic Redis→DB stock
sync is needed.

## Memory estimate

Per sold ticket ≈ one `order:` hash (~250 B) + one `idem:` string (~120 B) +
two set members (~100 B) ≈ 0.5 KB. Every *rejected* attempt also leaves an
`order:` + `idem:` (~0.4 KB). 1 M requests ≈ 400–500 MB, so for long load tests
either give Redis enough memory or add a TTL to rejected orders.

## Hot-key note (for the "hot key 分段" experiment)

Every purchase of one SKU hits `stock:<sku>`, `reserved:<sku>` and
`buyers:<sku>` — one hot key, one Redis thread. The sharded variant would be
`stock:<sku>:<shard>` (N shards, each seeded with stock/N), with the shard
picked by `hash(user_id) % N`. Trade-off to measure: throughput vs "false sold
out" (one shard empty while others still have stock). The 1-per-user check
needs `buyers:<sku>` to stay unsharded *or* the user always maps to the same
shard — `hash(user_id)` gives the latter.

## Open questions for the team

1. `infra/postgres/init.sql` has an `idempotency_keys` table owned by A, but the
   Lucidchart puts the idempotency check in Redis. Proposal: keep it in Redis
   (the hot path never touches Postgres) and drop that table, or leave it
   unused.
2. Should the DLQ consumer run `release.lua` for `FAILED` orders?
3. Redis-crash experiment (B): after a crash with AOF everysec, up to ~1 s of
   `reserve.lua` writes can be lost → those tickets can be sold again. Compare
   with the "drain the queue, then recompute stock from Postgres" recovery.
