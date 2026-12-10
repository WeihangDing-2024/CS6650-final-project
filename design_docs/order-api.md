# Order API (owner: A)

The only service clients call directly. It calls Inventory: [inventory-api.md](inventory-api.md).
Redis keys: B's in [redis-keys.md](redis-keys.md), A's own in [order-api-redis-keys.md](order-api-redis-keys.md).
Machine-readable version: [order-api.openapi.yaml](order-api.openapi.yaml). Code: `internal/orderapi`.

## Status

| Part | State |
|---|---|
| `POST /orders` → `POST /reservations`, `GET /orders/{order_id}`, `/healthz`, `/metrics` (RED) | Implemented (week 1) |
| Idempotency (`Idempotency-Key`, 422, retry rules), rate limiting (429, `RATE_LIMIT_MODE` local / redis / off), `orders_total` | Implemented (week of 11/16) |
| In-flight lock per Idempotency-Key (409 `REQUEST_IN_PROGRESS`) | Implemented (week of 11/16) |

Every request goes through four steps, in order (the "Order API" lane of the Lucidchart):

1. **Validate** → 400
2. **Rate limit** → 429 + `Retry-After`
3. **Idempotency check** in Redis → 503 + `Retry-After` if Redis is down or slow
4. **Call Inventory**, then translate its answer for the client

## Place an order

`POST /orders`

**Request**

| Where | Name | Required | Rule |
|---|---|---|---|
| header | `Idempotency-Key` | yes | 8–64 chars of `[A-Za-z0-9_-]`; a UUID works. **One key per purchase attempt — reuse it on every retry of that attempt** |
| body | `sku_id` | yes | 1–64 chars of `[A-Za-z0-9_-]` |
| body | `user_id` | yes | same |

Quantity is always 1 and the limit is 1 per user per sku (same assumption as redis-keys.md).
IDs may not contain `:` because they become part of Redis keys, where `:` is the separator.

**The Idempotency-Key is not the order_id.** The client makes the key, one per purchase attempt.
The Order API makes the order_id (UUIDv7) the first time it sees a key and binds the two, so every
retry with that key gets the same order_id. Clients never choose order_ids, so they can't pick one
that collides with someone else's order.

```http
POST /orders
Content-Type: application/json
Idempotency-Key: 6f1c2b7e-4b0e-4c55-9b55-2a1f4c0f9d10

{"sku_id": "sku-1", "user_id": "alice"}
```

**Success**

```json
HTTP/1.1 202 Accepted
{"order_id": "019a6f1e-...", "sku_id": "sku-1", "user_id": "alice",
 "status": "reserved", "request_id": "..."}
```

202 rather than 201: the stock is taken and the order is on the MQ, but the Postgres row
is written later by the Worker. `status` is `reserved` or `confirmed`. A retry with the
same key also carries the header `Idempotent-Replayed: true`.

**Errors** (one format for the whole team, same as inventory-api.md)

```json
{"error_code": "SOLD_OUT", "message": "...", "order_id": "...", "request_id": "..."}
```

| HTTP | `error_code` | When | Client should |
|---|---|---|---|
| 400 | `INVALID_REQUEST` | Missing or malformed field; `message` says which | Fix the request |
| 404 | `SKU_NOT_FOUND` | The sku was never seeded | Not retry |
| 409 | `SOLD_OUT` | No stock left | Not retry |
| 409 | `LIMIT_EXCEEDED` | This user already bought this sku | Not retry |
| 409 | `REQUEST_IN_PROGRESS` | Another request with the same key is still calling Inventory | Wait `Retry-After` s, retry with **the same key** |
| 422 | `IDEMPOTENCY_KEY_REUSED` | Same key, different body | Use a new key |
| 429 | `RATE_LIMITED` | Over the rate limit | Wait `Retry-After` s, retry with **the same key** |
| 503 | `REDIS_UNAVAILABLE` | Redis down or slower than `REDIS_TIMEOUT` | Same |
| 503 | `INVENTORY_UNAVAILABLE` | Inventory timed out, refused the connection, or returned 503 (its own error_code is in `message`) | Same |
| 500 | `INTERNAL_ERROR` | Should not happen (e.g. Inventory answered 400 — the two sides disagree on the contract) | Report a bug |

**Every 429, 503 and 409 `REQUEST_IN_PROGRESS` is safe to retry with the same key.** A key always maps to the same
order_id, and the Lua script answers "already reserved" for an order_id it has already
deducted instead of deducting again — so a retry never buys twice.

## A key that was seen before (the TBD after "check status in redis" in the Lucidchart)

| What we know | Response | Calls Inventory? |
|---|---|---|
| Body differs from the first request | 422 | no |
| First attempt was rejected (sold out / limit / unknown sku) | The same error again | no |
| `HGET order:{order_id} status` is `confirmed` | 202 | no |
| Another request with this key is calling Inventory right now | 409 `REQUEST_IN_PROGRESS` + `Retry-After` | no |
| `reserved` / `released` / key missing | Call again **with the same order_id** | yes |

**One request per key at a time (in-flight lock).** A request that is going to call Inventory first
takes `inflight:{user_id}:{key}` in the same atomic step as the idempotency check, and frees it when
it is done (success, rejection or error). A second request with that key in the meantime gets 409
`REQUEST_IN_PROGRESS` instead of calling Inventory too. Without the lock, two retries of one order
could reach Inventory together; once Inventory rolls back on an MQ failure, one could publish
while the other gives the stock back — an oversell. The lock expires after `IDEM_LOCK_TTL` in case
the instance holding it dies.

Why `reserved` still calls Inventory instead of answering 202: `reserved` only says the stock
was taken, not that the MQ message went out (the last attempt may have been `MQ_TIMEOUT`).
On the repeat call Inventory answers 200 and re-publishes; the Worker dedupes on order_id.
The cost is duplicate messages on retries; the gain is that every order a client was told succeeded
is guaranteed to be on the MQ.

Why a replay of a `confirmed` order still answers 202 and not 200: strictly, 200 would fit once the
row is in Postgres. Every success is 202 so clients handle one success code; the `status` field in
the body says whether the order is `reserved` or `confirmed`.

## When Inventory times out (the Lucidchart's "if it's timed out not fail…")

A timeout means we don't know whether Inventory finished. The Order API reads `HGET order:{order_id} status` first:

- `confirmed` → 202 (it finished; only the reply was lost)
- anything else → 503 + `Retry-After`; the client retries with the same key and the previous section takes over

## Translating Inventory's answer

| Inventory returns | Client gets |
|---|---|
| 201 / 200 | 202, with Inventory's `status` |
| 409 `SOLD_OUT` / `LIMIT_EXCEEDED`, 404 `SKU_NOT_FOUND` | The same, and it is remembered on the idempotency record so retries are answered directly |
| 503 (`MQ_UNAVAILABLE` / `MQ_TIMEOUT` / `REDIS_UNAVAILABLE`) | 503 `INVENTORY_UNAVAILABLE` |
| 400 | 500 `INTERNAL_ERROR` |
| Timeout / connection refused / unreadable body | See the previous section |

## Order status

`GET /orders/{order_id}` → `200 {"order_id": "...", "status": "reserved"}`, read with
`HGET order:{order_id} status` (`reserved` / `released` / `confirmed`). 404 `ORDER_NOT_FOUND` if missing,
400 if the id is not a UUID, 503 if Redis is unavailable.

## Endpoints from the service template

| Endpoint | Purpose |
|---|---|
| `GET /healthz` | ALB health check |
| `GET /metrics` | Prometheus: `http_requests_total`, `http_request_duration_seconds`, `http_requests_in_flight`, plus `orders_total{outcome}` |

`orders_total{outcome}` counts business outcomes, because an oversell is still an HTTP 200
and the RED metrics can't see it. Values: `reserved`, `replayed`, `sold_out`, `limit_exceeded`,
`sku_not_found`, `key_reused`, `in_progress`, `invalid`, `rate_limited`, `redis_unavailable`,
`inventory_unavailable`, `inventory_mq_unavailable`, `inventory_mq_timeout`,
`inventory_redis_unavailable`, `error`.

## Configuration (environment variables)

| Variable | Default | Meaning |
|---|---|---|
| `PORT` | `8081` | |
| `REDIS_URL` | `redis://localhost:6379/0` | same name and format as `scripts/seed.py` |
| `REDIS_POOL_SIZE` | `100` | connections per instance |
| `REDIS_TIMEOUT` | `200ms` | per Redis call |
| `INVENTORY_URL` | `http://localhost:8082` | Inventory ALB |
| `INVENTORY_TIMEOUT` | `2s` | per Inventory call; must be longer than Inventory's `MQ_CONFIRM_TIMEOUT` (1s) plus its Lua time, or the Order API gives up before Inventory can answer `MQ_TIMEOUT` and releases the in-flight lock while Inventory is still working |
| `IDEM_TTL` | `24h` | how long an idempotency record is kept |
| `IDEM_LOCK_TTL` | `INVENTORY_TIMEOUT` + 1s | how long the in-flight lock lives if its holder dies; must be longer than `INVENTORY_TIMEOUT` + `REDIS_TIMEOUT` (checked at startup) |
| `RATE_LIMIT_MODE` | `local` | `local` / `redis` / `off`, see below |
| `RATE_LIMIT_RPS` | `1000` | `local`: per instance; `redis`: whole cluster |
| `RATE_LIMIT_BURST` | `2000` | bucket size, `local` only |

### Rate-limit modes (A's experiment: local vs distributed)

| Mode | How | Cost | Accuracy |
|---|---|---|---|
| `local` | One token bucket in each instance's memory | none | Cluster total = `RPS × instances`; drifts when the ALB splits unevenly |
| `redis` | All instances share `INCR ratelimit:<second>` | One extra Redis round trip per request, on the same Redis as the stock | Exact cluster total per second (fixed window: up to 2× at a window edge) |
| `off` | No limit | — | Baseline, for finding the breaking point |

In `redis` mode a Redis error lets the request through (fail open): the idempotency check right
after it fails too and answers 503, so nothing extra gets in. With docker compose the mode is set
from the shell: `RATE_LIMIT_MODE=redis RATE_LIMIT_RPS=500 docker compose up -d order-api`
(`RATE_LIMIT_BURST` likewise). The startup log line `config` records the values in effect.

Watching it: Grafana "Flash sale overview", row **1b. Order API outcomes** — outcomes per second,
the share turned away (`rate_limited`, `in_progress`, `redis_unavailable`), and totals.

## Design decisions and why

- **Idempotency lives in Redis, not Postgres.** It is checked on every request at peak;
  putting it in Postgres sends the spike straight to the component we are protecting.
  The `idempotency_keys` table in `init.sql` is not used by this design.
- **The Order API does not retry Inventory itself.** Under overload a server-side retry doubles
  the load on the component that is already slow (retry storm). It answers 503 + `Retry-After`
  instead and the client retries with the same key — safe, and spread out over time.
- **The Order API generates the order_id** (UUIDv7, time-ordered, friendly to the Postgres
  primary-key index) and binds it to the idempotency key, so every retry of one purchase
  carries the same order_id end to end.
- **The 1-per-user limit also blocks duplicates.** For the client-retry/idempotency experiment
  this hides the effect of the key; loosen the limit there so duplicates become visible.
- **Redis is warmed up at startup** (PING + `SCRIPT LOAD`). Measured locally: the first request
  after a cold start took 357 ms (new connection plus the extra round trip of a first Lua load)
  and hit the 200 ms timeout with a 503.
