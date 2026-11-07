# Order API contract (owner: A)

Status: **draft v1** — matches `internal/orderapi`. Machine-readable version:
[`order-api.openapi.yaml`](order-api.openapi.yaml).

The Order API is the only service fans talk to. It does four things, in this
order (Lucidchart, "Order API" swimlane):

1. **Validate** the request → `400`
2. **Rate limit** with a token bucket (per instance) → `429` + `Retry-After`
3. **Idempotency check** in Redis → `503` + `Retry-After` if Redis is down/slow
4. **Call Inventory** and map its answer to an HTTP response

Base URL: `http://localhost:8081` locally, the client ALB in AWS.

---

## `POST /orders` — buy one ticket

### Request

| Part | Name | Required | Rule |
|------|------|----------|------|
| header | `Idempotency-Key` | yes | 8–64 chars of `[A-Za-z0-9_-]`. **One key per purchase attempt**; reuse the same key on every retry of that attempt. A UUID is fine. |
| header | `X-Request-ID` | no | Propagated to Inventory and logs. Generated if missing; always echoed back. |
| body | `sku_id` | yes | 1–64 chars of `[A-Za-z0-9_-]` |
| body | `user_id` | yes | 1–64 chars of `[A-Za-z0-9_-]` |

Quantity is always 1 and the limit is 1 per user per SKU (Lucidchart Lua
script). The Worker writes `quantity = 1` into `orders`.

```http
POST /orders
Content-Type: application/json
Idempotency-Key: 6f1c2b7e-4b0e-4c55-9b55-2a1f4c0f9d10

{"sku_id": "concert-1", "user_id": "alice"}
```

### Responses

Success:

```json
HTTP/1.1 202 Accepted
{"order_id": "01a1b754-2da5-74ce-b9b4-c84d614f637d", "sku_id": "concert-1",
 "user_id": "alice", "status": "QUEUED", "request_id": "..."}
```

`202` not `201`: the ticket is reserved and the order is on the queue, but the
Postgres row is written later by the Worker. A replay of an already-successful
key returns the same body plus the header `Idempotent-Replayed: true`.

Errors always look like:

```json
{"error": {"code": "SOLD_OUT", "message": "..."}, "order_id": "...", "request_id": "..."}
```

| HTTP | `error.code` | Meaning | Client should |
|------|--------------|---------|---------------|
| 202 | — | Ticket reserved, order queued | Show success; poll `GET /orders/{id}` if needed |
| 400 | `INVALID_BODY`, `INVALID_SKU_ID`, `INVALID_USER_ID`, `INVALID_IDEMPOTENCY_KEY` | Bad input | Fix the request |
| 404 | `SKU_NOT_FOUND` | SKU was never seeded | Stop |
| 409 | `SOLD_OUT` | No stock left | Stop |
| 409 | `LIMIT_EXCEEDED` | This user already bought this SKU | Stop |
| 422 | `IDEMPOTENCY_KEY_REUSED` | Same key, different body | Use a new key |
| 429 | `RATE_LIMITED` | Over the token bucket | Wait `Retry-After` s, **same key** |
| 503 | `REDIS_UNAVAILABLE` | Redis down or slower than `REDIS_TIMEOUT` | Wait `Retry-After` s, **same key** |
| 503 | `INVENTORY_UNAVAILABLE` | Inventory timed out / errored and Redis shows the order is not queued | Wait `Retry-After` s, **same key** |
| 503 | `ORDER_NOT_QUEUED` | RabbitMQ publish failed; Inventory gave the ticket back | Wait `Retry-After` s, **same key** |
| 500 | `ORDER_FAILED` | Worker gave up (DLQ) | Start over with a new key |

**Every 503 and 429 is safe to retry with the same key.** That is the whole
point of the design: a retry never buys twice, because the key maps to one
`order_id`, and `reserve.lua` returns `ALREADY_RESERVED` for an `order_id`
it has already deducted.

### What happens on a repeated key ("check status in redis")

This fills in the Lucidchart's *TBD* box. The key is looked up in Redis and the
order's current status decides the answer:

| Order status in Redis | Response | Calls Inventory? |
|-----------------------|----------|------------------|
| `QUEUED`, `CONFIRMED` | `202` replay | no |
| `REJECTED` | same `404`/`409` as the first time | no |
| `FAILED` | `500 ORDER_FAILED` | no |
| `PENDING`, `RESERVED`, `RELEASED` | earlier attempt did not finish → call Inventory again with the **same** `order_id` | yes (safe) |
| body hash differs | `422 IDEMPOTENCY_KEY_REUSED` | no |

### What happens when Inventory times out ("if it's timed out, not fail…")

Inventory may have deducted and queued the order and only the reply was lost.
So the Order API reads `order:<order_id>` from Redis before answering:
`QUEUED`/`CONFIRMED` → `202`; anything else → `503` + `Retry-After`. On the
retry, the table above takes over.

---

## `GET /orders/{order_id}` — order status

`200` with the order, `404 ORDER_NOT_FOUND`, `400 INVALID_ORDER_ID`, or `503`.

```json
{"order_id": "...", "sku_id": "concert-1", "user_id": "alice",
 "status": "CONFIRMED", "created_at": 1794076312353, "updated_at": 1794076312360}
```

`reason` is present when `status` is `REJECTED` (`SOLD_OUT`, `LIMIT_EXCEEDED`,
`SKU_NOT_FOUND`). Timestamps are Unix milliseconds.

## Standard endpoints (from the service template)

| Endpoint | Purpose |
|----------|---------|
| `GET /healthz` | ALB health check, `{"status":"ok"}` |
| `GET /metrics` | Prometheus: `http_requests_total`, `http_request_duration_seconds`, `http_requests_in_flight`, and `orders_total{outcome}` |

`orders_total{outcome}` outcomes (correctness, which RED metrics can't see): `queued`, `replayed`, `sold_out`,
`limit_exceeded`, `sku_not_found`, `key_reused`, `invalid`, `rate_limited`,
`redis_unavailable`, `inventory_unavailable`, `released`, `failed`, `error`.

---

## Order API → Inventory (proposed, B to confirm)

The Order API calls Inventory through the Inventory ALB.

```http
POST /inventory/reserve
Content-Type: application/json
X-Request-ID: <propagated>

{"order_id": "01a1b754-...", "sku_id": "concert-1", "user_id": "alice"}
```

| HTTP | `result` | Inventory must have… |
|------|----------|----------------------|
| 200 | `QUEUED` | run `reserve.lua` (got `OK` **or `ALREADY_RESERVED`**), published `OrderReserved`, then set `order:<id>.status = QUEUED` |
| 200 | `SOLD_OUT` / `LIMIT_EXCEEDED` / `SKU_NOT_FOUND` | changed nothing |
| 503 | `RELEASED` | publish failed → ran `release.lua` (stock returned) |
| other | — | Order API treats it like a timeout |

Three rules Inventory has to follow for the retry story to hold:

1. **On `ALREADY_RESERVED`, publish again.** The earlier attempt may have
   crashed between the Lua script and the publish; re-publishing is the only
   way that order ever reaches the Worker.
2. **Set `QUEUED` only after the publish is confirmed.** The Order API's
   timeout path trusts that `QUEUED` means "on the queue".
3. Consequence for the Worker (C): `OrderReserved` can arrive more than once
   for the same `order_id` (retries, and two concurrent requests with the same
   key both reaching Inventory). **Dedupe on `order_id`** — `orders.order_id`
   is already the primary key, so `INSERT … ON CONFLICT (order_id) DO NOTHING`
   is enough.

## Configuration (environment variables)

| Var | Default | Meaning |
|-----|---------|---------|
| `PORT` | `8081` | listen port |
| `REDIS_ADDR` | `localhost:6379` | |
| `REDIS_POOL_SIZE` | `100` | connections per instance |
| `REDIS_TIMEOUT` | `200ms` | per Redis call; past this → 503 |
| `INVENTORY_URL` | `http://localhost:8082` | Inventory ALB |
| `INVENTORY_TIMEOUT` | `1s` | per Inventory call |
| `IDEM_TTL` | `24h` | how long a key is remembered |
| `RATE_LIMIT_MODE` | `local` | `local` / `redis` / `off` — see below |
| `RATE_LIMIT_RPS` | `1000` | `local`: per instance. `redis`: whole cluster |
| `RATE_LIMIT_BURST` | `2000` | bucket size (`local` only) |

### Rate limiting modes (A's experiment: local vs distributed)

| Mode | How | Cost | Accuracy |
|------|-----|------|----------|
| `local` | token bucket in each instance's memory | none | cluster total = `RPS × instances`, drifts if the ALB splits unevenly |
| `redis` | `INCR ratelimit:<unix_second>` shared by all instances | +1 Redis round trip per request, on the same Redis as the stock | exact cluster total per second |
| `off` | — | — | baseline, for finding the breaking point |

The experiment: 1/2/4 Order API instances × `local` vs `redis`; measure
admitted requests/s vs the target, p99, and Redis CPU/ops.

## Design decisions (and why)

- **Idempotency lives in Redis, not Postgres.** It is checked on every request
  at peak; Postgres is exactly what we are protecting. `init.sql`'s
  `idempotency_keys` table is not used by this design.
- **Order API does not retry Inventory itself.** Under overload, a server-side
  retry doubles the load on the component that is already slow (retry storm).
  Instead it answers `503 + Retry-After` and the *client* retries with the same
  key, which is safe and spreads out over time. Revisit if the experiments show
  many 503s from transient single-instance failures.
- **`order_id` is created by the Order API** (UUIDv7, time-ordered) and tied to
  the Idempotency-Key, so every retry of one purchase carries the same id all
  the way to Postgres.
- **The per-user limit (1 per SKU) also blocks duplicates.** For the
  *client retry + idempotency* experiment this hides the effect of the
  idempotency key; run that experiment with the limit disabled (or with a
  higher limit) so duplicate orders become visible without the key.
