# Design decision log

Grouped by module. Each decision records what was decided, why, and when. When a decision is overturned, do not delete it: mark it "Superseded" and link to the new one.

Format:

```
### <ID> <one-line title>
- Status: Decided / Open / Superseded (by X)
- Date: YYYY-MM-DD
- Decision: ...
- Why: ...
- Consequences: (optional) which code / docs / experiments this constrains
```

Contents: [Global](#global) · [Redis](#redis) · [Order API](#order-api) · [Inventory](#inventory) · [MQ](#mq) · [Postgres](#postgres)

---

## Global

### G1 All three Go services use gin as the web framework
- Status: Decided
- Date: 2026-11-13
- Decision: The HTTP parts of the Order API, Inventory and the Worker all use gin (`github.com/gin-gonic/gin`), pinned to v1.12.0. The Go module name is `flashsale` and the Go version is 1.27.1 everywhere.
- Why:
  - A's service template (`internal/platform`) is built on gin: the router `platform.New()` returns is a gin router. Only if every service uses gin can it adopt the template directly and get `/healthz`, `/metrics`, request ids and uniform logging.
  - If a service used the standard library `net/http` instead, its handlers would have a different signature (`func(w, r)` in the standard library, `func(c *gin.Context)` in gin), and every handler would have to be rewritten when adopting the template.
  - gin has built-in JSON body parsing and validation (`ShouldBindJSON`), JSON responses (`c.JSON`) and middleware, so the code is shorter.
- Consequences: v1.12.0 is the reference version in every service's `go.mod`; resolve `go.mod` conflicts when merging branches with `go mod tidy`.

---

## Redis

### R1 Redis runs on AWS in our own container, not ElastiCache
- Status: Decided
- Date: 2026-11-13
- Decision: For the final experiments, Redis is deployed on AWS, running the official `redis` image ourselves on the EC2 data host of `deploy/aws` (next to RabbitMQ and Postgres), with the config from `infra/redis/redis.conf`. Local development keeps using docker compose.
- Why:
  - Throughput and p99 from the horizontal-scaling experiments are only credible if the services and Redis are on different machines.
  - ElastiCache does not allow changing `appendonly` / `appendfsync`, and the "Redis crash and persistence" experiment needs to switch exactly those settings and kill Redis midway, so we have to run it ourselves.
- Consequences: Every service connects to Redis through environment variables (`REDIS_URL`); `localhost` must not be hard-coded.

### R2 The Order API and Inventory share one Redis instance for now
- Status: Decided
- Date: 2026-11-13
- Decision: There is a single Redis instance, partitioned by key prefix (`stock:` `buyers:` `order:` belong to Inventory, `idem:` `ratelimit:` to the Order API).
- Why:
  - After a call to Inventory times out, the Order API reads `order:{order_id}`, a key Inventory writes. With two instances the Order API would need to connect to two Redis servers.
  - One component fewer makes deployment and monitoring simpler.
- Consequences: In experiments, the Order API's rate-limit and idempotency traffic also hits the same Redis, so the two must be separated when analyzing Redis load. If Redis turns out to be the bottleneck, consider splitting it then.

### R3 No Redis Cluster (single node; at most one primary and one replica later)
- Status: Decided
- Date: 2026-11-13
- Decision: Redis is not sharded. Primary/replica failover is only an extension experiment, with at most one primary and one replica.
- Why: The deduction Lua script touches three keys at once: `stock:{sku}`, `buyers:{sku}` and `order:{order_id}`. In a Cluster they would land in different slots, and the script would fail with a `CROSSSLOT` error.
- Consequences: A hot-key sharding experiment would use several keys of the form `stock:{sku_id}:{shard}` in the same instance, without relying on Cluster. It was planned but not run.

### R4 `order:{order_id}` changes from a String to a Hash that also stores sku_id, user_id and reserved_at
- Status: Decided
- Date: 2026-11-13
- Background: In the original design, `order:{order_id}` was a String holding only the status (`reserved` / `released` / `confirmed`).
- Problem: If Inventory crashes after the Lua deducts stock but before it publishes to MQ, and the Order API does not retry, the order stays `reserved` forever. The stock is deducted, but nobody actually got the ticket, and the order is not in the database. The reconciliation script (owned by C, checking that Redis and Postgres agree) can find this stuck order, but giving the ticket back means running `INCR stock:{sku_id}` and `SREM buyers:{sku_id} {user_id}`. That requires knowing **which sku and which user** the order belongs to, and the String holds only a status word, so it cannot be given back. Also, an order that was just deducted and whose MQ publish is still in progress also looks `reserved`, so we also need to know **how long it has been stuck** to tell "really stuck" from "still being processed".
- Decision: `order:{order_id}` becomes a Hash with these fields:
  - `status`: `reserved` / `released` / `confirmed`
  - `sku_id`
  - `user_id`
  - `reserved_at`: when it last became `reserved` (Unix ms)
- Why: Three more fields cost very little (a few dozen bytes per order), but the reconciliation script can make its decision and roll back from the single key `order:{order_id}`, without looking anything up elsewhere.
- Consequences:
  - Inventory's deduction and rollback Lua switch to `HGET` / `HSET`; see [redis-keys.md](redis-keys.md).
  - The Order API (A) reads the status with `HGET order:{order_id} status` instead of `GET order:{order_id}`.
  - The Worker (C) writes the confirmation with `HSET order:{order_id} status confirmed` instead of `SET order:{order_id} confirmed`.
  - Using the wrong command on the key (e.g. `GET` on a Hash) makes Redis fail with a `WRONGTYPE` error, so all three sides must change together.

---

## Order API

Endpoint and behavior details are in [order-api.md](order-api.md); Redis keys are in [order-api-redis-keys.md](order-api-redis-keys.md).

### A1 The Order API generates order_id as a UUIDv7
- Status: Decided
- Date: 2026-11-14
- Decision: The first time a new idempotency key appears, the Order API generates a UUIDv7 as the order_id and binds it to that key. Clients cannot specify an order_id.
- Why:
  - Every retry of the same purchase must carry the same order_id so that Inventory's Lua can recognize "already reserved". With order_id bound to the idempotency key, the Order API guarantees this, independent of the client.
  - Since clients cannot choose the order_id, they cannot collide with someone else's order id, deliberately or by accident.
  - UUIDv7 increases with time, so as the Postgres primary key its inserts concentrate at the end of the index, which is friendlier to the index than random UUIDs.
- Consequences: Inventory and the Worker both validate that order_id is a UUID.

### A2 Idempotency records live in Redis, not Postgres
- Status: Decided
- Date: 2026-11-14
- Decision: `Idempotency-Key` is required; the record is stored in `idem:{user_id}:{key}` (a Hash, kept 24 hours by default), and `claim.lua` atomically does "get or create".
- Why:
  - Every request checks the idempotency record first, so at peak the lookups are as many as the requests. Putting them in Postgres would send the traffic spike straight to the database we are trying to protect.
  - Redis is already on the request path, so one more lookup costs about 1 ms; with get and create in one Lua script, two concurrent requests can never each create an order.
  - Keys are scoped by user_id, so if two users' clients happen to generate the same key, they do not affect each other.
- Consequences: When Redis is down, the Order API cannot tell whether a request is a retry, so it can only return 503 (see A5). The old `idempotency_keys` table in Postgres has been dropped (P1).

### A3 Handling retries: only confirmed returns success directly
- Status: Decided
- Date: 2026-11-14
- Decision: When the same key comes again: different request body → 422; previously rejected (sold out / limit / sku not found) → return the same error directly without calling Inventory; `order:{id}` status is `confirmed` → 202; anything else (`reserved` / `released` / missing) → call Inventory again with the same order_id. After an Inventory timeout it is the same: read the status first, and return 202 only if it is `confirmed`, otherwise 503.
- Why: `reserved` only says the stock was deducted, not that the message made it into the MQ (the last attempt may have been `MQ_TIMEOUT`). Calling Inventory again, it answers "already reserved" and re-publishes the message, and the Worker deduplicates by order_id. The cost is duplicate messages on retries; the gain is that for every order a client was told succeeded, the message is guaranteed to be in the MQ.
- Consequences: Every success is 202, so clients only handle one success code and tell `reserved` from `confirmed` by the `status` in the response.

### A4 Only one request per key may call Inventory at a time (in-flight lock)
- Status: Decided
- Date: 2026-11-18
- Decision: A request that will call Inventory also takes `inflight:{user_id}:{key}` (`SET NX PX`) inside `claim.lua`. Meanwhile, other requests with the same key get 409 `REQUEST_IN_PROGRESS` + `Retry-After: 1`. The lock is freed by token when the request ends; if the holder dies, it expires automatically after `IDEM_LOCK_TTL` (default `INVENTORY_TIMEOUT` + 1s).
- Why: Without the lock, two retries of the same order could reach Inventory at the same time. Once Inventory rolls back on MQ publish failure, one could publish successfully while the other gives the stock back, causing an oversell. 409 rather than 503 is used so the metrics separate "the same order is still being processed" from "service unavailable".
- Consequences: Clients (including Locust) must check the error_code on a 409: `REQUEST_IN_PROGRESS` may be retried with the same key, `SOLD_OUT` / `LIMIT_EXCEEDED` must not be retried. The lock TTL must be longer than `INVENTORY_TIMEOUT` + `REDIS_TIMEOUT`, checked at startup. Tested on compose on 2026-11-18: 30 concurrent requests with the same key gave 21 × 202 and 9 × 409, and stock was deducted only once.

### A5 The Order API does not retry itself; when a downstream has trouble it fails fast with 503 + Retry-After
- Status: Decided
- Date: 2026-11-14
- Decision: Redis calls time out after 200 ms and Inventory calls after 2 s (raised from 1 s in #19, so it is longer than Inventory's `MQ_CONFIRM_TIMEOUT` of 1 s); on a timeout or a 503 from downstream, the Order API returns 503 + `Retry-After: 1` directly, and the client retries with the same key.
- Why: Retrying on the server side under overload doubles the traffic on a downstream that is already slow (retry storm). Leaving retries to the client, together with the idempotency key, is safe and spreads the retries out over time.
- Consequences: All retries seen in the retry experiment come from clients and can be counted on the Locust side.

### A6 Three switchable rate-limit modes: local / redis / off
- Status: Decided
- Date: 2026-11-14
- Decision: `RATE_LIMIT_MODE` selects: `local`, one token bucket in each instance's memory (default); `redis`, all instances share `INCR ratelimit:<second>`, limiting the whole cluster; `off`, no limit. Over the limit returns 429 + `Retry-After`. In `redis` mode, a Redis error lets the request through (fail open).
- Why:
  - This is A's experiment itself: the accuracy and cost trade-off of "local vs distributed rate limiting". Switching only changes an environment variable, not the code.
  - `off` is the baseline for finding the system's breaking point without protection.
  - Fail open: when Redis is down, the idempotency check right after also fails and returns 503, so letting the request through at the rate-limit step admits nothing extra.
- Consequences: `redis` mode is a fixed one-second window, so up to 2× the traffic can get through at a window boundary, and clock differences between instances also cause drift; take this into account when analyzing results (see order-api-redis-keys.md). Measured on 2026-11-18: with a limit of 20 per second and 100 concurrent requests, redis mode admitted 40 (spanning two windows) and local mode (bucket size 20) admitted 37.

### A7 Warm up Redis at startup
- Status: Decided
- Date: 2026-11-14
- Decision: At startup, first `PING`, then `SCRIPT LOAD` every Lua script the Order API uses. A failed warm-up only logs a warning; the service does not exit.
- Why: Measured locally, the first request after a cold start took 357 ms (a new connection plus one extra round trip for the first Lua execution), which exceeded the 200 ms Redis timeout and returned 503 directly. The service does not exit on a failed warm-up because Redis may simply not be up yet; requests in the meantime return 503, and things return to normal once Redis recovers.

---

## Inventory

### I1 Error codes follow inventory-api.md
- Status: Decided
- Date: 2026-11-13
- Decision: Inventory's HTTP status codes and `error_code` values (`INVALID_REQUEST`, `SKU_NOT_FOUND`, `SOLD_OUT`, `LIMIT_EXCEEDED`, `MQ_UNAVAILABLE`, `MQ_TIMEOUT`, `REDIS_UNAVAILABLE`) follow [inventory-api.md](inventory-api.md).
- Why: Adopted after team discussion.

---

## MQ

Message format and handling rules are in [mq-contract.md](mq-contract.md).

### M1 The message body carries `reserved_at`
- Status: Decided
- Date: 2026-11-14
- Decision: The OrderReserved message body contains `order_id`, `user_id`, `sku_id`, `quantity` (always 1) and `reserved_at`.
- Why: The database can then record both "deduction time" and "insert time"; their difference is the processing latency of the async part, which the experiment report needs. The alternative of carrying only `order_id` and letting the Worker look up the other fields in Redis was not adopted: it costs one more Redis read per order, and when Redis goes down the Worker stops too.
- Consequences: When Inventory re-publishes, `reserved_at` must be the time of the first deduction, not the current time. `reserve.lua` returns the stored `reserved_at` with `ALREADY_RESERVED`, and the database strategies read it from `order:{order_id}`. Getting it wrong only makes the latency of retried orders come out too small; it does not affect stock or orders.

### M2 Temporary failures go through a retry queue, not in-place requeue or waiting inside the Worker
- Status: Decided
- Date: 2026-11-14
- Decision: On a temporary failure, the Worker puts a copy of the message into `order.reserved.retry`, which goes back to the main queue automatically after 5 seconds.
- Why:
  - In-place requeue (`nack requeue=true`) brings the message back immediately, so during a failure the same message spins over and over; an ordinary queue also does not record how many times a message was returned, so no cap can be set.
  - Sleeping in the Worker before retrying ties up a processing slot while waiting, and the retry count lives only in the Worker's memory and is lost on restart.
  - With a retry queue, a failing order does not block the orders behind it, and how many orders are piled up in the retry queue is visible in both RabbitMQ and Prometheus, so it can be plotted in failure experiments.
- Cost: The Worker has to publish messages, and must "publish the copy, wait for the confirm, then ack the original"; the wait is a fixed 5 seconds, with no backoff.

### M3 At most 12 retries (about 1 minute)
- Status: Decided
- Date: 2026-11-14
- Decision: Once `x-retry-count` reaches 12, the message goes to the DLQ.
- Why: An order in the DLQ has its stock deducted but is not in the database; to the user it is "I got one but the order vanished", so only orders that truly cannot be processed should go to the DLQ. 12 retries is about 1 minute, enough to cover experiments like "kill the database and bring it back up"; there is still a cap so that a permanent error misclassified as temporary does not retry forever.
- Consequences: If Postgres or Redis is down for more than 1 minute in a failure experiment, orders from that period go to the DLQ, and this value needs to be re-evaluated. The failure experiments (report E4) stopped services for 60 s and no order reached the DLQ; in one 180 s outage with 20 orders, 10 were dead-lettered.

---

## Postgres

The schema is in [postgres-schema.md](postgres-schema.md).

### P1 Drop `idempotency_keys` and `processed_messages`; the Worker deduplicates on the `orders` primary key
- Status: Decided
- Date: 2026-11-14
- Decision:
  - Drop `idempotency_keys`: the Order API's idempotency records live in Redis (`idem:{user_id}:{key}`, see order-api-redis-keys.md), so nobody uses this table.
  - Drop `processed_messages`: the Worker writes orders with `INSERT ... ON CONFLICT (order_id) DO NOTHING`; if the order id already exists it is skipped without an error, so one write both records the order and deduplicates.
- Why: One OrderReserved message maps to exactly one row in `orders`, so the order id itself is the deduplication key. A separate dedup table only adds one more write per order, and has to be in the same transaction as the order. Tested on 2026-11-14: 50 connections writing the same order_id at once gave 1 row inserted, 49 skipped, 0 errors; when the transaction that wrote first rolled back, a later one inserted the row itself.
- Consequences: If the same order later gets a second kind of message (e.g. cancel order), the primary key can no longer tell the two kinds apart, and this needs rethinking.

### P2 `orders` keeps only the order id, user, sku and two timestamps
- Status: Decided
- Date: 2026-11-14
- Decision: The columns are `order_id`, `user_id`, `sku_id`, `reserved_at` and `created_at`. Drop `quantity`, `status`, `idempotency_key` and `updated_at`, as well as the two plain indexes on `user_id` and `sku_id`.
- Why:
  - An order is always 1 item, and the message has no quantity either.
  - Only confirmed orders are written here, so `status` would always be `confirmed`; status transitions happen in Redis.
  - The Worker does not have the idempotency key (it is not in the message), and the rows it writes are never updated again.
  - No program queries this table by `user_id` or `sku_id` (the Order API reads order status from Redis, reconciliation queries by order_id), while the indexes would slow down writes at peak. Post-experiment statistics are fast enough without indexes (inferred, not measured).
  - `reserved_at` is TIMESTAMPTZ, matching `created_at`, so subtracting them gives the async-path latency directly.
- Consequences: To support status changes such as cancelling an order later, the `status` column has to be added back.

### P3 Add the unique constraint `UNIQUE (user_id, sku_id)` to `orders`
- Status: Decided
- Date: 2026-11-14
- Decision: The database enforces "1 per user per sku" a second time.
- Why: The purchase limit originally relied only on Redis `buyers:{sku_id}`, and that set is lost when Redis crashes. With the constraint, a second order from the same user cannot get into the ledger. `ON CONFLICT (order_id)` only skips duplicate order ids; violating this constraint still raises an error, so the Worker can tell "duplicate message" apart from "the same person bought twice".
- Cost: Each insert updates one more index. How much slower this extra layer is can be one comparison in the experiments.
- Consequences: A message that violates the constraint is treated as a "permanent error" and sent to the DLQ; its stock has already been deducted, and the reconciliation script handles it.

### P4 Initial stock is recorded in `stock_baseline`
- Status: Decided
- Date: 2026-11-14
- Decision: Add `stock_baseline (sku_id, initial_stock, seeded_at)`, written by `seed.py` and unchanged during an experiment.
- Why:
  - Today the only source of truth for stock is Redis `stock:{sku_id}`, and if Redis crashes and loses data there is no record to recover from. The direction is to let Postgres compute the stock: `initial_stock` minus the number of orders for that sku.
  - This number does not overwrite Redis while running: orders that Redis deducted but the Worker has not written yet make the Postgres figure too high, and overwriting directly would oversell. It is only used for reconciliation checks; rebuilding Redis from Postgres requires stopping traffic and waiting for the MQ to drain first.
  - The `inventory` table is not reused: its `stock` is decremented in B's experiments, so it cannot serve as the source of truth.
  - No "stock ledger" table: there is no restocking for now. Schema changes are cheap (just `make reset`), so upgrade if restocking is ever needed.
- Consequences: `scripts/rebuild_redis.py` rebuilds `stock:{sku_id}` from this table and refuses to run while the queues still hold messages; the Redis-loss runs of report E4 checked it. To support restocking, switch to recording increments and decrements as ledger entries, and use `INCRBY` instead of `SET` on the Redis side.
