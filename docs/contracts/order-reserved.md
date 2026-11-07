# `OrderReserved` message (proposed by A — B publishes, C consumes; please edit)

Published by Inventory after `reserve.lua` returns `OK` **or**
`ALREADY_RESERVED`, to the exchange/queue already in
`infra/rabbitmq/definitions.json`:

- exchange `orders` (direct), routing key `order.reserved`, queue `order.reserved`
- `delivery_mode = 2` (persistent), publisher confirms ON — Inventory sets
  `order:<id>.status = QUEUED` only after the broker confirms
- AMQP `message_id` = `order_id`; header `x-request-id` = the request's X-Request-ID

```json
{
  "order_id":   "01a1b754-2da5-74ce-b9b4-c84d614f637d",
  "sku_id":     "concert-1",
  "user_id":    "alice",
  "quantity":   1,
  "request_id": "51fb1458-8cb8-4666-9e69-8f74f38f3111",
  "reserved_at": 1794076312353
}
```

## Delivery guarantees

At-least-once. The same `order_id` can arrive more than once:
Inventory republishes on `ALREADY_RESERVED`, and RabbitMQ redelivers when a
Worker dies before acking. So the Worker must be idempotent:

```sql
INSERT INTO orders (order_id, user_id, sku_id, quantity, status)
VALUES ($1, $2, $3, 1, 'CONFIRMED')
ON CONFLICT (order_id) DO NOTHING;
```

then `HSET order:<order_id> status CONFIRMED updated_at <now>` in Redis, then
ack. On permanent failure → retry queue → DLQ, and set status `FAILED`.
