# `OrderReserved` message (proposed by A — B publishes, C consumes; please edit)

Inventory publishes it after the Lua script returns "OK" **or "already reserved"**, using what
`infra/rabbitmq/definitions.json` already defines:

- exchange `orders` (direct), routing key `order.reserved`, queue `order.reserved`
- `delivery_mode = 2` (persistent), publisher confirms on: Inventory answers 201/200 only after the broker confirms
- AMQP `message_id` = `order_id`; header `x-request-id` = the request's X-Request-ID

```json
{
  "order_id":    "019a6f1e-2da5-74ce-b9b4-c84d614f637d",
  "sku_id":      "sku-1",
  "user_id":     "alice",
  "quantity":    1,
  "request_id":  "51fb1458-8cb8-4666-9e69-8f74f38f3111",
  "reserved_at": 1794076312353
}
```

`quantity` is always 1 for now; it is there because `orders` has the column. `reserved_at` is Unix ms.

## Delivery: at least once

The same order_id can arrive more than once: Inventory re-publishes on "already reserved",
RabbitMQ redelivers if a Worker dies before acking, and two concurrent requests with the same
idempotency key can both reach Inventory. So the Worker must dedupe on order_id:

```sql
INSERT INTO orders (order_id, user_id, sku_id, quantity, status)
VALUES ($1, $2, $3, 1, 'confirmed')
ON CONFLICT (order_id) DO NOTHING;
```

Then `SET order:{order_id} confirmed` (redis-keys.md), then ack.
Insert fails → `order.reserved.retry`; fails repeatedly → `order.reserved.dlq`.
Whether a DLQ'd order should give its ticket back is still open.
