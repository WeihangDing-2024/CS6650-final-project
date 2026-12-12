# Redis keys and order states (Inventory, owner: B)

Assumptions: an order has exactly one sku and the quantity is always 1. Each user may buy at most 1 of each sku.

## Keys

| Key | Type | Value | Written by |
|---|---|---|---|
| `stock:{sku_id}` | String (integer) | Remaining stock | seed writes the initial value; Inventory decrements or rolls back |
| `buyers:{sku_id}` | Set | user_ids that have bought this sku | Inventory |
| `order:{order_id}` | Hash | Order info; fields in the table below | Inventory, Worker |

The Order API only **reads** the `status` field of `order:{order_id}` (`HGET order:{order_id} status`), to check the status after a call to Inventory times out. The rate-limit and idempotency keys are defined by A and are not in this document.

### Fields of `order:{order_id}`

Why a Hash instead of a String that holds only the status: see R4 in [design-decisions.md](design-decisions.md).

| Field | Example | Meaning | Written by |
|---|---|---|---|
| `status` | `reserved` | Order status; values in the next section | Inventory, Worker |
| `sku_id` | `sku-1` | The sku this order bought | Inventory (Lua) |
| `user_id` | `alice` | The user who placed the order | Inventory (Lua) |
| `reserved_at` | `1794076312353` | When the order last became `reserved`, Unix ms | Inventory (Lua) |

With `sku_id` and `user_id`, when the reconciliation script finds an order stuck in `reserved`, it knows which sku's stock to give back and whom to remove from which buyers set. `reserved_at` tells "really stuck" apart from "just reserved, MQ publish still in progress".

## Order states

| State | Meaning | Written by |
|---|---|---|
| (key missing) | Not processed yet | — |
| `reserved` | Stock deducted; MQ message sent or being sent | Inventory (Lua) |
| `released` | MQ publish failed; rolled back | Inventory |
| `confirmed` | Worker has written it to the DB | Worker |

The only transitions are `reserved → confirmed` and `reserved → released`. If the same order_id is retried, `released` can go back to `reserved`.

When the Worker writes `confirmed` it only changes the `status` field: `HSET order:{order_id} status confirmed`.

Sold out and limit exceeded are not order states and create no order. They are returned to the caller directly as error codes.

## Reserve Lua script (atomic)

Arguments: `order_id`, `sku_id`, `user_id`, current time (Unix ms, passed in by Inventory).

1. Read the status of `order:{order_id}` (`HGET order:{order_id} status`):
   - `reserved` or `confirmed`: return "already reserved" and change nothing
   - `released` or key missing: continue
2. Check whether `user_id` is already in `buyers:{sku_id}` (`SISMEMBER`): if so, return "limit exceeded"
3. Read `stock:{sku_id}`:
   - key missing: return "sku not found"
   - value ≤ 0: return "sold out"
4. If all checks pass, write all three in one go:
   - `DECR stock:{sku_id}`
   - `SADD buyers:{sku_id} user_id`
   - `HSET order:{order_id} status reserved sku_id {sku_id} user_id {user_id} reserved_at {current time}`

   Then return "success".

   If this order was rolled back before (status `released`), this step overwrites all four fields and updates `reserved_at` to this attempt's time.

Step 1 must come before step 2. Otherwise a retry of the same order would be mistaken for the same user buying again.

## Rollback Lua script (atomic)

Script: `internal/inventory/lua/release.lua`. Arguments: `order_id`, `sku_id`, `user_id`.

Roll back only when both conditions hold:
- The reserve Lua returned "success", i.e. the stock was deducted by **this call**. Do not roll back on "already reserved": the stock was deducted by an earlier call, and that order's message may already have gone out.
- The MQ publish **definitely failed** (RabbitMQ unreachable, or it returned a nack), so the message is certainly not in the queue.

Script steps:
1. Check `order:{order_id}`: `status` must still be `reserved`, and `sku_id` and `user_id` must match the arguments. Otherwise return `NOT_RESERVED` and change nothing.
2. If all checks pass, write all three in one go and return `RELEASED`:
   - `INCR stock:{sku_id}`
   - `SREM buyers:{sku_id} user_id`
   - `HSET order:{order_id} status released` (`sku_id`, `user_id` and `reserved_at` are kept, for investigating afterwards)

Under the database strategies (`db-lock` / `db-optimistic`) the stock lives in Postgres: the script leaves `stock:{sku_id}` alone (the argument is `0`), and after it returns `RELEASED`, Inventory adds the item back to `inventory.stock`. Because the status changes before the stock is added back, a second rollback sees `NOT_RESERVED` and does not add it back twice.

The status check in step 1 cannot be skipped. Without it, a late rollback could turn an order the Worker has already marked `confirmed` into `released` and add the stock back; or the same order could be rolled back twice and the stock added back twice. Both end in an oversell.

If the rollback itself fails (Redis unreachable), the stock stays deducted for now. That cannot oversell; at worst one item goes unsold, and a caller retry with the same order_id re-publishes the MQ message.

If waiting for the MQ confirm times out, **do not roll back**. The message may actually be in the queue, and rolling back would add the stock back an extra time, ending in an oversell.
