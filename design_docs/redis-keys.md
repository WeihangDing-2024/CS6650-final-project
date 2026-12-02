# Redis 键与订单状态（Inventory，owner: B）

前提：一单只有一个 sku，数量固定为 1。每个用户每个 sku 限购 1 件。

## 键

| 键 | 类型 | 值 | 谁写 |
|---|---|---|---|
| `stock:{sku_id}` | String（整数） | 剩余库存 | seed 写初始值，Inventory 扣减或回滚 |
| `buyers:{sku_id}` | Set | 买过这个 sku 的 user_id | Inventory |
| `order:{order_id}` | Hash | 订单信息，字段见下表 | Inventory、Worker |

Order API 只**读** `order:{order_id}` 的 `status` 字段（`HGET order:{order_id} status`），在调用 Inventory 超时后用来确认状态。它自己用的限流和幂等记录这两个键由 A 定，不在这份文档里。

### `order:{order_id}` 的字段

为什么用 Hash 而不是只存状态的 String：见 [design-decisions.md](design-decisions.md) 的 R4。

| 字段 | 示例 | 含义 | 谁写 |
|---|---|---|---|
| `status` | `reserved` | 订单状态，取值见下一节 | Inventory、Worker |
| `sku_id` | `sku-1` | 这单买的 sku | Inventory（Lua） |
| `user_id` | `alice` | 下单的用户 | Inventory（Lua） |
| `reserved_at` | `1794076312353` | 最近一次变成 `reserved` 的时间，Unix 毫秒 | Inventory（Lua） |

有了 `sku_id` 和 `user_id`，对账脚本扫到一直卡在 `reserved` 的单时，就知道该还哪个 sku 的库存、从哪个 buyers 集合里删谁。`reserved_at` 用来区分"真卡住了"和"刚扣完、MQ 还在发"。

## 订单状态

| 状态 | 含义 | 谁写 |
|---|---|---|
| （键不存在） | 还没处理过 | — |
| `reserved` | 已扣库存，已发或正在发 MQ | Inventory（Lua） |
| `released` | 发 MQ 失败，已回滚 | Inventory |
| `confirmed` | Worker 已写入 DB | Worker |

状态只会这样变：`reserved → confirmed`，或者 `reserved → released`。如果同一个 order_id 重试，`released` 可以重新变回 `reserved`。

Worker 写 `confirmed` 时只改 `status` 字段：`HSET order:{order_id} status confirmed`。

售罄、超出限购不算订单状态。这两种情况不会生成订单，直接作为错误码返回给调用方。

## 扣库存 Lua 脚本（原子执行）

参数：`order_id`、`sku_id`、`user_id`、当前时间（Unix 毫秒，由 Inventory 传入）。

1. 读 `order:{order_id}` 的状态（`HGET order:{order_id} status`）：
   - 如果是 `reserved` 或 `confirmed`：返回"已扣过"，不做任何修改
   - 如果是 `released` 或键不存在：继续往下
2. 检查 `user_id` 是否已在 `buyers:{sku_id}` 里（`SISMEMBER`）：在的话，返回"超出限购"
3. 读 `stock:{sku_id}`：
   - 键不存在：返回"sku 不存在"
   - 值 ≤ 0：返回"售罄"
4. 全部通过后，一次性写入三处：
   - `DECR stock:{sku_id}`
   - `SADD buyers:{sku_id} user_id`
   - `HSET order:{order_id} status reserved sku_id {sku_id} user_id {user_id} reserved_at {当前时间}`

   然后返回"成功"。

   如果这一单之前被回滚过（状态是 `released`），这一步会把四个字段全部覆盖，`reserved_at` 更新成这次的时间。

第 1 步必须排在第 2 步之前。否则同一单重试时，会被误判成同一个用户又买了一次。

## 回滚 Lua 脚本（原子执行）

脚本：`internal/inventory/lua/release.lua`。参数：`order_id`、`sku_id`、`user_id`。

只有同时满足下面两个条件时才回滚：
- 扣库存 Lua 返回的是"成功"，也就是库存是**这次调用**扣的。返回"已扣过"时不回滚，因为库存是之前那次调用扣的，那一单的消息可能已经发出去了。
- 发 MQ **明确失败**（RabbitMQ 连不上，或者返回 nack），消息确定没进队列。

脚本的步骤：
1. 检查 `order:{order_id}`：`status` 必须还是 `reserved`，并且 `sku_id`、`user_id` 和参数一致。不满足就返回 `NOT_RESERVED`，什么都不改。
2. 全部通过后，一次性写入三处，返回 `RELEASED`：
   - `INCR stock:{sku_id}`
   - `SREM buyers:{sku_id} user_id`
   - `HSET order:{order_id} status released`（`sku_id`、`user_id`、`reserved_at` 保留不动，方便事后排查）

数据库策略（`db-lock` / `db-optimistic`）下库存在 Postgres：脚本不动 `stock:{sku_id}`（参数里传 `0`），返回 `RELEASED` 之后由 Inventory 把这一件加回 `inventory.stock`。先改状态再加库存，第二次回滚会看到 `NOT_RESERVED`，不会加回两次。

第 1 步的状态检查不能省：如果不检查，Worker 已经把订单写成 `confirmed` 之后，晚到的回滚还会把它改成 `released` 并把库存加回去；或者同一单被回滚两次，库存被加回两次。两种情况最后都会超卖。

回滚本身失败（Redis 连不上）时，库存先多扣着。这样不会超卖，只是少卖一件；调用方用同一个 order_id 重试时会补发 MQ。

如果是等 MQ 确认超时，**不回滚**。因为消息可能其实已经进了队列，这时候回滚，库存会被多加回来，最后变成超卖。
