# Redis 键与订单状态（Inventory，owner: B）

前提：一单只有一个 sku，数量固定为 1。每个用户每个 sku 限购 1 件。

## 键

| 键 | 类型 | 值 | 谁写 |
|---|---|---|---|
| `stock:{sku_id}` | String（整数） | 剩余库存 | seed 写初始值，Inventory 扣减或回滚 |
| `buyers:{sku_id}` | Set | 买过这个 sku 的 user_id | Inventory |
| `order:{order_id}` | String | 订单状态，取值见下表 | Inventory、Worker |

Order API 只**读** `order:{order_id}`，在调用 Inventory 超时后用来确认状态。它自己用的限流和幂等记录这两个键由 A 定，不在这份文档里。

## 订单状态

| 状态 | 含义 | 谁写 |
|---|---|---|
| （键不存在） | 还没处理过 | — |
| `reserved` | 已扣库存，已发或正在发 MQ | Inventory（Lua） |
| `released` | 发 MQ 失败，已回滚 | Inventory |
| `confirmed` | Worker 已写入 DB | Worker |

状态只会这样变：`reserved → confirmed`，或者 `reserved → released`。如果同一个 order_id 重试，`released` 可以重新变回 `reserved`。

售罄、超出限购不算订单状态。这两种情况不会生成订单，直接作为错误码返回给调用方。

## 扣库存 Lua 脚本（原子执行）

1. 读 `order:{order_id}`：
   - 如果是 `reserved` 或 `confirmed`：返回"已扣过"，不做任何修改
   - 如果是 `released` 或键不存在：继续往下
2. 检查 `user_id` 是否已在 `buyers:{sku_id}` 里（`SISMEMBER`）：在的话，返回"超出限购"
3. 读 `stock:{sku_id}`：
   - 键不存在：返回"sku 不存在"
   - 值 ≤ 0：返回"售罄"
4. 全部通过后，一次性写入三处：
   - `DECR stock:{sku_id}`
   - `SADD buyers:{sku_id} user_id`
   - `SET order:{order_id} reserved`

   然后返回"成功"。

第 1 步必须排在第 2 步之前。否则同一单重试时，会被误判成同一个用户又买了一次。

## 回滚（原子执行）

发 MQ **明确失败**时才执行回滚：

- `INCR stock:{sku_id}`
- `SREM buyers:{sku_id} user_id`
- `SET order:{order_id} released`

如果是等 MQ 确认超时，**不回滚**。因为消息可能其实已经进了队列，这时候回滚，库存会被多加回来，最后变成超卖。
