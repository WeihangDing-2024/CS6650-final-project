# RabbitMQ 消息约定（owner: C）

发送方：Inventory（B）。接收方：Worker（C）。

队列和交换机的定义在 [infra/rabbitmq/definitions.json](../infra/rabbitmq/definitions.json)，Redis 键见 [redis-keys.md](redis-keys.md)。

## 交换机和队列

| 名字 | 类型 | 用途 |
|---|---|---|
| `orders` | direct 交换机 | 所有订单消息都发到这里 |
| `order.reserved` | 队列（主队列） | Worker 从这里消费。routing key `order.reserved` |
| `order.reserved.retry` | 队列（重试队列） | 暂时故障的消息放这里等 5 秒（`x-message-ttl: 5000`），到时间后自动回到主队列。routing key `order.reserved.retry` |
| `orders.dlx` | direct 交换机 | 主队列的死信交换机 |
| `order.reserved.dlq` | 队列（死信队列） | 处理不了的消息最终停在这里，等人看 |

改 `x-message-ttl` 这类队列参数后，要 `make reset` 才会生效（队列参数在创建后不能改）。

## OrderReserved 消息

Inventory 扣库存成功后发这条消息，表示"这一单已经扣了库存，请写进数据库"。

**发送参数**

| 参数 | 值 |
|---|---|
| exchange | `orders` |
| routing key | `order.reserved` |
| delivery mode | 2（持久化，RabbitMQ 重启后消息还在） |
| content type | `application/json` |

**消息体**

| 字段 | 类型 | 必填 | 说明 |
|---|---|---|---|
| `order_id` | string（UUID） | 是 | Order API 生成的订单号 |
| `user_id` | string | 是 | 下单用户 |
| `sku_id` | string | 是 | 买的 sku |
| `quantity` | integer | 是 | 买的件数，固定为 1 |
| `reserved_at` | integer（Unix 毫秒） | 是 | 这一单最近一次变成 `reserved` 的时间，取 `order:{order_id}` 的 `reserved_at` 字段 |

字段定义以 `internal/messages` 的 `OrderReserved` 为准，Inventory 和 Worker 用的是同一份。

Worker 一条消息只写一行订单，代表一件库存。所以 `quantity` 不是 1（包括没带这个字段）的消息按坏消息处理，进 DLQ，不会当成一件写进数据库。

```json
{"order_id": "019a6f1e-7c2b-7d3e-9a10-2b4c6d8e0f12", "user_id": "alice", "sku_id": "sku-1", "quantity": 1, "reserved_at": 1794076312353}
```

**header**

| header | 类型 | 说明 |
|---|---|---|
| `x-retry-count` | integer | 已经重试过几次。Inventory 发的时候不写（视为 0），Worker 每次放进重试队列时加 1 |

消息里不带 request id：request id 只在单个服务内部有效，跨服务用 `order_id` 追踪（#12）。

## 发送方约定（Inventory）

- 用 publisher confirm：等 RabbitMQ 确认收到之后，才给 Order API 返回 201。确认失败、确认超时分别怎么返回，见 [inventory-api.md](inventory-api.md)。
- **补发时 `reserved_at` 用原值**：Lua 返回"已扣过"时，Inventory 会再发一次消息（见 inventory-api.md 的"已扣过也要补发 MQ"）。这时 `reserved_at` 要用第一次扣库存的时间（`order:{order_id}` 里存的原值），不能用当前时间，否则 Worker 算出来的处理延迟会偏小。怎么拿到原值由 Inventory 决定（目前 `reserve.lua` 返回"已扣过"时只带回 status）。
- 消息是**至少一次投递**：同一个 order_id 可能被发好几次，Worker 负责去重。

## 接收方约定（Worker）

### 处理结果和对应动作

| 情况 | 例子 | 动作 |
|---|---|---|
| 成功 | 订单写进数据库，`order:{order_id}` 改成 `confirmed` | 两步都成功后 ack |
| 重复消息 | 数据库里已经有这一单 | 照样执行 `HSET order:{order_id} status confirmed`（上次可能写了数据库、没来得及改状态），然后 ack |
| 消息坏了 | JSON 解析不了、缺字段、`order_id` 不是 UUID、`reserved_at` 不是整数、`quantity` 不是 1 | `nack`（`requeue=false`），自动转进 DLQ |
| 确定会失败的错误 | 写数据库时违反约束（NOT NULL、CHECK 等） | 同上，转进 DLQ |
| 暂时故障，`x-retry-count` < 12 | Postgres 或 Redis 连不上、超时；以及其他没归类的错误 | 走下面的重试流程 |
| 暂时故障，`x-retry-count` ≥ 12 | 同上，但已经重试满 12 次 | `nack`（`requeue=false`），转进 DLQ |

Worker 写 `confirmed` 时只改 `status` 字段（`HSET order:{order_id} status confirmed`），不能用 `SET`，否则会覆盖 Inventory 写的 `sku_id`、`user_id`、`reserved_at`。`order:{order_id}` 是 Hash，见 [design-decisions.md](design-decisions.md) 的 R4。

Worker 按 order_id 去重的具体做法（`INSERT ... ON CONFLICT (order_id) DO NOTHING`），见 [postgres-schema.md](postgres-schema.md)。

### 重试流程

1. 把这条消息原样复制一份（消息体和属性都不变），`x-retry-count` 加 1，发到 exchange `orders`，routing key `order.reserved.retry`，持久化。
2. 等 RabbitMQ 确认收到这份副本。
3. 确认之后，再 ack 原消息。

**顺序不能反**。先 ack 再发副本的话，如果中间 Worker 崩了，这条消息就彻底丢了：库存扣了，数据库里却没有这一单。按上面的顺序，最坏情况是副本发出去了、原消息还没 ack，原消息会被重新投递，多出一条重复消息，而 Worker 本来就能处理重复。

发副本和等确认有自己单独的时限（`WORKER_OP_TIMEOUT`，默认 5 秒），不和前面写数据库、写 Redis 共用。原因是 Postgres 挂掉时，写库会一直等到时限用完；如果发副本还用同一个时限，就会立刻失败。

如果副本发送失败或等确认超时，用 `nack`（`requeue=true`）把原消息退回主队列，稍后重新处理。不能把原消息一直留着不 ack：RabbitMQ 只在通道关闭时才会重新投递，而 Worker 同时最多拿 `WORKER_CONCURRENCY` 条（prefetch）。这几条全被扣住以后，Worker 就再也收不到新消息，只能人工重启（2026-11-20 停 Postgres 的实验里实际发生过）。如果副本其实已经进了重试队列，退回的原消息会多出一条重复消息，Worker 本来就能处理。

如果是发消息的通道已经关闭，之后每次发副本都会失败，退回的消息会被反复取出、反复失败。这时 Worker 关闭连接、进程退出，由容器自动重启后重新连接（`restart: on-failure`）。

副本在重试队列里等 5 秒，然后自动回到主队列。最多重试 12 次，所以 Worker 大约能扛住 1 分钟的故障。

### 进了 DLQ 的消息

进 DLQ 的单：Redis 里状态仍是 `reserved`，库存已经扣了，但数据库里没有这一单。DLQ 没有消费者，消息会一直留着，直到有人处理或 `seed.py` 清空。

- **查看**：用管理页面（Queues → `order.reserved.dlq` → Get messages）。Ack mode 要选 "Nack message requeue true"，否则看完消息就被删了。RabbitMQ 会在 header `x-death` 里记下消息原来在哪个队列、为什么进了 DLQ（`rejected` 或 `expired`）。
- **重放或释放库存**：由对账脚本负责（owner: C）。重放 = 把消息挪回主队列，让 Worker 再处理一次；释放库存 = 加回库存、把用户从 `buyers:{sku_id}` 删掉、状态改成 `released`。没有开 shovel 插件，所以管理页面上没有"Move messages"按钮，只能用脚本挪。
- 对账脚本处理卡在 `reserved` 的单之前，要先检查 DLQ。

## 决策记录

为什么这样设计，见 [design-decisions.md](design-decisions.md) 的 M1–M3。
