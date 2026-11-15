# 待和队友确认的事项（Inventory，owner: B）

开会前看这份清单。每条写：背景、B 的提议、需要对方确认什么。确认后把状态改成「已确认」，结论如果算设计决策，写进 [design-decisions.md](design-decisions.md)。

状态：待讨论 / 已确认 / 有分歧

---

## 和 C（Worker）

### C1 `OrderReserved` 消息格式
- 状态：已确认（2026-11-15）：消息体字段是 `order_id`、`sku_id`、`user_id`、`quantity`、`reserved_at`。request id 全组删除，消息体和 header 里都不带。下表里的 `request_id` 一行作废。
- 背景：Inventory 扣库存成功后，要往 RabbitMQ 发一条 `OrderReserved` 消息，Worker 收到后写进 Postgres。消息格式是 B 和 C 之间的约定。
- B 的提议：消息体是 JSON，字段如下：

  | 字段 | 类型 | 示例 | 说明 |
  |---|---|---|---|
  | `order_id` | string（UUID） | `019a6f1e-2da5-74ce-…` | |
  | `sku_id` | string | `sku-1` | |
  | `user_id` | string | `alice` | |
  | `quantity` | int | `1` | 目前固定为 1，`orders` 表有这一列 |
  | `request_id` | string | `51fb1458-…` | 用来追踪同一个请求，没有就为空 |
  | `reserved_at` | int | `1794076312353` | 扣库存的时间，Unix 毫秒，和 Redis `order:{id}` 里的 `reserved_at` 一致 |

  Go 结构体放在共享包 `internal/messages`，Inventory 发、Worker 收都用同一个定义，避免两边字段名写得不一样。
- 需要 C 确认：字段够不够用？放共享包可以吗？

### C2 `message_id` 和 Worker 怎么去重
- 状态：待讨论
- 背景：消息至少投递一次，同一个 order_id 可能收到多次。一是 Inventory 在"已扣过"时会补发；二是 Worker 处理到一半崩溃时，RabbitMQ 会重新投递。`infra/postgres/init.sql` 里的 `processed_messages` 表是按 `message_id` 去重的。
- B 的提议：AMQP 的 `message_id` 直接用 `order_id`。这样同一单不管补发几次，`message_id` 都一样，按 `message_id` 或按 `order_id` 去重效果相同。
- 需要 C 确认：
  - 同意 `message_id = order_id` 吗？
  - Worker 按什么去重：`orders` 表的主键（`INSERT ... ON CONFLICT (order_id) DO NOTHING`）、`processed_messages` 表，还是两个都用？如果只靠主键，`processed_messages` 表还需要吗？

### C3 `order:{order_id}` 改成了 Hash，Worker 写确认的命令要变
- 状态：待讨论（B 已定，需要通知）
- 背景：见 [design-decisions.md](design-decisions.md) R4。`order:{order_id}` 从 String 改成了 Hash，字段是 `status`、`sku_id`、`user_id`、`reserved_at`。
- 影响 C 的地方：
  - Worker 写确认时要改用 `HSET order:{order_id} status confirmed`，只改 `status` 这一个字段。如果还用 `SET`，会把整个 Hash 覆盖成一个字符串，其他字段就丢了。
  - 对账脚本可以直接读 Hash 里的 `sku_id`、`user_id`、`reserved_at`，判断一单是不是卡住了，以及该把票还给哪个 sku。
- 需要 C 确认：知道了，Worker 和对账脚本会按 Hash 来写。

### C4 exchange、routing key 和消息属性
- 状态：待讨论
- B 的提议：直接用 `infra/rabbitmq/definitions.json` 里已有的定义：exchange `orders`（direct），routing key `order.reserved`，进 `order.reserved` 队列。消息设成持久化（`delivery_mode = 2`），`content_type = application/json`，header 里带 `x-request-id`。Inventory 开启 publisher confirm，等 RabbitMQ 确认收到之后才返回成功。
- 需要 C 确认：retry 队列和 DLQ 的用法和这个一致吗？

### C5 进了 DLQ 的订单要不要退票
- 状态：待讨论
- 背景：消息重试多次仍然失败、进了 DLQ 的订单，在 Redis 里还占着一张库存（状态停在 `reserved`），但数据库里没有这一单。
- 问题：要不要有人（DLQ 消费者或对账脚本）把这张票还回去？谁来做？
- 需要一起定。

---

## 和 A（Order API）

### A1 `order:{order_id}` 改成了 Hash，Order API 读状态的命令要变
- 状态：待讨论（B 已定，需要通知）
- 背景：同 C3，见 R4。
- 影响 A 的地方：读状态要改成 `HGET order:{order_id} status`。对 Hash 用 `GET` 会直接报 `WRONGTYPE` 错误。
- 需要 A 确认：知道了，会改。

### A2 超时时间要配套
- 状态：待讨论
- 背景：Inventory 处理一个请求要先跑 Lua，再发 MQ 并等 RabbitMQ 确认。等确认的时间有上限，默认 1 秒，超时就返回 503 `MQ_TIMEOUT`。
- B 的提议：Order API 调用 Inventory 的超时要比这个长（比如 2 秒以上）。否则 Inventory 还在等确认，Order API 已经放弃了，就收不到 `MQ_TIMEOUT` 这个明确的答复，只能自己去查 Redis 状态。
- 需要 A 确认：Order API 现在设的超时是多少？

### A3 同一个 order_id 会不会同时到达 Inventory
- 状态：待讨论
- 背景：假设同一个 order_id 的两个请求同时到达 Inventory。第一个扣了库存，第二个看到"已扣过"后补发 MQ 并且成功了；接着第一个发 MQ 失败，回滚了库存。结果队列里有消息，库存却被还回去了，最后会超卖。
- 问题：A 的幂等记录能不能保证同一个 order_id 不会同时有两个请求打到 Inventory？比如第一个请求还没结束时，第二个直接返回"处理中"。
- 需要 A 确认：能挡住吗？挡不住的话，B 的回滚逻辑要另外处理这种情况。

### A4 go.mod、gin 版本和服务模板
- 状态：待讨论
- 背景：见 design-decisions.md G1。整个仓库只有一个 `go.mod`，模块名 `flashsale`，Go 1.27.1，gin v1.12.0。Inventory 现在先自己用 `gin.New()`，等 A 的 `internal/platform` 合进 main 后再换成模板。
- 需要 A 确认：版本一致吗？模板什么时候合进 main？合并时 `go.mod` 冲突用 `go mod tidy` 解决。
