# 设计决策记录

按模块分区。每条决策写清楚：定了什么、为什么、什么时候定的。推翻旧决策时不要删，改成「已废弃」并链接到新的那条。

格式：

```
### <编号> <一句话标题>
- 状态：已定 / 待定 / 已废弃（被 X 取代）
- 日期：YYYY-MM-DD
- 决策：……
- 原因：……
- 影响：（可选）哪些代码 / 文档 / 实验因此受约束
```

目录：[全局](#全局) · [Redis](#redis) · [Order API](#order-api) · [Inventory](#inventory) · [MQ](#mq) · [Postgres](#postgres) · [Worker](#worker)

---

## 全局

### G1 三个 Go 服务统一用 gin 作为 Web 框架
- 状态：已定
- 日期：2026-11-13
- 决策：Order API、Inventory、Worker 的 HTTP 部分都用 gin（`github.com/gin-gonic/gin`），版本统一为 v1.12.0。Go 模块名统一为 `flashsale`，Go 版本统一为 1.27.1。
- 原因：
  - A 的服务模板（`internal/platform`）是基于 gin 写的：`platform.New()` 返回的路由器就是 gin。各服务都用 gin，才能直接套用这个模板，拿到 `/healthz`、`/metrics`、request id 和统一日志。
  - 如果某个服务改用 Go 标准库 `net/http`，处理函数的写法不一样（标准库是 `func(w, r)`，gin 是 `func(c *gin.Context)`），等到套模板时所有处理函数都要重写。
  - gin 自带 JSON 请求体解析和校验（`ShouldBindJSON`）、JSON 返回（`c.JSON`）以及中间件机制，代码更短。
- 影响：所有服务的 `go.mod` 依赖版本以 v1.12.0 为准，合并分支时 `go.mod` 冲突就用 `go mod tidy` 解决。Inventory 在模板合进 main 之前先自己 `gin.New()`，合进去之后只需要改 `cmd/inventory/main.go`。

---

## Redis

### R1 Redis 部署在 AWS，自己跑容器，不用 ElastiCache
- 状态：已定
- 日期：2026-11-13
- 决策：最终跑实验时，Redis 部署在 AWS 上，用官方 `redis` 镜像自己跑（EC2 或 ECS，具体哪种待定），配置沿用 `infra/redis/redis.conf`。本地开发继续用 docker compose。
- 原因：
  - 服务和 Redis 不在同一台机器上，横向扩展实验测出来的吞吐和 p99 才可信。
  - ElastiCache 不允许修改 `appendonly` / `appendfsync`，而「Redis 崩溃与持久化」实验正好要切换这几项配置，还要中途杀掉 Redis，所以只能自己跑。
- 影响：所有服务都通过环境变量（`REDIS_URL` / `REDIS_ADDR`）连接 Redis，代码里不能写死 `localhost`。

### R2 Order API 和 Inventory 先共用一个 Redis 实例
- 状态：已定
- 日期：2026-11-13
- 决策：只有一个 Redis 实例，靠键前缀区分（`stock:` `buyers:` `order:` 归 Inventory，`idem:` `ratelimit:` 归 Order API）。
- 原因：
  - Order API 在调用 Inventory 超时后要读 `order:{order_id}`，而这个键是 Inventory 写的。拆成两个实例的话，Order API 就要连两个 Redis。
  - 少一个组件，部署和监控都更简单。
- 影响：做实验时，Order API 的限流和幂等流量也会打到同一个 Redis 上，分析 Redis 负载时要把两部分区分开。如果以后发现 Redis 成了瓶颈，再考虑拆分。

### R3 不用 Redis Cluster（单机，以后最多一主一从）
- 状态：已定
- 日期：2026-11-13
- 决策：Redis 不做分片集群。主从切换只作为延伸实验，最多一主一从。
- 原因：扣库存的 Lua 脚本一次会碰 `stock:{sku}`、`buyers:{sku}`、`order:{order_id}` 三个键。在 Cluster 里它们会落在不同的 slot 上，脚本会直接报 `CROSSSLOT` 错误。
- 影响：「热点 key 分段」实验用 `stock:{sku_id}:{shard}` 这种多键的方式来做，仍然在同一个实例里，不依赖 Cluster。

### R4 `order:{order_id}` 从 String 改成 Hash，同时存 sku_id、user_id、reserved_at
- 状态：已定
- 日期：2026-11-13
- 背景：原来的设计里，`order:{order_id}` 是一个 String，只存状态（`reserved` / `released` / `confirmed`）。
- 问题：Lua 扣完库存之后，如果 Inventory 在发 MQ 之前崩溃，而且 Order API 也没有重试，这一单就会一直停在 `reserved`。库存被扣了，但没有人真正拿到这张票，数据库里也没有这一单。对账脚本（C 负责，用来核对 Redis 和 Postgres 是否一致）能扫到这个卡住的单，但要把票还回去，就得执行 `INCR stock:{sku_id}` 和 `SREM buyers:{sku_id} {user_id}`。这需要知道这单是**哪个 sku、哪个用户**的，而 String 里只有一个状态词，所以没法还。另外，刚扣完、MQ 还在发的单，看起来也是 `reserved`，所以还需要知道它**卡了多久**，才能分清是"真卡住"还是"正在处理"。
- 决策：`order:{order_id}` 改成 Hash，字段如下：
  - `status`：`reserved` / `released` / `confirmed`
  - `sku_id`
  - `user_id`
  - `reserved_at`：最近一次变成 `reserved` 的时间（Unix 毫秒）
- 原因：多存三个字段，代价很小（每单多几十字节），但对账脚本能凭 `order:{order_id}` 这一个键自己完成判断和回滚，不需要再去别的地方查。
- 影响：
  - Inventory 的扣库存和回滚 Lua 改用 `HGET` / `HSET`，见 [redis-keys.md](redis-keys.md)。
  - Order API（A）读状态时，从 `GET order:{order_id}` 改成 `HGET order:{order_id} status`。
  - Worker（C）写确认时，从 `SET order:{order_id} confirmed` 改成 `HSET order:{order_id} status confirmed`。
  - 对同一个键用错了命令（比如对 Hash 用 `GET`），Redis 会直接报 `WRONGTYPE` 错误，所以三方必须同步改。

---

## Order API

接口和行为细节见 [order-api.md](order-api.md)，Redis 键见 [order-api-redis-keys.md](order-api-redis-keys.md)。

### A1 order_id 由 Order API 生成，用 UUIDv7
- 状态：已定
- 日期：2026-11-14
- 决策：每个新的幂等 key 第一次出现时，Order API 生成一个 UUIDv7 作为 order_id，并和这个 key 绑定。客户端不能自己指定 order_id。
- 原因：
  - 同一次购买的所有重试都要带同一个 order_id，Inventory 的 Lua 才能认出"已经扣过"。order_id 和幂等 key 绑定后，这一点由 Order API 保证，不依赖客户端。
  - 客户端不能选 order_id，就没法故意或碰巧撞上别人的订单号。
  - UUIDv7 按时间递增，作为 Postgres 主键时写入集中在索引末尾，比随机 UUID 对索引更友好。
- 影响：Inventory 和 Worker 都校验 order_id 是 UUID。

### A2 幂等记录放在 Redis，不放 Postgres
- 状态：已定
- 日期：2026-11-14
- 决策：`Idempotency-Key` 必填；记录存在 `idem:{user_id}:{key}`（Hash，默认保留 24 小时），由 `claim.lua` 原子地"查或建"。
- 原因：
  - 每个请求都要先查幂等记录，高峰时查询量和请求量一样大。放在 Postgres 等于把流量高峰直接引到我们要保护的数据库上。
  - Redis 本来就在请求路径上，多一次查询约 1 ms；查和建放在一个 Lua 里，两个并发请求不可能各自建出一单。
  - key 按 user_id 分开，两个用户的客户端碰巧生成同一个 key 也不会互相影响。
- 影响：Redis 挂了时 Order API 无法判断是不是重试，只能返回 503（见 A5）。Postgres 里原来的 `idempotency_keys` 表已删除（P1）。

### A3 重试时的处理规则：只有 confirmed 才直接返回成功
- 状态：已定
- 日期：2026-11-14
- 决策：同一个 key 再来时：请求体不同 → 422；之前被拒绝（售罄 / 限购 / sku 不存在）→ 直接返回同样的错误，不调 Inventory；`order:{id}` 状态是 `confirmed` → 202；其他（`reserved` / `released` / 不存在）→ 用同一个 order_id 再调一次 Inventory。Inventory 超时后也一样，先读状态，只有 `confirmed` 才返回 202，否则 503。
- 原因：`reserved` 只说明库存扣了，不说明消息进了 MQ（上一次可能是 `MQ_TIMEOUT`）。再调一次 Inventory，它会回答"已扣过"并重发消息，Worker 按 order_id 去重。代价是重试时会有重复消息；换来的是：告诉客户端成功的每一单，消息都一定在 MQ 里。
- 影响：所有成功都用 202，客户端只需要处理一种成功码，靠响应里的 `status` 区分 `reserved` 和 `confirmed`。

### A4 同一个 key 同时只允许一个请求调 Inventory（处理中锁）
- 状态：已定
- 日期：2026-11-18
- 决策：要调 Inventory 的请求，在 `claim.lua` 里同时拿 `inflight:{user_id}:{key}`（`SET NX PX`）。这期间同一个 key 的其他请求返回 409 `REQUEST_IN_PROGRESS` + `Retry-After: 1`。锁在请求结束时按 token 释放；持有者挂掉时，`IDEM_LOCK_TTL`（默认 `INVENTORY_TIMEOUT` + 1s）后自动过期。
- 原因：没有锁时，同一单的两次重试可能同时到达 Inventory。等 Inventory 加上"发 MQ 失败就回滚"之后，可能一个发成功、另一个把库存还回去，结果超卖。用 409 而不是 503，是为了在指标里把"同一单还在处理"和"服务不可用"分开。
- 影响：客户端（包括 Locust）收到 409 时要看 error_code：`REQUEST_IN_PROGRESS` 可以用同一个 key 重试，`SOLD_OUT` / `LIMIT_EXCEEDED` 不能重试。锁的 TTL 必须比 `INVENTORY_TIMEOUT` + `REDIS_TIMEOUT` 长，启动时检查。2026-11-18 在 compose 上实测：30 个同 key 并发请求，21 个 202、9 个 409，库存只扣 1。

### A5 Order API 自己不重试，下游出问题就快速返回 503 + Retry-After
- 状态：已定
- 日期：2026-11-14
- 决策：Redis 调用超时 200 ms、Inventory 调用超时 1 s；超时或下游返回 503 时，Order API 直接返回 503 + `Retry-After: 1`，由客户端用同一个 key 重试。
- 原因：过载时在服务端重试，会让本来就慢的下游承受双倍流量（重试风暴）。交给客户端重试，配合幂等 key，既安全又能把重试分散到之后的时间里。
- 影响：重试实验里看到的重试次数，全部来自客户端，可以在 Locust 一侧统计。

### A6 限流三种模式可切换：local / redis / off
- 状态：已定
- 日期：2026-11-14
- 决策：`RATE_LIMIT_MODE` 选择：`local` 每个实例内存里一个令牌桶（默认）；`redis` 所有实例共用 `INCR ratelimit:<秒>`，按整个集群限流；`off` 不限流。超限返回 429 + `Retry-After`。`redis` 模式下 Redis 出错时放行（fail open）。
- 原因：
  - 这是 A 的实验本身："单机限流 vs 分布式限流"在准确度和成本上的取舍，切换只改环境变量，不改代码。
  - `off` 用来找系统在没有保护时的崩溃点，作为基线。
  - fail open：Redis 挂了时，紧接着的幂等检查也会失败并返回 503，所以限流这一步放行不会多放进任何请求。
- 影响：`redis` 模式是固定一秒窗口，窗口交界处最多可能放进 2 倍流量，各实例时钟不一致时也会有偏差，分析实验结果时要考虑（见 order-api-redis-keys.md）。2026-11-18 实测：每秒 20、100 个并发请求，redis 模式放行 40（跨了两个窗口），local 模式（桶容量 20）放行 37。

### A7 启动时预热 Redis
- 状态：已定
- 日期：2026-11-14
- 决策：启动时先 `PING`，再 `SCRIPT LOAD` 所有 Order API 用到的 Lua 脚本。预热失败只记警告，不退出。
- 原因：本地实测，冷启动后第一个请求要 357 ms（新建连接，加上第一次执行 Lua 多一次往返），超过 200 ms 的 Redis 超时，直接返回 503。预热失败不退出，是因为 Redis 可能只是还没起来，之后的请求会返回 503，等 Redis 恢复后自然正常。

---

## Inventory

### I1 错误码以 inventory-api.md 为准
- 状态：已定
- 日期：2026-11-13
- 决策：Inventory 的 HTTP 状态码和 `error_code`（`INVALID_REQUEST`、`SKU_NOT_FOUND`、`SOLD_OUT`、`LIMIT_EXCEEDED`、`MQ_UNAVAILABLE`、`MQ_TIMEOUT`、`REDIS_UNAVAILABLE`）以 [inventory-api.md](inventory-api.md) 为准。
- 原因：组内讨论后确定采用。

---

## MQ

消息格式和处理规则见 [mq-contract.md](mq-contract.md)。

### M1 消息体带 `reserved_at`
- 状态：已定
- 日期：2026-11-14
- 决策：OrderReserved 消息体包含 `order_id`、`user_id`、`sku_id`、`reserved_at` 四个字段。
- 原因：数据库里可以同时记"扣库存时间"和"写入时间"，两者的差就是异步这一段的处理延迟，实验报告要用。只带 `order_id`、让 Worker 自己去 Redis 查其他字段的方案没有采用：每单要多读一次 Redis，而且 Redis 一挂，Worker 也跟着停。
- 影响：Inventory 补发时，`reserved_at` 要用第一次扣库存的时间，不能用当前时间。怎么拿到原值由 Inventory 决定（目前 `reserve.lua` 返回 `ALREADY_RESERVED` 时只带回 status）。用错了只会让重试过的单延迟算得偏小，不影响库存和订单。

### M2 暂时故障用重试队列，不用原地 requeue，也不在 Worker 里等
- 状态：已定
- 日期：2026-11-14
- 决策：暂时故障时，Worker 把消息副本放进 `order.reserved.retry`，等 5 秒后自动回到主队列。
- 原因：
  - 原地 requeue（`nack requeue=true`）会让消息立刻回来，故障期间同一条消息会被反复空转；普通队列也不记录退回了几次，没法设上限。
  - 在 Worker 里 sleep 再重试，等的这段时间会占住一个处理位，重试次数也只存在 Worker 的内存里，重启就没了。
  - 用重试队列，失败的单不挡后面的单，重试队列里堆了多少单在 RabbitMQ 和 Prometheus 里都看得到，做故障实验时可以画出来。
- 代价：Worker 要会发消息，而且必须"先发副本、等确认、再 ack 原消息"；等待时间固定 5 秒，没有逐次加长。

### M3 最多重试 12 次（约 1 分钟）
- 状态：已定（暂定，实验计划定了以后再调）
- 日期：2026-11-14
- 决策：`x-retry-count` 达到 12 后，消息进 DLQ。
- 原因：进 DLQ 的单库存已扣、数据库里没有，对用户来说是"抢到了但订单没了"，所以只有真处理不了的单才该进 DLQ。12 次约 1 分钟，能覆盖"杀掉数据库再拉起来"这类实验；仍然设上限，是为了防止某种永久性错误被误当成暂时故障、无限重试。
- 影响：如果故障实验里 Postgres 或 Redis 停超过 1 分钟，这段时间的单会进 DLQ，需要重新评估这个值。

---

## Postgres

表结构见 [postgres-schema.md](postgres-schema.md)。

### P1 删掉 `idempotency_keys` 和 `processed_messages`，Worker 用 `orders` 主键去重
- 状态：已定
- 日期：2026-11-14
- 决策：
  - 删掉 `idempotency_keys`：Order API 的幂等记录放在 Redis（`idem:{user_id}:{key}`，见 order-api-redis-keys.md），这张表没人用。
  - 删掉 `processed_messages`：Worker 写订单用 `INSERT ... ON CONFLICT (order_id) DO NOTHING`，订单号已经存在就跳过，不报错，一次写入同时完成登记和去重。
- 原因：一条 OrderReserved 消息只对应 `orders` 的一行，订单号本身就是去重依据，单独的去重表只会让每单多写一次，还要和订单放在同一个事务里。2026-11-14 实测：50 个连接同时写同一个 order_id，1 行写入，49 次跳过，0 个报错；先写入的事务回滚时，后来的会自己写入。
- 影响：如果以后同一个订单会有第二种消息（比如取消订单），用主键就分不清两种消息了，要重新考虑。

### P2 `orders` 只留订单号、用户、sku、两个时间
- 状态：已定
- 日期：2026-11-14
- 决策：列为 `order_id`、`user_id`、`sku_id`、`reserved_at`、`created_at`。删掉 `quantity`、`status`、`idempotency_key`、`updated_at`，以及 `user_id`、`sku_id` 上的两个普通索引。
- 原因：
  - 一单固定 1 件，消息里也没有数量。
  - 只有确认的单才会写进来，`status` 永远是 `confirmed`；状态流转在 Redis。
  - Worker 拿不到 idempotency key（消息里没有），写的行也不会再更新。
  - 没有程序按 `user_id` 或 `sku_id` 查这张表（Order API 查订单状态读 Redis，对账按 order_id 查），而索引会拖慢高峰期的写入。实验结束后的统计，没有索引也够快（推断，未实测）。
  - `reserved_at` 用 TIMESTAMPTZ，和 `created_at` 一致，相减直接得到异步链路延迟。
- 影响：以后要支持取消订单这类状态变化，需要加回 `status` 列。

### P3 `orders` 加唯一约束 `UNIQUE (user_id, sku_id)`
- 状态：已定
- 日期：2026-11-14
- 决策：数据库层再保证一次"每人每个 sku 限购 1 件"。
- 原因：限购原本只靠 Redis 的 `buyers:{sku_id}`，Redis 崩溃后这个集合会丢。加了约束，同一个用户的第二单写不进账本。`ON CONFLICT (order_id)` 只跳过订单号重复，违反这个约束仍然报错，所以 Worker 能区分"重复消息"和"同一个人买了两次"。
- 代价：每次写入多更新一个索引。多这一层慢多少可以作为实验的一组对比。
- 影响：违反约束的消息按"确定会失败的错误"转进 DLQ，这一单的库存已经扣了，由对账脚本处理。

### P4 初始库存记在 `stock_baseline`
- 状态：已定（暂定，"库存的真相放在哪"待组会讨论）
- 日期：2026-11-14
- 决策：新建 `stock_baseline (sku_id, initial_stock, seeded_at)`，由 `seed.py` 写入，实验中不改。
- 原因：
  - 目前库存的唯一真相是 Redis 的 `stock:{sku_id}`，Redis 崩溃丢数据后没有可恢复的记录。方向是让 Postgres 能算出库存：`initial_stock` 减去该 sku 的订单数。
  - 运行中不拿这个数覆盖 Redis：Redis 扣了、Worker 还没写进来的单会让 Postgres 算出来的库存偏大，直接覆盖会超卖。只用于对账检查；从 Postgres 重建 Redis 要先停流量、等 MQ 排空。
  - 不复用 `inventory` 表：那张表的 `stock` 在 B 的实验里会被扣减，不能当真相。
  - 不做"库存流水"表：现在没有补货。schema 改起来成本很低（`make reset` 即可），真要补货再升级。
- 影响：要支持补货时，改成按增减记流水，Redis 那边用 `INCRBY` 而不是 `SET`。

---

## Worker

（暂无）
