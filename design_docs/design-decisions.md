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

目录：[全局](#全局) · [Redis](#redis) · [Order API](#order-api) · [Inventory](#inventory) · [MQ](#mq) · [Worker](#worker)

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

（暂无）

---

## Inventory

### I1 错误码以 inventory-api.md 为准
- 状态：已定
- 日期：2026-11-13
- 决策：Inventory 的 HTTP 状态码和 `error_code`（`INVALID_REQUEST`、`SKU_NOT_FOUND`、`SOLD_OUT`、`LIMIT_EXCEEDED`、`MQ_UNAVAILABLE`、`MQ_TIMEOUT`、`REDIS_UNAVAILABLE`）以 [inventory-api.md](inventory-api.md) 为准。
- 原因：组内讨论后确定采用。

---

## MQ

（暂无）

---

## Worker

（暂无）
