# Inventory API（owner: B）

调用方：Order API。Redis 键和状态见 [redis-keys.md](redis-keys.md)。

## 预留库存

`POST /reservations`

**请求体**

| 字段 | 类型 | 必填 | 说明 |
|---|---|---|---|
| `order_id` | string（UUID） | 是 | 由 Order API 生成，同一单重试时不变 |
| `user_id` | string | 是 | 用于限购 |
| `sku_id` | string | 是 | 必须是 seed 里写过的 sku |

Order API 不带 `X-Request-ID`：request id 只在单个服务内部有效，跨服务用 `order_id` 追踪（#12）。

**返回**

| HTTP | 什么情况 | 返回体 |
|---|---|---|
| 201 | 新扣成功，MQ 已确认收到 | `{"order_id": "...", "status": "reserved"}` |
| 200 | 之前已经扣过（状态是 `reserved` 或 `confirmed`），这次又补发了一遍 MQ | `{"order_id": "...", "status": "<当前状态>"}` |
| 400 | 字段缺失或格式错误 | `{"error_code": "INVALID_REQUEST", "message": "..."}` |
| 404 | sku 不存在 | `{"error_code": "SKU_NOT_FOUND", ...}` |
| 409 | 售罄 | `{"error_code": "SOLD_OUT", ...}` |
| 409 | 该用户已买过这个 sku | `{"error_code": "LIMIT_EXCEEDED", ...}` |
| 503 | 发 MQ 明确失败。这次新扣的库存已回滚；如果是"已扣过"的单补发失败，不回滚。可以重试 | `{"error_code": "MQ_UNAVAILABLE", ...}` |
| 503 | 等 MQ 确认超时，**没有回滚**，可以重试 | `{"error_code": "MQ_TIMEOUT", ...}` |
| 503 | Redis 不可用 | `{"error_code": "REDIS_UNAVAILABLE", ...}` |
| 503 | Postgres 不可用（只在数据库策略下） | `{"error_code": "DB_UNAVAILABLE", ...}` |
| 503 | 乐观锁连续冲突，重试次数用完，没有扣库存（只在 `db-optimistic` 下） | `{"error_code": "TOO_MANY_CONFLICTS", ...}` |

调用方怎么处理：
- 201 和 200 都算成功
- 409 不要重试
- 503 可以用**同一个 order_id** 重试

## 行为约定

- **幂等**：同一个 order_id 不管请求几次，库存只扣一次。
- **已扣过也要补发 MQ**：Lua 返回"已扣过"时，Inventory 分不出上一次的 MQ 到底发出去没有，所以要再发一次。MQ 消息是**至少一次投递**，Worker 必须按 order_id 去重（owner: C）。
- **回滚**：发 MQ 明确失败、并且库存是这次调用扣的，才回滚（`release.lua`，条件见 [redis-keys.md](redis-keys.md) 的「回滚」一节）。数据库策略下，`release.lua` 先把订单改成 `released`，再把这一件还给 Postgres。`release.lua` 报错时也先读一下订单：如果已经是 `released`，说明脚本其实执行了，只是回复丢了，照常把这一件还给 Postgres（#26 第 4 条）。等 MQ 确认超时不回滚。回滚不受调用方超时影响：Order API 已经断开时，回滚照样执行。
- **已知风险**：同一个 order_id 的两个请求同时到达 Inventory 时，可能一个补发 MQ 成功、另一个发送失败并回滚，结果队列里有消息，库存却被还回去了。Order API 的处理中锁（`inflight:`）能挡住大部分情况；Order API 先超时释放锁的情况见 #19。
- 有一种情况没人兜底：扣完库存后 Inventory 崩了，Order API 也没有重试。这时 `order:{order_id}` 会一直停在 `reserved`。这种订单留给对账脚本处理（owner: C）。

`error_code` 的取值是全组共用的，需要和 A、C 确认。

## 扣库存策略（实验用）

环境变量 `INVENTORY_STRATEGY` 选择扣库存的方式，只改环境变量，不改代码：

| 值 | 做法 | 并发时 |
|---|---|---|
| `lua`（默认） | `reserve.lua`：查重、限购、查库存、写入四步在一个脚本里原子执行 | 不会超卖 |
| `naive` | 同样的四步，每一步是单独的 Redis 命令（`internal/inventory/naive.go`） | 会超卖：库存可能变成负数，同一个用户可能买到两件 |
| `db-lock` | 库存计数放在 Postgres `inventory.stock`，事务里 `SELECT … FOR UPDATE` 锁住这一行再扣 | 不会超卖；同一个 sku 的请求在行锁上排队 |
| `db-optimistic` | 库存计数放在 Postgres，`UPDATE … WHERE version = $v`，被别人抢先就重新读再试，最多 `OPTIMISTIC_MAX_RETRIES` 次 | 不会超卖；冲突多时请求要重试，次数用完返回 503 `TOO_MANY_CONFLICTS` |

- 所有策略的接口、返回值完全一样，不并发时结果也一样（有测试保证）。所以实验结果的差别只来自"库存放在哪、怎么保证原子"。
- **数据库策略只把库存计数放进 Postgres**，幂等检查、限购、订单状态仍然在 Redis（Order API 和 Worker 都读 Redis 的 `order:{order_id}`）。流程（`internal/inventory/db.go`）：
  1. Redis：这单已经扣过 → 返回"已扣过"
  2. Redis：`SADD buyers:{sku_id} user_id`，返回 0 说明已经买过 → 超出限购。用 `SADD` 的返回值占位，限购检查本身是原子的
  3. Postgres：扣一件（行锁或乐观锁）。售罄、sku 不存在或出错时，`SREM` 撤回第 2 步的占位
  4. Redis：写 `order:{order_id}`。报错时先读一下这个订单（#26 第 2 条），因为报错不代表没写进去，可能只是回复丢了：
     - 已经写进去了（状态是 `reserved`，或者已经是 `confirmed`：等回复期间重试可能已经发了 MQ、Worker 也确认了，#31）：当作成功，继续发 MQ
     - 确实没写：把这一件还给 Postgres，并撤回占位
     - 读不了（Redis 还连不上）：库存和占位都保留。万一订单其实写进去了，还回去会导致超卖（重试会补发 MQ）；保留最多少卖一件
  
  扣库存跨了 Redis 和 Postgres 两个地方，所以中途失败要手动撤回前面的步骤。撤回本身失败时只打日志：最坏的结果是一个用户被挡住、或者少卖一件，不会超卖。数据库策略下 Redis 的 `stock:{sku_id}` 不再使用，停在 seed 写入的值。
- 数据库策略的配置：`POSTGRES_DSN`（和 Worker 同名）、`POSTGRES_MAX_CONNS`（连接池大小，默认 20；行锁下等锁的请求会一直占着连接，所以它也限制了并发数）、`OPTIMISTIC_MAX_RETRIES`（默认 10）。
- **调用方断开时：等待可以取消，写入不取消**（#26 第 1 条）。Order API 超时会断开连接，请求的 context 随之取消。这时 pgx 不再等回复，关掉连接，并给 Postgres 发一个取消请求。多数情况下这会让 Postgres 中止语句、回滚事务，结果一致。但如果取消请求到达时 Postgres 正在写提交记录（这一步不响应取消）或已经提交完，库存就扣了，代码却以为没扣。正常负载下这个窗口只有几毫秒，但过载时提交本身变慢，窗口跟着变大（PR #30 里 db-lock 过载测试，main 上每轮约 900 件扣了没订单）。
  - 等行锁、等连接、读库存时被取消：没有任何改动，直接放弃，安全。还没扣到库存的请求，Order API 一走它就结束。
  - 写入（行锁的 `UPDATE` 和 `COMMIT`、乐观锁的 `UPDATE`）不随请求取消，只受 1 秒的写入超时限制。做完后代码能知道到底扣没扣，上面那个窗口也就没有了。
  - **扣到库存之后，这一单做完，不再撤回**：第 4 步写订单（最多 1 秒）和发 MQ（最多 `MQ_CONFIRM_TIMEOUT`）也不随请求取消。否则在已取消的 context 上 go-redis 根本不会发出 `HSET`，只能把这一件还给 Postgres；而过载时 `Restore` 要和排队的请求抢同一把行锁，1 秒内经常抢不到，这一件就丢了（PR #30 测到每轮多丢三四百件）。代价是调用方走了以后这一单仍然会卖出：客户端重试会拿到"已扣过"并补发 MQ（Worker 按 order_id 去重）；不重试的话订单照样进 Postgres，只是客户端没拿到 202。只有 MQ 真的失败（连接断了、被拒收）才回滚。Lua 和 naive 不变：它们的回滚是一个 Redis 脚本，过载时也不会失败。
  - 剩下的情况：Postgres 慢到写入超过 1 秒，或者连接恰好在写入时断开，仍可能丢一件（少卖，不会超卖，对账里算在 `sold_without_order`）。要彻底解决，得在 Postgres 的同一个事务里按 order_id 记录这次扣减，没有做。
  - Lua 策略没有这个问题：go-redis 默认不会因为请求取消而放弃等回复；而且扣库存和写订单在同一个脚本里，回复丢了的话，重试会得到"已扣过"。
- 乐观锁的冲突情况看 metric：`inventory_optimistic_retries_total`（重试次数）、`inventory_optimistic_exhausted_total`（重试用完放弃的请求数）。
- `naive` 只是实验的对照组，不能用在正式环境。
- 写错值（比如 `LUA`）时服务启动失败，避免悄悄跑成另一个实验。
- `NAIVE_DELAY`（只对 `naive` 有效，默认 `0s`）：在"查库存"和"扣库存"之间停一下，人为加大竞争窗口。不加的话窗口只有两次 Redis 往返（本地不到 1 ms），请求必须几乎同时到达才会超卖；经过 Order API 限流后请求被摊平，就更难复现。实验里如果设了这个值，报告里要写明。
- 用法：`INVENTORY_STRATEGY=naive NAIVE_DELAY=5ms docker compose up -d inventory`，或者 `INVENTORY_STRATEGY=db-lock docker compose up -d inventory`。启动日志里的 `config` 一行会打出当前的策略。
- 对账：两种策略都写 `buyers:{sku_id}` 和 `order:{order_id}`，所以都可以用"剩余库存 + 已卖出 = 初始库存"来检查。naive 超卖时，剩余库存是负数，已卖出的数量大于初始库存。
- 剩余库存用 `scripts/seed.py` 的 `remaining_stock(skus, strategy)` 读（命令行：`python scripts/seed.py --show-stock --strategy lua`）。它按策略去对应的地方读，调用方不用知道 Redis key 或表名。要在 MQ 排空之后再读，否则会和订单数对不上。
