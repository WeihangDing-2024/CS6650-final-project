# Postgres 表结构（owner: C）

建表语句在 [infra/postgres/init.sql](../infra/postgres/init.sql)。第一次 `make up` 时执行；改了 `init.sql` 之后要 `make reset` 才会按新结构重建。

Postgres 在这个系统里是**已确认订单的账本**，不参与抢购高峰时的扣库存。库存、谁买过、订单状态都在 Redis 里，见 [redis-keys.md](redis-keys.md)。

## 表一览

| 表 | 存什么 | 谁写 | 什么时候写 |
|---|---|---|---|
| `orders` | 已确认的订单，一单一行 | Worker | 每处理一条 OrderReserved 消息 |
| `stock_baseline` | 每个 sku 的初始库存 | `seed.py` | 每次实验开始前 |
| `inventory` | 数据库扣库存对比实验用的库存 | `seed.py`、Inventory（实验时） | 只在"数据库加锁扣库存"实验里用（owner: B） |

## `orders`

| 列 | 类型 | 说明 |
|---|---|---|
| `order_id` | UUID，主键 | Order API 生成的订单号（UUIDv7） |
| `user_id` | TEXT | 下单用户 |
| `sku_id` | TEXT | 买的 sku |
| `reserved_at` | TIMESTAMPTZ | Inventory 扣库存的时间，来自消息里的 `reserved_at`（Unix 毫秒），写入时换算：`to_timestamp(reserved_at / 1000.0)` |
| `created_at` | TIMESTAMPTZ，默认 `now()` | Worker 写入这一行的时间 |

约束：`UNIQUE (user_id, sku_id)`，名字是 `orders_one_per_user_per_sku`。

只有 Worker 处理成功的单才会写进来，所以表里没有状态列：在表里就等于已确认。一单固定 1 件，所以也没有数量列。

`created_at - reserved_at` 就是这一单在异步链路上花的时间（排队 + Worker 处理）。

### Worker 怎么写

```sql
INSERT INTO orders (order_id, user_id, sku_id, reserved_at)
VALUES ($1, $2, $3, to_timestamp($4 / 1000.0))
ON CONFLICT (order_id) DO NOTHING;
```

| 结果 | 含义 | Worker 怎么做 |
|---|---|---|
| `INSERT 0 1` | 新写入 | 继续：写 Redis、ack |
| `INSERT 0 0` | 这个 order_id 已经有了，是重复消息 | 照样继续：写 Redis、ack。可以给"重复消息数"计数 |
| 报错，违反 `orders_one_per_user_per_sku` | 同一个用户这个 sku 已经有一单了 | 确定会失败的错误，转进 DLQ（见 [mq-contract.md](mq-contract.md)） |

`ON CONFLICT (order_id)` 只跳过订单号重复的情况，违反限购约束仍然报错。所以"重复消息"和"同一个人买了两次"不会混在一起。

两个 Worker 同时写同一个 order_id 也是安全的：一个写入，另一个等前一个提交后返回 `INSERT 0 0`；如果前一个回滚了，后一个会自己写入。2026-11-14 用 50 个并发连接实测过：1 行写入，49 次跳过，0 个报错。

## `stock_baseline`

| 列 | 类型 | 说明 |
|---|---|---|
| `sku_id` | TEXT，主键 | |
| `initial_stock` | INTEGER，≥ 0 | 这次实验开始时的库存 |
| `seeded_at` | TIMESTAMPTZ，默认 `now()` | `seed.py` 写入的时间 |

实验过程中不会改。按 Postgres 算出来的剩余库存：

```sql
SELECT b.sku_id,
       b.initial_stock - count(o.order_id) AS stock_by_postgres
FROM stock_baseline b
LEFT JOIN orders o ON o.sku_id = b.sku_id
GROUP BY b.sku_id, b.initial_stock;
```

这个数一般会**大于** Redis 里的 `stock:{sku_id}`，差额是已经扣了库存、但 Worker 还没写进来的单（在 MQ 里排队、在重试队列、在 DLQ，或者卡在 `reserved`）。所以运行中不能拿它直接覆盖 Redis，否则会超卖。用它做对账检查可以；要从 Postgres 重建 Redis，得先停掉流量、等 MQ 排空。

## 对账时可以用的查询

同一个用户同一个 sku 有多单（有唯一约束，正常不会出现，查出来就是约束被绕过了）：

```sql
SELECT user_id, sku_id, count(*) FROM orders GROUP BY user_id, sku_id HAVING count(*) > 1;
```

异步链路延迟分布：

```sql
SELECT percentile_cont(ARRAY[0.5, 0.99]) WITHIN GROUP (ORDER BY extract(epoch FROM created_at - reserved_at) * 1000) AS p50_p99_ms
FROM orders;
```

## 决策记录

为什么这样设计，见 [design-decisions.md](design-decisions.md) 的 P1–P4。
