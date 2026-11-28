"""Reset all state to a known starting point before each experiment run.

Run it with the load test stopped. Every run gives the same result (it resets, it does not add):
  1. RabbitMQ: purge order.reserved / .retry / .dlq
  2. Postgres: truncate orders, inventory, stock_baseline;
               write the starting stock into stock_baseline (the record of what the run
               started with) and into inventory (for the DB-lock strategies)
  3. Redis:    FLUSHDB, then write stock:{sku_id} for every sku

sku ids are sku-1 .. sku-N. Key layout: design_docs/redis-keys.md

It also reads the remaining stock for reconciliation: remaining_stock() (or
--show-stock), from wherever the Inventory strategy keeps it. Read-only.

Usage:
  pip install -r scripts/requirements.txt
  python scripts/seed.py --skus 1 --stock 1000
  python scripts/seed.py --skus 1 --show-stock --strategy lua
"""

import argparse
import base64
import os
import sys
import urllib.parse
import urllib.request

import psycopg
import redis

REDIS_URL = os.getenv("REDIS_URL", "redis://localhost:6379/0")
POSTGRES_DSN = os.getenv("POSTGRES_DSN", "postgresql://postgres:postgres@localhost:5432/orders")
RABBITMQ_API = os.getenv("RABBITMQ_API", "http://localhost:15672")
RABBITMQ_USER = os.getenv("RABBITMQ_USER", "guest")
RABBITMQ_PASSWORD = os.getenv("RABBITMQ_PASSWORD", "guest")

QUEUES = ["order.reserved", "order.reserved.retry", "order.reserved.dlq"]
TABLES = ["orders", "inventory", "stock_baseline"]

# Inventory strategies (INVENTORY_STRATEGY, design_docs/inventory-api.md) by
# where they keep the live stock. Names must match inventory.ParseStrategy.
# db-lock / db-optimistic are planned in #22.
REDIS_STRATEGIES = ("lua", "naive")                 # Redis stock:{sku_id}
POSTGRES_STRATEGIES = ("db-lock", "db-optimistic")  # Postgres inventory.stock


def sku_ids(n):
    return [f"sku-{i}" for i in range(1, n + 1)]


def purge_queues():
    auth = base64.b64encode(f"{RABBITMQ_USER}:{RABBITMQ_PASSWORD}".encode()).decode()
    for q in QUEUES:
        # management API: DELETE /api/queues/{vhost}/{queue}/contents  (vhost "/" is %2F)
        url = f"{RABBITMQ_API}/api/queues/%2F/{urllib.parse.quote(q, safe='')}/contents"
        req = urllib.request.Request(url, method="DELETE", headers={"Authorization": f"Basic {auth}"})
        urllib.request.urlopen(req, timeout=5).close()
    print(f"rabbitmq: purged {', '.join(QUEUES)}")


def reset_postgres(skus, stock):
    with psycopg.connect(POSTGRES_DSN) as conn:  # one transaction, committed on exit
        conn.execute(f"TRUNCATE {', '.join(TABLES)}")
        rows = [(s, stock) for s in skus]
        with conn.cursor() as cur:
            cur.executemany("INSERT INTO stock_baseline (sku_id, initial_stock) VALUES (%s, %s)", rows)
            cur.executemany("INSERT INTO inventory (sku_id, stock) VALUES (%s, %s)", rows)
    print(f"postgres: truncated {', '.join(TABLES)}; stock_baseline and inventory = {len(skus)} sku x {stock}")


def reset_redis(skus, stock):
    r = redis.Redis.from_url(REDIS_URL)
    r.flushdb()
    pipe = r.pipeline(transaction=True)
    for s in skus:
        pipe.set(f"stock:{s}", stock)
    pipe.execute()
    print(f"redis: flushdb; stock:sku-1..sku-{len(skus)} = {stock}")


def remaining_stock(skus, strategy="lua"):
    """Remaining stock per sku, read from where `strategy` keeps it.

    lua / naive: Redis stock:{sku_id}; db-lock / db-optimistic: Postgres
    inventory.stock. The other store still holds the seeded value, so reading
    the wrong one would give a wrong reconciliation; an unknown strategy is
    an error for that reason. Read after the queues have drained.

    Returns {sku_id: int}; naive can oversell, so values can be negative.
    Raises ValueError if a sku has no stock entry (it was not seeded).
    """
    skus = list(skus)
    if strategy in REDIS_STRATEGIES:
        values = redis.Redis.from_url(REDIS_URL).mget([f"stock:{s}" for s in skus])
        found = {s: int(v) for s, v in zip(skus, values) if v is not None}
    elif strategy in POSTGRES_STRATEGIES:
        with psycopg.connect(POSTGRES_DSN) as conn:
            rows = conn.execute("SELECT sku_id, stock FROM inventory WHERE sku_id = ANY(%s)", (skus,)).fetchall()
        found = dict(rows)
    else:
        raise ValueError(f"unknown strategy {strategy!r}, want one of {REDIS_STRATEGIES + POSTGRES_STRATEGIES}")

    missing = [s for s in skus if s not in found]
    if missing:
        raise ValueError(f"no stock for {missing} under strategy {strategy!r} (not seeded?)")
    return {s: found[s] for s in skus}


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--skus", type=int, default=1, help="number of skus (default 1)")
    p.add_argument("--stock", type=int, default=1000, help="starting stock per sku (default 1000)")
    p.add_argument("--show-stock", action="store_true", help="print the remaining stock and exit; resets nothing")
    p.add_argument("--strategy", default="lua", help="with --show-stock: the INVENTORY_STRATEGY in use (default lua)")
    args = p.parse_args()
    if args.skus < 1 or args.stock < 0:
        sys.exit("--skus must be >= 1 and --stock must be >= 0")

    skus = sku_ids(args.skus)
    if args.show_stock:
        try:
            stock = remaining_stock(skus, args.strategy)
        except ValueError as e:
            sys.exit(str(e))
        for sku, n in stock.items():
            print(f"{sku}	{n}")
        return

    # Queues first, so the Worker can't consume a leftover message into the fresh tables.
    purge_queues()
    reset_postgres(skus, args.stock)
    reset_redis(skus, args.stock)


if __name__ == "__main__":
    main()
