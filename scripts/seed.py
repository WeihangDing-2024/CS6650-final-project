"""Reset all state to a known starting point before each experiment run.

Run it with the load test stopped. Every run gives the same result (it resets, it does not add):
  1. RabbitMQ: purge order.reserved / .retry / .dlq
  2. Postgres: truncate orders, inventory, stock_baseline;
               write the starting stock into stock_baseline (the record of what the run
               started with) and into inventory (for the DB-lock strategies)
  3. Redis:    FLUSHDB, then write stock:{sku_id} for every sku

sku ids are sku-1 .. sku-N. Key layout: design_docs/redis-keys.md

Usage:
  pip install -r scripts/requirements.txt
  python scripts/seed.py --skus 1 --stock 1000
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


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--skus", type=int, default=1, help="number of skus (default 1)")
    p.add_argument("--stock", type=int, default=1000, help="starting stock per sku (default 1000)")
    args = p.parse_args()
    if args.skus < 1 or args.stock < 0:
        sys.exit("--skus must be >= 1 and --stock must be >= 0")

    skus = sku_ids(args.skus)
    # Queues first, so the Worker can't consume a leftover message into the fresh tables.
    purge_queues()
    reset_postgres(skus, args.stock)
    reset_redis(skus, args.stock)


if __name__ == "__main__":
    main()
