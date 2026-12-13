#!/usr/bin/env python3
"""Rebuild Inventory's Redis keys from Postgres after Redis lost its data.

Per sku in stock_baseline:
  stock:{sku_id}    = initial_stock - number of orders for that sku
  buyers:{sku_id}   = the user_ids that have an order for that sku
Per row in orders:
  order:{order_id}  = status confirmed, sku_id, user_id, reserved_at (Unix ms)

Postgres only knows the orders the Worker has written. An order still waiting in
RabbitMQ has its stock deducted but no row yet, so rebuilding before the queues
are empty gives too much stock (oversell) and leaves those buyers out. The
script refuses to run while the main or retry queue holds messages, unless
--force. Stop the traffic first, let the Worker empty the queues, then run it.
It writes the stock before the buyers and the order records, so with traffic
still arriving a buyer could buy twice in between.

Not rebuilt, because Postgres does not have it: the Order API's idem:, inflight:
and ratelimit: keys; orders sitting in the dead-letter queue (their stock is
NOT held back: a warning says how many); orders that were released.

Usage:  python scripts/rebuild_redis.py [--force] [--dry-run]
Settings (REDIS_URL, POSTGRES_DSN, RABBITMQ_API ...) are the ones of scripts/seed.py.
harness/redis_loss.py is the experiment that loses Redis and then uses this.
"""
import argparse
import base64
import json
import sys
import time
import urllib.parse
import urllib.request

import psycopg
import redis

import seed  # scripts/seed.py: addresses and queue names only

CHUNK = 1000


def queue_depth(name):
    auth = base64.b64encode(f"{seed.RABBITMQ_USER}:{seed.RABBITMQ_PASSWORD}".encode()).decode()
    url = f"{seed.RABBITMQ_API}/api/queues/%2F/{urllib.parse.quote(name, safe='')}"
    req = urllib.request.Request(url, headers={"Authorization": f"Basic {auth}"})
    with urllib.request.urlopen(req, timeout=5) as resp:
        return json.load(resp).get("messages", 0)


def rebuild(force=False, dry_run=False):
    """Returns a dict describing what was written; raises SystemExit when it refuses."""
    main_q, retry_q, dlq = (queue_depth(q) for q in seed.QUEUES)
    if (main_q or retry_q) and not force:
        sys.exit(f"refusing: {main_q} message(s) in the main queue and {retry_q} in the retry queue are orders whose "
                 f"stock is already deducted but that Postgres does not have yet. Wait until the Worker has emptied "
                 f"them, or pass --force to rebuild anyway (the stock will be too high by that many).")
    t0 = time.time()
    with psycopg.connect(seed.POSTGRES_DSN) as conn:
        baseline = dict(conn.execute("SELECT sku_id, initial_stock FROM stock_baseline").fetchall())
        orders = conn.execute(
            "SELECT order_id::text, sku_id, user_id, round(extract(epoch FROM reserved_at) * 1000)::bigint FROM orders"
        ).fetchall()
    sold = {}
    for _, sku, _, _ in orders:
        sold[sku] = sold.get(sku, 0) + 1
    stock = {sku: initial - sold.get(sku, 0) for sku, initial in baseline.items()}
    out = {"queues_at_start": {"main": main_q, "retry": retry_q, "dlq": dlq}, "forced": bool(force and (main_q or retry_q)),
           "skus": len(baseline), "orders": len(orders), "stock": stock, "dry_run": dry_run}
    if not dry_run:
        r = redis.Redis.from_url(seed.REDIS_URL)
        pipe = r.pipeline(transaction=False)
        for sku, n in stock.items():
            pipe.set(f"stock:{sku}", max(n, 0))
            pipe.delete(f"buyers:{sku}")
        pipe.execute()
        for i in range(0, len(orders), CHUNK):
            pipe = r.pipeline(transaction=False)
            for order_id, sku, user, reserved_ms in orders[i:i + CHUNK]:
                pipe.sadd(f"buyers:{sku}", user)
                pipe.hset(f"order:{order_id}", mapping={"status": "confirmed", "sku_id": sku, "user_id": user,
                                                         "reserved_at": reserved_ms})
            pipe.execute()
    out["seconds"] = round(time.time() - t0, 3)
    return out


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--force", action="store_true", help="rebuild even though the main or retry queue is not empty")
    ap.add_argument("--dry-run", action="store_true", help="compute and print, write nothing")
    args = ap.parse_args()
    out = rebuild(args.force, args.dry_run)
    q = out["queues_at_start"]
    print(f"rebuilt from {out['orders']} order row(s) in {out['seconds']} s: " +
          ", ".join(f"stock:{sku} = {n}" for sku, n in sorted(out["stock"].items())) +
          f"; buyers and order records for {out['orders']} order(s)" + (" (dry run, nothing written)" if args.dry_run else ""))
    if out["forced"]:
        print(f"WARNING: forced with {q['main']} + {q['retry']} message(s) still queued: the stock above is too high by that many")
    if q["dlq"]:
        print(f"WARNING: {q['dlq']} message(s) in the dead-letter queue: their stock was deducted but is not held back here")


if __name__ == "__main__":
    main()
