"""Pretend to be Inventory: reserve orders in Redis and publish OrderReserved,
then check that the Worker confirmed them. Use it to test the Worker without
the Inventory service, or to tell which side is broken when the two are wired up.

What it does per order (same writes as reserve.lua + the publish in mq-contract.md):
  1. Redis: DECR stock:{sku}, SADD buyers:{sku} user, HSET order:{id} status reserved ...
  2. RabbitMQ: publish to exchange "orders", routing key "order.reserved",
     through the management HTTP API (no AMQP client needed)
Then, with --check, it waits for every order to be status=confirmed in Redis
and present in Postgres.

Run `make seed` first so stock:{sku} exists.

Usage:
  python scripts/publish_test.py --count 5 --check          # happy path
  python scripts/publish_test.py --count 5 --dup --check    # every message sent twice
  python scripts/publish_test.py --malformed                # one bad message -> should land in the DLQ
"""

import argparse
import base64
import json
import os
import sys
import time
import urllib.request
import uuid

import psycopg
import redis

REDIS_URL = os.getenv("REDIS_URL", "redis://localhost:6379/0")
POSTGRES_DSN = os.getenv("POSTGRES_DSN", "postgresql://postgres:postgres@localhost:5432/orders")
RABBITMQ_API = os.getenv("RABBITMQ_API", "http://localhost:15672")
RABBITMQ_USER = os.getenv("RABBITMQ_USER", "guest")
RABBITMQ_PASSWORD = os.getenv("RABBITMQ_PASSWORD", "guest")


def publish(body, request_id):
    """Publish one message; returns True if RabbitMQ routed it to a queue."""
    auth = base64.b64encode(f"{RABBITMQ_USER}:{RABBITMQ_PASSWORD}".encode()).decode()
    payload = {
        "properties": {
            "delivery_mode": 2,
            "content_type": "application/json",
            "headers": {"X-Request-ID": request_id},
        },
        "routing_key": "order.reserved",
        "payload": body,
        "payload_encoding": "string",
    }
    req = urllib.request.Request(
        f"{RABBITMQ_API}/api/exchanges/%2F/orders/publish",
        data=json.dumps(payload).encode(),
        method="POST",
        headers={"Authorization": f"Basic {auth}", "Content-Type": "application/json"},
    )
    with urllib.request.urlopen(req, timeout=5) as resp:
        return json.load(resp)["routed"]


def queue_depth(name):
    auth = base64.b64encode(f"{RABBITMQ_USER}:{RABBITMQ_PASSWORD}".encode()).decode()
    req = urllib.request.Request(f"{RABBITMQ_API}/api/queues/%2F/{name}", headers={"Authorization": f"Basic {auth}"})
    with urllib.request.urlopen(req, timeout=5) as resp:
        return json.load(resp).get("messages", 0)


def reserve(r, order_id, user_id, sku):
    """Inventory's Redis writes (not atomic like the Lua script; fine for a test)."""
    now_ms = int(time.time() * 1000)
    if r.decr(f"stock:{sku}") < 0:
        r.incr(f"stock:{sku}")
        sys.exit(f"stock:{sku} is empty or missing -- run `make seed` first")
    r.sadd(f"buyers:{sku}", user_id)
    r.hset(f"order:{order_id}", mapping={"status": "reserved", "sku_id": sku, "user_id": user_id, "reserved_at": now_ms})
    return now_ms


def check(r, order_ids, timeout):
    deadline = time.time() + timeout
    pending = set(order_ids)
    while pending and time.time() < deadline:
        pending = {o for o in pending if r.hget(f"order:{o}", "status") != "confirmed"}
        if pending:
            time.sleep(0.2)
    with psycopg.connect(POSTGRES_DSN) as conn:
        rows = conn.execute("SELECT order_id::text FROM orders WHERE order_id = ANY(%s::uuid[])", (list(order_ids),)).fetchall()
    in_pg = {row[0] for row in rows}
    print(f"redis confirmed: {len(order_ids) - len(pending)}/{len(order_ids)}")
    print(f"postgres rows:   {len(in_pg)}/{len(order_ids)}")
    print(f"queues (management stats, may lag ~5 s): main={queue_depth('order.reserved')} retry={queue_depth('order.reserved.retry')} dlq={queue_depth('order.reserved.dlq')}")
    ok = not pending and in_pg == set(order_ids)
    print("PASS" if ok else "FAIL")
    return ok


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--count", type=int, default=1, help="orders to publish")
    ap.add_argument("--sku", default="sku-1")
    ap.add_argument("--dup", action="store_true", help="publish every message twice")
    ap.add_argument("--malformed", action="store_true", help="publish one malformed message and nothing else")
    ap.add_argument("--check", action="store_true", help="wait for the Worker and verify Redis + Postgres")
    ap.add_argument("--timeout", type=float, default=10, help="seconds to wait with --check")
    args = ap.parse_args()

    if args.malformed:
        before = queue_depth("order.reserved.dlq")
        publish('{"order_id": "not-a-uuid"}', "test-malformed")
        # the management API refreshes queue stats every ~5 s, so poll
        deadline = time.time() + 15
        while (after := queue_depth("order.reserved.dlq")) == before and time.time() < deadline:
            time.sleep(1)
        print(f"dlq depth {before} -> {after}: {'PASS' if after == before + 1 else 'FAIL'}")
        return

    r = redis.Redis.from_url(REDIS_URL, decode_responses=True)
    run = uuid.uuid4().hex[:6]
    order_ids = []
    for i in range(args.count):
        order_id, user_id = str(uuid.uuid4()), f"test-{run}-{i}"
        reserved_at = reserve(r, order_id, user_id, args.sku)
        body = json.dumps({"order_id": order_id, "user_id": user_id, "sku_id": args.sku, "reserved_at": reserved_at})
        for _ in range(2 if args.dup else 1):
            if not publish(body, f"test-{run}-{i}"):
                sys.exit("message was not routed to any queue -- are the queues defined? (make reset; make up)")
        order_ids.append(order_id)
    print(f"published {len(order_ids)} orders{' (each twice)' if args.dup else ''}, request ids test-{run}-*")

    if args.check and not check(r, order_ids, args.timeout):
        sys.exit(1)


if __name__ == "__main__":
    main()
