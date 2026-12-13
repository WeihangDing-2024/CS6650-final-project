#!/usr/bin/env python3
"""E4 recovery: Redis loses ALL its data in the middle of a sale. Can the sale go on from Postgres?

One run:
  1. seed STOCK units; 3,000 buyers buy with the Worker running (all written to Postgres);
     the Worker is stopped; 3,000 more buyers buy -> their orders wait in the queue
  2. snapshot Redis, then lose it for real: kill the container, delete its data files,
     start it again -> an empty Redis
  3. without a rebuild: what do buyers get?
  4. rebuild Redis from Postgres (scripts/rebuild_redis.py), in one of two orders:
       drain-first  start the Worker, wait until the queue is empty, THEN rebuild
       too-early    rebuild at once (the 3,000 queued orders are not in Postgres yet),
                    then start the Worker
  5. compare the rebuilt Redis with the snapshot
  6. the sale goes on: 8,000 new buyers, 500 who already bought (new request), 100 who
     repeat their first request with the same Idempotency-Key
  7. final count: orders in Postgres against the stock

Usage (the stack with the rate limiter off: this client sends as fast as it can):
  harness/with_compose.sh experiments/compose/e4-redis-loss.yml \
      python harness/redis_loss.py drain-first too-early --repeats 3

Output: results/e4-redis-loss/<UTC time>/<order>-run<i>/result.json, and meta.json.
analysis/e4_worker.py turns them into a table.

Not run through run_experiment.py: the steps above are not a load shape, and
[fault] cannot delete a volume. Needs the packages of scripts/requirements.txt
(requests comes with locust). Local docker compose only.
"""
import argparse
import collections
import concurrent.futures
import datetime
import json
import os
import pathlib
import random
import subprocess
import sys
import threading
import time
import urllib.request

import psycopg
import redis
import requests

ROOT = pathlib.Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "scripts"))
import rebuild_redis  # noqa: E402  (scripts/rebuild_redis.py)
import seed  # noqa: E402  (scripts/seed.py)
from rebuild_redis import queue_depth  # noqa: E402

API = os.getenv("ORDER_API_URL", "http://localhost:8081")
WORKER_METRICS = os.getenv("WORKER_URL", "http://localhost:8083") + "/metrics"
# docker-compose.yml: project cs6650, volume redis-data, image of the redis service
REDIS_VOLUME, REDIS_IMAGE = "cs6650_redis-data", "redis:7-alpine"
PY = sys.executable
STOCK, FIRST, QUEUED, NEW, AGAIN, SAME_KEY, PROBE = 10_000, 3_000, 3_000, 8_000, 500, 100, 20
SKU = "sku-1"
THREADS = 32
T0 = time.time()
_local = threading.local()


def log(msg):
    print(f"[{time.time() - T0:6.1f} s] {msg}", flush=True)


def compose(*args):
    subprocess.run(["docker", "compose", *args], cwd=ROOT, check=True, capture_output=True, text=True)


def buy(user, key):
    """One purchase; retries 429 / 503 / REQUEST_IN_PROGRESS with the same key. -> (http status, error_code, order_id)"""
    s = getattr(_local, "s", None)
    if s is None:
        s = _local.s = requests.Session()
    code, body = 0, {}
    for attempt in range(8):
        try:
            resp = s.post(f"{API}/orders", json={"sku_id": SKU, "user_id": user}, headers={"Idempotency-Key": key}, timeout=5)
            code = resp.status_code
            body = resp.json() if resp.content else {}
        except (requests.RequestException, ValueError) as e:
            code, body = 0, {"error_code": type(e).__name__}
        if code in (0, 429, 503) or body.get("error_code") == "REQUEST_IN_PROGRESS":
            time.sleep(0.2 * (attempt + 1))
            continue
        break
    return code, body.get("error_code", ""), body.get("order_id", "")


def buy_all(pairs):
    """pairs: [(user, key)] -> {user: (status, error_code, order_id)}"""
    with concurrent.futures.ThreadPoolExecutor(THREADS) as pool:
        return dict(zip((u for u, _ in pairs), pool.map(lambda p: buy(*p), pairs)))


def tally(results):
    c = collections.Counter(f"{code} {err}".strip() for code, err, _ in results.values())
    return dict(sorted(c.items()))


def accepted(results):
    return {oid for code, _, oid in results.values() if code == 202}


def orders_in_postgres():
    with psycopg.connect(seed.POSTGRES_DSN) as conn:
        return {row[0] for row in conn.execute("SELECT order_id::text FROM orders")}


def wait_written(want, what, timeout=180):
    """Wait until Postgres holds `want` rows and the main and retry queues are empty."""
    deadline = time.time() + timeout
    while time.time() < deadline:
        with psycopg.connect(seed.POSTGRES_DSN) as conn:
            n = conn.execute("SELECT count(*) FROM orders").fetchone()[0]
        if n >= want and queue_depth(seed.QUEUES[0]) == 0 and queue_depth(seed.QUEUES[1]) == 0:
            log(f"{what}: {n} orders in Postgres, queues empty")
            return n
        time.sleep(1)
    raise SystemExit(f"{what}: timed out waiting for {want} orders in Postgres")


def wait_queue(want, timeout=60):
    """The management API refreshes every few seconds: wait until it shows `want` messages."""
    deadline = time.time() + timeout
    n = -1
    while time.time() < deadline:
        n = queue_depth(seed.QUEUES[0])
        if n == want:
            return n
        time.sleep(1)
    return n


def snapshot(r):
    keys = list(r.scan_iter(match="order:*", count=2000))
    pipe = r.pipeline(transaction=False)
    for k in keys:
        pipe.hgetall(k)
    hashes = pipe.execute()
    orders = {k.decode()[len("order:"):]: {f.decode(): v.decode() for f, v in h.items()} for k, h in zip(keys, hashes)}
    stock = r.get(f"stock:{SKU}")
    return {"stock": None if stock is None else int(stock), "buyers": {m.decode() for m in r.smembers(f"buyers:{SKU}")},
            "orders": orders, "keys_total": r.dbsize()}


def compare(before, after):
    b, a = before["orders"], after["orders"]
    common = b.keys() & a.keys()
    same_fields = sum(1 for k in common if all(b[k].get(f) == a[k].get(f) for f in ("sku_id", "user_id", "reserved_at")))
    return {
        "stock_before": before["stock"], "stock_after": after["stock"],
        "buyers_before": len(before["buyers"]), "buyers_after": len(after["buyers"]),
        "buyers_missing_after": len(before["buyers"] - after["buyers"]), "buyers_extra_after": len(after["buyers"] - before["buyers"]),
        "order_records_before": len(b), "order_records_after": len(a),
        "order_records_missing_after": len(b.keys() - a.keys()), "order_records_extra_after": len(a.keys() - b.keys()),
        "order_records_same_sku_user_reserved_at": same_fields, "order_records_in_both": len(common),
        "status_before": dict(collections.Counter(v.get("status") for v in b.values())),
        "status_after": dict(collections.Counter(v.get("status") for v in a.values())),
    }


def worker_counters():
    out = {}
    try:
        with urllib.request.urlopen(WORKER_METRICS, timeout=5) as resp:
            for line in resp.read().decode().splitlines():
                if line.startswith(("worker_messages_total", "worker_redis_key_missing_total")):
                    name, value = line.rsplit(" ", 1)
                    out[name] = int(float(value))
    except OSError as e:
        out["error"] = str(e)
    return out


def lose_redis():
    compose("kill", "redis")
    subprocess.run(["docker", "run", "--rm", "-v", f"{REDIS_VOLUME}:/data", REDIS_IMAGE, "find", "/data", "-mindepth", "1", "-delete"],
                   check=True, capture_output=True, text=True)
    compose("start", "redis")
    r = redis.Redis.from_url(seed.REDIS_URL)
    deadline = time.time() + 60
    while True:
        try:
            if r.ping():
                break
        except redis.RedisError:
            if time.time() > deadline:
                raise
            time.sleep(0.5)
    return r, r.dbsize()


def one_run(order):
    """One run of the steps in the module docstring; returns what result.json holds."""
    started = time.time()
    run = f"{int(started)}"  # in the user ids, so buyers of different runs never collide
    res = {"order": order, "stock": STOCK, "started_unix": started}

    def users(tag, n):
        return [f"u{run}-{tag}-{i}" for i in range(n)]

    def first_key(u):
        return f"k-{u}"

    # 1. first part of the sale
    compose("start", "worker")
    subprocess.run([PY, str(ROOT / "scripts" / "seed.py"), "--skus", "1", "--stock", str(STOCK)], check=True, capture_output=True)
    log(f"seeded {STOCK}")
    u_first, u_queued = users("first", FIRST), users("queued", QUEUED)
    r1 = buy_all([(u, first_key(u)) for u in u_first])
    res["phase1_worker_running"] = tally(r1)
    wait_written(len(accepted(r1)), "first buyers")
    compose("stop", "worker")
    log("Worker stopped")
    r2 = buy_all([(u, first_key(u)) for u in u_queued])
    res["phase1_worker_stopped"] = tally(r2)
    sold_before = accepted(r1) | accepted(r2)
    res["queued_at_loss"] = wait_queue(len(accepted(r2)))
    log(f"{len(sold_before)} sold so far; {res['queued_at_loss']} of them wait in the main queue")

    # 2. Redis loses everything
    r = redis.Redis.from_url(seed.REDIS_URL)
    before = snapshot(r)
    res["redis_keys_before_loss"] = before["keys_total"]
    r, n_after = lose_redis()
    res["redis_keys_after_loss"] = n_after
    log(f"Redis killed, data files deleted, started again: {before['keys_total']} keys before, {n_after} after")

    # 3. no rebuild
    probe = buy_all([(u, first_key(u)) for u in users("probe", PROBE)])
    res["no_rebuild_answers"] = tally(probe)
    log(f"without a rebuild, {PROBE} new buyers get: {res['no_rebuild_answers']}")

    # 4. rebuild
    refused = subprocess.run([PY, str(ROOT / "scripts" / "rebuild_redis.py"), "--dry-run"], capture_output=True, text=True)
    res["rebuild_without_force_while_queued"] = {"exit_code": refused.returncode, "message": (refused.stderr or refused.stdout).strip()[:200]}
    if order == "drain-first":
        compose("start", "worker")
        wait_written(len(sold_before), "Worker emptied the queue")
        res["worker_after_draining_queue"] = worker_counters()
        res["rebuild"] = rebuild_redis.rebuild()
    else:
        res["rebuild"] = rebuild_redis.rebuild(force=True)
    log(f"rebuilt from Postgres in {res['rebuild']['seconds']} s: {res['rebuild']['orders']} orders, stock {res['rebuild']['stock']}")

    # 5. compare with the snapshot
    after = snapshot(r)
    res["rebuilt_vs_snapshot"] = compare(before, after)
    c = res["rebuilt_vs_snapshot"]
    log(f"stock {c['stock_before']} -> {c['stock_after']}; buyers {c['buyers_before']} -> {c['buyers_after']}; "
        f"order records {c['order_records_before']} -> {c['order_records_after']}")
    if order == "too-early":
        compose("start", "worker")
        wait_written(len(sold_before), "Worker emptied the queue")
        res["worker_after_draining_queue"] = worker_counters()

    # 6. the sale goes on
    u_new = users("new", NEW)
    u_again = u_first[:AGAIN // 2] + u_queued[:AGAIN // 2]
    u_same = u_first[-SAME_KEY:]
    pairs = [(u, first_key(u)) for u in u_new] + [(u, f"again-{u}") for u in u_again]
    random.Random(1).shuffle(pairs)
    r3 = buy_all(pairs)
    res["phase2_new_buyers"] = tally({u: r3[u] for u in u_new})
    res["phase2_bought_before_and_written_before_loss"] = tally({u: r3[u] for u in u_again[:AGAIN // 2]})
    res["phase2_bought_before_and_queued_at_loss"] = tally({u: r3[u] for u in u_again[AGAIN // 2:]})
    r4 = buy_all([(u, first_key(u)) for u in u_same])
    res["phase2_same_key_as_first_request"] = tally(r4)
    res["phase2_same_key_got_same_order_id"] = sum(1 for u in u_same if r4[u][2] and r4[u][2] == r1[u][2])
    sold_after = accepted(r3) | accepted(r4)
    all_accepted = sold_before | sold_after
    log(f"after the rebuild: new buyers {res['phase2_new_buyers']}")

    # 7. final count
    # settled = the Worker's message counters and the Postgres row count have not moved for 5 s
    last, stable, deadline = None, 0, time.time() + 120
    while time.time() < deadline and stable < 5:
        with psycopg.connect(seed.POSTGRES_DSN) as conn:
            rows = conn.execute("SELECT count(*) FROM orders").fetchone()[0]
        handled = sum(v for k, v in worker_counters().items() if k.startswith("worker_messages_total"))
        stable = stable + 1 if (rows, handled) == last else 0
        last = (rows, handled)
        time.sleep(1)
    seen = {q: queue_depth(q) for q in seed.QUEUES}
    log(f"settled at {last[0]} rows; management API shows {seen}")
    deadline = time.time() + 30  # the management API can lag a few seconds behind
    while time.time() < deadline and (queue_depth(seed.QUEUES[0]) or queue_depth(seed.QUEUES[1])):
        time.sleep(1)
    in_pg = orders_in_postgres()
    final_stock = r.get(f"stock:{SKU}")
    pipe = r.pipeline(transaction=False)
    ids = sorted(all_accepted)
    for oid in ids:
        pipe.exists(f"order:{oid}")
    have_record = sum(pipe.execute())
    res["final"] = {
        "stock_at_start": STOCK, "accepted_by_clients": len(all_accepted), "orders_in_postgres": len(in_pg),
        "oversold_orders_in_postgres": max(0, len(in_pg) - STOCK), "oversold_accepted": max(0, len(all_accepted) - STOCK),
        "accepted_but_not_in_postgres": len(all_accepted - in_pg), "in_postgres_but_not_accepted": len(in_pg - all_accepted),
        "accepted_without_order_record_in_redis": len(ids) - have_record,
        "redis_stock": None if final_stock is None else int(final_stock),
        "queues": {q: queue_depth(q) for q in seed.QUEUES}, "worker": worker_counters(),
    }
    f = res["final"]
    log(f"FINAL stock {STOCK}: accepted {f['accepted_by_clients']}, in Postgres {f['orders_in_postgres']}, "
        f"oversold {f['oversold_orders_in_postgres']}, dead-letter queue {f['queues'][seed.QUEUES[2]]}, "
        f"accepted orders without a record in Redis {f['accepted_without_order_record_in_redis']}")
    res["seconds"] = round(time.time() - started, 1)
    return res


def stop_unless_limiter_off():
    """This client sends as fast as it can. With the Order API's rate limiter on
    most of it is answered 429 and retried, so the buyers no longer arrive as the
    steps above say; the run would finish and count something else."""
    p = subprocess.run(["docker", "compose", "exec", "-T", "order-api", "printenv", "RATE_LIMIT_MODE"],
                       cwd=ROOT, capture_output=True, text=True)
    mode = p.stdout.strip()
    if mode != "off":
        sys.exit(f"the Order API runs with RATE_LIMIT_MODE={mode or '?'}; this experiment needs it off. Run it as:\n"
                 f"  harness/with_compose.sh experiments/compose/e4-redis-loss.yml "
                 f"python harness/redis_loss.py {' '.join(sys.argv[1:])}")


def git(*args):
    return subprocess.run(["git", *args], cwd=ROOT, capture_output=True, text=True).stdout.strip()


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("orders", nargs="+", choices=["drain-first", "too-early"], metavar="{drain-first,too-early}",
                    help="when Redis is rebuilt; give both to run one after the other")
    ap.add_argument("--repeats", type=int, default=1, help="runs per order (default 1)")
    ap.add_argument("--out", help="default: results/e4-redis-loss/<UTC time>")
    args = ap.parse_args()
    stop_unless_limiter_off()
    out = pathlib.Path(args.out) if args.out else (
        ROOT / "results" / "e4-redis-loss" / datetime.datetime.now(datetime.timezone.utc).strftime("%Y%m%dT%H%M%SZ"))
    out.mkdir(parents=True, exist_ok=True)
    (out / "meta.json").write_text(json.dumps({
        "started_utc": datetime.datetime.now(datetime.timezone.utc).isoformat(timespec="seconds"),
        "git_commit": git("rev-parse", "HEAD"), "git_dirty": bool(git("status", "--porcelain")),
        "orders": args.orders, "repeats": args.repeats,
        "buyers": {"stock": STOCK, "first": FIRST, "queued": QUEUED, "new": NEW, "again": AGAIN,
                   "same_key": SAME_KEY, "probe": PROBE, "threads": THREADS},
    }, indent=2) + "\n")
    for order in args.orders:
        for i in range(1, args.repeats + 1):
            log(f"=== {order}, run {i} of {args.repeats}")
            res = one_run(order)
            d = out / f"{order}-run{i}"
            d.mkdir(parents=True, exist_ok=True)
            (d / "result.json").write_text(json.dumps(res, indent=2, default=str) + "\n")
            log(f"wrote {d / 'result.json'}")


if __name__ == "__main__":
    main()
