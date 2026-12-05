"""Reconciliation: after a run's queues have emptied, check that the stock, the
orders in Postgres and what the clients were told agree (run protocol step 4).

Compared:
  stock_sold    starting stock - remaining stock. The remaining stock is read
                with seed.remaining_stock() from where the Inventory strategy
                keeps it (Redis for lua / naive, Postgres for db-lock /
                db-optimistic), so `strategy` must be the one Inventory ran with.
  orders_db     rows in the Postgres orders table
  accepted_ids  distinct order_ids a client got HTTP 202 for (requests*.csv)
  queues        messages left in the main, retry and dead-letter queues

Reported (0 = nothing wrong):
  oversold            units sold beyond a sku's starting stock, summed over the
                      skus: orders beyond it or remaining stock below zero,
                      whichever is larger (an oversold unit whose message is
                      in the dead-letter queue has no order)
  lost_orders         order_ids a client got 202 for that are not in Postgres
  sold_without_order  stock_sold - orders_db: stock was deducted and no order
                      exists for it. Two known paths cause it: a reservation
                      whose publish timed out (MQ_TIMEOUT keeps the stock
                      deducted) and a message that ended in the dead-letter
                      queue, so read it next to queues.dlq.
                      Negative = more orders than stock deducted.

Status: ok; mismatch (one of the three is not 0); no_data (the clients sent no
requests, so nothing was checked: the load did not run).

run_experiment.py calls reconcile() at the end of every run. To run it by hand
against the current state for a run that already exists (nothing is reset):
  python harness/reconcile.py results/smoke/<UTC time>/run-1
"""

import argparse
import base64
import csv
import json
import sys
import urllib.parse
import urllib.request
from collections import Counter
from pathlib import Path

import psycopg

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "scripts"))

import expconfig  # noqa: E402
import seed  # noqa: E402  (scripts/seed.py)

DEFAULT_STRATEGY = "lua"  # what Inventory uses when INVENTORY_STRATEGY is not set
STRATEGIES = seed.REDIS_STRATEGIES + seed.POSTGRES_STRATEGIES
# The numbers that go to summary.csv, in this order.
NUMBERS = ("stock_sold", "orders_db", "accepted_ids", "oversold", "lost_orders", "sold_without_order")
SAMPLE = 20  # lost order_ids listed in the result


def configured_strategy(cfg):
    """The Inventory strategy a configuration runs with: INVENTORY_STRATEGY
    under [services.inventory], else Inventory's default."""
    return str(cfg["services"].get("inventory", {}).get("INVENTORY_STRATEGY", DEFAULT_STRATEGY))


def accepted_order_ids(rows):
    """Distinct order_ids the clients got HTTP 202 for (rows of requests*.csv)."""
    return {r["order_id"].lower() for r in rows if r["http_status"] == "202" and r["order_id"]}


def orders_in_postgres():
    """{order_id: sku_id} for every row of the orders table."""
    with psycopg.connect(seed.POSTGRES_DSN) as conn:
        return {order_id.lower(): sku for order_id, sku in conn.execute("SELECT order_id::text, sku_id FROM orders")}


def queue_depths():
    """Messages (ready + unacked) in each queue. Management stats refresh every ~5 s."""
    token = base64.b64encode(f"{seed.RABBITMQ_USER}:{seed.RABBITMQ_PASSWORD}".encode()).decode()
    depths = {}
    for name, queue in zip(("main", "retry", "dlq"), seed.QUEUES):
        url = f"{seed.RABBITMQ_API}/api/queues/%2F/{urllib.parse.quote(queue, safe='')}"
        req = urllib.request.Request(url, headers={"Authorization": f"Basic {token}"})
        with urllib.request.urlopen(req, timeout=5) as resp:
            depths[name] = json.load(resp).get("messages", 0) or 0
    return depths


def reconcile(skus, per_sku, strategy, rows, queues):
    """Compare stock, orders and the clients' accepted order_ids.

    skus / per_sku: what the run was seeded with. rows: the rows of the run's
    requests*.csv. queues: queue_depths(). Raises whatever the stores raise
    when one of them cannot be read; the caller decides what a failed
    reconciliation means.
    """
    accepted = accepted_order_ids(rows)
    remaining = seed.remaining_stock(skus, strategy)
    orders = orders_in_postgres()
    orders_per_sku = Counter(orders.values())
    lost = sorted(accepted - orders.keys())
    stock_sold = sum(per_sku - remaining[s] for s in skus)

    result = {
        "strategy": strategy,
        "stock_sold": stock_sold,
        "orders_db": len(orders),
        "accepted_ids": len(accepted),
        "oversold": sum(max(0, orders_per_sku[s] - per_sku, -remaining[s]) for s in skus),
        "lost_orders": len(lost),
        "sold_without_order": stock_sold - len(orders),
        "queues": queues,
        "lost_order_ids": lost[:SAMPLE],
        "by_sku": {s: {"remaining": remaining[s], "sold": per_sku - remaining[s], "orders": orders_per_sku[s]}
                   for s in skus},
    }
    if result["oversold"] or result["lost_orders"] or result["sold_without_order"]:
        status = "mismatch"
    elif not rows:
        status = "no_data"  # all zeros agree with each other and say nothing about the system
    else:
        status = "ok"
    return {"status": status, **result}


LABELS = {"ok": "OK", "mismatch": "MISMATCH", "no_data": "NO DATA (the clients sent no requests, nothing was checked)"}


def describe(r):
    """One line for the run log."""
    if r["status"] == "failed":
        return f"FAILED, not checked: {r['error']}"
    q = r["queues"]
    return (f"{LABELS[r['status']]}: stock sold {r['stock_sold']}, orders in Postgres {r['orders_db']}, "
            f"accepted by clients {r['accepted_ids']}; oversold {r['oversold']}, lost {r['lost_orders']}, "
            f"sold without order {r['sold_without_order']}; queues main={q['main']} retry={q['retry']} "
            f"dlq={q['dlq']} (strategy {r['strategy']})")


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("run_dir", help="results/<name>/<UTC time>/run-<i>")
    ap.add_argument("--strategy", choices=STRATEGIES, help="default: from the run's config.toml")
    args = ap.parse_args()

    run_dir = Path(args.run_dir)
    cfg = expconfig.load(run_dir.parent / "config.toml")
    rows = []
    for path in sorted(run_dir.glob("requests*.csv")):
        with open(path, newline="") as f:
            rows.extend(csv.DictReader(f))
    result = reconcile(seed.sku_ids(cfg["stock"]["skus"]), cfg["stock"]["per_sku"],
                       args.strategy or configured_strategy(cfg), rows, queue_depths())
    print(json.dumps(result, indent=2))
    print(describe(result))


if __name__ == "__main__":
    main()
