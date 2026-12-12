"""Export Prometheus metrics for one run window to CSV (step 4 of the run protocol).

Every chart in the report should come from this file or from reconciliation,
so the queries live here, in one place. An experiment adds its own queries in
its config under [metrics.extra] (name = "PromQL").

Output is long format, one row per (query, series, timestamp):
  metric, series, ts, t_rel_s, value
  series = the series' labels as "k=v;k=v" ("" when the query sums to one series)

Usage (run_experiment.py calls export() directly):
  python harness/export_metrics.py --start 1795000000 --end 1795000300 --out metrics.csv
"""

import argparse
import csv
import json
import os
import time
import urllib.parse
import urllib.request

PROMETHEUS_URL = os.getenv("PROMETHEUS_URL", "http://localhost:9090")

# Order API / Inventory request rate and latency use the shared RED metrics of
# internal/platform. "[15s]" = three 5 s scrapes, the shortest window rate() can use reliably.
_ORDERS = 'service="order-api",method="POST",endpoint="/orders"'
_RESERVE = 'service="inventory",method="POST",endpoint="/reservations"'

DEFAULT_QUERIES = {
    # Order API, what the client sees
    "orderapi_req_per_s_by_status": f"sum by (status) (rate(http_requests_total{{{_ORDERS}}}[15s]))",
    "orderapi_p50_s": f"histogram_quantile(0.50, sum by (le) (rate(http_request_duration_seconds_bucket{{{_ORDERS}}}[15s])))",
    "orderapi_p99_s": f"histogram_quantile(0.99, sum by (le) (rate(http_request_duration_seconds_bucket{{{_ORDERS}}}[15s])))",
    "orderapi_outcomes_per_s": "sum by (outcome) (rate(orders_total[15s]))",
    "orderapi_in_flight": 'sum(http_requests_in_flight{service="order-api"})',
    # Inventory
    "inventory_req_per_s_by_status": f"sum by (status) (rate(http_requests_total{{{_RESERVE}}}[15s]))",
    "inventory_p99_s": f"histogram_quantile(0.99, sum by (le) (rate(http_request_duration_seconds_bucket{{{_RESERVE}}}[15s])))",
    # CPU cores each replica of a Go service uses (Go's process collector)
    "service_cpu_cores": 'sum by (job, instance) (rate(process_cpu_seconds_total{job=~"order-api|inventory|worker"}[15s]))',
    # RabbitMQ: main / retry / DLQ
    "queue_messages": 'sum by (queue) (rabbitmq_queue_messages{queue=~"order.reserved.*"})',
    "queue_unacked": 'sum by (queue) (rabbitmq_queue_messages_unacked{queue=~"order.reserved.*"})',
    "queue_published_per_s": 'sum by (queue) (rate(rabbitmq_queue_messages_published_total{queue=~"order.reserved.*"}[15s]))',
    # Worker
    "worker_messages_per_s_by_result": "sum by (result) (rate(worker_messages_total[15s]))",
    # Redis
    "redis_commands_per_s": "sum(rate(redis_commands_processed_total[15s]))",
    "redis_cpu_cores": "sum(rate(redis_cpu_sys_seconds_total[15s])) + sum(rate(redis_cpu_user_seconds_total[15s]))",
    "redis_clients": "sum(redis_connected_clients)",
    "stock_left_redis": 'redis_key_value{key=~"stock:.*"}',
    # Postgres
    "pg_commits_per_s": 'sum(rate(pg_stat_database_xact_commit{datname="orders"}[15s]))',
    "pg_connections": 'sum(pg_stat_database_numbackends{datname="orders"})',
    "pg_locks_by_mode": 'sum by (mode) (pg_locks_count{datname="orders"})',
    # Scrape health: 0 = Prometheus could not reach the target (e.g. during a fault)
    "up": "up",
}


def query_range(promql, start, end, step):
    params = urllib.parse.urlencode({"query": promql, "start": start, "end": end, "step": step})
    with urllib.request.urlopen(f"{PROMETHEUS_URL}/api/v1/query_range?{params}", timeout=30) as resp:
        body = json.load(resp)
    if body.get("status") != "success":
        raise RuntimeError(f"prometheus: {body.get('error', body)}")
    return body["data"]["result"]


def export(start, end, out_path, extra=None, step=5, t0=None):
    """Write every query for [start, end] to out_path. Returns {metric: number of series}."""
    t0 = start if t0 is None else t0
    queries = {**DEFAULT_QUERIES, **(extra or {})}
    counts = {}
    with open(out_path, "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["metric", "series", "ts", "t_rel_s", "value"])
        for name, promql in queries.items():
            try:
                result = query_range(promql, start, end, step)
            except Exception as e:  # one bad query must not lose the others
                print(f"[metrics] {name}: query failed: {e}")
                counts[name] = -1
                continue
            counts[name] = len(result)
            for series in result:
                labels = {k: v for k, v in series["metric"].items() if k != "__name__"}
                tag = ";".join(f"{k}={v}" for k, v in sorted(labels.items()))
                for ts, value in series["values"]:
                    w.writerow([name, tag, ts, f"{float(ts) - t0:.0f}", value])
    return counts


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--start", type=float, required=True, help="Unix seconds")
    ap.add_argument("--end", type=float, default=None, help="Unix seconds (default: now)")
    ap.add_argument("--step", type=float, default=5)
    ap.add_argument("--out", required=True)
    args = ap.parse_args()
    counts = export(args.start, args.end or time.time(), args.out, step=args.step)
    empty = [k for k, n in counts.items() if n == 0]
    print(f"wrote {args.out}: {len(counts)} queries" + (f"; no data for {', '.join(empty)}" if empty else ""))


if __name__ == "__main__":
    main()
