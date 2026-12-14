"""E5 (horizontal scaling; report E5): tables and figure for the report, from results/.

Every number comes from what the harness wrote for the runs below (requests*.csv,
metrics.csv, meta.json, config.toml). Nothing is measured here.

  pip install -r analysis/requirements.txt
  python analysis/e5_scaling.py                                  # latest run of each config
  python analysis/e5_scaling.py --run e5-scale-n2=20261212T203000Z  # pin one

Runs used (the latest results/<name>/<UTC time>/ of each, unless pinned):
  e5-scale-n1, -n2, -n4         Order API, Inventory and Worker all at N replicas
  e5-scale-orderapi-n4           Order API at 4, Inventory and Worker at 1
Step load with no rate limit and no client retries: 400 buyers/s, +400 every
20 s, 9 steps. Every Fargate task has 0.5 vCPU; Redis, RabbitMQ and Postgres
share one t3.large data host (2 vCPU). 3 runs each.
A config without results is left out, and a line says so.

Output in results/e5-report/ (git-ignored, like all results):
  e5-steps.csv           one row per config and step: median over its runs
  e5-scaling.csv/.md     one row per config: the report table
  e5-scaling.png         the figure of the report
  e5-sources.json        result directories and git commits used

Definitions (per step, then the median over runs):
  step            20 s of the client's send time from its first request
  accepted/s      HTTP 202 per second in the step
  error share     answers other than 202 (no stock limit, no rate limit here)
  served step     accepted/s at least 99.5% of the offered rate: every buyer the
                  step called for was sent and got a 202. Past about 3,000 open
                  requests the load generator stops sending (max_in_flight), so
                  a step it could not send in full does not count as served
  breaking point  highest served step with client p99 < 200 ms (the p99 limit
                  of e2_inventory.py)
  error-free step highest served step
  CPU             per replica of each service, as a share of its 0.5 vCPU, and
                  the data host's containers together, as a share of 2 vCPU;
                  averaged over the step after the first 15 s (rate() windows
                  are 15 s). "Busiest" is the largest share at the error-free step.
"""

import argparse
import json
import sys
from collections import defaultdict

from common import (BLUE, COMMA, GRAY, GREEN, GRID, ORANGE, RESULTS, ROOT, TICK, median, new_figure, percentile,
                    read_metrics, read_requests, result_dir, rounded, run_dirs, save, sources_json, write_csv,
                    write_md)

sys.path.insert(0, str(ROOT / "harness"))
import expconfig  # noqa: E402

OUT = RESULTS / "e5-report"
CONFIGS = {  # name: (label, line colour, line style)
    "e5-scale-n1": ("1/1/1", "All × 1", GRAY, "-"),
    "e5-scale-n2": ("2/2/2", "All × 2", GREEN, "-"),
    "e5-scale-n4": ("4/4/4", "All × 4", BLUE, "-"),
    "e5-scale-orderapi-n4": ("4/1/1", "Order API × 4 only", ORANGE, "--"),
}
SERVED, SENT = 0.995, 0.95  # served step; steps drawn in the figure (sent / offered)
P99_LIMIT_MS = 200
SETTLE_S = 15
TASK_VCPU, DATA_HOST_VCPU = 0.5, 2.0
RESOURCES = {"order-api": "Order API CPU", "inventory": "Inventory CPU", "worker": "Worker CPU",
             "data_host": "Data host"}


def run_steps(run_dir, rates, step_s, t_start):
    rows = read_requests(run_dir)
    t0 = min(float(r["ts"]) for r in rows)
    by_step = defaultdict(list)
    for r in rows:
        k = int((float(r["ts"]) - t0) // step_s)
        if 0 <= k < len(rates):
            by_step[k].append(r)

    # Prometheus: per step, per scrape time, CPU summed by service (and replica count).
    offset = t0 - t_start  # metrics.csv t_rel_s counts from t_start
    cpu = defaultdict(lambda: defaultdict(lambda: defaultdict(float)))   # step -> key -> ts -> cores
    tasks = defaultdict(lambda: defaultdict(lambda: defaultdict(int)))   # step -> job -> ts -> replicas
    for m in read_metrics(run_dir):
        t = float(m["t_rel_s"]) - offset
        k = int(t // step_s)
        if not (0 <= k < len(rates)) or t - k * step_s < SETTLE_S:
            continue
        if m["metric"] == "service_cpu_cores":
            job = dict(kv.split("=", 1) for kv in m["series"].split(";"))["job"]
            cpu[k][job][m["ts"]] += float(m["value"])
            tasks[k][job][m["ts"]] += 1
        elif m["metric"] == "container_cpu_cores_by_name":
            cpu[k]["data_host"][m["ts"]] += float(m["value"])

    out = []
    for k, rate in enumerate(rates):
        rs = by_step.get(k, [])
        lat = [float(r["latency_ms"]) for r in rs]
        accepted = sum(r["http_status"] == "202" for r in rs)
        row = {
            "offered_rps": rate,
            "sent_per_s": len(rs) / step_s,
            "accepted_per_s": accepted / step_s,
            "error_share": (len(rs) - accepted) / len(rs) if rs else None,
            "client_p50_ms": percentile(lat, 50),
            "client_p99_ms": percentile(lat, 99),
        }
        for key in RESOURCES:
            per_ts = cpu[k][key]
            if not per_ts:
                row[f"cpu_{key}"] = None
                continue
            if key == "data_host":
                row[f"cpu_{key}"] = sum(per_ts.values()) / len(per_ts) / DATA_HOST_VCPU
            else:  # mean per replica
                row[f"cpu_{key}"] = sum(v / tasks[k][key][ts] for ts, v in per_ts.items()) / len(per_ts) / TASK_VCPU
        out.append(row)
    return out


def config_steps(rdir):
    cfg = expconfig.load(rdir / "config.toml")
    rates, step_s = expconfig.step_rates(cfg), cfg["shape"]["step_s"]
    per_run = []
    for d in run_dirs(rdir):
        t_start = json.loads((d / "run.json").read_text())["t_start"]
        per_run.append(run_steps(d, rates, step_s, t_start))
    steps = []
    for k, rate in enumerate(rates):
        rows = [r[k] for r in per_run]
        steps.append({key: (rate if key == "offered_rps" else median(r[key] for r in rows)) for key in rows[0]})
    return steps


def summary_row(name, steps):
    clean = [s for s in steps if s["accepted_per_s"] >= SERVED * s["offered_rps"]]
    bp = max((s["offered_rps"] for s in clean if s["client_p99_ms"] < P99_LIMIT_MS), default=None)
    top = max(clean, key=lambda s: s["offered_rps"], default=None)
    busiest = None
    if top:
        shares = {k: top[f"cpu_{k}"] for k in RESOURCES if top[f"cpu_{k}"] is not None}
        key = max(shares, key=shares.get)
        busiest = f"{RESOURCES[key]} ({shares[key]:.0%})"
    return {
        "config": name,
        "replicas": CONFIGS[name][0],
        "breaking_point_rps": bp,
        "error_free_rps": top and top["offered_rps"],
        "error_free_p50_ms": top and rounded(top["client_p50_ms"], 0),
        "error_free_p99_ms": top and rounded(top["client_p99_ms"], 0),
        "busiest_at_error_free": busiest,
        "data_host_vcpu_at_error_free": top and rounded(top["cpu_data_host"] * DATA_HOST_VCPU, 2),
        "peak_accepted_per_s": rounded(max(s["accepted_per_s"] for s in steps), 0),
    }


def figure(tables, path):
    fig, ax = new_figure()
    handles = []
    xmax = 0
    for name, steps in tables.items():
        _, label, color, style = CONFIGS[name]
        pts = [(s["offered_rps"], s["accepted_per_s"]) for s in steps if s["sent_per_s"] >= SENT * s["offered_rps"]]
        xmax = max([xmax] + [x for x, _ in pts])
        (h,) = ax.plot(*zip(*pts), color=color, linestyle=style, linewidth=2.4, marker="o", markersize=4.5)
        handles.append(h)
    for s in ("top", "right", "left"):
        ax.spines[s].set_visible(False)
    ax.spines["bottom"].set_color(GRID)
    ax.grid(axis="y", color=GRID, linewidth=1)
    ax.set_axisbelow(True)
    ax.tick_params(colors=TICK, length=0, labelsize=11)
    ax.set_xticks(range(400, xmax + 1, 400))
    ax.xaxis.set_major_formatter(COMMA)
    ax.yaxis.set_major_formatter(COMMA)
    ax.set_ylim(0, xmax * 1.05)
    ax.set_xlabel("Offered load (new buyers/s); steps the load generator could not send are left out",
                  color=TICK, fontsize=10)
    ax.set_ylabel("Orders accepted/s", color=TICK, fontsize=10)
    save(fig, handles, [CONFIGS[n][1] for n in tables], path)


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--run", action="append", default=[], metavar="NAME=UTC_TIME",
                    help="use results/NAME/UTC_TIME instead of the latest run of NAME")
    args = ap.parse_args()
    pins = dict(p.split("=", 1) for p in args.run)
    OUT.mkdir(parents=True, exist_ok=True)

    sources, tables, all_steps, summary = {}, {}, [], []
    for name in CONFIGS:
        rdir = result_dir(name, pins)
        if rdir is None:
            continue
        sources[name] = rdir
        steps = config_steps(rdir)
        tables[name] = steps
        all_steps += [{"config": name, **{k: rounded(v, 3) if isinstance(v, float) else v for k, v in s.items()}}
                      for s in steps]
        summary.append(summary_row(name, steps))
    if not summary:
        raise SystemExit("no E5 results under results/")

    write_csv(OUT / "e5-steps.csv", all_steps)
    write_csv(OUT / "e5-scaling.csv", summary)
    write_md(OUT / "e5-scaling.md", summary)
    sources_json(sources, OUT / "e5-sources.json")
    figure(tables, OUT / "e5-scaling.png")
    print(f"wrote {OUT.relative_to(ROOT)}/")
    print((OUT / "e5-scaling.md").read_text())


if __name__ == "__main__":
    main()
