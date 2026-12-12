"""E2 (Redis vs database only): tables and figures for the report, from results/.

Every number comes from the harness output of the runs below (requests.csv,
metrics.csv, summary.csv, run.json), as the report requires.

  pip install -r analysis/requirements.txt
  python analysis/e2_inventory.py                      # latest run of each experiment
  python analysis/e2_inventory.py --run e2-spread-db-lock=20261211T234417Z   # pin one

Runs used (the latest results/<name>/<UTC time>/ of each, unless pinned):
  hot sku (1 sku)     e2-pilot2-lua, e2-pilot2-db-optimistic, e2-pilot2-db-lock
  spread (100 skus)   e2-spread-lua, e2-spread-db-optimistic, e2-spread-db-lock
  sell-out spike      e2-spike-lua, e2-spike-db-optimistic, e2-spike-db-lock, e2-spike-naive

Output in results/e2-report/ (git-ignored, like all results):
  e2-throughput-latency.png  goodput and client p99 per offered load, hot and spread
  e2-cpu.png                 CPU of Inventory, Postgres, Redis and the data host per offered load
  e2-spike-sold.png          units sold per spike run against the stock of 100
  e2-steps.csv               every number behind the step-load figures (the table view)
  e2-breaking-points.csv/.md breaking point per strategy (report Section 5 definition)
  e2-spike.csv/.md           correctness of every spike run
  e2-sources.json            result directories, git commits and settings used

Definitions:
  step        the buyers due in one step of the configured step load (by due time)
  goodput     orders accepted (HTTP 202) per second, counted by when the answer
              arrived (a backlog answered later counts later)
  error share answers that are not a final business answer (202, 409 SOLD_OUT /
              LIMIT_EXCEEDED, 404): 503s and no answer
  valid step  the load generator kept up: at most 1% of the step's requests sent
              more than 100 ms late (run_experiment.py LATE_MS / LATE_SHARE).
              Steps that are not valid are drawn hollow and not connected, and
              no breaking point is taken from them.
  breaking point  highest offered rate of a valid step with client p99 < 200 ms
              and error share < 1% (report Section 5, starting definition)
"""

import argparse
import csv
import json
import math
import sys
from collections import defaultdict
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
RESULTS = ROOT / "results"
OUT = RESULTS / "e2-report"
sys.path.insert(0, str(ROOT / "harness"))

import expconfig  # noqa: E402

STRATEGIES = ("lua", "db-optimistic", "db-lock")  # plotting order = categorical slot order
SCENARIOS = {
    "hot": {"title": "One hot sku", "runs": {"lua": "e2-pilot2-lua", "db-optimistic": "e2-pilot2-db-optimistic",
                                             "db-lock": "e2-pilot2-db-lock"}},
    "spread": {"title": "Spread over 100 skus", "runs": {s: f"e2-spread-{s}" for s in STRATEGIES}},
}
SPIKES = {"lua": "e2-spike-lua", "db-optimistic": "e2-spike-db-optimistic", "db-lock": "e2-spike-db-lock",
          "naive": "e2-spike-naive"}

LATE_MS, LATE_SHARE = 100, 0.01  # as in harness/run_experiment.py
P99_LIMIT_MS, ERROR_LIMIT = 200, 0.01  # breaking point, report Section 5
SETTLE_S = 15  # skip the first 15 s of a step in Prometheus series: rate() windows are 15 s

# Reference palette (dataviz skill), validated for these slots: categorical
# slots 1-4 in fixed order; text and grid in the neutral inks.
COLORS = {"lua": "#257de0", "db-optimistic": "#f47230", "db-lock": "#00b894", "naive": "#f2a600"}
MARKERS = {"lua": "o", "db-optimistic": "s", "db-lock": "^", "naive": "D"}
LABELS = {"lua": "Redis Lua", "db-optimistic": "Postgres optimistic lock", "db-lock": "Postgres row lock",
          "naive": "naive (unsafe control)"}
COMPONENTS = {  # CPU figure: one line per component, slots 1-4
    "inventory": ("Inventory task (limit 1 vCPU)", "#257de0", "o"),
    "postgres": ("Postgres", "#f47230", "s"),
    "redis": ("Redis", "#00b894", "^"),
    "data_host": ("data host, all containers (2 vCPU)", "#f2a600", "D"),
}
TEXT, TEXT_2, GRID = "#191919", "#666666", "#e6e6e6"


# ---- reading results -----------------------------------------------------------

def result_dir(name, pins):
    base = RESULTS / name
    if name in pins:
        return base / pins[name]
    dirs = sorted(p for p in base.glob("2*") if (p / "summary.csv").exists())
    if not dirs:
        sys.exit(f"no results for {name} under {base}")
    return dirs[-1]


def read_requests(run_dir):
    rows = []
    for path in sorted(run_dir.glob("requests*.csv")):
        with open(path, newline="") as f:
            rows.extend(csv.DictReader(f))
    return rows


def percentile(values, p):
    if not values:
        return None
    values = sorted(values)
    return values[max(0, min(len(values) - 1, math.ceil(p / 100 * len(values)) - 1))]


def is_error(r):
    if r["http_status"] in ("202", "404"):
        return False
    return not (r["http_status"] == "409" and r["error_code"] in ("SOLD_OUT", "LIMIT_EXCEEDED"))


def step_table(rdir):
    """One dict per configured step of a step-load run (run-1)."""
    cfg = expconfig.load(rdir / "config.toml")
    rates, step_s = expconfig.step_rates(cfg), cfg["shape"]["step_s"]
    run_dir = rdir / "run-1"
    rows = read_requests(run_dir)
    start = min(float(r["ts"]) - float(r["wait_ms"]) / 1000 for r in rows if r["attempt"] == "1")
    by_step, accepted_at = defaultdict(list), defaultdict(int)
    for r in rows:
        if r["http_status"] == "202":
            answered = float(r["ts"]) + float(r["latency_ms"]) / 1000 - start
            accepted_at[int(answered // step_s)] += 1
        k = int((float(r["ts"]) - float(r["wait_ms"]) / 1000 - start) // step_s)
        if 0 <= k < len(rates):
            by_step[k].append(r)

    # Prometheus series, averaged over each step after the rate windows settle.
    t_start = json.loads((run_dir / "run.json").read_text())["t_start"]
    offset = start - t_start  # metrics.csv t_rel_s counts from t_start
    samples = defaultdict(lambda: defaultdict(lambda: defaultdict(float)))  # step -> key -> ts -> value
    with open(run_dir / "metrics.csv", newline="") as f:
        for m in csv.DictReader(f):
            if m["value"] in ("NaN", "+Inf", "-Inf"):
                continue
            t = float(m["t_rel_s"]) - offset
            k = int(t // step_s)
            if not (0 <= k < len(rates)) or t - k * step_s < SETTLE_S:
                continue
            v, s = float(m["value"]), m["series"]
            if m["metric"] == "orderapi_p99_s":
                samples[k]["server_p99_ms"][m["ts"]] = v * 1000
            elif m["metric"] == "service_cpu_cores" and "job=inventory" in s:
                samples[k]["inventory"][m["ts"]] += v
            elif m["metric"] == "container_cpu_cores_by_name":
                samples[k]["data_host"][m["ts"]] += v
                for comp in ("postgres", "redis"):
                    if s.endswith(f"-{comp}-1"):
                        samples[k][comp][m["ts"]] += v

    out = []
    for k, rate in enumerate(rates):
        rs = by_step.get(k, [])
        lat = [float(r["latency_ms"]) for r in rs]
        late = sum(float(r["wait_ms"]) > LATE_MS for r in rs)
        row = {
            "offered_rps": rate,
            "requests": len(rs),
            "goodput_rps": round(accepted_at.get(k, 0) / step_s, 1),
            "error_share": round(sum(map(is_error, rs)) / len(rs), 4) if rs else None,
            "client_p50_ms": percentile(lat, 50),
            "client_p99_ms": percentile(lat, 99),
            "late_share": round(late / len(rs), 4) if rs else None,
            "valid": bool(rs) and late <= LATE_SHARE * len(rs),
        }
        for key in ("server_p99_ms", "inventory", "postgres", "redis", "data_host"):
            vals = list(samples[k][key].values())
            row[key if key == "server_p99_ms" else f"cpu_{key}"] = round(sum(vals) / len(vals), 3) if vals else None
        out.append(row)
    return out


def breaking_point(steps):
    """(highest offered rate meeting the definition, highest goodput of a valid step)."""
    ok = [s["offered_rps"] for s in steps
          if s["valid"] and s["client_p99_ms"] is not None and s["client_p99_ms"] < P99_LIMIT_MS
          and s["error_share"] < ERROR_LIMIT]
    peak = max((s["goodput_rps"] for s in steps if s["valid"]), default=None)
    return (max(ok) if ok else None), peak


def spike_rows(name, rdir):
    out = []
    with open(rdir / "summary.csv", newline="") as f:
        for r in csv.DictReader(f):
            if not r["run"].isdigit():
                continue
            run_dir = rdir / f"run-{r['run']}"
            p99 = []
            with open(run_dir / "metrics.csv", newline="") as mf:
                p99 = [float(m["value"]) * 1000 for m in csv.DictReader(mf)
                       if m["metric"] == "orderapi_p99_s" and m["value"] not in ("NaN", "+Inf")
                       and float(m["t_rel_s"]) >= 0]
            n = lambda k: int(float(r[k] or 0))  # noqa: E731
            out.append({
                "strategy": name, "run": int(r["run"]), "stock": 100,
                "units_sold": n("stock_sold"), "orders_db": n("orders_db"), "oversold": n("oversold"),
                "lost_orders": n("lost_orders"), "sold_without_order": n("sold_without_order"),
                "buyers": n("buyers"), "accepted": n("accepted"), "sold_out": n("sold_out"),
                "gave_up": n("gave_up"), "gave_up_share": round(n("gave_up") / n("buyers"), 3),
                "orders_client_not_told": n("orders_db") - n("accepted_ids"),
                "requests": n("requests"), "retries": n("retries"),
                "server_p99_max_ms": round(max(p99)) if p99 else None,
                "reconciliation": json.loads((run_dir / "run.json").read_text())["reconciliation"]["status"],
            })
    return out


# ---- figures -------------------------------------------------------------------

def style(ax):
    ax.set_facecolor("white")
    ax.grid(True, which="major", color=GRID, linewidth=0.8)
    ax.set_axisbelow(True)
    for side in ("top", "right"):
        ax.spines[side].set_visible(False)
    for side in ("left", "bottom"):
        ax.spines[side].set_color(TEXT_2)
    ax.tick_params(colors=TEXT_2, labelcolor=TEXT, labelsize=8)


def log_rps_axis(ax, ticks):
    from matplotlib.ticker import FixedLocator, NullFormatter, NullLocator
    ax.set_xscale("log")
    ax.xaxis.set_major_locator(FixedLocator(ticks))
    ax.xaxis.set_minor_locator(NullLocator())
    ax.set_xticklabels([f"{t:,}" for t in ticks])
    ax.xaxis.set_minor_formatter(NullFormatter())


def plot_series(ax, steps, key, color, marker, label=None, end_label=None, floor=None, label_at=(6, 0)):
    """Valid steps: line + filled markers. Other steps: hollow markers, no line.
    floor: on a log axis, values below it are drawn on it (0 cannot be drawn)."""
    clip = (lambda v: max(v, floor)) if floor else (lambda v: v)
    xs = [s["offered_rps"] for s in steps if s["valid"] and s[key] is not None]
    ys = [clip(s[key]) for s in steps if s["valid"] and s[key] is not None]
    ax.plot(xs, ys, color=color, linewidth=2, marker=marker, markersize=6, label=label,
            markeredgecolor="white", markeredgewidth=1, zorder=3)
    bad = [(s["offered_rps"], clip(s[key])) for s in steps if not s["valid"] and s[key] is not None]
    if bad:
        ax.plot(*zip(*bad), linestyle="none", marker=marker, markersize=6, markerfacecolor="white",
                markeredgecolor=color, markeredgewidth=1.5, zorder=3)
    if end_label and xs:
        ax.annotate(end_label, (xs[-1], ys[-1]), xytext=label_at, textcoords="offset points",
                    fontsize=8, color=TEXT, va="center", ha="left" if label_at[0] >= 0 else "right")


GOODPUT_FLOOR = 0.6  # goodput axis: "0" is drawn on the bottom edge
# Direct labels on the top row only (offset from the last valid point, in points);
# the bottom row uses the same colors and markers, named by the legend.
LABEL_AT = {"lua": (0, -26), "db-optimistic": (8, 0), "db-lock": (8, 4)}


def fig_throughput_latency(tables, path):
    import matplotlib.pyplot as plt
    fig, axes = plt.subplots(2, 2, figsize=(10, 7.2), sharey="col")
    ticks = [50, 100, 200, 500, 1000, 2000, 4000]
    for row, (scen, spec) in enumerate(SCENARIOS.items()):
        ax_g, ax_p = axes[row]
        for ax in (ax_g, ax_p):
            style(ax)
            log_rps_axis(ax, ticks)
            ax.set_xlim(40, 5000)
        lo, hi = 40, 5000
        ax_g.plot([lo, hi], [lo, hi], color=TEXT_2, linewidth=1, linestyle=(0, (4, 3)), zorder=2)
        ax_g.annotate("every buyer accepted", (2600, 2600), xytext=(-4, 6), textcoords="offset points",
                      fontsize=7.5, color=TEXT_2, ha="right", rotation=33)
        ax_p.axhline(P99_LIMIT_MS, color=TEXT_2, linewidth=1, linestyle=(0, (4, 3)), zorder=2)
        ax_p.annotate("200 ms", (45, P99_LIMIT_MS), xytext=(0, 4), textcoords="offset points",
                      fontsize=7.5, color=TEXT_2)
        for strat in STRATEGIES:
            steps = tables[scen][strat]
            plot_series(ax_g, steps, "goodput_rps", COLORS[strat], MARKERS[strat],
                        label=LABELS[strat] if row == 0 else None,
                        end_label=LABELS[strat] if row == 0 else None,
                        floor=GOODPUT_FLOOR, label_at=LABEL_AT[strat])
            plot_series(ax_p, steps, "client_p99_ms", COLORS[strat], MARKERS[strat])
        ax_g.set_yscale("log")
        ax_g.set_ylim(GOODPUT_FLOOR / 1.25, 6000)
        ax_g.set_yticks([GOODPUT_FLOOR, 1, 10, 100, 1000])
        ax_g.set_yticklabels(["0", "1", "10", "100", "1,000"])
        ax_g.yaxis.set_minor_locator(plt.NullLocator())
        ax_p.set_yscale("log")
        ax_p.set_ylim(10, 5000)
        ax_p.set_yticks([10, 100, 200, 1000, 2000])
        ax_p.set_yticklabels(["10", "100", "200", "1,000", "2,000"])
        ax_p.yaxis.set_minor_locator(plt.NullLocator())
        ax_g.set_ylabel(f"{spec['title']}\n\norders accepted per second", color=TEXT, fontsize=9)
        ax_p.set_ylabel("client p99 latency (ms)", color=TEXT, fontsize=9)
        if row == 1:
            for ax in (ax_g, ax_p):
                ax.set_xlabel("offered load (new buyers per second)", color=TEXT, fontsize=9)
    axes[0][0].set_title("Goodput", loc="left", color=TEXT, fontsize=10, fontweight="bold")
    axes[0][1].set_title("Latency", loc="left", color=TEXT, fontsize=10, fontweight="bold")
    handles, labels = axes[0][0].get_legend_handles_labels()
    fig.legend(handles, labels, loc="upper center", ncol=3, frameon=False, fontsize=9, labelcolor=TEXT)
    fig.text(0.01, 0.005, "Hollow markers: the load generator fell behind in that step (over 1% of requests sent "
             "more than 100 ms late); not connected. Goodput 0 is drawn on the bottom edge.\n"
             "Step loads of 30 s per step, no retries, rate limiter off, 1 vCPU per task.", fontsize=7, color=TEXT_2)
    fig.tight_layout(rect=(0, 0.035, 1, 0.965))
    fig.savefig(path, dpi=200, facecolor="white")
    plt.close(fig)


def fig_cpu(tables, path):
    import matplotlib.pyplot as plt
    fig, axes = plt.subplots(2, 3, figsize=(11, 6.4), sharey=True)
    ticks = [50, 100, 200, 500, 1000, 2000, 4000]
    for row, (scen, spec) in enumerate(SCENARIOS.items()):
        for col, strat in enumerate(STRATEGIES):
            ax = axes[row][col]
            style(ax)
            log_rps_axis(ax, ticks)
            ax.set_xlim(40, 5000)
            for limit in (1, 2):
                ax.axhline(limit, color=TEXT_2, linewidth=1, linestyle=(0, (4, 3)), zorder=2)
            steps = tables[scen][strat]
            for comp, (label, color, marker) in COMPONENTS.items():
                plot_series(ax, steps, f"cpu_{comp}", color, marker, label=label if (row, col) == (0, 0) else None)
            ax.set_ylim(0, 2.2)
            ax.set_title(f"{LABELS[strat]}, {spec['title'].lower()}", loc="left", color=TEXT, fontsize=9)
            if col == 0:
                ax.set_ylabel("CPU cores", color=TEXT, fontsize=9)
            if row == 1:
                ax.set_xlabel("offered load (new buyers per second)", color=TEXT, fontsize=9)
    handles, labels = axes[0][0].get_legend_handles_labels()
    fig.legend(handles, labels, loc="upper center", ncol=4, frameon=False, fontsize=9, labelcolor=TEXT)
    fig.text(0.01, 0.005, "Dashed lines: 1 core (an Inventory task) and 2 cores (the data host: Redis, RabbitMQ, "
             "Postgres and monitoring together).\nHollow markers: the load generator fell behind in that step.",
             fontsize=7, color=TEXT_2)
    fig.tight_layout(rect=(0, 0.04, 1, 0.94))
    fig.savefig(path, dpi=200, facecolor="white")
    plt.close(fig)


def fig_spike(spike, path):
    import matplotlib.pyplot as plt
    fig, ax = plt.subplots(figsize=(7, 3.6))
    style(ax)
    names = list(SPIKES)
    ax.axhline(100, color=TEXT_2, linewidth=1, linestyle=(0, (4, 3)), zorder=2)
    ax.annotate("stock: 100 units", (len(names) - 0.55, 100), xytext=(0, 4), textcoords="offset points",
                fontsize=7.5, color=TEXT_2, ha="right")
    for i, name in enumerate(names):
        runs = [r for r in spike if r["strategy"] == name]
        offsets = [-0.12, 0, 0.12][:len(runs)]
        ax.plot([i + o for o in offsets], [r["units_sold"] for r in runs], linestyle="none",
                marker=MARKERS[name], markersize=8, color=COLORS[name], markeredgecolor="white", zorder=3)
        for o, r in zip(offsets, runs):
            if r["units_sold"] != 100:
                ax.annotate(str(r["units_sold"]), (i + o, r["units_sold"]), xytext=(0, 7 if r["units_sold"] > 100 else -12),
                            textcoords="offset points", fontsize=7.5, color=TEXT, ha="center")
    ax.set_xticks(range(len(names)))
    ax.set_xticklabels([LABELS[n] for n in names], fontsize=8)
    ax.set_xlim(-0.5, len(names) - 0.5)
    ax.set_ylim(0, 170)
    ax.set_ylabel("units sold", color=TEXT, fontsize=9)
    ax.set_title("Sell-out spike: 10,000 buyers at t = 0 for 100 units (3 runs each)", loc="left",
                 color=TEXT, fontsize=10, fontweight="bold")
    fig.tight_layout()
    fig.savefig(path, dpi=200, facecolor="white")
    plt.close(fig)


# ---- tables ----------------------------------------------------------------------

def write_csv(path, rows):
    with open(path, "w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=list(rows[0]))
        w.writeheader()
        w.writerows(rows)


def write_md(path, rows, cols):
    lines = ["| " + " | ".join(cols) + " |", "|" + "---|" * len(cols)]
    lines += ["| " + " | ".join("" if r[c] is None else str(r[c]) for c in cols) + " |" for r in rows]
    path.write_text("\n".join(lines) + "\n")


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--run", action="append", default=[], metavar="NAME=UTC_TIME",
                    help="use results/NAME/UTC_TIME instead of the latest run of NAME")
    args = ap.parse_args()
    pins = dict(p.split("=", 1) for p in args.run)
    OUT.mkdir(parents=True, exist_ok=True)

    sources, tables, all_steps, bp_rows = {}, defaultdict(dict), [], []
    for scen, spec in SCENARIOS.items():
        for strat, name in spec["runs"].items():
            rdir = result_dir(name, pins)
            sources[name] = rdir
            steps = step_table(rdir)
            tables[scen][strat] = steps
            all_steps += [{"scenario": scen, "strategy": strat, **s} for s in steps]
            bp, peak = breaking_point(steps)
            first = steps[0]["offered_rps"]
            bp_rows.append({"scenario": scen, "strategy": strat,
                            "breaking_point_rps": bp if bp is not None else f"< {first}",
                            "peak_goodput_rps": peak, "run": f"{name}/{rdir.name}"})
    spike = []
    for strat, name in SPIKES.items():
        rdir = result_dir(name, pins)
        sources[name] = rdir
        spike += spike_rows(strat, rdir)

    write_csv(OUT / "e2-steps.csv", all_steps)
    write_csv(OUT / "e2-breaking-points.csv", bp_rows)
    write_md(OUT / "e2-breaking-points.md", bp_rows, list(bp_rows[0]))
    write_csv(OUT / "e2-spike.csv", spike)
    write_md(OUT / "e2-spike.md", spike, ["strategy", "run", "units_sold", "oversold", "lost_orders",
                                          "sold_without_order", "accepted", "sold_out", "gave_up_share",
                                          "orders_client_not_told", "requests", "server_p99_max_ms"])
    meta = {}
    for name, rdir in sources.items():
        m = json.loads((rdir / "meta.json").read_text())
        meta[name] = {"dir": str(rdir.relative_to(ROOT)).replace("\\", "/"), "git_commit": m.get("git_commit"),
                      "git_dirty": m.get("git_dirty"),
                      "inventory": {k: v for k, v in m.get("ecs", {}).get("inventory", {}).get("env", {}).items()
                                    if "URL" not in k and "DSN" not in k},
                      "task_cpu": m.get("ecs", {}).get("inventory", {}).get("cpu")}
    (OUT / "e2-sources.json").write_text(json.dumps(meta, indent=2) + "\n")

    fig_throughput_latency(tables, OUT / "e2-throughput-latency.png")
    fig_cpu(tables, OUT / "e2-cpu.png")
    fig_spike(spike, OUT / "e2-spike-sold.png")

    print(f"wrote {OUT.relative_to(ROOT)}/")
    print((OUT / "e2-breaking-points.md").read_text())


if __name__ == "__main__":
    main()
