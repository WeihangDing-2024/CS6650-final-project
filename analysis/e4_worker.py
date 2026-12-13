"""E4 (Worker and Postgres: failures, backlog, recovery): tables and figures for the report, from results/.

Every number comes from what the harness wrote for the runs below (run.json,
requests.csv, metrics.csv, config.toml) and from the result.json files of
harness/redis_loss.py. Nothing is measured here.

  pip install -r analysis/requirements.txt
  python analysis/e4_worker.py                                        # latest run of each experiment
  python analysis/e4_worker.py --run e4-step-conc10=20261211T194758Z  # pin one

Runs used (the latest results/<name>/<UTC time>/ of each, unless pinned):
  failures  e4-postgres-stop, e4-worker-kill, e4-worker-stop, e4-2workers-kill-one,
            e4-postgres-stop-db-lock
  backlog   step load: e4-step-conc10, e4-step-conc40, e4-step-2workers, e4-step-4workers
            burst:     e4-spike-lua, e4-spike-db-lock
  recovery  e4-redis-loss (harness/redis_loss.py)
An experiment without results is left out, and a line says so.

Output in results/e4-report/ (git-ignored, like all results):
  e4-fault-<experiment>.png  one run of a failure experiment on one time axis: client
                             latency, orders accepted and written per second, the main queue
  e4-ramp-one-worker.png     e4-step-conc10 next to e4-step-conc40
  e4-ramp-more-workers.png   e4-step-2workers next to e4-step-4workers
  e4-overview.png            the figure of the report: e4-postgres-stop next to e4-step-conc10
  e4-runs.csv                every run of every experiment (the table view)
  e4-failures.md, e4-backlog.md, e4-bursts.md
                             one row per experiment: lowest to highest over its runs
  e4-redis-loss.csv/.md      every run of the Redis-loss experiment
  e4-sources.json            result directories and git commits used

Definitions:
  lost order      accepted by a client (HTTP 202) and not in Postgres at the end
                  of the run (harness/reconcile.py)
  stock without   units of stock taken with no order in Postgres at the end of
  an order        the run; anything but 0 makes the reconciliation a mismatch
  gave up         a buyer whose attempts ran out without a final answer
  write delay     per row of the orders table: the Worker's insert (created_at)
                  minus the stock deduction (reserved_at); how long an accepted
                  order waited in the queue and the Worker
  queue peak      highest reading of the main queue (Prometheus, every 5 s)
  back to empty   seconds from the restart of the stopped service to the first
                  reading of 0 in the main queue after its peak; "no backlog"
                  when the queue never passed 1,000 messages
  backlog from    step load: the offered rate of the first step in which the
                  main queue passes 1,000 messages; "none" if it never does
  drain           seconds from the end of the load until the main and retry
                  queues are empty
"""

import argparse
import csv
import json
import math
import sys
import tomllib
from collections import Counter, defaultdict
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402
from matplotlib.ticker import FuncFormatter, MaxNLocator  # noqa: E402

ROOT = Path(__file__).resolve().parent.parent
RESULTS = ROOT / "results"
OUT = RESULTS / "e4-report"

FAILURES = {
    "e4-postgres-stop": "Postgres stopped for 60 s",
    "e4-worker-kill": "the only Worker killed for 60 s",
    "e4-worker-stop": "the only Worker stopped for 60 s",
    "e4-2workers-kill-one": "one of two Workers killed for 60 s",
    "e4-postgres-stop-db-lock": "Postgres stopped for 60 s, stock in Postgres (db-lock)",
}
RAMPS = {  # experiment: (Workers, concurrent writes each)
    "e4-step-conc10": (1, 10),
    "e4-step-conc40": (1, 40),
    "e4-step-2workers": (2, 10),
    "e4-step-4workers": (4, 10),
}
BURSTS = {"e4-spike-lua": "stock in Redis (lua)", "e4-spike-db-lock": "stock in Postgres (db-lock)"}
REDIS_LOSS = "e4-redis-loss"
FAULT_FIGURES = ("e4-postgres-stop", "e4-worker-kill", "e4-2workers-kill-one")
RAMP_FIGURES = {
    "e4-ramp-one-worker.png": ("One Worker", {"e4-step-conc10": "10 concurrent writes",
                                              "e4-step-conc40": "40 concurrent writes"}),
    "e4-ramp-more-workers.png": ("Two and four Workers, 10 concurrent writes each",
                                 {"e4-step-2workers": "2 Workers", "e4-step-4workers": "4 Workers"}),
}
OVERVIEW = ("e4-postgres-stop", "e4-step-conc10")  # e4-overview.png: a failure next to a backlog
BACKLOG = 1000  # messages in the main queue that count as a backlog

BIN = 5  # seconds per bucket for client numbers (= the Prometheus scrape interval)
# One colour per thing, the same in every panel: what the clients saw, what the
# Worker did, the queue between them (reference palette of the dataviz skill).
CLIENT, WORKER, QUEUE = "#257de0", "#f47230", "#00b894"
INK, INK2, GRID, AXIS, WASH = "#191919", "#666666", "#e7e7e7", "#c2c2c2", "#efefef"
PAST = {"stop": "stopped", "kill": "killed"}
NOTE = ("Queue depth and the Worker's rate are read from Prometheus every 5 s.\n"
        "The rate covers the last 15 s, so it trails by a few seconds; where the line stops, Prometheus had no reading.\n"
        "Client numbers are per 5 s bucket.")


# ---- reading results -----------------------------------------------------------

def result_dir(name, pins, marker="summary.csv"):
    """results/<name>/<UTC time> to use, or None when the experiment has no results."""
    base = RESULTS / name
    if name in pins:
        return base / pins[name]
    dirs = sorted(p for p in base.glob("2*") if any(p.glob(marker)))
    if not dirs:
        print(f"no results for {name} under {base.relative_to(ROOT)}: left out")
        return None
    return dirs[-1]


def percentile(values, p):
    values = sorted(values)
    return values[max(0, min(len(values) - 1, math.ceil(p / 100 * len(values)) - 1))]


def read_series(run_dir):
    """metrics.csv from the start of the load on: {(metric, series): [(t_rel_s, value)]}."""
    series = defaultdict(list)
    with open(run_dir / "metrics.csv", newline="") as f:
        for r in csv.DictReader(f):
            if float(r["t_rel_s"]) >= 0:
                series[(r["metric"], r["series"])].append((float(r["t_rel_s"]), float(r["value"])))
    return series


def back_to_empty(main, events):
    """Seconds from the service's restart to the main queue's first 0 after its peak."""
    back = next((e["t_rel_s"] for e in events if e["what"].startswith("start")), None)
    if back is None or not main:
        return None
    peak_t, peak = max(main, key=lambda p: p[1])
    if peak <= BACKLOG:
        return "no backlog"
    zero = next((t for t, v in main if t > max(back, peak_t) and v == 0), None)
    return None if zero is None else round(zero - back)


def backlog_from(main, shape):
    """Offered rate of the first step in which the main queue passes BACKLOG."""
    if shape.get("kind") != "step":
        return None
    over = [t for t, v in main if v > BACKLOG]
    if not over:
        return "none"
    step = min(int(min(over) // shape["step_s"]), shape["steps"] - 1)
    return shape["rps_start"] + step * shape["rps_step"]


def run_rows(name, rdir):
    """One row per run of an experiment the harness ran."""
    cfg = tomllib.loads((rdir / "config.toml").read_text())
    rows = []
    for path in sorted(rdir.glob("run-*/run.json")):
        info = json.loads(path.read_text())
        n = info["numbers"]
        rc = info["reconciliation"] if isinstance(info.get("reconciliation"), dict) else {}
        main = read_series(path.parent)[("queue_messages", "queue=order.reserved")]
        rows.append({
            "experiment": name, "run": n["run"], "buyers": n["buyers"], "accepted": n["accepted"],
            "gave_up": n["gave_up"], "gave_up_share": round(n["gave_up"] / n["buyers"], 3) if n["buyers"] else None,
            "requests": n["requests"], "retries": n["retries"], "late_attempts": n["late_attempts"],
            "client_p99_ms": n["client_p99_ms"],
            "reconciliation": rc.get("status"), "orders_db": rc.get("orders_db"), "lost_orders": rc.get("lost_orders"),
            "oversold": rc.get("oversold"), "sold_without_order": rc.get("sold_without_order"),
            "peak_main_queue": n["peak_main_queue"], "dlq_end": n["dlq_end"], "drain_s": n["drain_s"],
            "back_to_empty_s": back_to_empty(main, info.get("fault_events") or []),
            "backlog_from_rps": backlog_from(main, cfg.get("shape", {})),
            "write_delay_p50_s": rc.get("write_delay_p50_s"), "write_delay_p99_s": rc.get("write_delay_p99_s"),
            "write_delay_max_s": rc.get("write_delay_max_s"),
        })
    return rows


def answers(tally):
    return "; ".join(f"{n} x {answer}" for answer, n in tally.items())


def redis_loss_rows(rdir):
    """One row per run of harness/redis_loss.py."""
    rows = []
    for path in sorted(rdir.glob("*-run*/result.json")):
        j = json.loads(path.read_text())
        c, f = j["rebuilt_vs_snapshot"], j["final"]
        again = Counter(j["phase2_bought_before_and_written_before_loss"]) + Counter(j["phase2_bought_before_and_queued_at_loss"])
        rows.append({
            "rebuild": j["order"], "run": path.parent.name.rsplit("-run", 1)[1],
            "queued_at_loss": j["queued_at_loss"],
            "redis_keys_before_loss": j["redis_keys_before_loss"], "redis_keys_after_loss": j["redis_keys_after_loss"],
            "answers_without_rebuild": answers(j["no_rebuild_answers"]),
            "refused_while_queued": j["rebuild_without_force_while_queued"]["exit_code"] != 0,
            "rebuilt_from_rows": j["rebuild"]["orders"], "rebuild_s": j["rebuild"]["seconds"],
            "stock_before_loss": c["stock_before"], "stock_rebuilt": c["stock_after"],
            "buyers_before_loss": c["buyers_before"], "buyers_rebuilt": c["buyers_after"],
            "order_records_before_loss": c["order_records_before"], "order_records_rebuilt": c["order_records_after"],
            "new_buyers_accepted": j["phase2_new_buyers"].get("202", 0),
            "returning_buyers_accepted": again.get("202", 0),
            "same_key_got_same_order": j["phase2_same_key_got_same_order_id"],
            "stock": f["stock_at_start"], "accepted_total": f["accepted_by_clients"],
            "orders_in_postgres": f["orders_in_postgres"],
            "oversold_accepted": f["oversold_accepted"], "oversold_in_postgres": f["oversold_orders_in_postgres"],
            "dlq": f["queues"]["order.reserved.dlq"],
            "accepted_without_redis_record": f["accepted_without_order_record_in_redis"],
        })
    return rows


# ---- tables ----------------------------------------------------------------------

def span(rows, key):
    """Lowest to highest of one column over an experiment's runs, for the .md tables."""
    values = [r[key] for r in rows if r[key] is not None]
    if not values:
        return None
    if any(isinstance(v, str) for v in values):
        return " / ".join(str(v) for v in dict.fromkeys(values))
    if all(isinstance(v, int) for v in values):
        show = lambda v: f"{v:,}"  # noqa: E731
    else:  # three significant digits; whole numbers from 100 up
        show = lambda v: f"{v:,.0f}" if abs(v) >= 100 else f"{v:.3g}"  # noqa: E731
    lo, hi = show(min(values)), show(max(values))
    return lo if lo == hi else f"{lo} to {hi}"


def write_csv(path, rows):
    with open(path, "w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=list(rows[0]))
        w.writeheader()
        w.writerows(rows)


def write_md(path, rows, cols):
    lines = ["| " + " | ".join(cols) + " |", "|" + "---|" * len(cols)]
    lines += ["| " + " | ".join("" if r[c] is None else str(r[c]) for c in cols) + " |" for r in rows]
    path.write_text("\n".join(lines) + "\n")


def summary_row(name, what, rows, columns):
    """columns: {table column: run_rows key}."""
    return {"experiment": name, "what": what, "runs": len(rows), **{col: span(rows, key) for col, key in columns.items()}}


# ---- figures -------------------------------------------------------------------

def load_run(exp_dir, run):
    d = exp_dir / f"run-{run}"
    info = json.loads((d / "run.json").read_text())
    t0 = info["t_start"]
    latency, accepted = defaultdict(list), Counter()
    for path in sorted(d.glob("requests*.csv")):
        with open(path, newline="") as f:
            for r in csv.DictReader(f):
                b = int((float(r["ts"]) - t0) // BIN) * BIN
                latency[b].append(float(r["latency_ms"]))
                if r["final"] == "1" and r["buyer_outcome"] == "accepted":
                    accepted[b] += 1
    series = read_series(d)
    end = max((t for pts in series.values() for t, _ in pts), default=max(latency, default=0))
    bins = range(0, int(end) + BIN, BIN)
    rc = info.get("reconciliation")
    return {
        "cfg": tomllib.loads((exp_dir / "config.toml").read_text()),
        "info": info,
        "recon": rc if isinstance(rc, dict) else {},
        "p99": [(b + BIN / 2, percentile(latency[b], 99)) for b in bins if latency.get(b)],
        "accepted": [(b + BIN / 2, accepted[b] / BIN) for b in bins],
        "written": series[("worker_messages_per_s_by_result", "result=inserted")],
        "main": series[("queue_messages", "queue=order.reserved")],
        "retry": series[("queue_messages", "queue=order.reserved.retry")],
    }


def load_shape(cfg):
    """The load in words, for the title."""
    s, w = cfg.get("shape", {}), cfg.get("workload", {})
    kind = s.get("kind", "spike")
    if kind == "soak":
        return f"{s.get('rps', 100)} buyers per second"
    if kind == "step":
        lo, step, n = s.get("rps_start", 100), s.get("rps_step", 100), s.get("steps", 5)
        return f"{lo:,} to {lo + step * (n - 1):,} buyers per second in {n} steps of {s.get('step_s', 60)} s"
    return f"a spike of {w.get('buyers', 1000):,} buyers"


def facts(r):
    n, rc = r["info"]["numbers"], r["recon"]
    out = [f"{n['buyers']:,} buyers", f"{n['accepted']:,} accepted", f"{n['gave_up']:,} gave up"]
    if rc.get("orders_db") is not None:
        out.append(f"{rc['orders_db']:,} orders in Postgres")
    return " · ".join(out)


def write_delay(r):
    rc = r["recon"]
    if rc.get("write_delay_p50_s") is None:
        return ""
    return f"{rc['write_delay_p50_s']:.3g} s (median), up to {rc['write_delay_max_s']:.3g} s"


def style(ax, title):
    ax.set_title(title, loc="left", fontsize=9, color=INK, pad=6)
    for side in ("top", "right", "left"):
        ax.spines[side].set_visible(False)
    ax.spines["bottom"].set_color(AXIS)
    ax.spines["bottom"].set_linewidth(0.8)
    ax.grid(axis="y", color=GRID, linewidth=0.8)
    ax.set_axisbelow(True)
    ax.tick_params(colors=INK2, labelsize=8, length=0)
    ax.set_ylim(bottom=0)
    # in full under 10,000, compact from there on, one style per axis
    ax.yaxis.set_major_formatter(FuncFormatter(
        lambda v, _: f"{v / 1000:g}K" if ax.get_ylim()[1] >= 10000 and v else f"{v:,.0f}"))


def line(ax, pts, color, label=None):
    """A missing reading (the service was down, so Prometheus had nothing to
    scrape) breaks the line instead of being drawn across."""
    xs, ys = [], []
    for i, (t, v) in enumerate(pts):
        if i and t - pts[i - 1][0] > 1.5 * BIN:
            xs.append(t)
            ys.append(math.nan)
        xs.append(t)
        ys.append(v)
    if xs:
        ax.plot(xs, ys, color=color, linewidth=1.6, solid_capstyle="round", solid_joinstyle="round", label=label)


def label_peak(ax, pts, color):
    if not pts:
        return
    t, v = max(pts, key=lambda p: p[1])
    ax.set_ylim(top=max(ax.get_ylim()[1], v * 1.22, 1))
    ax.plot([t], [v], "o", markersize=6.5, color=color, markeredgecolor="white", markeredgewidth=1.5, zorder=5)
    ax.annotate(f"peak {v:,.0f}", (t, v), xytext=(0, 6), textcoords="offset points", ha="center", va="bottom",
                fontsize=8, color=INK)


def mark_fault(axes, info):
    events = info.get("fault_events") or []
    down = next((e for e in events if not e["what"].startswith(("start", "skipped"))), None)
    if not down:
        return
    up = next((e for e in events if e["what"].startswith("start")), None)
    action, service = down["what"].split(" ", 1)
    x0, x1 = down["t_rel_s"], (up["t_rel_s"] if up else axes[0].get_xlim()[1])
    for ax in axes:
        ax.axvspan(x0, x1, color=WASH, linewidth=0, zorder=0)
    axes[0].annotate(f"{service} {PAST.get(action, action)}", ((x0 + x1) / 2, 0.95), xycoords=("data", "axes fraction"),
                     ha="center", va="top", fontsize=8, color=INK2)


def head(fig, title, lines, left):
    fig.text(left, 0.98, title[0].upper() + title[1:], ha="left", va="top", fontsize=10.5, color=INK, fontweight="bold")
    fig.text(left, 0.943, "\n".join(lines), ha="left", va="top", fontsize=8, color=INK2, linespacing=1.45)
    fig.text(left, 0.012, NOTE, ha="left", va="bottom", fontsize=6.5, color=INK2, linespacing=1.4)


def fig_fault(exp_dir, what, run, path):
    r = load_run(exp_dir, run)
    fig, (a, b, c) = plt.subplots(3, 1, figsize=(6.5, 6.6), sharex=True)
    left = 0.09
    fig.subplots_adjust(left=left, right=0.975, top=0.84, bottom=0.13, hspace=0.42)

    line(a, r["p99"], CLIENT)
    style(a, "Client latency, 99th percentile (ms)")
    line(b, r["accepted"], CLIENT, "accepted by the Order API")
    line(b, r["written"], WORKER, "written to Postgres by the Worker")
    style(b, "Orders per second")
    b.legend(loc="lower right", bbox_to_anchor=(1.0, 1.0), ncol=2, frameon=False, fontsize=8, labelcolor=INK2,
             handlelength=1.4, columnspacing=1.2, borderaxespad=0.15)
    line(c, r["main"], QUEUE)
    style(c, "Messages waiting in the main queue")
    label_peak(c, r["main"], QUEUE)
    retry_peak = max((v for _, v in r["retry"]), default=0)
    c.annotate(f"retry queue peak {retry_peak:,.0f} · dead-letter queue at the end {r['info']['numbers'].get('dlq_end', 0)}",
               (1.0, 1.0), xycoords="axes fraction", xytext=(0, 5), textcoords="offset points", ha="right", va="bottom",
               fontsize=8, color=INK2)
    c.set_xlabel("Seconds since the run started", fontsize=8, color=INK2)
    c.set_xlim(left=0)
    mark_fault((a, b, c), r["info"])
    delay = write_delay(r)
    head(fig, f"{what} at {load_shape(r['cfg'])}", [f"Run {run}: {facts(r)}"] + (
        [f"An order was written to Postgres {delay} after its stock was taken"] if delay else []), left)
    fig.savefig(path, dpi=200, facecolor="white")
    plt.close(fig)


def fig_ramp(dirs, labels, title, run, path):
    runs = [load_run(d, run) for d in dirs]
    fig, axes = plt.subplots(2, len(runs), figsize=(6.5, 5.3), sharex=True, sharey="row", squeeze=False)
    left = 0.085
    plot_top = 0.77 - 0.03 * len(runs)  # room for the title, one line per run, the load and the legend
    fig.subplots_adjust(left=left, right=0.975, top=plot_top, bottom=0.16, hspace=0.45, wspace=0.08)
    for j, (r, label) in enumerate(zip(runs, labels)):
        top, bottom = axes[0][j], axes[1][j]
        line(top, r["accepted"], CLIENT, "accepted by the Order API")
        line(top, r["written"], WORKER, "written to Postgres by the Worker")
        style(top, f"{label}: orders per second")
        line(bottom, r["main"], QUEUE)
        style(bottom, f"{label}: main queue depth")
        bottom.set_xlabel("Seconds since the run started", fontsize=8, color=INK2)
        bottom.set_xlim(left=0)
    for j, r in enumerate(runs):  # after the shared y range is known
        label_peak(axes[1][j], r["main"], QUEUE)
        if write_delay(r):
            axes[1][j].annotate("written to Postgres\n" + write_delay(r).replace(", up", ",\nup") + "\nafter the stock was taken",
                                (0.03, 0.95), xycoords="axes fraction", ha="left", va="top", fontsize=7.5, color=INK2,
                                linespacing=1.35)
    handles, names = axes[0][0].get_legend_handles_labels()
    fig.legend(handles, names, loc="lower left", bbox_to_anchor=(left - 0.012, plot_top + 0.045), ncol=2, frameon=False,
               fontsize=8, labelcolor=INK2, handlelength=1.4, columnspacing=1.2)
    shape = load_shape(runs[0]["cfg"])
    head(fig, title, [shape[0].upper() + shape[1:]] + [f"{label}, run {run}: {facts(r)}" for r, label in zip(runs, labels)],
         left)
    fig.savefig(path, dpi=200, facecolor="white")
    plt.close(fig)


def fig_overview(columns, run, path):
    """The figure of the report, half a page: the two ways an accepted order
    ends up waiting, side by side. columns: [(result dir, what it is)]. Per
    column: orders accepted and written per second, and the main queue."""
    runs = [(load_run(d, run), what) for d, what in columns]
    fig, axes = plt.subplots(2, len(runs), figsize=(6.5, 3.3), sharex="col", squeeze=False)
    left = 0.07
    fig.subplots_adjust(left=left, right=0.985, top=0.73, bottom=0.21, hspace=0.55, wspace=0.17)
    for j, (r, what) in enumerate(runs):
        top, bottom = axes[0][j], axes[1][j]
        line(top, r["accepted"], CLIENT, "accepted by the Order API")
        line(top, r["written"], WORKER, "written to Postgres by the Worker")
        style(top, "Orders per second")
        line(bottom, r["main"], QUEUE)
        style(bottom, "Messages in the main queue")
        label_peak(bottom, r["main"], QUEUE)
        bottom.set_ylim(top=bottom.get_ylim()[1] * 1.15)  # the label clear of the panel title
        bottom.set_xlabel("Seconds since the run started", fontsize=8, color=INK2)
        bottom.set_xlim(left=0)
        for ax in (top, bottom):
            ax.yaxis.set_major_locator(MaxNLocator(4))
        mark_fault((top, bottom), r["info"])
        shape = load_shape(r["cfg"])
        for text, up, look in ((what, 33, {"fontsize": 9, "color": INK, "fontweight": "bold"}),
                               (shape, 20, {"fontsize": 8, "color": INK2})):  # above the panel title
            top.annotate(text[0].upper() + text[1:], (0, 1), xycoords="axes fraction", xytext=(0, up),
                         textcoords="offset points", ha="left", va="bottom", **look)
    handles, names = axes[0][0].get_legend_handles_labels()
    fig.legend(handles, names, loc="upper left", bbox_to_anchor=(left - 0.012, 1.0), ncol=2, frameon=False, fontsize=8,
               labelcolor=INK2, handlelength=1.4, columnspacing=1.2, borderaxespad=0.2)
    fig.text(left, 0.012, f"Run {run} of each. Queue depth and the Worker's rate: Prometheus, every 5 s "
             "(the rate covers the last 15 s).\n"
             "Where the Worker's line stops, Prometheus had no reading. Client numbers are per 5 s bucket.",
             ha="left", va="bottom", fontsize=6.5, color=INK2, linespacing=1.4)
    fig.savefig(path, dpi=200, facecolor="white")
    plt.close(fig)


# ---- main --------------------------------------------------------------------

def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--run", action="append", default=[], metavar="NAME=UTC_TIME",
                    help="use results/NAME/UTC_TIME instead of the latest run of NAME")
    ap.add_argument("--figure-run", type=int, default=1, help="which run of an experiment the figures draw (default 1)")
    args = ap.parse_args()
    pins = dict(p.split("=", 1) for p in args.run)
    OUT.mkdir(parents=True, exist_ok=True)
    plt.rcParams.update({"font.family": "sans-serif", "axes.titleweight": "regular"})

    sources, by_exp = {}, {}
    for name in (*FAILURES, *RAMPS, *BURSTS):
        rdir = result_dir(name, pins)
        if rdir:
            sources[name], by_exp[name] = rdir, run_rows(name, rdir)
    if by_exp:
        write_csv(OUT / "e4-runs.csv", [r for rows in by_exp.values() for r in rows])

    tables = []
    failures = [summary_row(name, what, by_exp[name], {
        "lost orders": "lost_orders", "stock without an order": "sold_without_order",
        "gave up (share of buyers)": "gave_up_share", "client p99 ms": "client_p99_ms",
        "queue peak": "peak_main_queue", "back to empty s": "back_to_empty_s", "write delay p50 s": "write_delay_p50_s",
        "write delay max s": "write_delay_max_s", "dead-letter queue": "dlq_end", "reconciliation": "reconciliation",
    }) for name, what in FAILURES.items() if name in by_exp]
    backlog = [summary_row(name, f"{workers} Worker{'s' if workers > 1 else ''} x {each} concurrent writes", by_exp[name], {
        "backlog from (buyers/s)": "backlog_from_rps", "queue peak": "peak_main_queue",
        "write delay p50 s": "write_delay_p50_s", "write delay max s": "write_delay_max_s", "drain s": "drain_s",
        "lost orders": "lost_orders", "reconciliation": "reconciliation",
    }) for name, (workers, each) in RAMPS.items() if name in by_exp]
    bursts = [summary_row(name, what, by_exp[name], {
        "buyers": "buyers", "gave up (share of buyers)": "gave_up_share", "orders in Postgres": "orders_db",
        "queue peak": "peak_main_queue", "write delay max s": "write_delay_max_s", "drain s": "drain_s",
        "lost orders": "lost_orders", "oversold": "oversold", "reconciliation": "reconciliation",
    }) for name, what in BURSTS.items() if name in by_exp]
    for file, rows in (("e4-failures.md", failures), ("e4-backlog.md", backlog), ("e4-bursts.md", bursts)):
        if rows:
            write_md(OUT / file, rows, list(rows[0]))
            tables.append(file)

    rdir = result_dir(REDIS_LOSS, pins, marker="*-run*/result.json")
    if rdir:
        sources[REDIS_LOSS] = rdir
        loss = redis_loss_rows(rdir)
        write_csv(OUT / "e4-redis-loss.csv", loss)
        write_md(OUT / "e4-redis-loss.md", loss, [
            "rebuild", "run", "queued_at_loss", "rebuilt_from_rows", "stock_before_loss", "stock_rebuilt",
            "buyers_before_loss", "buyers_rebuilt", "new_buyers_accepted", "returning_buyers_accepted", "stock",
            "accepted_total", "orders_in_postgres", "oversold_accepted", "dlq"])
        tables.append("e4-redis-loss.md")

    meta = {}
    for name, rdir in sources.items():
        m = json.loads((rdir / "meta.json").read_text()) if (rdir / "meta.json").exists() else {}
        meta[name] = {"dir": str(rdir.relative_to(ROOT)).replace("\\", "/"), "git_commit": m.get("git_commit"),
                      "git_dirty": m.get("git_dirty")}
    (OUT / "e4-sources.json").write_text(json.dumps(meta, indent=2) + "\n")

    for name in FAULT_FIGURES:
        if name in sources:
            fig_fault(sources[name], FAILURES[name], args.figure_run, OUT / f"e4-fault-{name[3:]}.png")
    for file, (title, labels) in RAMP_FIGURES.items():
        if all(name in sources for name in labels):
            fig_ramp([sources[name] for name in labels], list(labels.values()), title, args.figure_run, OUT / file)

    if all(name in sources for name in OVERVIEW):
        workers, each = RAMPS[OVERVIEW[1]]
        fig_overview([(sources[OVERVIEW[0]], FAILURES[OVERVIEW[0]]),
                      (sources[OVERVIEW[1]], f"{workers} Worker{'s' if workers > 1 else ''}, {each} concurrent writes")],
                     args.figure_run, OUT / "e4-overview.png")

    print(f"wrote {OUT.relative_to(ROOT)}/")
    for file in tables:
        print(f"\n{file}\n{(OUT / file).read_text()}")


if __name__ == "__main__":
    main()
