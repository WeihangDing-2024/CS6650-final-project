"""E1 (rate limit across Order API replicas; report E1): tables and figure for the report, from results/.

Every number comes from what the harness wrote for the runs below (requests*.csv,
metrics.csv, summary.csv). Nothing is measured here.

  pip install -r analysis/requirements.txt
  python analysis/e1_ratelimit.py                                         # latest run of each config
  python analysis/e1_ratelimit.py --run e1-rl-aws-redis-n2=20261212T190000Z  # pin one

Runs used (the latest results/<name>/<UTC time>/ of each, unless pinned):
  e1-rl-aws-local-n{1,2,4}     token bucket in each replica, RATE_LIMIT_RPS = L on every one
  e1-rl-aws-localdiv-n{2,4}    token bucket in each replica, RATE_LIMIT_RPS = L / N
  e1-rl-aws-redis-n{1,2,4}     one shared counter in Redis, RATE_LIMIT_RPS = L
L = 400 orders/s, 1,200 buyers/s for 60 s, no client retries, 3 runs each.
A config without results is left out, and a line says so.

Output in results/e1-report/ (git-ignored, like all results):
  e1-runs.csv        one row per run
  e1-summary.csv/.md one row per config: median over its runs
  e1-ratelimit.png   the figure of the report
  e1-sources.json    result directories and git commits used

Definitions:
  admitted/s     HTTP 202 per second of the client's send time, from second 5 to
                 the end of the load (the first 5 s hold the starting burst);
                 the median second of the run, then the median over runs
  min-max/s      lowest and highest such second in the run (median over runs)
  p50 / p99      client latency of the 202s and of the 429s in the same window
  ALB spread     largest gap between one replica's admitted rate and the mean
                 over replicas, as a share of the mean (Prometheus,
                 orderapi_outcomes_by_instance, averaged over the run)
"""

import argparse
from collections import defaultdict

from common import (AMBER, BLUE, COMMA, GREEN, INK, ORANGE, RESULTS, ROOT, TICK, frame, median, new_figure,
                    percentile, read_metrics, read_requests, read_summary, result_dir, rounded, run_dirs, save,
                    sources_json, write_csv, write_md)

OUT = RESULTS / "e1-report"
L = 400
SKIP_S = 5
LOAD_S = 60
CONFIGS = {  # name: (mode label, replicas)
    "e1-rl-aws-local-n1": ("local", 1),
    "e1-rl-aws-local-n2": ("local", 2),
    "e1-rl-aws-local-n4": ("local", 4),
    "e1-rl-aws-localdiv-n2": ("localdiv", 2),
    "e1-rl-aws-localdiv-n4": ("localdiv", 4),
    "e1-rl-aws-redis-n1": ("redis", 1),
    "e1-rl-aws-redis-n2": ("redis", 2),
    "e1-rl-aws-redis-n4": ("redis", 4),
}
MODES = {"local": ("Local, L per instance", ORANGE),
         "localdiv": ("Local, L / N each", GREEN),
         "redis": ("Redis, shared counter", BLUE)}


def alb_spread(run_dir):
    """Largest gap from the mean admitted rate over replicas, as a share of the mean."""
    per = defaultdict(list)
    for m in read_metrics(run_dir):
        if (m["metric"] == "orderapi_outcomes_by_instance" and "outcome=reserved" in m["series"]
                and SKIP_S <= float(m["t_rel_s"]) <= LOAD_S):
            per[m["series"].split(";")[0]].append(float(m["value"]))
    rates = [sum(v) / len(v) for v in per.values() if v]
    if len(rates) < 2:
        return None
    mean = sum(rates) / len(rates)
    return max(abs(r - mean) for r in rates) / mean if mean else None


def run_row(name, run_dir, summary):
    rows = read_requests(run_dir)
    t0 = min(float(r["ts"]) for r in rows)
    rows = [r for r in rows if SKIP_S <= float(r["ts"]) - t0 < LOAD_S]
    per_s = defaultdict(int)
    for r in rows:
        if r["http_status"] == "202":
            per_s[int(float(r["ts"]) - t0)] += 1
    seconds = [per_s.get(s, 0) for s in range(SKIP_S, LOAD_S)]
    ok = [float(r["latency_ms"]) for r in rows if r["http_status"] == "202"]
    limited = [float(r["latency_ms"]) for r in rows if r["http_status"] == "429"]
    return {
        "config": name,
        "mode": CONFIGS[name][0],
        "replicas": CONFIGS[name][1],
        "run": run_dir.name,
        "admitted_per_s": median(seconds),
        "admitted_min_per_s": min(seconds),
        "admitted_max_per_s": max(seconds),
        "admitted_p50_ms": rounded(percentile(ok, 50)),
        "admitted_p99_ms": rounded(percentile(ok, 99)),
        "rejected_429": len(limited),
        "p50_429_ms": rounded(percentile(limited, 50)),
        "p99_429_ms": rounded(percentile(limited, 99)),
        "http_503": int(summary.get("http_503") or 0),
        "alb_spread": rounded(alb_spread(run_dir), 3),
        "oversold": int(summary["oversold"]),
        "lost_orders": int(summary["lost_orders"]),
    }


def config_row(name, runs):
    med = lambda k: median(r[k] for r in runs)  # noqa: E731
    return {
        "config": name,
        "mode": CONFIGS[name][0],
        "replicas": CONFIGS[name][1],
        "runs": len(runs),
        "admitted_per_s": med("admitted_per_s"),
        "vs_L": f"{(med('admitted_per_s') - L) / L:+.0%}",
        "min_max_per_s": f"{med('admitted_min_per_s'):.0f}-{med('admitted_max_per_s'):.0f}",
        "admitted_p50_ms": med("admitted_p50_ms"),
        "admitted_p99_ms": med("admitted_p99_ms"),
        "p50_429_ms": med("p50_429_ms"),
        "p99_429_ms": med("p99_429_ms"),
        "alb_spread": med("alb_spread"),
        "oversold": sum(r["oversold"] for r in runs),
        "lost_orders": sum(r["lost_orders"] for r in runs),
    }


def figure(summary, path):
    fig, ax = new_figure()
    groups = [1, 2, 4]
    bh = 0.26
    handles = []
    for i, (mode, (label, color)) in enumerate(MODES.items()):
        by_n = {r["replicas"]: r["admitted_per_s"] for r in summary if r["mode"] == mode}
        ys = [g + (i - 1) * bh for g in range(len(groups))]
        vals = [by_n.get(n) for n in groups]
        handles.append(ax.barh(ys, [v or 0 for v in vals], height=bh * 0.86, color=color))
        for y, v in zip(ys, vals):
            ax.text((v or 0) + 15, y, f"{v:,.0f}" if v is not None else "n/a", va="center", fontsize=11,
                    fontweight="bold" if v is not None else "normal", color=INK if v is not None else TICK)
    ax.axvline(L, color=INK, linestyle=(0, (4, 3)), linewidth=1)
    ax.text(L, -0.62, f"L = {L}", ha="center", va="bottom", fontsize=9.5, color=TICK)
    ax.set_yticks(range(len(groups)), [f"{n} instance{'s' if n > 1 else ''}" for n in groups])
    ax.invert_yaxis()
    ax.set_xlim(0, max(r["admitted_per_s"] for r in summary) * 1.12)
    ax.xaxis.set_major_formatter(COMMA)
    frame(ax, f"Orders admitted per second (limit L = {L}/s, offered 1,200/s)")
    save(fig, handles, [m[0] for m in MODES.values()], path)


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--run", action="append", default=[], metavar="NAME=UTC_TIME",
                    help="use results/NAME/UTC_TIME instead of the latest run of NAME")
    args = ap.parse_args()
    pins = dict(p.split("=", 1) for p in args.run)
    OUT.mkdir(parents=True, exist_ok=True)

    sources, runs, summary = {}, [], []
    for name in CONFIGS:
        rdir = result_dir(name, pins)
        if rdir is None:
            continue
        sources[name] = rdir
        by_run = {r["run"]: r for r in read_summary(rdir)}
        these = [run_row(name, d, by_run.get(d.name.split("-")[1], {})) for d in run_dirs(rdir)]
        runs += these
        summary.append(config_row(name, these))
    if not summary:
        raise SystemExit("no E1 results under results/")

    write_csv(OUT / "e1-runs.csv", runs)
    write_csv(OUT / "e1-summary.csv", summary)
    write_md(OUT / "e1-summary.md", summary)
    sources_json(sources, OUT / "e1-sources.json")
    figure(summary, OUT / "e1-ratelimit.png")
    print(f"wrote {OUT.relative_to(ROOT)}/")
    print((OUT / "e1-summary.md").read_text())


if __name__ == "__main__":
    main()
