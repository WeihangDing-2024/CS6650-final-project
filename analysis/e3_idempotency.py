"""E3 (client retries and idempotency; report E2): table and figure for the report, from results/.

Every number comes from what the harness wrote for the runs below (summary.csv,
reconciliation in run.json). Nothing is measured here.

  pip install -r analysis/requirements.txt
  python analysis/e3_idempotency.py                                     # latest run of each config
  python analysis/e3_idempotency.py --run e3-idem-new-key=20261212T194500Z # pin one

Runs used (the latest results/<name>/<UTC time>/ of each, unless pinned):
  e3-idem-none       give up after the first timeout
  e3-idem-same-key   retry with the same Idempotency-Key
  e3-idem-new-key    retry with a fresh key each time
3,000 buyers, one unit each, stock never runs out. scripts/slow_response_proxy.py
holds back 30% of the Order API's answers for 1.5 s and the client times out
after 0.5 s, so the order is made but the client does not hear about it.
A config without results is left out, and a line says so.

Output in results/e3-report/ (git-ignored, like all results):
  e3-runs.csv            one row per run
  e3-idempotency.csv/.md one row per config: the run with the median number of buyers
                         who got their order id (a real run, so its columns add up)
  e3-idempotency.png     the figure of the report
  e3-sources.json        result directories and git commits used

Definitions:
  got order id       buyer's final answer was 202 with an order_id
  told LIMIT_EXCEEDED  final answer 409 LIMIT_EXCEEDED: the buyer's own earlier,
                     unanswered attempt had already bought the unit
  gave up            attempts ran out with no answer
  duplicates         orders in Postgres beyond one per buyer (orders_db - buyers)
  had an order       every buyer whose order is in Postgres; the three columns above
                     add up to the buyers when every buyer has one
"""

import argparse

from common import (AMBER, COMMA, GREEN, ORANGE, RESULTS, ROOT, frame, new_figure, read_summary, result_dir, save,
                    sources_json, write_csv, write_md)

OUT = RESULTS / "e3-report"
CONFIGS = {"e3-idem-none": "No retry", "e3-idem-same-key": "Retry, same key", "e3-idem-new-key": "Retry, new key"}
PARTS = (("got_order_id", "Got their order id", GREEN),
         ("told_limit_exceeded", "Bought, told LIMIT_EXCEEDED", ORANGE),
         ("gave_up", "Bought, gave up", AMBER))


def run_row(name, s):
    buyers, orders = int(s["buyers"]), int(s["orders_db"])
    return {
        "config": name,
        "run": int(s["run"]),
        "buyers": buyers,
        "got_order_id": int(s["accepted"]),
        "told_limit_exceeded": int(s["limit_exceeded"]),
        "gave_up": int(s["gave_up"]),
        "orders_db": orders,
        "duplicates": max(0, orders - buyers),
        "requests": int(s["requests"]),
        "retries": int(s["retries"]),
        "oversold": int(s["oversold"]),
        "lost_orders": int(s["lost_orders"]),
    }


def median_run(runs):
    ranked = sorted(runs, key=lambda r: r["got_order_id"])
    return ranked[(len(ranked) - 1) // 2]


def figure(rows, path):
    fig, ax = new_figure()
    left = [0] * len(rows)
    handles = []
    for key, label, color in PARTS:
        vals = [r[key] for r in rows]
        handles.append(ax.barh(range(len(rows)), vals, left=left, height=0.56, color=color))
        for y, (lo, v) in enumerate(zip(left, vals)):
            if v >= 100:
                ax.text(lo + v / 2, y, f"{v:,}", ha="center", va="center", fontsize=11, fontweight="bold",
                        color="white")
        left = [lo + v for lo, v in zip(left, vals)]
    ax.set_yticks(range(len(rows)), [CONFIGS[r["config"]] for r in rows])
    ax.invert_yaxis()
    ax.set_xlim(0, max(r["buyers"] for r in rows))
    ax.xaxis.set_major_formatter(COMMA)
    frame(ax, f"Buyers per run (all {rows[0]['buyers']:,} placed an order; 30% of replies delayed)")
    save(fig, handles, [p[1] for p in PARTS], path)


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--run", action="append", default=[], metavar="NAME=UTC_TIME",
                    help="use results/NAME/UTC_TIME instead of the latest run of NAME")
    args = ap.parse_args()
    pins = dict(p.split("=", 1) for p in args.run)
    OUT.mkdir(parents=True, exist_ok=True)

    sources, runs, table = {}, [], []
    for name in CONFIGS:
        rdir = result_dir(name, pins)
        if rdir is None:
            continue
        sources[name] = rdir
        these = [run_row(name, s) for s in read_summary(rdir)]
        runs += these
        table.append({**median_run(these), "runs": len(these),
                      "duplicates_all_runs": sum(r["duplicates"] for r in these)})
    if not table:
        raise SystemExit("no E3 results under results/")

    write_csv(OUT / "e3-runs.csv", runs)
    write_csv(OUT / "e3-idempotency.csv", table)
    write_md(OUT / "e3-idempotency.md", table, ["config", "run", "buyers", "got_order_id", "told_limit_exceeded",
                                                "gave_up", "duplicates_all_runs", "retries", "runs"])
    sources_json(sources, OUT / "e3-sources.json")
    figure(table, OUT / "e3-idempotency.png")
    print(f"wrote {OUT.relative_to(ROOT)}/")
    print((OUT / "e3-idempotency.md").read_text())


if __name__ == "__main__":
    main()
