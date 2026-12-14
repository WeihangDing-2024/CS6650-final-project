"""Shared helpers for e1_ratelimit.py, e3_idempotency.py and e5_scaling.py.

Reading results/ the way the harness wrote them, writing tables, and the chart
style of the report figures. Nothing is measured here.
"""

import csv
import json
import math
import statistics
import sys
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402
from matplotlib.ticker import FuncFormatter  # noqa: E402

ROOT = Path(__file__).resolve().parent.parent
RESULTS = ROOT / "results"

# Report figure style: one colour per series, the same in every figure.
BLUE, ORANGE, GREEN, GRAY, AMBER = "#257DE0", "#F47230", "#00B894", "#8A8FA8", "#F5A623"
INK, TICK, GRID = "#1F2333", "#5B6474", "#E3E6EC"
FIG_W, FIG_H, DPI = 8.36, 3.96, 200
COMMA = FuncFormatter(lambda v, _: f"{v:,.0f}")
plt.rcParams.update({"font.family": "DejaVu Sans", "font.size": 11, "text.color": INK})


# ---- reading results -----------------------------------------------------------

def result_dir(name, pins):
    """results/<name>/<UTC time> to use: the pinned one, else the latest with a summary.csv."""
    base = RESULTS / name
    if name in pins:
        return base / pins[name]
    dirs = sorted(p for p in base.glob("2*") if (p / "summary.csv").exists())
    if not dirs:
        print(f"no results for {name} under {base.relative_to(ROOT)}: left out")
        return None
    return dirs[-1]


def run_dirs(rdir):
    return sorted(rdir.glob("run-*"), key=lambda p: int(p.name.split("-")[1]))


def read_requests(run_dir):
    """Every client attempt of one run (one requests*.csv per Locust process)."""
    rows = []
    for path in sorted(run_dir.glob("requests*.csv")):
        with open(path, newline="") as f:
            rows.extend(csv.DictReader(f))
    return rows


def read_metrics(run_dir):
    with open(run_dir / "metrics.csv", newline="") as f:
        return [m for m in csv.DictReader(f) if m["value"] not in ("NaN", "+Inf", "-Inf")]


def read_summary(rdir):
    """summary.csv rows of the single runs (not the median/min/max rows)."""
    with open(rdir / "summary.csv", newline="") as f:
        return [r for r in csv.DictReader(f) if r["run"].isdigit()]


def percentile(values, p):
    if not values:
        return None
    values = sorted(values)
    return values[max(0, min(len(values) - 1, math.ceil(p / 100 * len(values)) - 1))]


def median(values):
    values = [v for v in values if v is not None]
    return statistics.median(values) if values else None


def sources_json(sources, path):
    """Result directories and git commits used, as in the other analysis scripts."""
    meta = {}
    for name, rdir in sources.items():
        m = json.loads((rdir / "meta.json").read_text())
        meta[name] = {"dir": str(rdir.relative_to(ROOT)).replace("\\", "/"),
                      "git_commit": m.get("git_commit"), "git_dirty": m.get("git_dirty")}
    path.write_text(json.dumps(meta, indent=2) + "\n")


# ---- tables ----------------------------------------------------------------------

def write_csv(path, rows):
    with open(path, "w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=list(rows[0]))
        w.writeheader()
        w.writerows(rows)


def write_md(path, rows, cols=None):
    cols = cols or list(rows[0])
    lines = ["| " + " | ".join(cols) + " |", "|" + "---|" * len(cols)]
    lines += ["| " + " | ".join("" if r[c] is None else str(r[c]) for c in cols) + " |" for r in rows]
    path.write_text("\n".join(lines) + "\n")


def rounded(v, digits=1):
    return None if v is None else round(v, digits)


# ---- figures ---------------------------------------------------------------------

def new_figure():
    return plt.subplots(figsize=(FIG_W, FIG_H), dpi=DPI)


def frame(ax, xlabel, grid_axis="x"):
    for s in ("top", "right", "left"):
        ax.spines[s].set_visible(False)
    ax.spines["bottom"].set_color(GRID)
    ax.grid(axis=grid_axis, color=GRID, linewidth=1)
    ax.set_axisbelow(True)
    ax.tick_params(colors=TICK, length=0, labelsize=11)
    ax.tick_params(axis="y" if grid_axis == "x" else "x", colors=INK, labelsize=12)
    ax.set_xlabel(xlabel, color=TICK, fontsize=10)


def save(fig, handles, labels, path):
    fig.legend(handles, labels, loc="upper center", ncol=len(labels), frameon=False, fontsize=11,
               handlelength=1.4, handleheight=0.9, columnspacing=1.6, bbox_to_anchor=(0.56, 1.0))
    fig.tight_layout(rect=(0, 0, 1, 0.9))
    fig.savefig(path, facecolor="white")
    plt.close(fig)


def bail_if_empty(sources):
    if not sources:
        sys.exit("no results to analyse")
