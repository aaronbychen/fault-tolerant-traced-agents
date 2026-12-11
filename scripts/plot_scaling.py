# Plot KEDA vs HPA from the runs of scripts/experiment-scaling.sh: backlog (top) and ready workers (bottom),
# one column per workload (queue-bound, CPU-bound). For each autoscaler and workload it picks the run with the
# median drain time from scaling-summary.csv.
#
#   python3 scripts/plot_scaling.py [results_dir] [output]     # defaults: docs/results docs/results/scaling.pdf
#
# Needs matplotlib on the host (pip install matplotlib).
import csv
import statistics
import sys
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.lines import Line2D

RESULTS = Path(sys.argv[1] if len(sys.argv) > 1 else "docs/results")
OUTPUT = Path(sys.argv[2] if len(sys.argv) > 2 else RESULTS / "scaling.pdf")

BLUE, ORANGE = "#257de0", "#f47230"
INK, INK2, GRID = "#1f1f1f", "#6b6b6b", "#e6e6e6"
TAIL_S = 20  # seconds shown after the backlog drains, so both panels stay comparable


def median_run(summary: list[dict], mode: str, cpu_ms: str) -> str:
    runs = [r for r in summary if r["mode"] == mode and r["cpu_ms"] == cpu_ms]
    if not runs:
        sys.exit(f"no {mode} run with cpu_ms={cpu_ms} in {RESULTS / 'scaling-summary.csv'}")
    target = statistics.median_low(int(r["drain_s"]) for r in runs)
    return next(r["run"] for r in runs if int(r["drain_s"]) == target)


def load(run: str):
    with open(RESULTS / f"{run}.csv") as f:
        rows = list(csv.DictReader(f))
    t = [int(r["t_s"]) for r in rows]
    b = [int(r["backlog"]) for r in rows]
    w = [int(r["ready"]) for r in rows]
    # Drop samples taken before the backlog reader saw the burst (a reader delay, not data).
    first = next(i for i, x in enumerate(b) if x > 0)
    t, b, w = t[first:], b[first:], w[first:]
    drained = next(i for i, (ti, bi) in enumerate(zip(t, b)) if ti > 5 and bi == 0)
    cut = next((i for i, ti in enumerate(t) if ti > t[drained] + TAIL_S), len(t))
    return t[:cut], b[:cut], w[:cut], t[drained]


def main():
    with open(RESULTS / "scaling-summary.csv") as f:
        summary = list(csv.DictReader(f))
    panels = [("Queue-bound tasks (300 ms sleep per model call)", "0"),
              ("CPU-bound tasks (+200 ms CPU per model call)", "200")]

    plt.rcParams.update({"font.size": 9, "axes.edgecolor": INK2, "axes.labelcolor": INK,
                         "xtick.color": INK2, "ytick.color": INK2})
    fig, axes = plt.subplots(2, 2, figsize=(7.2, 4.4), sharex="col", gridspec_kw={"height_ratios": [3, 2]})
    for col, (title, cpu_ms) in enumerate(panels):
        top, bottom = axes[0][col], axes[1][col]
        for mode, color, style, label in [("keda", BLUE, "-", "KEDA"), ("hpa", ORANGE, "--", "HPA")]:
            t, b, w, drained = load(median_run(summary, mode, cpu_ms))
            top.plot(t, b, color=color, lw=2, ls=style)
            bottom.step(t, w, where="post", color=color, lw=2, ls=style)
            top.plot([drained], [0], "o", color=color, ms=5, mec="white", mew=1.5, clip_on=False, zorder=3)
            top.text(drained + 3, 14 if mode == "keda" else 44, f"{label} drained: {drained} s",
                     ha="left" if mode == "keda" else "center", va="bottom", color=INK, fontsize=8,
                     bbox=dict(facecolor="white", edgecolor="none", pad=1.0))
        top.set_title(title, fontsize=9, color=INK, loc="left")
        top.set_ylim(0, 320)
        bottom.set_ylim(0, 4.6)
        bottom.set_yticks([0, 1, 2, 3, 4])
        bottom.set_xlabel("seconds since the burst was sent")
        for ax in (top, bottom):
            ax.grid(axis="y", color=GRID, lw=0.8)
            ax.set_axisbelow(True)
            for side in ("top", "right"):
                ax.spines[side].set_visible(False)
        top.set_ylabel("backlog (tasks)" if col == 0 else "")
        bottom.set_ylabel("ready workers" if col == 0 else "")

    fig.legend([Line2D([], [], color=BLUE, lw=2), Line2D([], [], color=ORANGE, lw=2, ls="--")],
               ["KEDA (Kafka lag, 0 to 4)", "HPA (CPU, 1 to 4)"], loc="upper center", ncol=2,
               frameon=False, bbox_to_anchor=(0.5, 1.01), fontsize=9)
    fig.tight_layout(rect=(0, 0, 1, 0.95))
    fig.savefig(OUTPUT)
    print(f"wrote {OUTPUT}")


if __name__ == "__main__":
    main()
