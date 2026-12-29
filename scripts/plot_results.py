"""Draw baseline against optimized times from a runs.csv file.

python scripts/plot_results.py results/local/runs.csv results/local/chart.png "Local mode, 4 cores"
"""

from __future__ import annotations

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

import matplotlib  # noqa: E402

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402

from perflab.experiments import BY_NAME  # noqa: E402
from perflab.report import read_csv, summarise  # noqa: E402

BLUE, GRAY, INK, MUTED, GRID = "#257de0", "#9a9a9a", "#191919", "#666666", "#e6e6e6"


def main(source: str, target: str, where: str) -> None:
    summary = summarise(read_csv(source))
    names = [s.experiment for s in summary if s.role == "baseline"]
    pick = {(s.experiment, s.role): s for s in summary}
    names.sort(key=lambda n: pick[n, "baseline"].median_s)
    fig, ax = plt.subplots(figsize=(9, 5.2), dpi=160)
    limit = max(s.max_s for s in summary)
    for y, name in enumerate(names):
        base, best = pick[name, "baseline"], pick[name, "optimized"]
        for s, color, offset in ((base, GRAY, 0.13), (best, BLUE, -0.13)):
            ax.plot([s.min_s, s.max_s], [y + offset] * 2, color=color, lw=2, solid_capstyle="round")
            ax.plot(s.median_s, y + offset, "o", ms=8, color=color, mec="white", mew=1.5, zorder=3)
        note = f"{best.vs_baseline:.1f}x speedup" if best.verdict == "faster" else best.verdict
        ax.text(max(base.max_s, best.max_s) + limit * 0.02, y, note, va="center", color=INK, fontsize=9)
    ax.set_yticks(range(len(names)), [BY_NAME[n].title for n in names], color=INK, fontsize=10)
    ax.set_xlim(0, limit * 1.2)
    ax.set_xlabel("Seconds. Dot is the median, line is the fastest to slowest run.", color=MUTED, fontsize=9)
    ax.tick_params(length=0, labelcolor=INK)
    ax.grid(axis="x", color=GRID, lw=0.8)
    ax.set_axisbelow(True)
    for side in ax.spines.values():
        side.set_visible(False)
    runs = pick[names[0], "baseline"].runs
    fig.suptitle("Baseline and optimized run times", x=0.02, ha="left", fontsize=13, color=INK, weight="bold")
    fig.text(0.02, 0.905, f"{where}, {runs} timed runs of each", color=MUTED, fontsize=9.5)
    handles = [
        plt.Line2D([], [], color=c, marker="o", lw=2, ms=7, label=t)
        for c, t in ((GRAY, "Baseline"), (BLUE, "Optimized"))
    ]
    fig.legend(handles=handles, loc="upper right", ncols=2, frameon=False, fontsize=9.5, labelcolor=INK)
    fig.tight_layout(rect=(0, 0, 1, 0.92))
    fig.savefig(target, facecolor="white")


if __name__ == "__main__":
    if len(sys.argv) != 4:
        sys.exit(__doc__)
    main(*sys.argv[1:])
