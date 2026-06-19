#!/usr/bin/env python3
"""Render the six benchmark charts from results/summary.json.

The Rust compactor emits the summary; this small helper draws the figures.
Palette 'Columnar Slate', unique to this repo.
Usage: python viz/render_charts.py [results_dir]
"""

from __future__ import annotations

import json
import sys
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt

_COLORS = ["#22333B", "#3E5C76", "#5E8B9E", "#94B0BE", "#E0A458", "#C44E4E"]
_BG, _GRID, _ACCENT, _OK = "#F2F4F4", "#D8DEDE", "#C44E4E", "#3F7D5A"
_SHORT = {
    "ingested_small_files": "ingested\n(120 files)",
    "compacted_unsorted": "compacted\nunsorted",
    "compacted_sorted_lowcard": "compacted\nsort: category",
    "compacted_sorted_highcard": "compacted\nsort: id",
}


def _style() -> None:
    matplotlib.rcParams.update(
        {
            "figure.facecolor": _BG, "axes.facecolor": _BG, "savefig.facecolor": _BG,
            "axes.edgecolor": _GRID, "axes.grid": True, "grid.color": _GRID,
            "grid.alpha": 0.7, "font.size": 10, "axes.titlesize": 13,
        }
    )


def main() -> None:
    results = Path(sys.argv[1] if len(sys.argv) > 1 else "results")
    summary = json.loads((results / "summary.json").read_text())
    out = results / "figures"
    out.mkdir(parents=True, exist_ok=True)
    _style()

    sc = summary["scenarios"]
    names = [_SHORT.get(s["scenario"], s["scenario"]) for s in sc]
    pred = summary["predicate"]

    def bar(vals, title, ylabel, fname, accent_min=False, fmt="{:,.0f}", scale=1.0):
        fig, ax = plt.subplots(figsize=(7.8, 4.6))
        v = [x / scale for x in vals]
        pick = (min if accent_min else max)(range(len(v)), key=lambda i: v[i])
        cols = [_ACCENT if i == pick else _COLORS[1] for i in range(len(v))]
        b = ax.bar(names, v, color=cols)
        ax.set(ylabel=ylabel, title=title)
        for bar_, val in zip(b, v, strict=True):
            ax.text(bar_.get_x() + bar_.get_width() / 2, val, fmt.format(val),
                    ha="center", va="bottom", fontsize=8)
        fig.tight_layout()
        fig.savefig(out / fname, dpi=130)
        plt.close(fig)

    bar([s["total_bytes"] for s in sc], "Total size on disk", "MB", "chart_1.png",
        accent_min=True, fmt="{:.1f}", scale=1e6)
    bar([s["files"] for s in sc], "File count (the small-file problem)", "files", "chart_2.png",
        accent_min=True)
    bar([s["row_groups"] for s in sc], "Row-group count", "row groups", "chart_3.png",
        accent_min=True)
    bar([s["scanned_row_groups"] for s in sc],
        f"Row groups scanned for `category = {pred}`", "row groups", "chart_4.png",
        accent_min=True)
    bar([s["scanned_bytes"] for s in sc],
        f"Data read for `category = {pred}` (predicate pushdown)", "MB", "chart_5.png",
        accent_min=True, fmt="{:.1f}", scale=1e6)

    # 6. scan fraction: scanned bytes / total bytes per scenario.
    fig, ax = plt.subplots(figsize=(7.8, 4.6))
    frac = [s["scanned_bytes"] / max(1, s["total_bytes"]) for s in sc]
    pick = min(range(len(frac)), key=lambda i: frac[i])
    cols = [_OK if i == pick else _COLORS[2] for i in range(len(frac))]
    b = ax.bar(names, frac, color=cols)
    ax.set(ylabel="fraction of file read", title="Fraction of the file a filtered scan must read")
    for bar_, val in zip(b, frac, strict=True):
        ax.text(bar_.get_x() + bar_.get_width() / 2, val, f"{val*100:.0f}%",
                ha="center", va="bottom", fontsize=8)
    fig.tight_layout()
    fig.savefig(out / "chart_6.png", dpi=130)
    plt.close(fig)
    print(f"wrote 6 charts to {out}")


if __name__ == "__main__":
    main()
