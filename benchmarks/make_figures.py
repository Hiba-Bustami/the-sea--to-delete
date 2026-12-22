"""Turns benchmarks/results/*.csv into the paper's figure and tables.

    pip install matplotlib && python benchmarks/make_figures.py
"""
import csv
from pathlib import Path

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt

here = Path(__file__).parent
paper = here.parent / "paper"
sketch = [{k: float(v) for k, v in r.items()} for r in csv.DictReader(open(here / "results/sketch.csv"))]
load = [{k: float(v) for k, v in r.items()} for r in csv.DictReader(open(here / "results/load.csv"))]

# ---------------------------------------------------------------- figure: error against memory
plt.rcParams.update({"font.family": "serif", "font.size": 8, "axes.spines.top": False, "axes.spines.right": False})
fig, ax = plt.subplots(figsize=(3.35, 2.15))
kb = [r["sketch_bytes"] / 1024 for r in sketch]
ax.plot(kb, [r["bound"] for r in sketch], "--", color="#666666", lw=1.2, label="Accepted error, $\\varepsilon N$")
ax.plot(kb, [r["max_error"] for r in sketch], "-s", color="#f47230", lw=1.6, ms=4, label="Largest error")
ax.plot(kb, [max(r["mean_error"], 0.01) for r in sketch], "-o", color="#257de0", lw=1.6, ms=4, label="Mean error")
chosen = next(r for r in sketch if r["epsilon"] == 0.001)
ax.axvline(chosen["sketch_bytes"] / 1024, color="#bbbbbb", lw=0.8, zorder=0)
ax.set(xscale="log", yscale="log", xlabel="Sketch size (KB)", ylabel="Overcount (events)")
ax.text(chosen["sketch_bytes"] / 1024 * 1.08, ax.get_ylim()[1] * 0.35, "$\\varepsilon=0.001$", fontsize=7.5)
ax.grid(axis="y", color="#e8e8e8", lw=0.6)
ax.legend(frameon=False, fontsize=7, loc="lower left")
fig.tight_layout(pad=0.3)
fig.savefig(paper / "sketch_error.pdf")

# ---------------------------------------------------------------- tables
def rows(name: str, lines: list[str]) -> None:
    (paper / name).write_text("% made by benchmarks/make_figures.py\n" + "\n".join(lines) + "\n")

rows("table_sketch.tex", [
    f"{r['epsilon']:g} & {r['width']:,.0f} & {r['sketch_bytes'] / 1024:,.1f} & {r['sketch_ms']:.0f} & "
    f"{r['mean_error']:,.1f} & {r['top10_error_pct']:.2f} & {r['top10_recall']:.0f}/10 \\\\"
    for r in sketch if r["epsilon"] in (0.05, 0.01, 0.005, 0.001, 0.0002)
] + ["\\midrule", f"Exact & -- & {chosen['exact_bytes'] / 1024:,.0f} & {chosen['exact_ms']:.0f} & 0 & 0 & 10/10 \\\\"])
rows("table_load.tex", [
    f"{r['target_rate']:,.0f} & {r['stored_per_s']:,.0f} & {r['latency_p50_s']:.1f} & {r['latency_p95_s']:.1f} & "
    f"{r['trend_batch_s']:.1f} & {r['trend_state_kb']:,.0f} \\\\" for r in load])
print("\n".join(str(r) for r in sketch + load))
