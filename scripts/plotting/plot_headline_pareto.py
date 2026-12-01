"""Headline figure: three pairwise Pareto frontiers over branch cost, data cost
and storage, one point per system, from a macrobench sweep.

    python scripts/plotting/plot_headline_pareto.py --run-dir run_stats/macro_20261110 \
        --outdir figures/macro_20261110 [--norm log01|lin01|ratio] [--policy worst_valid|valid_only|measured]
        [--storage peak|retained] [--scenarios a,b,...] [--no-spine-in-data] [--name headline_pareto]

Per scenario and system, branch cost is the summed latency of the branch
operations (worker-seconds), data cost the summed latency of the data
operations (S5's spine traffic included by default, as in the RQ3 bars),
and storage the peak of the 5 s samples minus the after-setup reading
(``--storage retained``: the after-GC reading minus after-setup, clipped at
1 MB). Each value is divided by the best valid system's in that scenario and
the ratios are geometric-averaged over the scenarios. A cell that ended at an
unsupported operation or failed a check is scored at the worst valid system's
ratio (``--policy worst_valid``), dropped (``valid_only``) or taken as measured
(``measured``). Axes: ``log01`` (default) rescales each axis to 0 = worst
system, 1 = best in log space; ``lin01`` interpolates the ratios linearly;
``ratio`` keeps the raw slowdowns on log2 axes.

Layout: the lower triangle of a 2x2 grid (data vs branch, storage vs branch,
storage vs data) with the key in the empty cell. Every system has one marker
style; a dashed staircase is the panel's Pareto frontier; an asterisk marks a
system with at least one failed scenario. Writes <name>.png, .pdf and .json
(values, frontiers, 0-1 scores, and the systems not dominated on all three
axes jointly).
"""

import argparse
import glob
import json
import os
import sys

sys.path.insert(0, os.path.dirname(__file__))

import matplotlib  # noqa: E402
matplotlib.use("Agg")
matplotlib.rcParams["pdf.fonttype"] = 42
import matplotlib.pyplot as plt  # noqa: E402
import numpy as np  # noqa: E402
import pandas as pd  # noqa: E402
from matplotlib.lines import Line2D  # noqa: E402
from matplotlib.ticker import FuncFormatter  # noqa: E402

from plot_macro_cost import NAMES, load  # noqa: E402
from plot_micro_stories import MARKERS  # noqa: E402
from plot_micro_tradeoff import WU_AXIS, WU_COLORS, WU_GRID, WU_INK, WU_NOTE, WU_TICK  # noqa: E402

ORDER = ["Doltgres", "Dolt", "Chronos", "MatrixOne", "file_copy", "SeekDB", "Neon"]
SCENARIOS = ["rl_env", "context_mgmt", "multi_agent", "dev_agent", "ops_agent", "data_agent"]
SPINE_IN_DATA = {"ops_agent"}
# Marker area factors so every shape shows about the same ink (matplotlib
# sizes markers by bounding box: a triangle or diamond covers half a square).
AREA = {"o": 1.0, "s": 0.82, "^": 1.45, "v": 1.45, "D": 1.3, "P": 1.35, "X": 1.4}
AXIS_LABEL = {"branch": "Branch ops", "data": "Data ops", "peak": "Storage added", "retained": "Storage retained"}
FRONT_COLOR = "#9a9892"


def table(run_dir):
    """One row per (scenario, system): branch_s, data_s (spine folded into S5),
    peak and retained storage growth in MB, and whether the cell is valid."""
    t, _ = load(run_dir)
    rows = []
    for f in sorted(glob.glob(os.path.join(run_dir, "*", "*_e2e_stats.json"))):
        d = json.load(open(f))
        st = d.get("storage", {})
        p = st.get("points", {})
        setup = p.get("after_setup") or 0
        samples = [s[1] for s in st.get("samples", []) if s[1]]
        peak = max(samples) if samples else p.get("after_workflow", setup)
        rows.append({"scenario": d["scenario"], "backend": NAMES.get(d["backend"], d["backend"]),
                     "peak_mb": (peak - setup) / 2 ** 20,
                     "retained_mb": ((p.get("after_gc") or p.get("after_workflow") or setup) - setup) / 2 ** 20})
    t = t.merge(pd.DataFrame(rows), on=["scenario", "backend"])
    t["valid"] = t["invalid"].eq("")
    t["data_eff_s"] = t["data_s"] + np.where(t["scenario"].isin(SPINE_IN_DATA), t["spine_s"], 0.0)
    t["retained_mb"] = t["retained_mb"].clip(lower=1.0)
    return t


def geomeans(t, systems, scenarios, col, policy):
    """Per system, the geometric mean over scenarios of value / best valid value."""
    out = {}
    for b in systems:
        vals = []
        for sc in scenarios:
            g = t[t.scenario == sc]
            gv = g[g.valid]
            best = gv[col].min()
            r = g[g.backend == b].iloc[0]
            if r.valid:
                vals.append(max(r[col] / best, 1e-3))
            elif policy == "worst_valid":
                vals.append(gv[col].max() / best)
            elif policy == "measured":
                vals.append(max(r[col] / best, 1e-3))
        out[b] = float(np.exp(np.mean(np.log(vals))))
    return out


def frontier(pts, maximize):
    """Names on the 2D Pareto frontier of ``pts`` ({name: (x, y)}), sorted by x."""
    def dominates(p, q):
        if maximize:
            return p[0] >= q[0] and p[1] >= q[1] and p != q
        return p[0] <= q[0] and p[1] <= q[1] and p != q
    nd = [a for a in pts if not any(dominates(pts[b], pts[a]) for b in pts if b != a)]
    return sorted(nd, key=lambda n: pts[n][0])


def nondominated3(d):
    return [a for a in d if not any(all(d[b][i] <= d[a][i] for i in range(3)) and d[b] != d[a] for b in d if b != a)]


def staircase(ax, pts, names, maximize):
    """Boundary of the region the frontier dominates: toward the lower left
    with 0-1 scores (higher is better), toward the upper right with ratios."""
    if maximize:
        xs, ys = [ax.get_xlim()[0]], [pts[names[0]][1]]
        for i, n in enumerate(names):
            x, y = pts[n]
            xs.append(x); ys.append(y)
            if i + 1 < len(names):
                xs.append(x); ys.append(pts[names[i + 1]][1])
        xs.append(pts[names[-1]][0]); ys.append(ax.get_ylim()[0])
    else:
        xs, ys = [], []
        for i, n in enumerate(names):
            x, y = pts[n]
            if i == 0:
                xs.append(x); ys.append(y)
            else:
                xs += [x, x]; ys += [ys[-1], y]
        xs = [xs[0]] + xs + [ax.get_xlim()[1]]; ys = [ax.get_ylim()[1]] + ys + [ys[-1]]
    ax.plot(xs, ys, color=FRONT_COLOR, lw=1.0, ls=(0, (3, 2)), zorder=1)


def _style(ax):
    for s in ("top", "right"):
        ax.spines[s].set_visible(False)
    for s in ("left", "bottom"):
        ax.spines[s].set_color(WU_AXIS); ax.spines[s].set_linewidth(0.8)
    ax.tick_params(colors=WU_TICK, labelsize=7, length=3, width=0.6)
    ax.grid(True, color=WU_GRID, lw=0.6); ax.set_axisbelow(True)


def _pow2_ticks(hi):
    ticks, v = [1], 1
    while v * 2 <= hi * 1.5:
        v *= 2; ticks.append(v)
    return ticks


def plot(t, out, norm="log01", policy="worst_valid", storage="peak", scenarios=None, spine_in_data=True):
    scenarios = [s for s in (scenarios or SCENARIOS) if (t.scenario == s).any()]
    systems = [b for b in ORDER if all(((t.scenario == s) & (t.backend == b)).any() for s in scenarios)]
    skipped = sorted(set(t.backend) - set(systems))
    data_col = "data_eff_s" if spine_in_data else "data_s"
    storage_col = {"peak": "peak_mb", "retained": "retained_mb"}[storage]
    raw = {"branch": geomeans(t, systems, scenarios, "branch_s", policy),
           "data": geomeans(t, systems, scenarios, data_col, policy),
           "storage": geomeans(t, systems, scenarios, storage_col, policy)}
    failed = {b: int((~t[t.backend == b].valid).sum()) for b in systems}
    nd3 = nondominated3({b: (raw["branch"][b], raw["data"][b], raw["storage"][b]) for b in systems})
    maximize = norm != "ratio"
    names = {"branch": AXIS_LABEL["branch"], "data": AXIS_LABEL["data"], "storage": AXIS_LABEL[storage]}
    if maximize:
        dims = {}
        for k, v in raw.items():
            lo, hi = min(v.values()), max(v.values())
            if hi <= lo:
                dims[k] = {b: 1.0 for b in v}
            elif norm == "log01":
                dims[k] = {b: 1 - np.log(v[b] / lo) / np.log(hi / lo) for b in v}
            else:
                dims[k] = {b: 1 - (v[b] - lo) / (hi - lo) for b in v}
        lim = {k: (-0.06, 1.06) for k in raw}
        ticks = {k: [0, 0.25, 0.5, 0.75, 1] for k in raw}
    else:
        dims = raw
        lim = {k: (0.8, max(v.values()) * 1.6) for k, v in raw.items()}
        ticks = {k: _pow2_ticks(max(v.values())) for k, v in raw.items()}
        names = {k: n + ": slowdown vs. best" for k, n in names.items()}
    mk = {b: (MARKERS[b] if isinstance(MARKERS[b], str) else MARKERS[b][0]) for b in systems}

    fig = plt.figure(figsize=(3.5, 3.55))
    gs = fig.add_gridspec(2, 2, left=0.17, right=0.985, bottom=0.185 if maximize else 0.145, top=0.985,
                          wspace=0.12, hspace=0.12)
    ax_bd = fig.add_subplot(gs[0, 0])
    ax_bs = fig.add_subplot(gs[1, 0], sharex=ax_bd)
    ax_ds = fig.add_subplot(gs[1, 1], sharey=ax_bs)
    ax_key = fig.add_subplot(gs[0, 1]); ax_key.axis("off")
    ratio_fmt = FuncFormatter(lambda v, _: f"{v:g}×")
    x01 = FuncFormatter(lambda v, _: {0: "0\nworst", 1: "1\nbest"}.get(round(v, 2), f"{v:g}"))
    y01 = FuncFormatter(lambda v, _: {0: "worst 0", 1: "best 1"}.get(round(v, 2), f"{v:g}"))
    fronts = {}
    for ax, xk, yk in [(ax_bd, "branch", "data"), (ax_bs, "branch", "storage"), (ax_ds, "data", "storage")]:
        if maximize:
            ax.xaxis.set_major_formatter(x01); ax.yaxis.set_major_formatter(y01)
        else:
            ax.set_xscale("log", base=2); ax.set_yscale("log", base=2)
            ax.xaxis.set_major_formatter(ratio_fmt); ax.yaxis.set_major_formatter(ratio_fmt)
        ax.set_xlim(*lim[xk]); ax.set_ylim(*lim[yk])
        ax.set_xticks(ticks[xk]); ax.set_yticks(ticks[yk])
        pts = {b: (dims[xk][b], dims[yk][b]) for b in systems}
        fr = frontier(pts, maximize)
        fronts[f"{xk}-{yk}"] = fr
        staircase(ax, pts, fr, maximize)
        for b in systems:
            ax.scatter([pts[b][0]], [pts[b][1]], s=32 * AREA.get(mk[b], 1.0), marker=mk[b], color=WU_COLORS[b],
                       edgecolors="white", linewidths=0.6, zorder=4)
        _style(ax)
    ax_bd.tick_params(labelbottom=False); ax_ds.tick_params(labelleft=False)
    ax_bd.set_ylabel(names["data"], fontsize=7.2, fontweight="bold", color=WU_INK)
    ax_bs.set_ylabel(names["storage"], fontsize=7.2, fontweight="bold", color=WU_INK)
    ax_bs.set_xlabel(names["branch"], fontsize=7.2, fontweight="bold", color=WU_INK)
    ax_ds.set_xlabel(names["data"], fontsize=7.2, fontweight="bold", color=WU_INK)

    handles = [Line2D([], [], marker=mk[b], color=WU_COLORS[b], markerfacecolor=WU_COLORS[b], markeredgecolor="white",
                      markeredgewidth=0.6, ls="none", ms=5.0 * AREA.get(mk[b], 1.0) ** 0.5) for b in systems]
    labels = [b + ("*" if failed[b] else "") for b in systems]
    leg = ax_key.legend(handles, labels, loc="upper left", bbox_to_anchor=(-0.02, 1.03), fontsize=6.2, frameon=False,
                        handletextpad=0.3, labelspacing=0.16, borderaxespad=0)
    for txt, b in zip(leg.get_texts(), systems):
        txt.set_color(WU_COLORS[b])
    span = f"S{SCENARIOS.index(scenarios[0]) + 1}–S{SCENARIOS.index(scenarios[-1]) + 1}" if len(scenarios) > 1 else scenarios[0]
    star = {"worst_valid": "*: a failed scenario, scored at the\nworst valid system's cost.",
            "valid_only": "*: a failed scenario, left out of\nthat system's mean.",
            "measured": "*: a failed scenario, scored as\nmeasured (a lower bound)."}[policy]
    if maximize:
        how = "log" if norm == "log01" else "linear"
        note = f"Geometric mean over {span};\n0 = worst system, 1 = best, {how} scale.\n{star}"
    else:
        note = f"Geometric mean over {span}.\n{star}"
    ax_key.text(-0.02, 0.36, note, transform=ax_key.transAxes, fontsize=5.6, color=WU_NOTE, va="top", linespacing=1.3)
    fy = 0.012
    fig.add_artist(Line2D([0.05, 0.11], [fy, fy], color=FRONT_COLOR, lw=1.0, ls=(0, (3, 2)), transform=fig.transFigure))
    fig.text(0.125, fy, "frontier of the panel", fontsize=5.8, color=WU_NOTE, va="center")
    fig.savefig(out + ".png", dpi=220)
    fig.savefig(out + ".pdf")
    plt.close(fig)
    report = {"run_dir": None, "scenarios": scenarios, "systems": systems, "skipped_systems": skipped, "norm": norm,
              "policy": policy, "storage": storage, "spine_in_data": spine_in_data,
              "slowdown_vs_best": {b: {k: raw[k][b] for k in raw} for b in systems},
              "scores": {b: {k: dims[k][b] for k in dims} for b in systems} if maximize else None,
              "failed_cells": failed, "frontiers": fronts, "nondominated_all_three": nd3}
    return report


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--run-dir", required=True)
    ap.add_argument("--outdir", required=True)
    ap.add_argument("--name", default="headline_pareto")
    ap.add_argument("--norm", default="log01", choices=["log01", "lin01", "ratio"])
    ap.add_argument("--policy", default="worst_valid", choices=["worst_valid", "valid_only", "measured"])
    ap.add_argument("--storage", default="peak", choices=["peak", "retained"])
    ap.add_argument("--scenarios", default=None, help="comma-separated subset of " + ",".join(SCENARIOS))
    ap.add_argument("--no-spine-in-data", action="store_true", help="exclude S5's spine traffic from its data cost")
    a = ap.parse_args()
    os.makedirs(a.outdir, exist_ok=True)
    t = table(a.run_dir)
    scen = a.scenarios.split(",") if a.scenarios else None
    out = os.path.join(a.outdir, a.name)
    rep = plot(t, out, norm=a.norm, policy=a.policy, storage=a.storage, scenarios=scen, spine_in_data=not a.no_spine_in_data)
    rep["run_dir"] = a.run_dir
    json.dump(rep, open(out + ".json", "w"), indent=1)
    print("wrote", out + ".png", "and .pdf, .json")
    for b in rep["systems"]:
        v = rep["slowdown_vs_best"][b]
        print(f"  {b:10s} branch {v['branch']:6.2f}x  data {v['data']:5.2f}x  storage {v['storage']:6.1f}x"
              + ("  *" if rep["failed_cells"][b] else ""))
    print("  frontiers:", rep["frontiers"])
    print("  not dominated on all three:", rep["nondominated_all_three"])
    if rep["skipped_systems"]:
        print("  skipped (missing cells):", rep["skipped_systems"])


if __name__ == "__main__":
    main()
