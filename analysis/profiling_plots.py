"""Figures of the profiling campaigns (scripts/run-campaign.sh): how the service time of each
stage changes with the replicas running on its site.

  load(dirs)                         one row per run and stage, from campaign_summary.py, plus
                                     `cores`: the replicas of all stages of that run (one core
                                     each)
  service_time(rows, site)           mean service time (± one std) against the replicas of the
                                     stage, with the mean demand of the training environment
  slowdown(rows)                     service time relative to the run with the fewest cores
                                     busy, against the cores taken by all the replicas of the
                                     site: the two sites on one plot

The training environment (Pozzani) assumes a service time that does not depend on the
replicas; slowdown() shows how far each site is from it.

    import profiling_plots as pp
    rows = pp.load(["results/campaigns/milan-profiling-...", "results/campaigns/modena-profiling-..."])
    pp.service_time(rows, "cloud", save_to="service-cloud.png")
"""
import os
import sys
from collections import defaultdict

import matplotlib.pyplot as plt

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "scripts"))
from campaign_summary import summarize  # noqa: E402

STAGES = ("ffmpeg0", "librosa", "ffmpeg1", "ffmpeg2", "deepspeech", "grep")
# Categorical slots in fixed order, one per stage (validated default palette).
STAGE_COLORS = {"ffmpeg0": "#257de0", "librosa": "#f47230", "ffmpeg1": "#00b894",
                "ffmpeg2": "#6a4ce2", "deepspeech": "#ee7fac", "grep": "#008a17"}
# Mean demand of each stage in the training environment (figaro/systemfiles), seconds.
TRAINING_DEMAND = {"ffmpeg0": 0.4, "librosa": 1.2, "ffmpeg1": 0.42, "ffmpeg2": 18.6,
                   "deepspeech": 20.7, "grep": 0.03}
SITE_NAMES = {"edge": "Modena (edge)", "cloud": "Milan (cloud)"}
INK, MUTED = "#191919", "#666666"
STYLE = {"font.size": 11, "axes.titlesize": 12, "axes.titleweight": "bold", "axes.labelsize": 11,
         "legend.fontsize": 10, "xtick.labelsize": 10, "ytick.labelsize": 10,
         "axes.edgecolor": MUTED, "axes.labelcolor": INK, "xtick.color": MUTED, "ytick.color": MUTED}


def load(dirs, warmup_minutes=2.0):
    rows = []
    for d in dirs:
        campaign = os.path.basename(os.path.normpath(d))
        found = summarize(d, warmup_minutes)
        cores = defaultdict(int)
        for r in found:
            cores[r["run"]] += int(r["replicas"] or 0)
        for r in found:
            if r["mean_s"] != "":
                rows.append({**r, "campaign": campaign, "cores": cores[r["run"]]})
    return rows


def _save(fig, save_to):
    fig.tight_layout()
    if save_to:
        fig.savefig(save_to, dpi=200, bbox_inches="tight", facecolor="white")
    return fig


def _axes(ax):
    ax.spines[["top", "right"]].set_visible(False)
    ax.grid(axis="y", color="#e6e6e6", linewidth=0.8)
    ax.set_axisbelow(True)


def _by_replicas(rows):
    """Runs with the same replicas of the stage pooled, weighted by their jobs: x, mean, std."""
    groups = defaultdict(list)
    for r in rows:
        groups[int(r["replicas"])].append((int(r["n"]), float(r["mean_s"]), float(r["std_s"] or 0)))
    x, y, e = [], [], []
    for n_rep in sorted(groups):
        g = groups[n_rep]
        total = sum(n for n, _, _ in g)
        mean = sum(n * m for n, m, _ in g) / total
        var = sum(n * (sd ** 2 + (m - mean) ** 2) for n, m, sd in g) / total
        x.append(n_rep), y.append(mean), e.append(var ** 0.5)
    return x, y, e


def service_time(rows, site, stages=None, save_to=None):
    """One panel per stage (their scales differ by two orders of magnitude)."""
    stages = [s for s in (stages or STAGES) if any(r["site"] == site and r["stage"] == s for r in rows)]
    with plt.rc_context(STYLE):
        fig, axes = plt.subplots(1, len(stages), figsize=(3.6 * len(stages), 3.4), squeeze=False)
        for ax, stage in zip(axes[0], stages):
            x, y, e = _by_replicas([r for r in rows if r["site"] == site and r["stage"] == stage])
            color = STAGE_COLORS[stage]
            ax.errorbar(x, y, yerr=e, color=color, linewidth=2, marker="o", markersize=6,
                        markeredgecolor="white", markeredgewidth=1.5, capsize=3, elinewidth=1)
            ax.axhline(TRAINING_DEMAND[stage], color=MUTED, linestyle="--", linewidth=1)
            # The label goes at the end of the line where it does not cover the data: below the
            # line where the data runs above it, above the line otherwise.
            demand = TRAINING_DEMAND[stage]
            last = max(range(len(x)), key=lambda i: x[i])
            first = min(range(len(x)), key=lambda i: x[i])
            if y[last] > demand:
                at, ha, dy, va = 0.98, "right", -4, "top"
            elif y[first] > demand:
                at, ha, dy, va = 0.02, "left", -4, "top"
            else:
                at, ha, dy, va = 0.98, "right", 4, "bottom"
            ax.annotate("training environment", (at, demand), xycoords=ax.get_yaxis_transform(),
                        xytext=(0, dy), textcoords="offset points", ha=ha, va=va,
                        color=MUTED, fontsize=9)
            ax.set_title(stage, loc="left")
            ax.set_xlabel("replicas of the stage")
            ax.set_xticks(sorted(set(x)))
            ax.set_ylim(0, max(max(y) + max(e), TRAINING_DEMAND[stage]) * 1.15)
            _axes(ax)
        axes[0][0].set_ylabel("service time (s), mean ± std")
        fig.suptitle(f"{SITE_NAMES.get(site, site)}: service time against replicas",
                     x=0.01, ha="left", fontweight="bold", color=INK)
        return _save(fig, save_to)


def slowdown(rows, stages=("ffmpeg0", "librosa", "ffmpeg1", "ffmpeg2", "deepspeech"), save_to=None):
    """Mean service time over the one of the same stage in the run with the fewest cores busy."""
    with plt.rc_context(STYLE):
        fig, ax = plt.subplots(figsize=(7, 4))
        for stage in stages:
            pts = sorted((r["cores"], float(r["mean_s"]), r["site"]) for r in rows if r["stage"] == stage)
            if not pts:
                continue
            base = pts[0][1]
            x = [p[0] for p in pts]
            y = [100 * (p[1] / base - 1) for p in pts]
            ax.plot(x, y, color=STAGE_COLORS[stage], linewidth=2, marker="o", markersize=6,
                    markeredgecolor="white", markeredgewidth=1.5,
                    label=f"{stage} ({'Modena' if pts[0][2] == 'edge' else 'Milan'})")
        ax.axhline(0, color=MUTED, linewidth=1)
        full = [r for r in rows if r["site"] == "edge" and r["cores"] >= 15 and r["stage"] == "librosa"]
        if full:
            r = full[0]
            base = min((q for q in rows if q["stage"] == "librosa"), key=lambda q: q["cores"])
            ax.annotate("all Modena cores taken:\nlibrosa irregular", (r["cores"], 100 * (float(r["mean_s"]) / float(base["mean_s"]) - 1)),
                        xytext=(10, -40), textcoords="offset points", ha="left", va="top", color=MUTED,
                        fontsize=9, arrowprops=dict(arrowstyle="-", color=MUTED, linewidth=0.8))
        ax.set_xlabel("cores taken by the replicas of all stages on the site")
        ax.set_ylabel("slower than with the fewest replicas (%)")
        ax.set_title("Service time grows with the replicas running together", loc="left")
        ax.legend(frameon=False, loc="upper left")
        _axes(ax)
        return _save(fig, save_to)
