"""Figures meant for others (mails, the paper): few, each with one message.

run_plots.py draws everything about a run, for the analysis; here only what a reader
outside the project needs, built on the same Run objects:

  overview(run)                  load, replicas of the scaled stages and response time,
                                 on one time axis
  agent(run, stage)              what the agent of a stage saw, what it decided, and the
                                 wait in front of the stage
  jobs_per_replica(runs, stage)  every job of a stage by replica, the runs side by side
                                 with one colour scale
  waits(runs, stages)            mean wait in front of some stages, the runs on one plot

Colours: edge and cloud as in run_plots.py; the runs compared get two other hues, so a
run is never mistaken for a site. Every function takes a `save_to` file path.

    import run_plots as rp, report_plots as rep
    runs = rp.load_runs({"without dispatcher": "results/run1h", "with dispatcher": "results/run1h-dispatcher"})
    rep.overview(runs[1], save_to="overview.png")
"""
import os

import matplotlib.pyplot as plt
import numpy as np
from matplotlib.colors import LinearSegmentedColormap

from run_plots import BIN, GLOBAL_THRESHOLD, INK, MUTED, OBS_COLORS, SITE_COLORS, WINDOW

SCALED = ("ffmpeg2", "deepspeech")
COMPARED = ["#1baf7a", "#6250d6"]   # aqua, violet: the runs compared (validated pair)
SECOND_INK = "#52514e"
# Wait as a single-hue ramp, light to dark (violet, not a site colour).
WAIT_CMAP = LinearSegmentedColormap.from_list("wait", ["#f1effc", "#9085e9", "#3d2fa3"])

STYLE = {"font.size": 11, "axes.titlesize": 12, "axes.titleweight": "bold", "axes.labelsize": 11,
         "legend.fontsize": 10, "xtick.labelsize": 10, "ytick.labelsize": 10}


def _save(fig, save_to):
    fig.tight_layout()
    if save_to:
        os.makedirs(os.path.dirname(save_to) or ".", exist_ok=True)
        fig.savefig(save_to, dpi=200, bbox_inches="tight", facecolor="white")


def _binned(t, values, width, duration, how="mean"):
    """Values grouped by bins of `width` seconds over [0, duration]: NaN where a bin is empty,
    so a line breaks during a pause instead of crossing it."""
    edges = np.arange(0, duration + width, width)
    idx = np.clip(np.digitize(t, edges) - 1, 0, len(edges) - 2)
    out = np.full(len(edges) - 1, np.nan)
    for i in np.unique(idx):
        v = values[idx == i]
        out[i] = v.mean() if how == "mean" else v.sum()
    return (edges[:-1] + width / 2) / 60, out


def _site_of(run, stage):
    sites = run.stages.loc[run.stages["stage"] == stage, "site"].dropna().unique()
    return sites[0] if len(sites) == 1 else "+".join(sorted(sites))


def overview(run, save_to=None, stages=SCALED):
    with plt.rc_context(STYLE):
        fig, (load, reps, resp) = plt.subplots(3, 1, sharex=True, figsize=(10, 7.2),
                                               height_ratios=[1, 1.3, 1.7])
        minutes = run.duration / 60

        t, counts = run.arrivals_per_bin()
        x = (t + BIN / 2) / 60
        load.plot(x, counts, color=MUTED, linewidth=2)
        load.fill_between(x, counts, color=MUTED, alpha=0.2, linewidth=0)
        load.set_ylim(0, None)
        load.set_ylabel("jobs / min")
        load.set_title("Load", loc="left")

        r = run.replicas
        for stage in stages:
            site = _site_of(run, stage)
            s = r[(r["stage"] == stage) & (r["site"] == site)].sort_values("t")
            s = s[(s["t"] >= 0) & (s["t"] <= run.duration)]
            reps.step(s["t"] / 60, s["alive"], where="post", color=SITE_COLORS[site], linewidth=2,
                      label=f"{stage} ({site})")
        reps.set_ylim(0, r.loc[r["stage"].isin(stages), "alive"].max() + 1)
        reps.yaxis.set_major_locator(plt.MaxNLocator(integer=True))
        reps.set_ylabel("replicas")
        reps.set_title("Replicas chosen by the agents", loc="left")
        reps.legend(loc="upper right", ncol=len(stages))

        done = run.completed()
        resp.scatter(done["arrival"] / 60, done["duration"], s=9, color=SITE_COLORS["edge"], alpha=0.35,
                     linewidths=0, label="each job")
        x, mean = _binned(done["arrival"].values, done["duration"].values, WINDOW, run.duration)
        resp.plot(x, mean, color=SITE_COLORS["edge"], linewidth=2, label=f"mean per {WINDOW // 60} min")
        x, service = _binned(done["arrival"].values, done["service_time"].values, WINDOW, run.duration)
        resp.plot(x, service, color=INK, linewidth=1.2, linestyle="--", label="service time only (no waits)")
        resp.axhline(GLOBAL_THRESHOLD, color="#e34948", linewidth=1.2)
        resp.annotate(f"threshold {GLOBAL_THRESHOLD} s", (minutes, GLOBAL_THRESHOLD), xytext=(-4, -4),
                      textcoords="offset points", ha="right", va="top", color=SECOND_INK, fontsize=10)
        resp.set_ylim(0, max(GLOBAL_THRESHOLD, done["duration"].max()) * 1.08)
        resp.set_ylabel("seconds")
        resp.set_title("Response time of the jobs, by arrival", loc="left")
        resp.legend(loc="center")  # in the pause, away from the data
        resp.set_xlabel("minutes from the start")
        resp.set_xlim(0, minutes)
        _save(fig, save_to)


def agent(run, stage="deepspeech", save_to=None):
    site = _site_of(run, stage)
    d = run.agents[(run.agents["stage"] == stage) & (run.agents["site"] == site) & run.agents["action"].notna()]
    d = d[(d["t"] >= 0) & (d["t"] <= run.duration)]
    with plt.rc_context(STYLE):
        fig, (obs, reps, wait) = plt.subplots(3, 1, sharex=True, figsize=(10, 7.2), height_ratios=[1.5, 1, 1])
        for key in ("workload", "utilization", "pressure", "queue_length_dominant"):
            obs.plot(d["t"] / 60, d[f"obs_{key}"], color=OBS_COLORS[key], marker="o", markersize=4,
                     linewidth=1.8, label=key)
        obs.set_ylim(-0.05, 1.1)
        obs.set_ylabel("value (0–1)")
        obs.set_title(f"What the {stage} agent observes (every {WINDOW // 60} min)", loc="left")
        obs.legend(loc="center", ncol=1)  # in the pause, away from the data

        reps.step(d["t"] / 60, d["applied"], where="post", color=SITE_COLORS[site], linewidth=2)
        reps.plot(d["t"] / 60, d["action"], "o", color=SITE_COLORS[site], markersize=5)
        reps.set_ylim(0, d["applied"].max() + 1)
        reps.yaxis.set_major_locator(plt.MaxNLocator(integer=True))
        reps.set_ylabel("replicas")
        reps.set_title("What it decides (dots: decisions)", loc="left")

        s = run.stages[run.stages["stage"] == stage]
        x, w = _binned(s["start"].values, s["wait"].fillna(0).values, 60, run.duration)
        wait.plot(x, w, color=INK, linewidth=1.8)
        wait.set_ylim(0, np.nanmax(w) * 1.15)
        wait.set_ylabel("seconds")
        wait.set_title(f"Mean wait in front of {stage}, per minute", loc="left")
        wait.set_xlabel("minutes from the start")
        wait.set_xlim(0, run.duration / 60)
        _save(fig, save_to)


def jobs_per_replica(runs, stage="deepspeech", save_to=None):
    tables = []
    for run in runs:
        s = run.stages[run.stages["stage"] == stage].copy()
        first = s.groupby("pod")["start"].min().sort_values()
        s["row"] = s["pod"].map({pod: i for i, pod in enumerate(first.index)})
        tables.append((run, s, first))
    vmax = max(s["wait"].max() for _, s, _ in tables)
    rows = max(len(first) for _, _, first in tables)
    with plt.rc_context(STYLE):
        fig, axes = plt.subplots(1, len(runs), figsize=(8 * len(runs), 0.42 * rows + 1.8), squeeze=False,
                                 layout="constrained")
        for ax, (run, s, first) in zip(axes[0], tables):
            dots = ax.scatter(s["start"] / 60, s["row"], c=s["wait"], cmap=WAIT_CMAP, vmin=0, vmax=vmax,
                              s=22, edgecolors=INK, linewidths=0.25)
            labels = [f"from min {max(t, 0) / 60:4.1f}:  {int((s['row'] == i).sum()):3d} jobs"
                      for i, t in enumerate(first.values)]
            ax.set_yticks(range(len(first)), labels)
            ax.set_ylim(rows - 0.5, -0.5)
            ax.grid(axis="y", visible=False)
            ax.set_xlim(0, run.duration / 60)
            ax.set_xlabel("minutes from the start")
            ax.set_title(f"{stage}, {run.name}", loc="left")
        axes[0, 0].set_ylabel("replicas, in order of start")
        fig.colorbar(dots, ax=axes[0].tolist(), label="wait before the job (s)", pad=0.01, fraction=0.03)
        fig.get_layout_engine().set(wspace=0.08)
        if save_to:
            fig.savefig(save_to, dpi=200, bbox_inches="tight", facecolor="white")


def waits(runs, stages=SCALED, save_to=None):
    colors = dict(zip([r.name for r in runs], COMPARED))
    with plt.rc_context(STYLE):
        fig, axes = plt.subplots(1, len(stages), figsize=(6 * len(stages), 3.8), squeeze=False)
        for ax, stage in zip(axes[0], stages):
            for run in runs:
                s = run.stages[run.stages["stage"] == stage]
                x, w = _binned(s["start"].values, s["wait"].fillna(0).values, 60, run.duration)
                ax.plot(x, w, color=colors[run.name], linewidth=2, label=run.name)
            ax.set_title(f"Wait in front of {stage} ({_site_of(runs[0], stage)})", loc="left")
            ax.set_xlabel("minutes from the start")
            ax.set_xlim(0, max(r.duration for r in runs) / 60)
            ax.set_ylim(0, None)
        axes[0, 0].set_ylabel("mean wait per minute (s)")
        axes[0, -1].legend(loc="upper right")
        _save(fig, save_to)
