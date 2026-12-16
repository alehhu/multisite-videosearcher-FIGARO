#!/usr/bin/env python3
"""Summary of a profiling campaign (scripts/run-campaign.sh): one row per run and stage
with the replicas, the jobs and the service time, plus the mean CPU of the stage's pods.

    campaign_summary.py ~/runs/<campaign> [--warmup-minutes 2] [--csv summary.csv]

The service time leaves out the jobs that started in the first `--warmup-minutes` of
each run (fresh pods are slower on their first jobs). CPU: the mean over the run of the
millicores of the stage's pods, from top.csv (one sample per minute per pod).
others_cores: the mean CPU of the server not used by our pods (node.csv, recorded since
the monitor records the whole server): other users, k3s, the system. A run where it is
high was disturbed.
"""

import argparse
import csv
import glob
import os
import statistics
import sys


def read_csv(path):
    if not os.path.exists(path):
        return []
    with open(path) as f:
        return list(csv.DictReader(f))


def replicas_of(run_dir):
    """{stage: n} from the `replicas:` line of the mode in run.yaml."""
    for path in glob.glob(os.path.join(run_dir, "*", "run.yaml")):
        with open(path) as f:
            for line in f:
                if line.strip().startswith("replicas:"):
                    return {k: int(v) for k, v in (p.split("=") for p in line.split(":", 1)[1].split())}
    return {}


def summarize(campaign_dir, warmup_minutes):
    rows = []
    for run_dir in sorted(d for d in glob.glob(os.path.join(campaign_dir, "*")) if os.path.isdir(d)):
        for site_dir in sorted(glob.glob(os.path.join(run_dir, "*", "site_load"))):
            site_dir = os.path.dirname(site_dir)
            stages = read_csv(os.path.join(site_dir, "site_load", "stages.csv"))
            jobs = read_csv(os.path.join(site_dir, "site_load", "jobs.csv"))
            top = read_csv(os.path.join(site_dir, "top.csv"))
            node = read_csv(os.path.join(site_dir, "node.csv"))[1:]   # the first covers no minute
            others = [float(r["cpu_busy_cores"]) - float(r["ours_cores"]) for r in node]
            if not stages:
                continue
            t0 = min(float(j["sent"]) for j in jobs) if jobs else 0.0
            replicas = replicas_of(run_dir)
            for stage in dict.fromkeys(r["stage"] for r in stages):
                values = [float(r["service_time"]) for r in stages
                          if r["stage"] == stage and float(r["start"]) >= t0 + warmup_minutes * 60]
                cpu = [float(r["cpu_millicores"]) for r in top
                       if r["pod"].startswith(f"{stage}-deployment") and r["cpu_millicores"]]
                rows.append({
                    "run": os.path.basename(run_dir), "site": os.path.basename(site_dir), "stage": stage,
                    "replicas": replicas.get(stage, ""),
                    "jobs": sum(1 for j in jobs if j["outcome"] == "completed"),
                    "failed": sum(1 for j in jobs if j["outcome"] != "completed"),
                    "n": len(values),
                    "mean_s": round(statistics.mean(values), 3) if values else "",
                    "std_s": round(statistics.stdev(values), 3) if len(values) > 1 else "",
                    "cpu_mean_m_per_pod": round(statistics.mean(cpu)) if cpu else "",
                    "others_cores": round(statistics.mean(others), 2) if others else "",
                })
    return rows


def main():
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("campaign_dir")
    parser.add_argument("--warmup-minutes", type=float, default=2.0)
    parser.add_argument("--csv", help="also write the rows here (default: <campaign_dir>/summary.csv)")
    args = parser.parse_args()
    rows = summarize(args.campaign_dir, args.warmup_minutes)
    if not rows:
        sys.exit(f"no run with site_load results in {args.campaign_dir}")
    fields = list(rows[0])
    with open(args.csv or os.path.join(args.campaign_dir, "summary.csv"), "w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=fields)
        w.writeheader()
        w.writerows(rows)
    widths = {k: max(len(k), *(len(str(r[k])) for r in rows)) for k in fields}
    print("  ".join(k.ljust(widths[k]) for k in fields))
    for r in rows:
        print("  ".join(str(r[k]).ljust(widths[k]) for k in fields))


if __name__ == "__main__":
    main()
