#!/usr/bin/env python3
"""Summary of a profiling campaign (scripts/run-campaign.sh): one row per run and stage
with the replicas, the jobs and the service time, plus the mean CPU of the stage's pods.

    campaign_summary.py ~/runs/<campaign> [--warmup-minutes 2] [--csv summary.csv]

The service time leaves out the jobs that started in the first `--warmup-minutes` of
each run (fresh pods are slower on their first jobs). CPU: the mean over the run of the
millicores of the stage's pods, from top.csv (one sample per minute per pod).

The load of the whole server, from node.csv (mean over the run, in cores):
  others_cores      CPU busy outside every pod, k3s and the hypervisor: processes of other
                    users (and our own client, if it runs there). Near 0 on a machine of
                    our own; a run where it is higher was disturbed.
  other_pods_cores  CPU of the pods that are not in our namespace (k3s system pods, other
                    users' pods), from the cgroup of all pods minus `kubectl top`: the two
                    are sampled differently, so a few tenths either way are noise.
  steal_cores       CPU time the hypervisor gave to other virtual machines while ours
                    wanted it: contention on the physical host, which the VM cannot see
                    otherwise.
  busy_not_ours_cores  busy minus `kubectl top` of our pods, as recorded before the split
                    (k3s, system pods and steal included): the only one for older runs.
The first three are empty for runs recorded before the monitor split the load.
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


def _mean(values):
    return round(statistics.mean(values), 2) if values else ""


def server_load(node):
    """The load columns (see the docstring) from the rows of node.csv."""
    busy_not_ours = [float(r["cpu_busy_cores"]) - float(r["ours_cores"]) for r in node]
    split = [r for r in node if r.get("pods_cores") and r.get("k3s_cores") and r.get("steal_cores")]
    others = [float(r["cpu_busy_cores"]) - float(r["pods_cores"]) - float(r["k3s_cores"])
              - float(r["steal_cores"]) for r in split]
    other_pods = [float(r["pods_cores"]) - float(r["ours_cores"]) for r in split]
    steal = [float(r["steal_cores"]) for r in split]
    return {"others_cores": _mean(others), "other_pods_cores": _mean(other_pods),
            "steal_cores": _mean(steal), "busy_not_ours_cores": _mean(busy_not_ours)}


def summarize(campaign_dir, warmup_minutes):
    rows = []
    for run_dir in sorted(d for d in glob.glob(os.path.join(campaign_dir, "*")) if os.path.isdir(d)):
        for site_dir in sorted(glob.glob(os.path.join(run_dir, "*", "site_load"))):
            site_dir = os.path.dirname(site_dir)
            stages = read_csv(os.path.join(site_dir, "site_load", "stages.csv"))
            jobs = read_csv(os.path.join(site_dir, "site_load", "jobs.csv"))
            top = read_csv(os.path.join(site_dir, "top.csv"))
            node = read_csv(os.path.join(site_dir, "node.csv"))[1:]   # the first covers no minute
            load = server_load(node)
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
                    **load,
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
