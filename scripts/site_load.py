#!/usr/bin/env python3
"""Load one site alone, for profiling: keep a fixed number of jobs in its stages and
record the service time of every stage.

    site_load.py --broker localhost:31883 --site cloud --concurrency 18 --minutes 20 \\
        --out ~/runs/<run>/cloud/site_load

The stages loaded are those the placement in force puts on this site; they must be
consecutive (e.g. ffmpeg2, deepspeech, grep with placements/split-ffmpeg1.yaml). The jobs
enter the first of them directly, as if the previous stage had run on the other site, so
that stage takes its input from the seed. When a job leaves the last of them (towards the
other site, or to the gateway's done topic) this tool takes it from the broker of this
site: run it with the link to the other site DOWN (scripts/prepare-run.sh --isolated),
otherwise the jobs would also reach the other site.

Closed loop: `--concurrency` jobs are always in the site; a new one is sent when one
comes out. After `--minutes` no new job is sent and the tool waits for the ones still
inside (at most `--grace-minutes`). It writes <out>/jobs.csv (one row per job) and
<out>/stages.csv (one row per job and stage: service time, wait, seed copy, pod), and
prints the mean service time per stage, leaving out the first `--warmup-minutes`.
"""

import argparse
import csv
import json
import os
import statistics
import sys
import threading
import time
import uuid

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "common"))
import multisite  # noqa: E402
from multisite import GROUPS, STAGES, Placement  # noqa: E402


def local_stages(placement, site):
    """The stages on `site`, checked to be one consecutive block."""
    here = [s for s in STAGES if placement.site_of(s) == site]
    if not here:
        raise SystemExit(f"the placement in force (v{placement.version}) puts no stage on {site}")
    first = STAGES.index(here[0])
    if here != STAGES[first:first + len(here)]:
        raise SystemExit(f"the stages on {site} are not consecutive: {here}")
    return here


def exit_topics(placement, site, last):
    """Where a job goes after the last local stage, and where failed jobs go."""
    _, topic = placement.destination(last)
    return [topic, multisite.dlq_topic(placement.gateway)]


def job_message(job, placement, site, first):
    """A job entering `first` as if the previous stage had run on the other site."""
    other = next(s for s in multisite.SITES if s != site)
    msg = {"dir": job, "find_str": "depression",
           "timestamps": {"load_sent": time.time()},
           "sites": {"gateway": placement.gateway},
           "placement_versions": {"gateway": placement.version}}
    previous = multisite.previous_stage(first)
    if previous is not None:
        msg["sites"][previous] = other   # the first local stage copies its input from the seed
    return msg


def stage_rows(job, params, stages, sent):
    ts = params.get("timestamps", {})
    rows = []
    previous_published = sent
    for stage in stages:
        g = GROUPS[stage]
        start, end = ts.get(f"{g}_start"), ts.get(f"{g}_end")
        if start is None or end is None:
            break
        seed = None
        if f"{g}_seed_start" in ts and f"{g}_seed_end" in ts:
            seed = ts[f"{g}_seed_end"] - ts[f"{g}_seed_start"]
        rows.append({
            "job": job, "stage": stage,
            "site": params.get("sites", {}).get(stage, ""),
            "pod": params.get("pods", {}).get(stage, ""),
            "start": start, "end": end,
            "service_time": end - start,
            "wait": start - previous_published - (seed or 0.0),
            "seed_copy": seed if seed is not None else "",
        })
        previous_published = ts.get(f"{g}_published", end)
    return rows


class Load:

    def __init__(self, args):
        self.args = args
        self.lock = threading.Lock()
        self.placement = None
        self.placement_known = threading.Event()
        self.inside = {}          # job -> time sent
        self.done = threading.Condition(self.lock)
        self.jobs, self.rows = [], []
        self.client = multisite.make_client()
        self.client.on_connect = self._on_connect
        self.client.on_message = self._on_message
        self.exits = []

    def _on_connect(self, client, userdata, flags, rc, props=None):
        client.subscribe(multisite.PLACEMENT_TOPIC, qos=1)
        for topic in self.exits:
            client.subscribe(topic, qos=1)

    def _on_message(self, client, userdata, msg, props=None):
        if msg.topic == multisite.PLACEMENT_TOPIC:
            if msg.payload:
                with self.lock:
                    p = Placement.from_json(msg.payload)
                    if self.placement is None or p.version > self.placement.version:
                        self.placement = p
                self.placement_known.set()
            return
        try:
            params = json.loads(msg.payload.decode())
        except ValueError:
            return
        job = params.get("dir")
        now = time.time()
        with self.lock:
            sent = self.inside.pop(job, None)
            if sent is None:
                return   # not one of ours, or seen already
            failed = msg.topic.endswith("/dlq")
            self.jobs.append({"job": job, "sent": sent, "out": now, "duration": now - sent,
                              "outcome": "failed" if failed else "completed",
                              "error": json.dumps(params.get("error")) if failed else ""})
            self.rows.extend(stage_rows(job, params, self.stages, sent))
            self.done.notify_all()

    def _send(self):
        job = f"job-load-{uuid.uuid4().hex[:12]}"
        msg = job_message(job, self.placement, self.args.site, self.stages[0])
        with self.lock:
            self.inside[job] = msg["timestamps"]["load_sent"]
        self.client.publish(multisite.stage_topic(self.args.site, self.stages[0]), json.dumps(msg), qos=1)

    def run(self):
        host, port = self.args.broker.rsplit(":", 1)
        # Exits are known only with the placement: subscribe again once it is.
        multisite.connect(self.client, host, int(port))
        self.client.loop_start()
        if not self.placement_known.wait(timeout=30):
            raise SystemExit("no placement in force on this broker")
        with self.lock:
            placement = self.placement
        self.stages = local_stages(placement, self.args.site)
        self.exits = exit_topics(placement, self.args.site, self.stages[-1])
        for topic in self.exits:
            self.client.subscribe(topic, qos=1)
        time.sleep(1)
        print(f"placement v{placement.version}: loading {', '.join(self.stages)} on {self.args.site}, "
              f"{self.args.concurrency} jobs at a time for {self.args.minutes} min; out on {self.exits[0]}",
              flush=True)

        start = time.time()
        stop_sending = start + self.args.minutes * 60
        next_report = start + 60
        while time.time() < stop_sending:
            with self.lock:
                missing = self.args.concurrency - len(self.inside)
            for _ in range(missing):
                self._send()
            with self.lock:
                self.done.wait(timeout=1)
            if time.time() >= next_report:
                next_report += 60
                with self.lock:
                    print(f"  {int((time.time() - start) / 60)} min: {len(self.jobs)} out, "
                          f"{len(self.inside)} inside", flush=True)
        deadline = time.time() + self.args.grace_minutes * 60
        with self.lock:
            while self.inside and time.time() < deadline:
                self.done.wait(timeout=5)
            left = dict(self.inside)
        self.client.disconnect()
        self.client.loop_stop()
        for job, sent in left.items():
            self.jobs.append({"job": job, "sent": sent, "out": "", "duration": "",
                              "outcome": "still inside", "error": ""})
        return start

    def save(self, start):
        os.makedirs(self.args.out, exist_ok=True)
        with open(os.path.join(self.args.out, "jobs.csv"), "w", newline="") as f:
            w = csv.DictWriter(f, fieldnames=["job", "sent", "out", "duration", "outcome", "error"])
            w.writeheader()
            w.writerows(sorted(self.jobs, key=lambda r: r["sent"]))
        fields = ["job", "stage", "site", "pod", "start", "end", "service_time", "wait", "seed_copy"]
        with open(os.path.join(self.args.out, "stages.csv"), "w", newline="") as f:
            w = csv.DictWriter(f, fieldnames=fields)
            w.writeheader()
            w.writerows(self.rows)

        counts = {o: sum(1 for j in self.jobs if j["outcome"] == o) for o in ("completed", "failed", "still inside")}
        print(f"\n{len(self.jobs)} jobs: {counts['completed']} completed, {counts['failed']} failed, "
              f"{counts['still inside']} still inside")
        after = start + self.args.warmup_minutes * 60
        print(f"service time per stage (s), jobs started after the first {self.args.warmup_minutes} min:")
        for stage in self.stages:
            values = [r["service_time"] for r in self.rows if r["stage"] == stage and r["start"] >= after]
            if values:
                std = statistics.stdev(values) if len(values) > 1 else 0.0
                print(f"  {stage:<11} n={len(values):<5} mean={statistics.mean(values):.3f} std={std:.3f} "
                      f"pods={len({r['pod'] for r in self.rows if r['stage'] == stage})}")
        return counts


def main():
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--broker", default="localhost:31883")
    parser.add_argument("--site", required=True, choices=multisite.SITES)
    parser.add_argument("--concurrency", type=int, required=True, help="jobs always inside the site")
    parser.add_argument("--minutes", type=float, required=True, help="how long new jobs are sent")
    parser.add_argument("--warmup-minutes", type=float, default=2.0)
    parser.add_argument("--grace-minutes", type=float, default=10.0)
    parser.add_argument("--out", required=True, help="directory for jobs.csv and stages.csv")
    args = parser.parse_args()
    if args.concurrency < 1:
        parser.error("--concurrency must be at least 1")
    load = Load(args)
    start = load.run()
    counts = load.save(start)
    sys.exit(0 if counts["failed"] == 0 and counts["still inside"] == 0 else 1)


if __name__ == "__main__":
    main()
