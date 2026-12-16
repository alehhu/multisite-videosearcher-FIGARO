#!/usr/bin/env python3
"""Test of scripts/site_load.py on one machine: each site loaded alone, as in profiling.

Two Mosquitto brokers in Docker, NOT bridged (the sites are isolated); on each, a
dispatcher and fake workers (fake_stage.py) for the stages that placements/split-ffmpeg1
puts there, with a few replicas. site_load.py then runs on each site for half a minute
and must end with every job completed, none failed or left inside, and a service time
for each local stage. The edge runs without the dispatcher (DISPATCH=0), the cloud with.

    .venv/bin/python tests/integration/run_site_load_test.py
"""

import csv
import json
import os
import shutil
import subprocess
import sys
import time

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
import run_integration as it  # noqa: E402
from run_integration import ROOT, PORTS, RUN_DIR, multisite, Placement, start_process  # noqa: E402
from process_backend import ProcessBackend  # noqa: E402

REPLICAS = {"edge": {"ffmpeg0": 1, "librosa": 2, "ffmpeg1": 1},
            "cloud": {"ffmpeg2": 2, "deepspeech": 3, "grep": 1}}
SERVICE_S = {"ffmpeg0": 0.05, "librosa": 0.2, "ffmpeg1": 0.05, "ffmpeg2": 0.3, "deepspeech": 0.4, "grep": 0.02}
DISPATCH = {"edge": "0", "cloud": "1"}


def publish_placement(site, placement):
    c = multisite.make_client()
    multisite.connect(c, "localhost", PORTS[site])
    c.loop_start()
    c.publish(multisite.PLACEMENT_TOPIC, placement.to_json(), qos=1, retain=True).wait_for_publish(5)
    c.disconnect()
    c.loop_stop()


def main():
    shutil.rmtree(RUN_DIR, ignore_errors=True)
    os.makedirs(RUN_DIR)
    it.start_brokers(bridge_from="none")   # no bridge: each site alone
    with open(os.path.join(ROOT, "placements", "split-ffmpeg1.yaml")) as f:
        import yaml
        data = yaml.safe_load(f)
    placement = Placement(1, data["gateway"], data["stages"])
    procs, backends, errors = [], {}, []
    try:
        for site in multisite.SITES:
            ramdisk = os.path.join(RUN_DIR, f"ramdisk-{site}")
            it.make_seeds(ramdisk)
            publish_placement(site, placement)
            os.environ["DISPATCH"] = DISPATCH[site]
            procs.append(start_process(f"dispatcher-{site}", [os.path.join(ROOT, "dispatcher", "dispatcher.py")],
                                       {"SITE": site, "MQTT_BROKER": "localhost", "MQTT_PORT": str(PORTS[site]),
                                        "PYTHONPATH": os.path.join(ROOT, "common")}))
            backends[site] = ProcessBackend(site, PORTS[site], ramdisk, RUN_DIR, SERVICE_S)
            for stage, n in REPLICAS[site].items():
                backends[site].scale(stage, n)
        time.sleep(3)
        for site in multisite.SITES:
            out = os.path.join(RUN_DIR, f"load-{site}")
            result = subprocess.run(
                [sys.executable, os.path.join(ROOT, "scripts", "site_load.py"), "--broker", f"localhost:{PORTS[site]}",
                 "--site", site, "--concurrency", "6", "--minutes", "0.5", "--warmup-minutes", "0.1",
                 "--grace-minutes", "1", "--out", out], capture_output=True, text=True)
            print(f"--- {site} (DISPATCH={DISPATCH[site]})\n{result.stdout}{result.stderr}")
            if result.returncode != 0:
                errors.append(f"{site}: site_load.py exited with {result.returncode}")
                continue
            with open(os.path.join(out, "stages.csv")) as f:
                rows = list(csv.DictReader(f))
            with open(os.path.join(out, "jobs.csv")) as f:
                jobs = list(csv.DictReader(f))
            for stage, n in REPLICAS[site].items():
                mine = [r for r in rows if r["stage"] == stage]
                if not mine:
                    errors.append(f"{site}: no service time for {stage}")
                    continue
                pods = {r["pod"] for r in mine}
                if len(pods) != n:
                    errors.append(f"{site}: {stage} ran on {len(pods)} pods, expected {n}")
                mean = sum(float(r["service_time"]) for r in mine) / len(mine)
                if not 0.8 * SERVICE_S[stage] <= mean <= 1.5 * SERVICE_S[stage] + 0.05:
                    errors.append(f"{site}: {stage} mean service time {mean:.3f}, fake stage sleeps {SERVICE_S[stage]}")
            first = list(REPLICAS[site])[0]
            seeded = sum(1 for r in rows if r["stage"] == first and r["seed_copy"])
            expected_seed = first != multisite.STAGES[0]
            if expected_seed and seeded != len(jobs):
                errors.append(f"{site}: {first} copied the seed for {seeded} of {len(jobs)} jobs")
            if not expected_seed and seeded:
                errors.append(f"{site}: {first} is the first stage but copied a seed")
    finally:
        for b in backends.values():
            for stage in multisite.STAGES:
                b.scale(stage, 0)
        for p in procs:
            p.terminate()
        time.sleep(2)
        it.stop_brokers()
    if errors:
        print("FAILED:\n  " + "\n  ".join(errors))
        sys.exit(1)
    print("OK")


if __name__ == "__main__":
    main()
