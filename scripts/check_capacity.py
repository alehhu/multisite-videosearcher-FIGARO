#!/usr/bin/env python3
"""Check that fixed replicas fit on the CPU of this site, before a campaign starts.

    check_capacity.py ffmpeg0=4,librosa=8,ffmpeg1=4 ffmpeg0=3,librosa=8,ffmpeg1=3 ...

Every replica requests the CPU of its deployment (one core per stage replica); the other
pods (system, broker, controller...) keep theirs, the agents are left out (off during a
campaign). Kubernetes starts no pod whose request does not fit in what the node can
allocate: such a run would wait for its pods and fail. Exits 1 if any set does not fit.
"""

import json
import subprocess
import sys

NS = "multisite"


def cpu(value):
    value = str(value)
    return float(value[:-1]) / 1000 if value.endswith("m") else float(value)


def kubectl_json(*args):
    return json.loads(subprocess.check_output(["kubectl", *args, "-o", "json"]))


def requests_of(pod_spec):
    return sum(cpu(c.get("resources", {}).get("requests", {}).get("cpu", "0"))
               for c in pod_spec["containers"])


def main():
    allocatable = sum(cpu(n["status"]["allocatable"]["cpu"]) for n in kubectl_json("get", "nodes")["items"])
    others = 0.0
    for pod in kubectl_json("get", "pods", "-A")["items"]:
        tier = pod["metadata"].get("labels", {}).get("tier")
        if tier in ("pipeline", "agent") or pod["status"].get("phase") in ("Succeeded", "Failed"):
            continue
        others += requests_of(pod["spec"])
    per_replica = {}
    for dep in kubectl_json("-n", NS, "get", "deployments", "-l", "tier=pipeline")["items"]:
        stage = dep["metadata"]["name"].removesuffix("-deployment")
        per_replica[stage] = requests_of(dep["spec"]["template"]["spec"])

    free = allocatable - others
    print(f"CPU: {allocatable:g} allocatable, {others:.2f} requested by the other pods, "
          f"{free:.2f} for the stages")
    bad = 0
    for replicas in sys.argv[1:]:
        need = 0.0
        for item in replicas.split(","):
            stage, _, n = item.partition("=")
            if stage not in per_replica:
                print(f"  {replicas}: unknown stage {stage}")
                bad += 1
                break
            need += per_replica[stage] * int(n)
        else:
            ok = need <= free + 1e-9
            bad += not ok
            print(f"  {'ok  ' if ok else 'NO  '} {replicas}: {need:g} cores"
                  + ("" if ok else f" > {free:.2f}: some pods would never start"))
    return 1 if bad else 0


if __name__ == "__main__":
    sys.exit(main())
