#!/usr/bin/env python3
"""End-to-end test of the multi-site mechanics on one machine.

Two real Mosquitto brokers (edge, cloud) in Docker, linked by the bridge config from
deploy/mosquitto; the real gateway, timing collector, dispatchers and local controllers;
workers are local processes running fake_stage.py (same file chain as the real functions).

While jobs keep arriving, the placement changes several times (all-edge -> alternating ->
split -> all-cloud -> all-edge). The test then checks that:
  - every job completed exactly once, nothing went to the DLQ;
  - every stage of every job went through the dispatcher of its site (with --no-dispatch:
    none did, the workers took the jobs through shared subscriptions);
  - each job went to the site given by the placement version its sender was using;
  - the seed was used exactly when consecutive stages ran on different sites;
  - a job's directory is removed from a site when the job leaves it for good, and
    scripts/clean-ramdisk.sh removes what is left without touching the seeds;
  - every transition completed (drained, nothing lost in flight);
  - latency probes (scripts/link_probe.py) cross the bridge and come back;
  - the stages with a scaling agent (fake_agent.py) receive the expected observation and
    are scaled to what the agent answers, up and down, only on the site that hosts them;
  - a stage that moves to the other site starts there with the replicas it had before.

    python tests/integration/run_integration.py [--bridge-from edge|cloud] [--jobs-per-s 2]
"""

import argparse
import csv
import json
import os
import shutil
import subprocess
import sys
import threading
import time
import urllib.request

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", ".."))
sys.path.insert(0, os.path.join(ROOT, "common"))
sys.path.insert(0, os.path.join(ROOT, "controller"))
sys.path.insert(0, os.path.join(ROOT, "scripts"))
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

import multisite  # noqa: E402
from multisite import GROUPS, SITES, STAGES, Placement  # noqa: E402
from local_controller import LocalController  # noqa: E402
from placement import Coordinator, load_placement_file  # noqa: E402
from process_backend import ProcessBackend  # noqa: E402
from fake_agent import FakeAgents  # noqa: E402

# Inside $HOME so that Docker (colima) can bind-mount it.
RUN_DIR = os.path.join(ROOT, "tests", "integration", ".run")
PORTS = {"edge": 18831, "cloud": 18832}
GATEWAY_PORT = 18080
AGENT_PORT = 18090
AGENT_STAGES = ["ffmpeg2", "deepspeech"]   # scaled by the (fake) agents, between 1 and 3
NETWORK = "multisite-test"
MOSQUITTO_IMAGE = os.getenv("MOSQUITTO_IMAGE", "eclipse-mosquitto:2.0")

CONTROLLER_CONFIG = {
    "sample_interval_s": 0.5,
    "observation_interval_s": 5,
    "drain_quiet_s": 2,
    "drain_timeout_s": 120,
    "ready_timeout_s": 60,
    "stages": {
        "ffmpeg0": {"replicas": 1, "res_time_threshold": 1},
        "librosa": {"replicas": 1, "res_time_threshold": 1},
        "ffmpeg1": {"replicas": 1, "res_time_threshold": 1},
        "ffmpeg2": {"replicas": 1, "res_time_threshold": 1},      # `agent` added in main()
        "deepspeech": {"replicas": 1, "res_time_threshold": 1},
        "grep": {"replicas": 1, "res_time_threshold": 1},
    },
}

SEQUENCE = ["all-edge", "alternating", "split-ffmpeg2", "all-cloud", "all-edge"]


def sh(*cmd, check=True):
    return subprocess.run(cmd, check=check, capture_output=True, text=True)


def start_brokers(bridge_from):
    sh("docker", "rm", "-f", "ms-edge", "ms-cloud", check=False)
    sh("docker", "network", "rm", NETWORK, check=False)
    sh("docker", "network", "create", NETWORK)
    for site in SITES:
        conf = os.path.join(RUN_DIR, f"broker-{site}")
        os.makedirs(os.path.join(conf, "bridge"))
        shutil.copy(os.path.join(ROOT, "deploy", "k8s", "base", "mosquitto.conf"), conf)
        if site == bridge_from:
            other = "cloud" if site == "edge" else "edge"
            with open(os.path.join(ROOT, "deploy", "mosquitto", f"bridge-from-{site}.conf")) as f:
                text = f.read().replace(f"{other.upper()}_BROKER_ADDRESS", f"ms-{other}")
            with open(os.path.join(conf, "bridge", "bridge.conf"), "w") as f:
                f.write(text)
    # The broker that opens the bridge starts last, so the other one is already listening.
    for site in sorted(SITES, key=lambda s: s == bridge_from):
        sh("docker", "run", "-d", "--name", f"ms-{site}", "--network", NETWORK,
           "-p", f"{PORTS[site]}:1883",
           "-v", f"{os.path.join(RUN_DIR, f'broker-{site}')}:/mosquitto/config",
           MOSQUITTO_IMAGE)
    time.sleep(2)


def stop_brokers():
    sh("docker", "rm", "-f", "ms-edge", "ms-cloud", check=False)
    sh("docker", "network", "rm", NETWORK, check=False)


def make_seeds(ramdisk):
    for stage in STAGES[1:]:
        seed = os.path.join(ramdisk, "seed", stage)
        os.makedirs(seed)
        with open(os.path.join(seed, f"{multisite.previous_stage(stage)}.out"), "w") as f:
            f.write("seed")


def start_process(name, args, env):
    log = open(os.path.join(RUN_DIR, f"{name}.log"), "w")
    return subprocess.Popen([sys.executable] + args, env=dict(os.environ, PYTHONUNBUFFERED="1", **env),
                            stdout=log, stderr=subprocess.STDOUT)


class Results:
    """Collects done/dlq messages at the gateway site."""

    def __init__(self):
        self.done = {}
        self.duplicates = 0
        self.dlq = []
        self.lock = threading.Lock()
        self.client = multisite.make_client()
        self.client.on_connect = lambda c, *a: (c.subscribe(multisite.done_topic("edge"), qos=1),
                                                c.subscribe(multisite.dlq_topic("edge"), qos=1))
        self.client.on_message = self._on_message
        multisite.connect(self.client, "localhost", PORTS["edge"])
        self.client.loop_start()

    def _on_message(self, client, userdata, msg, props=None):
        payload = json.loads(msg.payload)
        with self.lock:
            if msg.topic.endswith("/dlq"):
                self.dlq.append(payload)
            elif payload["dir"] in self.done:
                self.duplicates += 1
            else:
                self.done[payload["dir"]] = payload


def send_jobs(rate, stop, sent):
    i = 0
    while not stop.is_set():
        job = f"job-{i:05d}"
        body = json.dumps({"params": {"dir": job}, "Async": True}).encode()
        req = urllib.request.Request(f"http://127.0.0.1:{GATEWAY_PORT}/workflow/invoke/videosearcher_workflow",
                                     data=body, headers={"Content-Type": "application/json"})
        try:
            with urllib.request.urlopen(req, timeout=5) as resp:
                if resp.status == 202:
                    sent.append(job)
        except Exception as exc:
            print(f"  send {job} failed: {exc}")
        i += 1
        stop.wait(1.0 / rate)


def wait_http(url, timeout):
    deadline = time.time() + timeout
    while True:
        try:
            with urllib.request.urlopen(url, timeout=2):
                return
        except Exception:
            if time.time() > deadline:
                raise
            time.sleep(0.5)


def check_agents(agents, tables):
    """The controller sent well-formed observations and applied the agents' answers."""
    errors = []
    keys = {"n_instances", "utilization", "pressure", "queue_length_dominant", "workload"}
    for stage in AGENT_STAGES:
        if not any(s == stage for s, _, _ in agents.requests):
            errors.append(f"the {stage} agent was never asked")
    for stage, body, _ in agents.requests:
        obs = body.get("observation", {})
        if set(body) != {"observation"} or set(obs) != keys:
            errors.append(f"{stage}: unexpected request body {body}")
        elif not all(isinstance(v, (int, float)) and 0 <= v <= 1 for v in obs.values()):
            errors.append(f"{stage}: observation not normalised: {obs}")

    decisions, replicas_seen = 0, {s: set() for s in AGENT_STAGES}
    for site in SITES:
        with open(os.path.join(RUN_DIR, f"logs-{site}", "observations.jsonl")) as f:
            for line in f:
                record = json.loads(line)
                for stage, entry in record["stages"].items():
                    agent = entry.get("agent")
                    if agent is None:
                        continue
                    decisions += 1
                    where = tables[record["placement_version"]].site_of(stage)
                    if stage not in AGENT_STAGES or where != site:
                        errors.append(f"{site} asked an agent for {stage}, placed on {where}")
                    if agent["error"]:
                        errors.append(f"{site}/{stage}: agent error {agent['error']}")
                    elif agent["applied"] is not None and agent["applied"] != max(1, min(agent["action"], 3)):
                        errors.append(f"{site}/{stage}: answered {agent['action']}, applied {agent['applied']}")
        with open(os.path.join(RUN_DIR, f"logs-{site}", "pods.csv")) as f:
            for row in csv.DictReader(f):
                if row["stage"] in replicas_seen and row["placed_here"] == "1" and row["draining"] == "0":
                    replicas_seen[row["stage"]].add(int(row["desired"]))
    # A stage that changes site starts with the replicas announced in the placement message.
    carried = []
    for site in SITES:
        with open(os.path.join(RUN_DIR, f"logs-{site}", "transitions.jsonl")) as f:
            for event in map(json.loads, f):
                if event["event"] != "start_requested":
                    continue
                expected = tables[event["version"]].replicas.get(event["stage"], 1)
                if event["replicas"] != expected:
                    errors.append(f"{site}/{event['stage']} v{event['version']}: started with "
                                  f"{event['replicas']} replicas, the placement said {expected}")
                if expected > 1:
                    carried.append(f"{event['stage']}->{site}:{expected}")
    if not carried:
        errors.append("no stage moved with more than one replica: nothing was carried over")
    # Stages without an agent have a fixed number of replicas: they move with that one.
    for version, table in tables.items():
        for stage, count in table.replicas.items():
            fixed = CONTROLLER_CONFIG["stages"][stage].get("replicas", 1)
            if stage not in AGENT_STAGES and count != fixed:
                errors.append(f"v{version}: {stage} has no agent but moved with {count} replicas (fixed: {fixed})")
    print(f"moves that kept their replicas: {carried}")
    for stage, seen in replicas_seen.items():
        if not {1, 2, 3} <= seen or max(seen) > 3:
            errors.append(f"{stage}: expected to be scaled through 1, 2 and 3 replicas, saw {sorted(seen)}")
    print(f"agents: {len(agents.requests)} requests, {decisions} decisions logged, "
          f"replicas seen {{{', '.join(f'{s}: {sorted(v)}' for s, v in replicas_seen.items())}}}")
    return errors


def check(results, sent, tables, ramdisks, dispatch=True):
    errors = []
    missing = sorted(set(sent) - set(results.done))
    if missing:
        errors.append(f"{len(missing)} jobs never completed, e.g. {missing[:5]}")
    if results.duplicates:
        errors.append(f"{results.duplicates} duplicate completions")
    if results.dlq:
        errors.append(f"{len(results.dlq)} jobs in DLQ, e.g. {results.dlq[0].get('error', {}).get('message')}")

    seeds_used = 0
    requeued = sum(sum(p.get("requeued", {}).values()) for p in results.done.values())
    for job, p in results.done.items():
        sites, versions, ts = p["sites"], p["placement_versions"], p["timestamps"]
        sender = "gateway"
        for stage in STAGES:
            expected = tables[versions[sender]].site_of(stage)
            if sites[stage] != expected:
                errors.append(f"{job}: {stage} ran on {sites[stage]}, v{versions[sender]} says {expected}")
            if stage != STAGES[0]:
                prev = multisite.previous_stage(stage)
                used_seed = f"{GROUPS[stage]}_seed_start" in ts
                seeds_used += used_seed
                if used_seed != (sites[prev] != sites[stage]):
                    errors.append(f"{job}: seed used={used_seed} for {stage} ({sites[prev]}->{sites[stage]})")
            sender = stage
        for stage in STAGES:
            through = f"{GROUPS[stage]}_queued" in ts and f"{GROUPS[stage]}_dispatched" in ts
            if through != dispatch:
                errors.append(f"{job}: {stage} {'did not go' if dispatch else 'went'} through the dispatcher")
        # Each fake stage writes <stage>.out; grep removes the directory and writes nothing.
        outputs = p.get("outputs", {})
        for stage in STAGES:
            expected = {} if stage == STAGES[-1] else {f"{stage}.out": len(job)}
            if outputs.get(stage) != expected:
                errors.append(f"{job}: {stage} recorded outputs {outputs.get(stage)}, expected {expected}")
        # Once the job is done, only the site where it ended may still have its directory.
        for site, ramdisk in ramdisks.items():
            if site != sites[STAGES[-1]] or site != sites["gateway"]:
                if os.path.exists(os.path.join(ramdisk, job)):
                    errors.append(f"{job}: its directory is still on {site}")

    for site, ramdisk in ramdisks.items():
        # The cleanup script must remove the job directories and nothing else.
        script = os.path.join(ROOT, "scripts", "clean-ramdisk.sh")
        before = sorted(d for d in os.listdir(ramdisk) if d.startswith("job-"))
        subprocess.run([script, "--dir", ramdisk], capture_output=True, text=True)  # dry run
        if sorted(d for d in os.listdir(ramdisk) if d.startswith("job-")) != before:
            errors.append(f"{site}: the dry run of clean-ramdisk.sh removed something")
        subprocess.run([script, "--dir", ramdisk, "--delete"], capture_output=True, text=True)
        after = [d for d in os.listdir(ramdisk) if d.startswith("job-")]
        if after:
            errors.append(f"{site}: {len(after)} job directories survived clean-ramdisk.sh")
        seeds = sorted(os.listdir(os.path.join(ramdisk, "seed")))
        if seeds != sorted(STAGES[1:]) or not all(os.listdir(os.path.join(ramdisk, "seed", d)) for d in seeds):
            errors.append(f"{site}: clean-ramdisk.sh damaged the seeds: {seeds}")

    events = []
    for site in SITES:
        with open(os.path.join(RUN_DIR, f"logs-{site}", "transitions.jsonl")) as f:
            events += [json.loads(line) for line in f]
    drained = [e for e in events if e["event"] == "drained"]
    bad = [e for e in events if e["event"] in ("drain_timeout", "ready_timeout")
           or (e["event"] == "drained" and e["lost_in_flight"])]
    if bad:
        errors.append(f"problematic transitions: {bad}")

    print(f"\n{len(sent)} sent, {len(results.done)} completed, {results.duplicates} duplicates, "
          f"{len(results.dlq)} DLQ, {seeds_used} seed copies, {len(drained)} stages drained, "
          f"{requeued} jobs requeued by the dispatchers, "
          "job dirs removed when leaving a site")
    return errors


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--bridge-from", choices=SITES, default="edge")
    parser.add_argument("--jobs-per-s", type=float, default=2.0)
    parser.add_argument("--seconds-per-placement", type=float, default=12.0)
    parser.add_argument("--service-s", type=float, default=0.15)
    parser.add_argument("--no-dispatch", action="store_true",
                        help="DISPATCH=0: workers on shared subscriptions, dispatchers idle")
    args = parser.parse_args()
    if args.no_dispatch:
        os.environ["DISPATCH"] = "0"  # inherited by the workers and the dispatchers

    shutil.rmtree(RUN_DIR, ignore_errors=True)
    os.makedirs(RUN_DIR)
    ramdisks = {}
    for site in SITES:
        ramdisks[site] = os.path.join(RUN_DIR, f"ramdisk-{site}")
        make_seeds(ramdisks[site])

    print(f"starting brokers (bridge opened by {args.bridge_from})")
    start_brokers(args.bridge_from)
    procs, backends, controllers, threads = [], {}, {}, []
    stop_controllers = threading.Event()
    agents = FakeAgents(AGENT_PORT)
    for stage in AGENT_STAGES:
        CONTROLLER_CONFIG["stages"][stage]["agent"] = {"url": agents.url(stage), "min": 1, "max": 3}
    try:
        for site in SITES:
            procs.append(start_process(f"dispatcher-{site}", [os.path.join(ROOT, "dispatcher", "dispatcher.py")],
                                       {"SITE": site, "MQTT_BROKER": "localhost", "MQTT_PORT": str(PORTS[site]),
                                        "REPORT_S": "5", "PYTHONPATH": os.path.join(ROOT, "common")}))
        for site in SITES:
            backends[site] = ProcessBackend(site, PORTS[site], ramdisks[site], RUN_DIR,
                                            {s: args.service_s for s in STAGES})
            controllers[site] = LocalController(site, CONTROLLER_CONFIG, backends[site], "localhost",
                                                PORTS[site], log_dir=os.path.join(RUN_DIR, f"logs-{site}"))
            t = threading.Thread(target=controllers[site].run, args=(stop_controllers,), daemon=True)
            t.start()
            threads.append(t)

        procs.append(start_process("gateway", [os.path.join(ROOT, "gateway", "gateway.py")],
                                   {"SITE": "edge", "MQTT_BROKER": "localhost", "MQTT_PORT": str(PORTS["edge"]),
                                    "PORT": str(GATEWAY_PORT), "HOST": "127.0.0.1",
                                    "PYTHONPATH": os.path.join(ROOT, "common")}))
        procs.append(start_process("collector", [os.path.join(ROOT, "monitoring", "timing_collector", "collector.py")],
                                   {"MQTT_BROKER": "localhost", "MQTT_PORT": str(PORTS["edge"]),
                                    "MQTT_TOPIC": multisite.done_topic("edge"),
                                    "LOG_DIR": os.path.join(RUN_DIR, "logs-edge")}))
        wait_http(f"http://127.0.0.1:{GATEWAY_PORT}/health", 60)
        results = Results()
        coordinator = Coordinator("localhost", PORTS["cloud"])

        tables = {}
        sent, stop_sending = [], threading.Event()
        sender = None
        for i, name in enumerate(SEQUENCE):
            stages, gateway = load_placement_file(os.path.join(ROOT, "placements", f"{name}.yaml"))
            t0 = time.time()
            placement = coordinator.publish(stages, gateway, timeout=120)
            tables[placement.version] = placement
            print(f"[{name}] v{placement.version} in force after {time.time() - t0:.1f}s")
            if sender is None:
                time.sleep(1)  # the gateway receives the first placement
                sender = threading.Thread(target=send_jobs, args=(args.jobs_per_s, stop_sending, sent), daemon=True)
                sender.start()
            if i < len(SEQUENCE) - 1:
                time.sleep(args.seconds_per_placement)

        stop_sending.set()
        sender.join()
        print(f"stopped sending after {len(sent)} jobs, waiting for completion...")
        deadline = time.time() + 120
        while time.time() < deadline and len(results.done) + len(results.dlq) < len(sent):
            time.sleep(0.5)
        # Let the last drains finish.
        coordinator.wait_for(lambda: all(not coordinator.status.get(s, {}).get("draining") for s in SITES),
                             60, "final drains")
        time.sleep(1)

        errors = check(results, sent, tables, ramdisks, dispatch=not args.no_dispatch)
        errors += check_agents(agents, tables)
        for dst in ("cloud", "edge"):
            probe = subprocess.run(
                [sys.executable, os.path.join(ROOT, "scripts", "link_probe.py"),
                 "--broker", f"localhost:{PORTS['edge']}", "--from", "edge", "--to", dst,
                 "-n", "50", "--interval", "0.02"],
                capture_output=True, text=True)
            print(probe.stdout.strip())
            if probe.returncode != 0:
                errors.append(f"link probe edge->{dst} lost replies")
    finally:
        stop_controllers.set()
        for t in threads:
            t.join(timeout=10)
        for b in backends.values():
            b.shutdown()
        for p in procs:
            p.terminate()
            p.wait(timeout=10)
        agents.stop()
        stop_brokers()

    if errors:
        print("FAILED:")
        for e in errors[:30]:
            print("  -", e)
        return 1
    print("OK")
    return 0


if __name__ == "__main__":
    sys.exit(main())
