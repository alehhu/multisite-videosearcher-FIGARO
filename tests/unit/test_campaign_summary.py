import os
import sys

import pytest

ROOT = os.path.join(os.path.dirname(__file__), "..", "..")
sys.path.insert(0, os.path.join(ROOT, "scripts"))

from campaign_summary import server_load  # noqa: E402


def row(busy, ours, pods="", k3s="", user="", steal=""):
    return {"cpu_busy_cores": str(busy), "ours_cores": str(ours), "pods_cores": str(pods),
            "k3s_cores": str(k3s), "user_cores": str(user), "steal_cores": str(steal)}


def test_split_load_leaves_out_pods_k3s_and_steal():
    load = server_load([row(11.2, 10.5, pods=10.9, k3s=0.4, user=0.0, steal=0.1),
                        row(11.0, 10.4, pods=10.7, k3s=0.4, user=0.0, steal=0.1)])
    assert load["others_cores"] == pytest.approx(-0.2, abs=0.01)
    assert load["other_pods_cores"] == pytest.approx(0.35, abs=0.01)
    assert load["steal_cores"] == pytest.approx(0.1)
    assert load["busy_not_ours_cores"] == pytest.approx(0.65, abs=0.01)


def test_older_runs_have_only_the_unsplit_load():
    load = server_load([row(2.0, 1.8), row(2.2, 1.8)])
    assert load["others_cores"] == load["other_pods_cores"] == load["steal_cores"] == ""
    assert load["busy_not_ours_cores"] == pytest.approx(0.3)


def test_rows_without_the_cgroups_are_left_out_of_the_split():
    # Cgroup v1 or another k3s unit name: the columns are empty in node.csv.
    load = server_load([row(5.0, 4.0, pods=4.5, k3s="", steal=0.0)])
    assert load["others_cores"] == ""
