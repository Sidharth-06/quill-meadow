import json
import os

import pytest

from rec.cluster import KINDS, FakeCluster, Kubectl, Rejected, kind_cluster, strip_secret


class R:
    def __init__(self, stdout="", returncode=0, stderr=""):
        self.stdout, self.returncode, self.stderr = stdout, returncode, stderr


def test_secret_values_are_never_captured():
    s = {"kind": "Secret", "metadata": {"name": "db"}, "data": {"PASSWORD": "aHVudGVyMg=="}, "stringData": {"X": "y"}}
    out = strip_secret(s)
    assert out["data"] == {"PASSWORD": ""} and out["stringData"] == {"X": ""}
    assert "aHVudGVyMg==" not in json.dumps(out)
    assert s["data"]["PASSWORD"] == "aHVudGVyMg=="  # the input is not changed


def test_kubectl_capture_strips_secrets_and_reads_previous_logs():
    calls = []

    def run(args, **kw):
        calls.append(args)
        if args[1:3] == ["get", "secrets"]:
            return R(json.dumps({"items": [{"kind": "Secret", "metadata": {"name": "a"}, "data": {"K": "c2VjcmV0"}}]}))
        if args[1:3] == ["get", "pods"]:
            return R(json.dumps({"items": [{"metadata": {"name": "p"}, "spec": {"containers": [{"name": "c"}]},
                                            "status": {"containerStatuses": [{"name": "c", "restartCount": 2}]}}]}))
        if args[1] == "logs":
            return R("line")
        return R(json.dumps({"items": []}))

    cap = Kubectl("ctx", run=run).capture("ns")
    assert "c2VjcmV0" not in json.dumps(cap.as_dict())
    assert set(cap.logs) == {"p/c", "p/c/previous"}
    assert set(cap.listings) == set(KINDS)
    assert all("--context" in a and "ctx" in a for a in calls)


def test_rejection_carries_the_api_message():
    def run(args, **kw):
        return R(returncode=1, stderr='The Deployment "a" is invalid: spec.replicas: Invalid value: -1')

    with pytest.raises(Rejected) as e:
        Kubectl("ctx", run=run).apply([{"kind": "Deployment", "metadata": {"name": "a"}}])
    assert "Invalid value" in e.value.text


def test_settled_counts_available_replicas():
    def run(args, **kw):
        return R(json.dumps({"items": [{"spec": {"replicas": 2}, "status": {"availableReplicas": 2}},
                                       {"spec": {"replicas": 0}, "status": {}}]}))

    assert Kubectl("ctx", run=run).settled("ns")


def test_fake_cluster_strips_secrets_and_rejects_bang_names():
    c = FakeCluster()
    c.apply([{"kind": "Secret", "metadata": {"name": "s", "namespace": "n"}, "stringData": {"K": "v"}}])
    assert c.capture("n").listings["secrets"][0]["stringData"] == {"K": ""}
    with pytest.raises(Rejected):
        c.apply([{"kind": "ConfigMap", "metadata": {"name": "bad!", "namespace": "n"}}])


@pytest.mark.skipif(os.environ.get("RUN_CLUSTER_TESTS") != "1", reason="clusters run only on remote runners")
def test_kind_cluster_round_trip():
    with kind_cluster("t1") as c:
        c.apply([{"apiVersion": "v1", "kind": "Namespace", "metadata": {"name": "t"}}])
        assert c.capture("t").listings["pods"] == []


def test_a_failed_get_raises_instead_of_looking_empty():
    from rec.cluster import ClusterError

    def run(args, **kw):
        return R(returncode=1, stderr="Unable to connect to the server")

    with pytest.raises(ClusterError):
        Kubectl("ctx", run=run).capture("ns")
    with pytest.raises(ClusterError):
        Kubectl("ctx", run=run).settled("ns")


def test_volumes_of_other_namespaces_are_left_out():
    def run(args, **kw):
        if args[1:3] == ["get", "persistentvolumes"]:
            return R(json.dumps({"items": [{"metadata": {"name": "pv-a"}, "spec": {"claimRef": {"namespace": "ns"}}},
                                           {"metadata": {"name": "pv-b"}, "spec": {"claimRef": {"namespace": "old"}}}]}))
        return R(json.dumps({"items": []}))

    cap = Kubectl("ctx", run=run).capture("ns")
    assert [v["metadata"]["name"] for v in cap.listings["persistentvolumes"]] == ["pv-a"]


def test_namespace_deletion_waits_longer_than_kubectl():
    seen = {}

    def run(args, **kw):
        seen["timeout"] = kw.get("timeout")
        return R()

    Kubectl("ctx", run=run).delete_namespace("ns")
    assert seen["timeout"] > 180


def test_a_failed_cluster_start_shows_why(monkeypatch):
    import subprocess as sp

    from rec import cluster as C

    def fail(args, **kw):
        raise sp.CalledProcessError(1, args, output="", stderr="ERROR: failed to create cluster: docker not running")

    monkeypatch.setattr(C.subprocess, "run", fail)
    with pytest.raises(C.ClusterError, match="docker not running"):
        C._sh("kind", "create", "cluster")
