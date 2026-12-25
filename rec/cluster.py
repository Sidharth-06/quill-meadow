"""Talking to a cluster: apply manifests, read back what it holds, and the lifecycles of kind and kwok clusters.

A capture is what `kubectl` shows for one namespace: the objects of every kind in ``KINDS``, the events, and the logs
of every container (and of its previous run when it restarted). Secret values are never kept: a Secret is read back
as its name and key names only.
"""

from __future__ import annotations

import contextlib
import copy
import json
import subprocess
import time
from collections.abc import Iterator
from dataclasses import asdict, dataclass, field
from typing import Protocol

KINDS = ("pods", "deployments", "replicasets", "services", "endpointslices", "configmaps", "secrets",
         "persistentvolumeclaims", "persistentvolumes", "nodes")
CLUSTER_SCOPED = ("persistentvolumes", "nodes")
PLURAL = {"Pod": "pods", "Deployment": "deployments", "ReplicaSet": "replicasets", "Service": "services",
          "EndpointSlice": "endpointslices", "ConfigMap": "configmaps", "Secret": "secrets",
          "PersistentVolumeClaim": "persistentvolumeclaims", "PersistentVolume": "persistentvolumes", "Node": "nodes"}


class ClusterError(RuntimeError):
    """kubectl could not read the cluster; the incident cannot be trusted."""


class Rejected(Exception):
    """The API server refused a manifest; ``text`` is its message."""

    def __init__(self, text: str):
        super().__init__(text)
        self.text = text


@dataclass
class Capture:
    listings: dict[str, list[dict]]
    events: list[dict]
    logs: dict[str, str]
    at: float = field(default_factory=time.time)

    def as_dict(self) -> dict:
        return asdict(self)


class Cluster(Protocol):
    def apply(self, manifests: list[dict]) -> None: ...
    def capture(self, namespace: str) -> Capture: ...
    def delete_namespace(self, namespace: str) -> None: ...
    def settled(self, namespace: str) -> bool: ...


def strip_secret(obj: dict) -> dict:
    """A copy of a Secret with every value replaced by an empty string; the key names stay."""
    out = copy.deepcopy(obj)
    for part in ("data", "stringData"):
        if isinstance(out.get(part), dict):
            out[part] = {k: "" for k in out[part]}
    out.get("metadata", {}).get("annotations", {}).pop("kubectl.kubernetes.io/last-applied-configuration", None)
    return out


class Kubectl:
    """A cluster reached through `kubectl` with one context."""

    def __init__(self, context: str, run=subprocess.run, kubectl: str = "kubectl"):
        self.context, self._run, self.kubectl = context, run, kubectl

    def _call(self, *args: str, stdin: str | None = None, timeout: int = 180):
        return self._run([self.kubectl, *args, "--context", self.context], input=stdin, capture_output=True,
                         text=True, timeout=timeout)

    def _items(self, kind: str, namespace: str) -> list[dict]:
        scope = () if kind in CLUSTER_SCOPED else ("-n", namespace)
        r = self._call("get", kind, *scope, "-o", "json")
        if r.returncode != 0:
            raise ClusterError(f"kubectl get {kind}: {(r.stderr or '').strip()[:300]}")
        items = json.loads(r.stdout or "{}").get("items", [])
        if kind == "persistentvolumes":  # cluster-wide: keep the volumes of this namespace only
            items = [v for v in items if (v.get("spec", {}).get("claimRef") or {}).get("namespace") == namespace]
        return items

    def apply(self, manifests: list[dict]) -> None:
        r = self._call("apply", "-f", "-", stdin=json.dumps({"apiVersion": "v1", "kind": "List", "items": manifests}))
        if r.returncode != 0:
            raise Rejected((r.stderr or r.stdout or "").strip())

    def capture(self, namespace: str) -> Capture:
        listings = {kind: self._items(kind, namespace) for kind in KINDS}
        listings["secrets"] = [strip_secret(s) for s in listings["secrets"]]
        events = self._items("events", namespace)
        logs: dict[str, str] = {}
        for pod in listings["pods"]:
            name = pod["metadata"]["name"]
            restarts = {s["name"]: s.get("restartCount", 0) for s in pod.get("status", {}).get("containerStatuses", [])}
            for c in pod.get("spec", {}).get("containers", []):
                base = ("logs", name, "-c", c["name"], "-n", namespace, "--tail", "200")
                logs[f"{name}/{c['name']}"] = self._call(*base).stdout or ""
                if restarts.get(c["name"], 0) > 0:
                    logs[f"{name}/{c['name']}/previous"] = self._call(*base, "--previous").stdout or ""
        return Capture(listings, events, logs)

    def delete_namespace(self, namespace: str) -> None:
        self._call("delete", "namespace", namespace, "--wait=true", "--timeout=180s", "--ignore-not-found", timeout=240)

    def settled(self, namespace: str) -> bool:
        return all((d.get("status", {}).get("availableReplicas") or 0) == d.get("spec", {}).get("replicas", 1)
                   for d in self._items("deployments", namespace))


def _sh(*args: str) -> None:
    try:
        subprocess.run(args, check=True, capture_output=True, text=True, timeout=600)
    except subprocess.CalledProcessError as e:
        raise ClusterError(f"{' '.join(args[:3])}: {(e.stderr or e.output or '').strip()[-600:]}") from e


@contextlib.contextmanager
def kind_cluster(name: str) -> Iterator[Kubectl]:
    """A fresh kind cluster for the length of the block, deleted afterwards even after an error."""
    _sh("kind", "create", "cluster", "--name", name, "--wait", "180s")
    try:
        yield Kubectl(f"kind-{name}")
    finally:
        subprocess.run(["kind", "delete", "cluster", "--name", name], capture_output=True, timeout=600)


@contextlib.contextmanager
def kwok_cluster(name: str) -> Iterator[Kubectl]:
    """A kwok cluster (real control plane, simulated nodes, no containers and so no logs)."""
    _sh("kwokctl", "create", "cluster", "--name", name, "--runtime", "binary")
    try:
        _sh("kwokctl", "scale", "node", "--replicas", "2", "--name", name)
        yield Kubectl(f"kwok-{name}")
    finally:
        subprocess.run(["kwokctl", "delete", "cluster", "--name", name], capture_output=True, timeout=600)


class FakeCluster:
    """An in-memory stand-in for tests: keeps what was applied and shows it back."""

    def __init__(self):
        self.objects: dict[str, dict[str, list[dict]]] = {}

    def apply(self, manifests: list[dict]) -> None:
        for m in manifests:
            if "!" in m["metadata"]["name"]:
                raise Rejected(f'{m["kind"]} "{m["metadata"]["name"]}" is invalid: metadata.name: Invalid value')
        for m in manifests:
            if m["kind"] == "Namespace":
                self.objects.setdefault(m["metadata"]["name"], {})
                continue
            ns = self.objects.setdefault(m["metadata"].get("namespace", "default"), {})
            items = ns.setdefault(PLURAL.get(m["kind"], m["kind"].lower() + "s"), [])
            items[:] = [o for o in items if o["metadata"]["name"] != m["metadata"]["name"]] + [copy.deepcopy(m)]

    def capture(self, namespace: str) -> Capture:
        ns = self.objects.get(namespace, {})
        listings = {kind: copy.deepcopy(ns.get(kind, [])) for kind in KINDS}
        listings["secrets"] = [strip_secret(s) for s in listings["secrets"]]
        return Capture(listings, [], {})

    def delete_namespace(self, namespace: str) -> None:
        self.objects.pop(namespace, None)

    def settled(self, namespace: str) -> bool:
        return True
