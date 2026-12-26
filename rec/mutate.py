"""Random changes to an app's manifests, recorded only as what changed: object, field, old value, new value.

Nothing here knows or says whether a change will break anything. Some changes are harmless, some are refused by the
API server, some stop pods: the cluster's behaviour afterwards is the only judge.
"""

from __future__ import annotations

import copy
import random
import re
import string
from dataclasses import asdict, dataclass, field

from .apps import IMAGES

FAMILIES = ("image", "env", "env_from", "config_data", "secret_data", "resources", "probe", "labels_selectors",
            "scheduling", "volume", "replicas", "command", "service_ports")
FACTORS = (0.1, 0.25, 0.5, 2, 4, 10)
_STEP = re.compile(r"([^.\[\]]+)|\[(\d+)\]")


@dataclass(frozen=True)
class Change:
    kind: str
    namespace: str
    name: str
    path: str
    old: object
    new: object
    family: str = field(default="", compare=False)  # where it was drawn from; never part of the record
    delay: int = field(default=0, compare=False)  # seconds after the first change (task lists only)

    def as_dict(self) -> dict:
        d = asdict(self)
        d.pop("family")
        if not d["delay"]:
            d.pop("delay")
        return d


def _steps(path: str) -> list:
    return [int(i) if i else k for k, i in _STEP.findall(path)]


def get_path(obj, path: str):
    """The value at ``path`` (``a.b[0].c``), or None when any part is missing."""
    for step in _steps(path):
        try:
            obj = obj[step]
        except (KeyError, IndexError, TypeError):
            return None
    return obj


def set_path(obj, path: str, value) -> None:
    """Set the value at ``path``; None removes a dict key. Missing dicts on the way are created."""
    steps = _steps(path)
    for step in steps[:-1]:
        obj = obj.setdefault(step, {}) if isinstance(step, str) else obj[step]
    last = steps[-1]
    if value is None and isinstance(last, str):
        obj.pop(last, None)
    else:
        obj[last] = value


def candidates(m: dict) -> list[tuple[str, str]]:
    """(family, path) pairs that can be changed in this manifest."""
    kind, out = m["kind"], []
    if kind == "Deployment":
        out += [("replicas", "spec.replicas"), ("labels_selectors", "spec.template.metadata.labels.app"),
                ("scheduling", "spec.template.spec.nodeSelector")]
        pod = m["spec"]["template"]["spec"]
        for i, c in enumerate(pod["containers"]):
            base = f"spec.template.spec.containers[{i}]"
            out.append(("image", f"{base}.image"))
            for res in ("limits", "requests"):
                for q in c.get("resources", {}).get(res, {}):
                    out.append(("resources", f"{base}.resources.{res}.{q}"))
            if "readinessProbe" in c:
                out += [("probe", f"{base}.readinessProbe.tcpSocket.port"), ("probe", f"{base}.readinessProbe.periodSeconds"),
                        ("probe", f"{base}.ports[0].containerPort")]
            for j, e in enumerate(c.get("env", [])):
                if "value" in e:
                    out.append(("env", f"{base}.env[{j}].value"))
                for ref in ("configMapKeyRef", "secretKeyRef"):
                    if ref in e.get("valueFrom", {}):
                        out += [("env", f"{base}.env[{j}].valueFrom.{ref}.name"), ("env", f"{base}.env[{j}].valueFrom.{ref}.key")]
            for j, e in enumerate(c.get("envFrom", [])):
                ref = "configMapRef" if "configMapRef" in e else "secretRef"
                out.append(("env_from", f"{base}.envFrom[{j}].{ref}.name"))
            if "command" in c:
                out.append(("command", f"{base}.command[2]" if len(c["command"]) > 2 else f"{base}.command[0]"))
            if c.get("volumeMounts"):
                out.append(("volume", f"{base}.volumeMounts[0].mountPath"))
        for k, v in enumerate(pod.get("volumes", [])):
            if "persistentVolumeClaim" in v:
                out.append(("volume", f"spec.template.spec.volumes[{k}].persistentVolumeClaim.claimName"))
    elif kind == "ConfigMap":
        out += [("config_data", f"data.{k}") for k in m.get("data", {})] + [("config_data", "data")]
    elif kind == "Secret":
        out += [("secret_data", f"data.{k}") for k in m.get("data", {})]
    elif kind == "PersistentVolumeClaim":
        out += [("volume", "spec.storageClassName"), ("volume", "spec.resources.requests.storage"),
                ("volume", "spec.accessModes")]
    elif kind == "Service":
        out += [("labels_selectors", "spec.selector.app"), ("service_ports", "spec.ports[0].targetPort"),
                ("service_ports", "spec.ports[0].port")]
    return out


def _typo(rng: random.Random, s: str) -> str:
    s = str(s)
    if not s:
        return rng.choice(string.ascii_lowercase)
    i = rng.randrange(len(s))
    pool = string.digits if s[i].isdigit() else (string.ascii_uppercase if s[i].isupper() else string.ascii_lowercase)
    return s[:i] + rng.choice([ch for ch in pool if ch != s[i]] or ["x"]) + s[i + 1:]


def _scale(rng: random.Random, q: str) -> str:
    m = re.fullmatch(r"(\d+)(Mi|Gi|m)?", str(q))
    if not m:
        return _typo(rng, q)
    n, unit = int(m.group(1)), m.group(2) or ""
    return f"{max(1, round(n * rng.choice(FACTORS)))}{unit}"


def _names(manifests: list[dict], kind: str) -> list[str]:
    return [m["metadata"]["name"] for m in manifests if m["kind"] == kind]


def _new_value(rng: random.Random, family: str, path: str, old, manifests: list[dict]):
    if family == "image":
        return rng.choice([f"{old}.99", f"registry.invalid/{old}", _typo(rng, old), *[i for i in IMAGES if i != old]])
    if family in ("env", "env_from"):
        if path.endswith(".name"):
            kind = "ConfigMap" if "configMap" in path else "Secret"
            others = [n for n in _names(manifests, kind) if n != old]
            return rng.choice(others + [_typo(rng, old)])
        return _typo(rng, old)
    if family == "config_data":
        if path == "data":
            keys = list(old)
            k = rng.choice(keys)
            return {(_typo(rng, kk) if kk == k else kk): v for kk, v in old.items()}
        return rng.choice([None, _typo(rng, old)])
    if family == "secret_data":
        return None  # a key goes missing; values are never written into a record
    if family == "resources":
        return _scale(rng, old)
    if family in ("probe", "service_ports"):
        if path.endswith("periodSeconds"):
            return rng.choice([1, 2, 30, 120])
        return rng.choice([p for p in (80, 81, 3000, 8080, 8081, 9000, 9999, rng.randint(1, 65535)) if p != old])
    if family == "labels_selectors":
        return _typo(rng, old)
    if family == "scheduling":
        return rng.choice([{"disk": "ssd"}, {"kubernetes.io/hostname": f"node-{rng.randint(1, 9)}"},
                           {"kubernetes.io/arch": "s390x"}])
    if family == "volume":
        if path.endswith("storageClassName"):
            return rng.choice(["fast", "premium-rwx", _typo(rng, old or "standard")])
        if path.endswith("storage"):
            return rng.choice(["1Ti", "100Gi", "1Mi"])
        if path.endswith("accessModes"):
            return [rng.choice(["ReadWriteMany", "ReadOnlyMany"])]
        return _typo(rng, old)
    if family == "replicas":
        return rng.choice([r for r in range(6) if r != old])
    if family == "command":
        if path.endswith("[0]"):
            return rng.choice(["bash", "/bin/run", _typo(rng, old)])
        return rng.choice([old.replace("httpd", "httpdx"), old.replace("exec ", "exec sleep 5; exit 1; "), _typo(rng, old)])
    raise ValueError(family)


def mutate(manifests: list[dict], rng: random.Random, n: int = 1,
           families: tuple[str, ...] = FAMILIES) -> tuple[list[dict], list[Change]]:
    """A deep copy of ``manifests`` with ``n`` random changes drawn from ``families``, and the changes.
    The input is never modified."""
    out = copy.deepcopy(manifests)
    changes: list[Change] = []
    while len(changes) < n:
        pool: dict[str, list[tuple[int, str]]] = {}
        for i, m in enumerate(out):
            for fam, path in candidates(m):
                if fam in families:
                    pool.setdefault(fam, []).append((i, path))
        if not pool:
            break
        fam = rng.choice(sorted(pool))
        i, path = rng.choice(pool[fam])
        m = out[i]
        old = copy.deepcopy(get_path(m, path))
        new = _new_value(rng, fam, path, old, out)
        if new == old:
            continue
        set_path(m, path, copy.deepcopy(new))
        shown_old = "" if fam == "secret_data" else old
        changes.append(Change(m["kind"], m["metadata"].get("namespace", ""), m["metadata"]["name"], path, shown_old, new, fam))
    return out, changes
