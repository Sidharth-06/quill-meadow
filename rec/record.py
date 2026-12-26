"""One incident from start to finish: a healthy app, some random changes, and what the cluster does afterwards.

The app is applied in its own namespace and given time to settle; the cluster is captured; the changed manifests are
applied (with no change at all one time in ten: a cluster that stays the same is behaviour too); the cluster is
captured again after each of ``WAITS`` seconds. A change the API server refuses is kept with the server's message,
and the cluster is still captured. The namespace is always deleted at the end.
"""

from __future__ import annotations

import hashlib
import json
import random
import time
from dataclasses import dataclass, field

from .apps import make_app
from .cluster import Capture, Cluster, Rejected
from .mutate import FAMILIES, Change, mutate

WAITS = (10, 20, 30, 60, 90)
CHANGE_COUNTS = ((0, 0.1), (1, 0.7), (2, 0.15), (3, 0.05))


@dataclass
class Transition:
    id: str
    backend: str
    app_seed: int
    settled: bool
    before: Capture
    changes: list[Change]
    rejected: str | None
    after: list[Capture]
    waits: list[int] = field(default_factory=lambda: list(WAITS))
    task: dict | None = None  # task_id, round, kind, broken (a Capture), fix: only for rows recorded from a task list

    def as_dict(self) -> dict:
        return {"id": self.id, "backend": self.backend, "app_seed": self.app_seed, "settled": self.settled,
                "before": self.before.as_dict(), "changes": [c.as_dict() for c in self.changes],
                "rejected": self.rejected, "after": [a.as_dict() for a in self.after],
                "waits": list(self.waits)} | ({k: (v.as_dict() if hasattr(v, "as_dict") else v) for k, v in self.task.items()} if self.task else {})


def _count(rng: random.Random) -> int:
    x, acc = rng.random(), 0.0
    for n, p in CHANGE_COUNTS:
        acc += p
        if x < acc:
            return n
    return CHANGE_COUNTS[-1][0]


def settle(cluster: Cluster, namespace: str, sleep, now, timeout: int) -> bool:
    start = now()
    while True:
        if cluster.settled(namespace):
            return True
        if now() - start >= timeout:
            return False
        sleep(5)


def start_app(cluster: Cluster, manifests: list[dict], namespace: str, rng: random.Random, sleep, now,
              settle_timeout: int, warmups: int | None) -> bool:
    """Apply the healthy app and let it settle, after 0 to 2 harmless rollouts (so old ReplicaSets do not single out
    the object about to change). Returns whether it settled."""
    cluster.apply(manifests)
    settled = settle(cluster, namespace, sleep, now, settle_timeout)
    for k in range(rng.choice((0, 1, 1, 2)) if warmups is None else warmups):
        for d in manifests:
            if d["kind"] == "Deployment" and rng.random() < 0.5:
                d["spec"]["template"]["metadata"].setdefault("annotations", {})["rollout"] = f"w{k}"
        cluster.apply(manifests)
        settled = settle(cluster, namespace, sleep, now, settle_timeout)
    return settled


def record_one(cluster: Cluster, backend: str, app_seed: int, rng: random.Random, sleep=time.sleep,
               settle_timeout: int = 120, now=time.monotonic, storage: bool = True,
               families: tuple[str, ...] = FAMILIES, warmups: int | None = None) -> Transition:
    namespace = f"inc-{app_seed}"
    manifests = make_app(random.Random(app_seed), namespace, storage=storage)
    try:
        settled = start_app(cluster, manifests, namespace, rng, sleep, now, settle_timeout, warmups)
        before = cluster.capture(namespace)
        changed, changes = mutate(manifests, rng, n=_count(rng), families=families)
        rejected = None
        try:
            cluster.apply(changed)
        except Rejected as e:
            rejected = e.text
        after, waited = [], 0
        for w in WAITS:
            sleep(w - waited)
            waited = w
            after.append(cluster.capture(namespace))
    finally:
        try:
            cluster.delete_namespace(namespace)
        except Exception:  # noqa: BLE001 - names are unique; a namespace still going away harms nothing
            pass
    key = json.dumps([backend, app_seed, [c.as_dict() for c in changes]], sort_keys=True, default=str)
    return Transition(hashlib.sha256(key.encode()).hexdigest()[:20], backend, app_seed, settled, before, changes,
                      rejected, after)
