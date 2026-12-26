"""Record incidents from a task list instead of at random.

A task names an app (by seed) and the changes to make: object, path, new value (None removes the key) and a delay in
seconds after the first change. ``kind`` is "break" or "alone" (record the changes), or "fix" (record the changes, wait
90 seconds, capture the broken state, then apply ``fix`` and record what follows). Secret values are never written:
a task can only remove a Secret key, as the random mode does.
"""
from __future__ import annotations

import contextlib
import copy
import hashlib
import json
import random
import time
from dataclasses import dataclass

from .apps import make_app
from .cluster import Cluster, Rejected
from .mutate import Change, get_path, set_path
from .record import WAITS, Transition, start_app

FIX_WAIT = 90
MAX_FAILURES_IN_A_ROW = 5


def load_tasks(sink, round_no: int) -> list[dict]:
    """The task list of a round, from the sink's storage (``tasks/round-<n>.jsonl``)."""
    path = sink.download(f"tasks/round-{round_no}.jsonl")
    with open(path, encoding="utf-8") as f:
        return [json.loads(line) for line in f if line.strip()]


def shard(tasks: list[dict], backend: str, index: int, count: int) -> list[dict]:
    """This job's share: every ``count``-th task of its backend, starting at ``index``."""
    return [t for t in tasks if t.get("backend", "kind") == backend][index::count]


def _find(manifests: list[dict], kind: str, name: str) -> dict | None:
    return next((m for m in manifests if m["kind"] == kind and m["metadata"]["name"] == name), None)


def _apply_change(manifests: list[dict], spec: dict) -> Change | None:
    m = _find(manifests, spec["kind"], spec["name"])
    if m is None or (m["kind"] == "Secret" and spec.get("new") is not None):  # a Secret key may only be removed
        return None
    old = copy.deepcopy(get_path(m, spec["path"]))
    try:
        set_path(m, spec["path"], copy.deepcopy(spec.get("new")))
    except (KeyError, IndexError, TypeError):
        return None
    shown_old = "" if m["kind"] == "Secret" else old
    return Change(m["kind"], m["metadata"].get("namespace", ""), m["metadata"]["name"], spec["path"], shown_old,
                  spec.get("new"), delay=int(spec.get("delay") or 0))


def record_task(cluster: Cluster, backend: str, task: dict, rng: random.Random, sleep=time.sleep, now=time.monotonic,
                settle_timeout: int = 120, storage: bool = True) -> Transition | None:
    """One task, or None when a change names an object or path the app does not have."""
    namespace = f"inc-{task['app_seed']}"
    manifests = make_app(random.Random(task["app_seed"]), namespace, storage=storage)
    work = copy.deepcopy(manifests)
    planned = []
    for spec in sorted(task["changes"], key=lambda c: int(c.get("delay") or 0)):
        ch = _apply_change(work, spec)
        if ch is None:
            return None
        planned.append((ch.delay, spec))
    if task["kind"] == "fix" and (task.get("fix") is None or _apply_change(copy.deepcopy(work), task["fix"]) is None):
        return None
    try:
        settled = start_app(cluster, manifests, namespace, rng, sleep, now, settle_timeout, warmups=None)
        before = cluster.capture(namespace)
        live = copy.deepcopy(manifests)
        changes, rejected, broken, after = [], None, None, []
        snaps = [] if task["kind"] == "fix" else list(WAITS)
        events = sorted([(d, 0, s) for d, s in planned] + [(w, 1, None) for w in snaps], key=lambda e: (e[0], e[1]))
        if task["kind"] == "fix":
            events.append((FIX_WAIT, 2, None))
        t0 = now()
        for at, what, spec in events:
            sleep(max(0.0, at - (now() - t0)))  # applying and capturing take time
            if what == 0:
                changes.append(_apply_change(live, spec))
                try:
                    cluster.apply(live)
                except Rejected as e:
                    rejected = rejected or e.text
            elif what == 1:
                after.append(cluster.capture(namespace))
            else:
                broken = cluster.capture(namespace)
        if task["kind"] == "fix":
            fixed = copy.deepcopy(live)
            if _apply_change(fixed, task["fix"]) is not None:
                try:
                    cluster.apply(fixed)
                except Rejected as e:
                    rejected = rejected or e.text
            t1 = now()
            for w in WAITS:
                sleep(max(0.0, w - (now() - t1)))
                after.append(cluster.capture(namespace))
    finally:
        try:
            cluster.delete_namespace(namespace)
        except Exception:  # noqa: BLE001 - names are unique; a namespace still going away harms nothing
            pass
    extra = {"task_id": task["id"], "round": task.get("round"), "kind": task["kind"]}
    if broken is not None:
        extra |= {"broken": broken, "fix": task["fix"]}
    if task.get("parent"):
        extra["parent"] = task["parent"]
    key = json.dumps([backend, task["id"]], sort_keys=True)
    return Transition(hashlib.sha256(key.encode()).hexdigest()[:20], backend, task["app_seed"], settled, before,
                      changes, rejected, after, list(WAITS), extra)


@dataclass
class TaskResult:
    done: int
    skipped: int
    failures: int
    stopped_early: bool


def run_tasks(cluster_factory, backend: str, tasks: list[dict], sink, seed: int, minutes: float, batch: int = 25,
              clock=time.monotonic, sleep=time.sleep, storage: bool = True) -> TaskResult:
    """Record ``tasks`` in order until done or ``minutes`` have passed."""
    rng, rows, done, skipped, failures, in_a_row, index, stopped = random.Random(seed), [], 0, 0, 0, 0, 0, False
    start = clock()

    def flush():
        nonlocal rows, index
        if rows:
            sink.write(f"{backend}-{seed}-t{index:05d}", rows)
            print(f"batch {index}: {len(rows)} rows", flush=True)
            rows, index = [], index + 1

    with contextlib.ExitStack() as stack:
        made = cluster_factory()
        cluster = stack.enter_context(made) if hasattr(made, "__enter__") else made
        try:
            for task in tasks:
                if clock() - start >= minutes * 60:
                    break
                try:
                    t = record_task(cluster, backend, task, rng, sleep=sleep, now=clock, storage=storage)
                except Exception as e:  # noqa: BLE001 - one bad incident must not end the run
                    failures += 1
                    in_a_row += 1
                    print(f"incident failed: {type(e).__name__}", flush=True)
                    if in_a_row >= MAX_FAILURES_IN_A_ROW:
                        stopped = True
                        break
                    continue
                in_a_row = 0
                if t is None:
                    skipped += 1
                    continue
                rows.append(t.as_dict())
                done += 1
                if len(rows) >= batch:
                    flush()
        finally:
            flush()
    return TaskResult(done, skipped, failures, stopped)
