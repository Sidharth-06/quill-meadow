import random

from rec.apps import make_app
from rec.cluster import FakeCluster
from rec.tasks import record_task, run_tasks, shard


class Clock:
    def __init__(self):
        self.t = 0.0

    def sleep(self, s):
        self.t += max(0.0, s)

    def now(self):
        return self.t


class Timed(FakeCluster):
    def __init__(self, clock):
        super().__init__()
        self.clock, self.applied = clock, []

    def apply(self, manifests):
        self.applied.append((self.clock.t, [m["metadata"]["name"] for m in manifests]))
        super().apply(manifests)


def _deployment(seed):
    return next(m for m in make_app(random.Random(seed), f"inc-{seed}") if m["kind"] == "Deployment")


def task(seed, changes, kind="break", fix=None):
    return {"id": f"t{seed}", "round": 1, "app_seed": seed, "backend": "kind", "kind": kind, "changes": changes,
            "fix": fix, "parent": None}


def test_task_changes_apply_in_order_with_delays():
    clock = Clock()
    c = Timed(clock)
    d = _deployment(5)
    changes = [{"kind": "Deployment", "name": d["metadata"]["name"], "path": "spec.replicas", "new": 3, "delay": 0},
               {"kind": "Deployment", "name": d["metadata"]["name"], "path": "spec.replicas", "new": 1, "delay": 30}]
    t = record_task(c, "kind", task(5, changes), random.Random(0), sleep=clock.sleep, now=clock.now)
    starts = [at for at, _ in c.applied]
    first = starts[-2]
    assert starts[-1] - first == 30
    assert [ch.new for ch in t.changes] == [3, 1] and t.changes[1].as_dict()["delay"] == 30
    d2 = t.as_dict()
    assert d2["task_id"] == "t5" and d2["round"] == 1 and d2["kind"] == "break" and len(d2["after"]) == 5
    assert d2["after"][0]["listings"]["deployments"]


def test_missing_object_is_skipped_not_a_crash():
    clock = Clock()
    t = record_task(Timed(clock), "kind", task(6, [{"kind": "Deployment", "name": "nope", "path": "spec.replicas",
                                                     "new": 3, "delay": 0}]), random.Random(0),
                    sleep=clock.sleep, now=clock.now)
    assert t is None


def test_fix_task_records_broken_then_fixed():
    clock = Clock()
    d = _deployment(7)
    name = d["metadata"]["name"]
    t = record_task(Timed(clock), "kind", task(7, [{"kind": "Deployment", "name": name, "path": "spec.replicas", "new": 4,
                                                     "delay": 0}], kind="fix",
                                                fix={"kind": "Deployment", "name": name, "path": "spec.replicas", "new": 2}),
                    random.Random(0), sleep=clock.sleep, now=clock.now)
    row = t.as_dict()
    dep = lambda cap: next(x for x in cap["listings"]["deployments"] if x["metadata"]["name"] == name)  # noqa: E731
    assert dep(row["broken"])["spec"]["replicas"] == 4 and dep(row["after"][-1])["spec"]["replicas"] == 2
    assert row["fix"]["new"] == 2


def test_shard_takes_every_nth_task_of_its_backend():
    tasks = [{"id": str(i), "backend": "kind" if i % 3 else "kwok"} for i in range(30)]
    kind = [t for t in tasks if t["backend"] == "kind"]
    assert shard(tasks, "kind", 1, 4) == kind[1::4]


def test_run_tasks_records_and_counts_skips():
    clock = Clock()
    d = _deployment(8)
    good = task(8, [{"kind": "Deployment", "name": d["metadata"]["name"], "path": "spec.replicas", "new": 3, "delay": 0}])
    bad = task(9, [{"kind": "Deployment", "name": "nope", "path": "spec.replicas", "new": 3, "delay": 0}])
    written = []

    class Sink:
        def write(self, name, rows):
            written.extend(rows)

    res = run_tasks(lambda: Timed(clock), "kind", [good, bad], Sink(), seed=1, minutes=60, clock=clock.now,
                    sleep=clock.sleep)
    assert res.done == 1 and res.skipped == 1 and len(written) == 1


def test_task_lists_load_from_a_folder_or_the_hub(tmp_path):
    import json

    from rec.sink import DirSink, HubSink
    from rec.tasks import load_tasks
    (tmp_path / "tasks").mkdir()
    (tmp_path / "tasks" / "round-3.jsonl").write_text(json.dumps({"id": "a"}) + "\n" + json.dumps({"id": "b"}) + "\n")
    assert [t["id"] for t in load_tasks(DirSink(tmp_path), 3)] == ["a", "b"]
    hub = HubSink("r", "x", upload=lambda **k: None, download=lambda **k: str(tmp_path / k["filename"]))
    assert [t["id"] for t in load_tasks(hub, 3)] == ["a", "b"]
