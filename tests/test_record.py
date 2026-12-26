import random

from rec.cluster import FakeCluster, Rejected
from rec.record import WAITS, record_one


def nosleep(s):
    pass


class Watch(FakeCluster):
    def __init__(self):
        super().__init__()
        self.deleted = []

    def delete_namespace(self, ns):
        self.deleted.append(ns)
        super().delete_namespace(ns)


def test_one_incident_records_before_changes_and_three_afters():
    c = Watch()
    t = record_one(c, "fake", 11, random.Random(11), sleep=nosleep)
    assert t.id and t.backend == "fake" and t.app_seed == 11 and t.settled
    assert len(t.after) == len(WAITS) and t.before.listings["deployments"]
    assert c.deleted == ["inc-11"]
    d = t.as_dict()
    assert set(d) == {"id", "backend", "app_seed", "settled", "before", "changes", "rejected", "after", "waits"}


def test_rejected_change_is_kept_and_namespace_still_deleted():
    class Rejecting(Watch):
        n = 0

        def apply(self, ms):
            self.n += 1
            if self.n % 2 == 0:
                raise Rejected("spec.replicas: Invalid value: -1")
            super().apply(ms)

    c = Rejecting()
    rng = random.Random(3)
    ts = [record_one(c, "fake", s, rng, sleep=nosleep, warmups=0) for s in range(30)]  # every second apply is the change
    changed = [t for t in ts if t.changes]
    assert changed and all("Invalid value" in t.rejected for t in changed)
    assert all(len(t.after) == len(WAITS) for t in changed)
    assert c.deleted == [f"inc-{s}" for s in range(30)]


def test_namespace_deleted_when_capture_crashes():
    class Crash(Watch):
        def capture(self, ns):
            raise RuntimeError("boom")

    c = Crash()
    try:
        record_one(c, "fake", 5, random.Random(5), sleep=nosleep)
    except RuntimeError:
        pass
    assert c.deleted == ["inc-5"]


def test_some_incidents_have_no_change():
    rng = random.Random(0)
    ts = [record_one(FakeCluster(), "fake", s, rng, sleep=nosleep) for s in range(200)]
    assert 5 <= sum(not t.changes for t in ts) <= 40


def test_unsettled_app_is_recorded_as_unsettled():
    class Never(FakeCluster):
        def settled(self, ns):
            return False

    clock = iter(range(0, 10_000, 5))
    t = record_one(Never(), "fake", 1, random.Random(1), sleep=nosleep, now=lambda: next(clock))
    assert t.settled is False


def test_waits_are_slept_as_differences():
    slept = []
    record_one(FakeCluster(), "fake", 2, random.Random(2), sleep=slept.append)
    assert slept[-len(WAITS):] == [WAITS[0]] + [b - a for a, b in zip(WAITS, WAITS[1:])]


def test_a_slow_namespace_deletion_keeps_the_finished_incident():
    import subprocess

    class Slow(FakeCluster):
        def delete_namespace(self, ns):
            raise subprocess.TimeoutExpired("kubectl", 240)

    t = record_one(Slow(), "fake", 3, random.Random(3), sleep=nosleep)
    assert len(t.after) == len(WAITS)


def test_record_one_passes_storage_and_families_through():
    rng = random.Random(4)
    ts = [record_one(FakeCluster(), "kwok", s, rng, sleep=nosleep, storage=False, families=("replicas",)) for s in range(60)]
    assert all(c["path"] == "spec.replicas" for t in ts for c in t.as_dict()["changes"])
    assert not any(t.before.listings["persistentvolumeclaims"] for t in ts)


def test_harmless_rollouts_come_first_so_old_replicasets_are_normal():
    class Count(FakeCluster):
        applied = []

        def apply(self, ms):
            Count.applied.append([m for m in ms if m["kind"] == "Deployment"])
            super().apply(ms)

    rng = random.Random(9)
    record_one(Count(), "fake", 21, rng, sleep=nosleep, warmups=2)
    deps = Count.applied
    assert len(deps) == 4  # app, two warm-up rollouts, the change
    notes = [d["spec"]["template"]["metadata"].get("annotations", {}) for d in deps[1]]
    assert any("rollout" in n for n in notes)


def test_record_one_captures_five_snapshots_and_says_when():
    t = record_one(Watch(), "fake", 12, random.Random(12), sleep=nosleep)
    assert len(t.after) == 5 and t.waits == [10, 20, 30, 60, 90]
    assert t.as_dict()["waits"] == [10, 20, 30, 60, 90]
