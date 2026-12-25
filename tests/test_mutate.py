import copy
import random

from rec.apps import make_app
from rec.mutate import FAMILIES, Change, candidates, mutate


def test_mutate_changes_exactly_what_it_reports():
    for seed in range(300):
        rng = random.Random(seed)
        ms = make_app(rng, "ns")
        before = copy.deepcopy(ms)
        after, changes = mutate(ms, rng, n=1)
        assert ms == before  # input untouched
        assert len(changes) == 1 and isinstance(changes[0], Change)
        assert changes[0].old != changes[0].new
        assert after != before


def test_every_family_is_reachable():
    seen = set()
    for seed in range(2000):
        rng = random.Random(seed)
        for m in make_app(rng, "ns"):
            seen |= {f for f, _ in candidates(m)}
    assert seen == set(FAMILIES)


def test_every_family_is_drawn_by_mutate():
    drawn = set()
    for seed in range(3000):
        rng = random.Random(seed)
        _, ch = mutate(make_app(rng, "ns"), rng, n=1)
        drawn.add(ch[0].family)
    assert drawn == set(FAMILIES)


def test_changes_carry_no_failure_label():
    rng = random.Random(1)
    _, ch = mutate(make_app(rng, "ns"), rng, n=3)
    assert set(ch[0].as_dict()) == {"kind", "namespace", "name", "path", "old", "new"}


def test_namespace_object_is_never_changed():
    for seed in range(200):
        rng = random.Random(seed)
        _, ch = mutate(make_app(rng, "ns"), rng, n=2)
        assert all(c.kind != "Namespace" for c in ch)


def test_reported_path_holds_the_new_value():
    from rec.mutate import get_path
    for seed in range(300):
        rng = random.Random(seed)
        after, ch = mutate(make_app(rng, "ns"), rng, n=1)
        c = ch[0]
        m = next(m for m in after if m["kind"] == c.kind and m["metadata"]["name"] == c.name)
        assert get_path(m, c.path) == c.new


def test_secret_changes_remove_a_data_key_so_kubectl_apply_really_removes_it():
    seen = 0
    for seed in range(3000):
        rng = random.Random(seed)
        _, ch = mutate(make_app(rng, "ns"), rng, n=1)
        if ch[0].family == "secret_data":
            seen += 1
            assert ch[0].path.startswith("data.") and ch[0].old == "" and ch[0].new is None
    assert seen


def test_mutate_can_be_limited_to_some_families():
    for seed in range(300):
        rng = random.Random(seed)
        _, ch = mutate(make_app(rng, "ns"), rng, n=2, families=("replicas", "scheduling"))
        assert {c.family for c in ch} <= {"replicas", "scheduling"}
