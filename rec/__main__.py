"""Record incidents until the time is up, writing them in batches.

    python -m <package> --backend kind --minutes 330 --sink hub:DATA_REPO --seed 12345

The run fails (exit code 1) when it recorded nothing, when it stopped because incidents kept failing, or when batches
could not be uploaded: a green run always means rows were kept.
"""

from __future__ import annotations

import argparse
import contextlib
import random
import sys
import time
from dataclasses import dataclass

from .cluster import kind_cluster, kwok_cluster
from .mutate import FAMILIES
from .record import record_one
from .sink import Sink, open_sink
from .tasks import load_tasks, run_tasks, shard

MAX_FAILURES_IN_A_ROW = 5
# kwok has no kubelet: pods turn Ready whatever their image, command, probe or settings, and nothing provisions volumes.
# There, only what the control plane decides is worth recording.
KWOK_FAMILIES = ("replicas", "labels_selectors", "scheduling", "service_ports", "resources")


@dataclass
class RunResult:
    done: int
    failures: int
    stopped_early: bool


def run(cluster_factory, backend: str, minutes: float, sink: Sink, seed: int, batch: int = 25,
        clock=time.monotonic, sleep=time.sleep, storage: bool = True, families: tuple[str, ...] = FAMILIES) -> RunResult:
    """Record until ``minutes`` have passed."""
    rng, rows, done, failures, in_a_row, index, stopped = random.Random(seed), [], 0, 0, 0, 0, False
    start = clock()

    def flush():
        nonlocal rows, index
        if rows:
            sink.write(f"{backend}-{seed}-{index:05d}", rows)
            print(f"batch {index}: {len(rows)} rows", flush=True)
            rows, index = [], index + 1

    with contextlib.ExitStack() as stack:
        made = cluster_factory()
        cluster = stack.enter_context(made) if hasattr(made, "__enter__") else made
        i = 0
        try:
            while clock() - start < minutes * 60:
                i += 1
                try:
                    t = record_one(cluster, backend, seed * 1_000_000 + i, rng, sleep=sleep, storage=storage,
                                   families=families)
                except Exception as e:  # noqa: BLE001 - one bad incident must not end the run
                    failures += 1
                    in_a_row += 1
                    print(f"incident failed: {type(e).__name__}", flush=True)
                    if in_a_row >= MAX_FAILURES_IN_A_ROW:
                        stopped = True
                        break
                    continue
                in_a_row = 0
                rows.append(t.as_dict())
                done += 1
                if len(rows) >= batch:
                    flush()
        finally:
            flush()
    return RunResult(done, failures, stopped)


def exit_code(result: RunResult, pending: int) -> int:
    return 0 if result.done > 0 and not result.stopped_early and pending == 0 else 1


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--backend", choices=("kind", "kwok"), required=True)
    ap.add_argument("--minutes", type=float, default=330)
    ap.add_argument("--sink", required=True)
    ap.add_argument("--seed", type=int, required=True)
    ap.add_argument("--tasks", default="", help="where the task list is (same forms as --sink); empty = random mode")
    ap.add_argument("--round", type=int, default=None)
    ap.add_argument("--shard", default="0/1", help="this job's share of the list: index/count")
    a = ap.parse_args()
    sink = open_sink(a.sink)
    name = f"r{a.seed % 100000}"
    if a.tasks:
        index, count = (int(x) for x in a.shard.split("/"))
        mine = shard(load_tasks(open_sink(a.tasks), a.round), a.backend, index, count)
        factory = (lambda: kind_cluster(name)) if a.backend == "kind" else (lambda: kwok_cluster(name))
        res = run_tasks(factory, a.backend, mine, sink, a.seed, a.minutes, storage=a.backend == "kind")
        pending = sink.pending_count() if hasattr(sink, "pending_count") else 0
        print(f"tasks {len(mine)}, recorded {res.done}, skipped {res.skipped}, failed {res.failures}, "
              f"waiting to upload {pending}", flush=True)
        sys.exit(0 if res.done > 0 and not res.stopped_early and pending == 0 else 1)
    if a.backend == "kind":
        result = run(lambda: kind_cluster(name), "kind", a.minutes, sink, a.seed)
    else:
        result = run(lambda: kwok_cluster(name), "kwok", a.minutes, sink, a.seed, storage=False, families=KWOK_FAMILIES)
    pending = sink.pending_count() if hasattr(sink, "pending_count") else 0
    print(f"recorded {result.done}, failed {result.failures}, waiting to upload {pending}", flush=True)
    sys.exit(exit_code(result, pending))


if __name__ == "__main__":
    main()
