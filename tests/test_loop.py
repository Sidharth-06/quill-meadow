import gzip
import json

from rec.__main__ import run
from rec.cluster import FakeCluster, Rejected
from rec.sink import DirSink, HubSink


class Clock:
    def __init__(self, step=7.0):
        self.t, self.step = 0.0, step

    def __call__(self):
        self.t += self.step
        return self.t


def rows_in(path):
    return [json.loads(line) for f in sorted(path.glob("*.jsonl.gz")) for line in gzip.open(f, "rt", encoding="utf-8")]


def test_loop_flushes_every_batch_and_at_the_end(tmp_path):
    n = run(FakeCluster, "fake", minutes=10, sink=DirSink(tmp_path), seed=1, batch=25, clock=Clock(), sleep=lambda s: None).done
    files = sorted(tmp_path.glob("*.jsonl.gz"))
    assert n > 25 and len(rows_in(tmp_path)) == n and len(files) == -(-n // 25)
    assert len({r["id"] for r in rows_in(tmp_path)}) == n


def test_loop_goes_on_after_a_failed_incident(tmp_path):
    class Flaky(FakeCluster):
        calls = 0

        def apply(self, ms):
            Flaky.calls += 1
            if Flaky.calls == 1:
                raise Rejected("the server could not find the requested resource")
            super().apply(ms)

    n = run(Flaky, "fake", minutes=3, sink=DirSink(tmp_path), seed=2, batch=25, clock=Clock(), sleep=lambda s: None).done
    assert n >= 1 and len(rows_in(tmp_path)) == n


def test_hub_sink_keeps_rows_when_upload_fails(tmp_path):
    calls = []

    def upload(**kw):
        calls.append(kw["path_in_repo"])
        if len(calls) <= 4:
            raise OSError("rate limited")

    s = HubSink("org/x", token="t", upload=upload, waits=(0, 0, 0), pending=tmp_path / "pending")
    s.write("b1", [{"a": 1}])  # four tries fail: kept in pending/
    assert list((tmp_path / "pending").glob("b1.jsonl.gz"))
    s.write("b2", [{"a": 2}])  # pending b1 goes first, then b2
    assert calls[-2:] == ["b1.jsonl.gz", "b2.jsonl.gz"]
    assert not list((tmp_path / "pending").glob("*"))


def test_a_run_that_keeps_failing_reports_it():
    class Dead(FakeCluster):
        def apply(self, ms):
            raise FileNotFoundError("kubectl")

    res = run(Dead, "fake", minutes=10, sink=DirSink(tmp_path_factory_dir()), seed=3, clock=Clock(), sleep=lambda s: None)
    assert res.done == 0 and res.stopped_early and res.failures >= 5


def tmp_path_factory_dir():
    import tempfile, pathlib
    return pathlib.Path(tempfile.mkdtemp())


def test_exit_code_is_not_zero_when_nothing_was_kept(tmp_path):
    from rec.__main__ import exit_code
    from rec.__main__ import RunResult

    assert exit_code(RunResult(done=40, failures=0, stopped_early=False), pending=0) == 0
    assert exit_code(RunResult(done=0, failures=0, stopped_early=False), pending=0) == 1
    assert exit_code(RunResult(done=40, failures=5, stopped_early=True), pending=0) == 1
    assert exit_code(RunResult(done=40, failures=0, stopped_early=False), pending=2) == 1


def test_hub_sink_refuses_an_empty_repo_or_token(monkeypatch):
    import pytest
    from rec.sink import open_sink

    monkeypatch.setenv("DATA_REPO", "")
    monkeypatch.setenv("HF_TOKEN", "x")
    with pytest.raises(ValueError):
        open_sink("hub:DATA_REPO")
