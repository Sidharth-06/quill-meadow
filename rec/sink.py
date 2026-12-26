"""Where finished incidents go: a folder, or a private repository on the Hub. A failed upload never loses rows."""

from __future__ import annotations

import gzip
import json
import os
import time
from pathlib import Path
from typing import Protocol


class Sink(Protocol):
    def write(self, name: str, rows: list[dict]) -> None: ...


def _dump(path: Path, rows: list[dict]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with gzip.open(path, "wt", encoding="utf-8") as f:
        for r in rows:
            f.write(json.dumps(r, default=str) + "\n")


class DirSink:
    def __init__(self, root: Path):
        self.root = Path(root)

    def write(self, name: str, rows: list[dict]) -> None:
        _dump(self.root / f"{name}.jsonl.gz", rows)

    def download(self, name: str) -> Path:
        return self.root / name


class HubSink:
    """Each batch is written to ``pending/`` first and removed only once it is uploaded; older batches go first."""

    def __init__(self, repo_id: str, token: str, upload=None, waits=(5, 15, 45), pending: Path = Path("pending"),
                 sleep=time.sleep, download=None):
        self.repo_id, self.waits, self.pending, self.sleep = repo_id, waits, Path(pending), sleep
        if upload is None or download is None:
            from huggingface_hub import HfApi
            api = HfApi(token=token)
            upload, download = upload or api.upload_file, download or api.hf_hub_download
        self.upload, self._download = upload, download

    def download(self, name: str) -> Path:
        return Path(self._download(repo_id=self.repo_id, filename=name, repo_type="dataset"))

    def _send(self, path: Path) -> bool:
        for wait in (0, *self.waits):
            if wait:
                self.sleep(wait)
            try:
                self.upload(path_or_fileobj=str(path), path_in_repo=path.name, repo_id=self.repo_id, repo_type="dataset")
                return True
            except Exception:  # noqa: BLE001 - network, rate limits: try again, then keep the file
                continue
        return False

    def pending_count(self) -> int:
        return len(list(self.pending.glob("*.jsonl.gz")))

    def write(self, name: str, rows: list[dict]) -> None:
        _dump(self.pending / f"{name}.jsonl.gz", rows)
        for path in sorted(self.pending.glob("*.jsonl.gz")):
            if not self._send(path):
                return
            path.unlink()


def open_sink(spec: str) -> Sink:
    """``dir:<folder>`` or ``hub:<name of the environment variable holding the repo id>`` (token in HF_TOKEN)."""
    kind, _, value = spec.partition(":")
    if kind == "dir":
        return DirSink(Path(value))
    if kind == "hub":
        repo, token = os.environ.get(value, ""), os.environ.get("HF_TOKEN", "")
        if not repo or not token:
            raise ValueError("the repository and the token must both be set")
        return HubSink(repo, token)
    raise ValueError(f"unknown sink {spec!r}")
