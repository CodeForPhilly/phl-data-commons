"""Built files between the dbt step and the steps that read them.

dbt writes each model's file under $PDC_DATA_ROOT/build: <model>.parquet, or <model>/year=<YYYY>/
for a model built by year. The shrink check and the publish step read it later, in other steps of the
same run. On Cloud Run that folder is memory, so the refresh cannot keep every table's file there
until the end of the dbt step: with all of them the run would need memory for the whole lake.

So when a work store is set (config.work_url(); deployed, a folder in the logs bucket), the dbt
step parks each file there as soon as its batch is built and drops the local copy, and a later step
fetches one table's file, reads it and releases it. Files are kept under the run's root run id, so a
re-execution of a failed step finds the files of the run it re-executes. The publish step discards a
table's parked file once published; the logs bucket deletes anything left after 30 days.

With no work store (a laptop), every method is a no-op and the files stay where dbt wrote them.
"""

from __future__ import annotations

import shutil
from pathlib import Path

from .config import build_root, work_url
from .store import open_store


def built_name(model: str, by_year: bool) -> str:
    """The file (or folder, for a model built by year) dbt writes for a model, relative to build/."""
    return model if by_year else f"{model}.parquet"


def _prefix(name: str) -> str:
    """The store prefix of a file, or of everything in a folder (and nothing in a longer name's folder)."""
    return name if name.endswith(".parquet") else f"{name}/"


class Work:
    def __init__(self, run_key: str, url: str | None = None, local: Path | None = None):
        url = url if url is not None else work_url()
        self.local = local or build_root()
        self.remote = open_store(f"{url.rstrip('/')}/{run_key}") if url else None

    def path(self, name: str) -> Path:
        return self.local / name

    def park(self, name: str) -> int:
        """Put a built file (or folder) in the work store and drop the local copy. Returns bytes moved."""
        if self.remote is None:
            return 0
        src = self.path(name)
        files = [src] if src.is_file() else sorted(p for p in src.rglob("*") if p.is_file()) if src.exists() else []
        self.remote.delete_prefix(_prefix(name))  # an earlier attempt's files: a year built then and not now is gone
        size = 0
        for f in files:
            size += f.stat().st_size
            self.remote.put_file(f, str(f.relative_to(self.local)))
        self.release(name)
        return size

    def fetch(self, name: str) -> Path | None:
        """The built file (or folder), copied back from the work store when parked. None when the
        model was not built."""
        local = self.path(name)
        if self.remote is not None and not local.exists():
            self.remote.download_prefix(_prefix(name), self.local)
        return local if local.exists() else None

    def release(self, name: str) -> None:
        """Drop the local copy of a parked file; it stays in the work store."""
        if self.remote is None:
            return
        p = self.path(name)
        if p.is_dir():
            shutil.rmtree(p, ignore_errors=True)
        else:
            p.unlink(missing_ok=True)

    def discard(self, name: str) -> None:
        """Delete a parked file from the work store too, once nothing else in the run reads it."""
        if self.remote is not None:
            self.release(name)
            self.remote.delete_prefix(_prefix(name))


def run_key(context) -> str:
    """The run a step's parked files belong to: the root run, so a re-execution shares them."""
    run = context.run
    return run.root_run_id or run.run_id
