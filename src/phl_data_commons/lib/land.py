"""Land one dataset (or one year of it) with dlt, as Parquet under the raw root.

    <raw root>/<dataset id>/rows/*.parquet          a whole dataset, replaced on each load
    <raw root>/<dataset id>/rows_<year>/*.parquet   one year of a yearly dataset

The raw root is a file:// URL locally. dlt's filesystem destination takes gs:// (or s3://) the
same way, so pointing PDC_RAW_URL at a bucket is a configuration change, not a code change.
"""

from __future__ import annotations

from dataclasses import dataclass

import dlt
from dlt.destinations import filesystem

from .config import Dataset, data_root, raw_is_remote, raw_url
from .sources import Probe, source_for


@dataclass
class LoadResult:
    rows: int
    table: str
    load_id: str
    files: list[str]


def land(dataset: Dataset, probe: Probe, partition: str | None = None) -> LoadResult:
    source = source_for(dataset, probe, partition)
    table = next(iter(source.resources))
    pipeline = dlt.pipeline(
        pipeline_name=f"pdc_{dataset.id}" + (f"_{table}" if partition else ""),
        pipelines_dir=str(data_root() / ".dlt"),
        destination=filesystem(bucket_url=raw_url()),
        dataset_name=dataset.id,
        progress="log",
    )
    info = pipeline.run(source, loader_file_format="parquet")
    rows = pipeline.last_trace.last_normalize_info.row_counts.get(table, 0)
    files = [j.file_path for p in info.load_packages for j in p.jobs.get("completed_jobs", [])
             if j.job_file_info.table_name == table]
    return LoadResult(rows=rows, table=table, load_id=info.loads_ids[-1] if info.loads_ids else "", files=files)


def stage_raw(dataset_ids: list[str]) -> int:
    """Copy the raw rows of these datasets from the bucket to local disk for dbt, replacing any
    older copy. A no-op when the raw root is already local. Returns the number of files."""
    if not raw_is_remote():
        return 0
    import shutil

    from .store import GcsStore

    store = GcsStore(raw_url())
    local = data_root() / "raw"
    n = 0
    for did in dataset_ids:
        shutil.rmtree(local / did, ignore_errors=True)
        n += len(store.download_prefix(f"{did}/rows", local, suffix=".parquet"))
    return n
