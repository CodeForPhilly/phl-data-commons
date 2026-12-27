"""Where files go.

Every path is a URL-like root so the same code runs on a laptop (a local folder) and in the
deployment (a bucket, gs://...).

    PDC_DATA_ROOT   local working folder (default: ./data at the repository root)
    PDC_RAW_URL     where dlt lands raw rows (default: file://$PDC_DATA_ROOT/raw)
    PDC_PUBLIC_URL  where published files go (default: $PDC_DATA_ROOT/public)

dbt always reads raw rows from local disk ($PDC_DATA_ROOT/raw). When PDC_RAW_URL is a bucket, the
dbt step first copies the raw files it needs down to that folder (DuckDB cannot read Cloud Storage
with the run's own Google credentials, only with HMAC keys, which this project does not mint).
"""

from __future__ import annotations

import os
from datetime import timedelta
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[3]
DBT_DIR = REPO_ROOT / "dbt"

NULL_YEAR = "__HIVE_DEFAULT_PARTITION__"  # Hive's name for rows with no date

# dbt runs in a subprocess (and from a copy of the project that Dagster keeps), so the data root
# must be an absolute path in the environment before anything starts it.
# dbt-duckdb also needs the folder it writes files to (build/) to exist already.
os.environ["PDC_DATA_ROOT"] = str(Path(os.environ.get("PDC_DATA_ROOT", REPO_ROOT / "data")).resolve())
(Path(os.environ["PDC_DATA_ROOT"]) / "build").mkdir(parents=True, exist_ok=True)


def data_root() -> Path:
    return Path(os.environ.get("PDC_DATA_ROOT", REPO_ROOT / "data")).resolve()


def raw_url() -> str:
    """Where dlt lands raw rows: file://<data root>/raw, or gs://<bucket>/raw when deployed."""
    return os.environ.get("PDC_RAW_URL", (data_root() / "raw").as_uri())


def raw_is_remote() -> bool:
    """Whether dlt lands raw rows somewhere other than the folder dbt reads ($PDC_DATA_ROOT/raw): a
    bucket when deployed (or another local folder), from which the dbt step copies what it needs."""
    url = raw_url()
    return url.startswith("gs://") or Path(url.removeprefix("file://")).resolve() != (data_root() / "raw").resolve()


def work_url() -> str | None:
    """Where a built file waits between the dbt step and the steps that read it (the shrink check,
    publishing), so the run's memory holds one table at a time: PDC_WORK_URL, else a pdc-work/ folder
    in the deployment's logs bucket (DAGSTER_LOGS_BUCKET, which the module sets and deletes after 30
    days). None (no setting, no bucket): built files stay where dbt writes them, as on a laptop."""
    if os.environ.get("PDC_WORK_URL"):
        return os.environ["PDC_WORK_URL"]
    bucket = os.environ.get("DAGSTER_LOGS_BUCKET")
    return f"gs://{bucket}/pdc-work" if bucket else None


def duckdb_memory_limit() -> str:
    """The memory DuckDB may use in each process (dbt's and publishing's). Set explicitly: DuckDB's
    default, 80% of the container's memory, leaves nothing for the files the run holds in /tmp, which
    counts against the same limit on Cloud Run."""
    return os.environ.get("PDC_DUCKDB_MEMORY_LIMIT", "1GB")


def public_url() -> str:
    """Where published files go: a local folder, or gs://<bucket>[/prefix] when deployed."""
    return os.environ.get("PDC_PUBLIC_URL", str(data_root() / "public"))


def build_root() -> Path:
    """Where dbt writes its files; dbt-duckdb does not create the folder itself."""
    root = data_root() / "build"
    root.mkdir(parents=True, exist_ok=True)
    return root


# update_frequency (free text from the source's page) -> how stale a published file may get
# before Dagster marks it overdue. Anything not listed gets no freshness policy.
FRESHNESS = {
    "daily": timedelta(days=3),
    "weekly": timedelta(days=10),
    "monthly": timedelta(days=40),
    "quarterly": timedelta(days=100),
    "yearly": timedelta(days=400),
    "annually": timedelta(days=400),
}
