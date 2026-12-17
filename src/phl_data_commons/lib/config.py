"""The dataset list (datasets.yaml) and where files go.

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
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from pathlib import Path

import yaml

REPO_ROOT = Path(__file__).resolve().parents[3]
DATASETS_FILE = REPO_ROOT / "datasets.yaml"
DBT_DIR = REPO_ROOT / "dbt"

NULL_YEAR = "__HIVE_DEFAULT_PARTITION__"  # Hive's name for rows with no date
FIRST_YEAR = 2015  # default first partition of a yearly dataset; override with first_year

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
    return raw_url().startswith("gs://")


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


@dataclass(frozen=True)
class Dataset:
    id: str
    title: str
    topic: str
    source: str  # "arcgis" or "carto"
    kind: str  # "layer" (has geometry) or "table"
    update_frequency: str
    frequency_source: str
    min_days: int
    enabled: bool = False
    url: str | None = None  # arcgis: the FeatureServer layer URL
    table: str | None = None  # carto: the table name
    mode: str | None = None  # "yearly": one partition per year of date_col
    date_col: str | None = None
    edit_col: str | None = None
    first_year: int = FIRST_YEAR
    history_key: str | None = None  # a stable key column: build <id>_history from the snapshots
    extra: dict = field(default_factory=dict)

    @property
    def yearly(self) -> bool:
        return self.mode == "yearly"

    @property
    def snapshots(self) -> bool:
        """Whether publishing keeps dated snapshot copies of each changed extract. A dataset loaded
        by year (mode: yearly) is a log partitioned by year: its year files are its own history, so
        it keeps none. Every other dataset is a current-state extract and keeps them."""
        return not self.yearly

    @property
    def spatial(self) -> bool:
        return self.kind == "layer"

    @property
    def freshness(self) -> timedelta | None:
        return FRESHNESS.get(self.update_frequency.strip().lower())

    def years(self, today: datetime | None = None) -> list[str]:
        """The static partition keys of a yearly dataset: every year to this one, then no-date."""
        this_year = (today or datetime.now(UTC)).year
        return [str(y) for y in range(self.first_year, this_year + 1)] + [NULL_YEAR]


KNOWN = {f for f in Dataset.__dataclass_fields__ if f != "extra"}


def load_datasets(path: Path = DATASETS_FILE, enabled_only: bool = True) -> list[Dataset]:
    rows = yaml.safe_load(path.read_text())["datasets"]
    out = []
    for row in rows:
        d = Dataset(**{k: v for k, v in row.items() if k in KNOWN},
                    extra={k: v for k, v in row.items() if k not in KNOWN})
        if d.source == "arcgis" and not d.url:
            raise ValueError(f"{d.id}: an arcgis dataset needs url")
        if d.source == "carto" and not d.table:
            raise ValueError(f"{d.id}: a carto dataset needs table")
        if d.yearly and not d.date_col:
            raise ValueError(f"{d.id}: mode yearly needs date_col")
        if d.history_key and not d.snapshots:
            raise ValueError(f"{d.id}: history_key needs snapshots, which a dataset loaded by year does not keep")
        if d.enabled or not enabled_only:
            out.append(d)
    return out
