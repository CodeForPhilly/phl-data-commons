"""Generate the dbt files for datasets in datasets.yaml.

    uv run python scripts/new_collection.py council_districts_2024   # one dataset
    uv run python scripts/new_collection.py --enabled                # every enabled dataset

For each dataset it asks the service for its field list (two small requests) and writes

    dbt/models/staging/<topic>/stg_<id>.sql   one line: {{ stage('<id>') }}
    dbt/models/staging/<topic>/stg_<id>.yml   the columns, each with a description

It never overwrites an existing pair (pass --force to regenerate). It always rewrites
dbt/models/staging/_sources.yml from the enabled rows of datasets.yaml.

A description is seeded from the service: the field's own description when it has one, else its
alias when that says more than the column name. Otherwise the column gets a stub starting with
"Not yet documented", which the dbt test assert_no_stub_descriptions reports as a warning until a
person replaces it. Descriptions are the source of truth for Dagster's asset metadata and for the
published STAC `table:columns`.
"""

from __future__ import annotations

import argparse
import sys
from pathlib import Path

import yaml

from phl_data_commons.lib.config import DBT_DIR, Dataset, load_datasets
from phl_data_commons.lib.sources import NAMING, Field, probe

STAGING = DBT_DIR / "models" / "staging"
STUB = "Not yet documented"


def describe(f: Field) -> str:
    if f.description:
        return f.description
    alias = f.alias.strip()
    if alias and alias.replace(" ", "_").lower() not in (f.name.lower(), f.source_name.lower()):
        return f"{alias} (the source's label for {f.source_name})."
    return f"{STUB}: the source field {f.source_name} ({f.source_type.removeprefix('esriFieldType')})."


def column(f: Field, dataset: Dataset) -> dict:
    """A published column keeps the source's own name, lower-cased (date_ stays date_, where dlt
    lands it as datex); `expr` then reads the landed column."""
    name, raw = f.source_name.lower(), f'"{f.name}"'
    expr = None
    if f.source_type == "esriFieldTypeDate":  # epoch milliseconds
        expr = f"to_timestamp({raw} / 1000.0)"
    elif f.source_type == "date":  # Carto timestamps arrive as ISO text
        expr = f"try_cast({raw} as timestamp)"
    elif name != f.name:
        expr = raw
    if dataset.yearly and name == "year":  # the partition column takes the name `year`
        name = "source_year"
    col: dict = {"name": name, "description": describe(f)}
    if expr or name != f.name:
        col["meta"] = {"expr": expr or raw}
    return col


def model_yaml(dataset: Dataset, fields: list[Field]) -> dict:
    cols = [column(f, dataset) for f in fields]
    if dataset.spatial:
        cols.append({"name": "geometry", "description": "The feature's shape in WGS 84 longitude and latitude (EPSG:4326)."})
    if dataset.yearly:
        cols.append({
            "name": "year",
            "description": f"Year of {dataset.date_col}, as text; null when the row has no date. "
                           "The published file is split into one Hive partition per value.",
            "meta": {"expr": f'left(cast("{NAMING.normalize_identifier(dataset.date_col)}" as varchar), 4)'},
        })
    model = {
        "name": f"stg_{dataset.id}",
        "description": f"{dataset.title}, as the City publishes it, with types cast and the shape as a geometry. "
                       f"Source page: {dataset.frequency_source}",
        "meta": {"dataset": dataset.id, "topic": dataset.topic},
        "columns": cols,
    }
    if dataset.yearly:
        model["config"] = {"options": {"partition_by": "year", "overwrite": True}}
    return {"version": 2, "models": [model]}


def history_yaml(dataset: Dataset, staging: dict) -> dict:
    """The history model's YAML: the staging model's columns, then the three history columns."""
    cols = [{"name": c["name"], "description": c["description"]} for c in staging["models"][0]["columns"]]
    cols += [
        {"name": "row_hash", "description": "md5 of every published column of this version of the row."},
        {"name": "valid_from", "description": "Date of the first snapshot that showed this version of the row."},
        {"name": "valid_to", "description": "Date of the first snapshot that no longer showed it (the row changed or "
                                            "was removed); null while the row is current."},
    ]
    key = dataset.history_key
    return {"version": 2, "models": [{
        "name": f"{dataset.id}_history",
        "description": f"Every version of each row of {dataset.title}, one row per {key} per version, from the "
                       f"dated snapshots this project published. {key} is the stable key. History starts at "
                       "the first snapshot this project captured.",
        "columns": cols,
        "data_tests": [{"unique_combination": {"arguments": {"columns": [key, "valid_from"]}}}],
    }]}


def sources_yaml(datasets: list[Dataset]) -> dict:
    root = "{{ env_var('PDC_RAW_PATH', env_var('PDC_DATA_ROOT', '../data') ~ '/raw') }}"
    snap_root = "{{ env_var('PDC_DATA_ROOT', '../data') }}/snapshots"
    with_history = [d for d in datasets if d.history_key]
    return {
        "version": 2,
        "sources": [{
            "name": "raw",
            "description": "Rows as dlt landed them from each service, one folder per dataset. "
                           "Generated from datasets.yaml by scripts/new_collection.py; do not edit by hand.",
            "meta": {"external_location": f"read_parquet('{root}/{{name}}/rows*/*.parquet', union_by_name = true)"},
            "tables": [
                {"name": d.id, "description": f"{d.title}: raw rows. Source page: {d.frequency_source}",
                 "meta": {"dagster": {"asset_key": ["raw", d.id]}}}
                for d in datasets
            ],
        }] + ([{
            "name": "snapshots",
            "description": "Each opted-in dataset's published snapshots, copied to local disk before dbt runs.",
            "meta": {"external_location": f"read_parquet('{snap_root}/{{name}}/*/*.parquet', "
                                          "hive_partitioning = true, union_by_name = true)"},
            "tables": [
                {"name": d.id, "description": f"{d.title}: every published snapshot.",
                 "meta": {"dagster": {"asset_key": ["published", d.id]}}}
                for d in with_history
            ],
        }] if with_history else []),
    }


def dump(path: Path, doc: dict) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(yaml.safe_dump(doc, sort_keys=False, width=100, allow_unicode=True))


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("ids", nargs="*")
    ap.add_argument("--enabled", action="store_true", help="every enabled dataset")
    ap.add_argument("--force", action="store_true", help="overwrite existing model files")
    args = ap.parse_args(argv)

    enabled = load_datasets()
    every = {d.id: d for d in load_datasets(enabled_only=False)}
    targets = enabled if args.enabled else [every[i] for i in args.ids]
    for d in targets:
        sql = STAGING / d.topic / f"stg_{d.id}.sql"
        yml = sql.with_suffix(".yml")
        if sql.exists() and not args.force:
            print(f"{d.id}: exists, skipped ({sql.relative_to(DBT_DIR)})")
            continue
        fields = probe(d).fields
        sql.parent.mkdir(parents=True, exist_ok=True)
        sql.write_text(f"{{{{ stage('{d.id}') }}}}\n")
        dump(yml, model_yaml(d, fields))
        print(f"{d.id}: wrote {sql.relative_to(DBT_DIR)} and {yml.name} ({len(fields)} fields)")
    for d in enabled:
        if not d.history_key:
            continue
        hist = DBT_DIR / "models" / "history" / f"{d.id}_history.sql"
        if hist.exists() and not args.force:
            continue
        staging = yaml.safe_load((STAGING / d.topic / f"stg_{d.id}.yml").read_text())
        hist.parent.mkdir(parents=True, exist_ok=True)
        hist.write_text(f"{{{{ history('{d.id}', '{d.history_key}') }}}}\n")
        dump(hist.with_suffix(".yml"), history_yaml(d, staging))
        print(f"{d.id}: wrote models/history/{hist.name} and {hist.with_suffix('.yml').name}")
    dump(STAGING / "_sources.yml", sources_yaml(enabled))
    return 0


if __name__ == "__main__":
    sys.exit(main())
