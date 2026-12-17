"""Write a staging model for a table that has been loaded once.

    uv run dg launch --assets phila/demolitions                  # land its rows first
    uv run python scripts/new_collection.py phila demolitions

It reads the landed Parquet files under $PDC_DATA_ROOT/raw/<publisher>/<table>/ and writes

    dbt/models/staging/<publisher>/stg_<publisher>__<table>.sql   one line: {{ stage('<publisher>', '<table>') }}
    dbt/models/staging/<publisher>/stg_<publisher>__<table>.yml   the columns, each with a stub description

and prints the entry to add to dbt/models/staging/<publisher>/_<publisher>__sources.yml. It never
overwrites an existing model (pass --force to regenerate).

Every column gets a description starting with "Not yet documented", which the dbt test
assert_no_stub_descriptions reports as a warning until a person replaces it with what the column
means. To publish the table, add meta.published to the model (id, topic, title, source_page,
update_frequency); see any model in dbt/models/staging/.
"""

from __future__ import annotations

import argparse
import sys

import duckdb
import yaml

from phl_data_commons.lib.config import DBT_DIR, data_root

STUB = "Not yet documented"
GEOMETRY = "The feature's shape in WGS 84 longitude and latitude (EPSG:4326)."


def landed_columns(publisher: str, table: str) -> list[tuple[str, str]]:
    path = data_root() / "raw" / publisher / table
    con = duckdb.connect()
    rel = con.sql(f"select * from read_parquet('{path}/rows*/*.parquet', union_by_name = true) limit 0")
    return [(name, str(typ)) for name, typ in zip(rel.columns, rel.types, strict=True) if not name.startswith("_dlt")]


def model_yaml(publisher: str, table: str, columns: list[tuple[str, str]]) -> dict:
    cols = []
    for name, typ in columns:
        if name == "geometry":
            cols.append({"name": "geometry", "description": GEOMETRY})
        else:
            cols.append({"name": name, "description": f"{STUB}: the source field {name} ({typ.lower()})."})
    return {"version": 2, "models": [{
        "name": f"stg_{publisher}__{table}",
        "description": f"{STUB}: {publisher}'s {table}, one row per row the source serves.",
        "columns": cols,
    }]}


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("publisher")
    ap.add_argument("table")
    ap.add_argument("--force", action="store_true", help="overwrite an existing model")
    args = ap.parse_args(argv)
    folder = DBT_DIR / "models" / "staging" / args.publisher
    sql = folder / f"stg_{args.publisher}__{args.table}.sql"
    if sql.exists() and not args.force:
        print(f"{sql.relative_to(DBT_DIR)} exists; pass --force to regenerate")
        return 1
    columns = landed_columns(args.publisher, args.table)
    folder.mkdir(parents=True, exist_ok=True)
    sql.write_text(f"{{{{ stage('{args.publisher}', '{args.table}') }}}}\n")
    doc = model_yaml(args.publisher, args.table, columns)
    sql.with_suffix(".yml").write_text(yaml.safe_dump(doc, sort_keys=False, width=100, allow_unicode=True))
    print(f"wrote {sql.relative_to(DBT_DIR)} and its .yml ({len(columns)} columns). Add to "
          f"models/staging/{args.publisher}/_{args.publisher}__sources.yml:\n"
          f"  - name: {args.table}\n    meta: {{dagster: {{asset_key: [{args.publisher}, {args.table}]}}}}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
