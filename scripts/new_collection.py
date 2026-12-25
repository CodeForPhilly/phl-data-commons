"""Write a staging model for a table that has been loaded once.

    uv run dg launch --assets phila/demolitions                  # land its rows first
    uv run python scripts/new_collection.py phila demolitions

It reads the landed Parquet files under $PDC_DATA_ROOT/raw/<publisher>/<table>/ and writes

    dbt/models/staging/<publisher>/stg_<publisher>__<table>.sql   one line: {{ stage('<publisher>', '<table>') }}
    dbt/models/staging/<publisher>/stg_<publisher>__<table>.yml   the columns, each with a stub description

It never overwrites an existing model (pass --force to regenerate).

When backlog.yaml has the listing that loads as <publisher>/<table> (scripts/promote.py), it also
fills the model's description and meta.published from the listing, adds the table to the
publisher's dbt source, dbt/models/staging/<publisher>/_<publisher>__sources.yml (writing the file
for a new publisher), and deletes the listing from backlog.yaml. Otherwise it prints the source
entry to add by hand.

A table its publisher's carto_tables.yaml loads by year (by_year) also gets the column `year`, the
year of its date column, and is configured to build one file per year, as shooting victims is.

Every column gets a description starting with "Not yet documented", which the dbt test
assert_no_stub_descriptions reports as a warning until a person replaces it with what the column
means. To publish the table, add meta.published to the model (id, topic, title, source_page,
update_frequency), or let the backlog listing fill it in; see any model in dbt/models/staging/.
"""

from __future__ import annotations

import argparse
import sys

import duckdb
import yaml

from phl_data_commons.lib import backlog, carto
from phl_data_commons.lib.config import DBT_DIR, REPO_ROOT, data_root
from phl_data_commons.lib.land import NAMES
from phl_data_commons.lib.publish import PUBLISHERS

STUB = "Not yet documented"
GEOMETRY = "The feature's shape in WGS 84 longitude and latitude (EPSG:4326)."


def landed_columns(publisher: str, table: str) -> list[tuple[str, str]]:
    path = data_root() / "raw" / publisher / table
    con = duckdb.connect()
    rel = con.sql(f"select * from read_parquet('{path}/rows*/*.parquet', union_by_name = true) limit 0")
    return [(name, str(typ)) for name, typ in zip(rel.columns, rel.types, strict=True) if not name.startswith("_dlt")]


def year_column(publisher: str, table: str) -> str | None:
    """The date column a table is loaded by year by (by_year in its publisher's carto_tables.yaml), if any."""
    path = REPO_ROOT / "src" / "phl_data_commons" / "defs" / publisher / "carto_tables.yaml"
    return carto.read(path)[1].get(table, {}).get("by_year") if path.exists() else None


def model_yaml(publisher: str, table: str, columns: list[tuple[str, str]], listing: dict | None = None,
               by_year: str | None = None) -> dict:
    cols = []
    for name, typ in columns:
        if name == "geometry":
            cols.append({"name": "geometry", "description": GEOMETRY})
        else:
            cols.append({"name": name, "description": f"{STUB}: the source field {name} ({typ.lower()})."})
    model = {"name": f"stg_{publisher}__{table}",
             "description": f"{STUB}: {publisher}'s {table}, one row per row the source serves."}
    if listing:
        who = PUBLISHERS.get(publisher, {}).get("name", publisher)
        model["description"] = f"{listing['title']}, published by {who}. Source page: {listing['frequency_source']}"
        model["meta"] = {"published": {
            "id": listing["id"], "topic": listing["topic"], "title": listing["title"],
            "source_page": listing["frequency_source"], "update_frequency": listing["update_frequency"]}}
    if by_year:  # one published file per year, as stg_phila__shooting_victims
        model["config"] = {"options": {"partition_by": "year", "overwrite": True}}
        cols.append({"name": "year", "description": f"Year of {by_year}, as text; null when the row has no date. The published "
                     "file is split into one Hive partition per value.",
                     "meta": {"expr": f'left(cast("{NAMES.normalize_identifier(by_year)}" as varchar), 4)'}})
    return {"version": 2, "models": [{**model, "columns": cols}]}


def source_entry(publisher: str, table: str, listing: dict) -> dict:
    return {"name": table, "description": f"{listing['title']}: rows as landed. Source page: {listing['frequency_source']}",
            "meta": {"dagster": {"asset_key": [publisher, table]}}}


def add_source(folder, publisher: str, table: str, listing: dict):
    """Add the table to the publisher's dbt source, keeping the tables in name order. A new publisher
    gets the file, with the same external_location as every other publisher's."""
    path = folder / f"_{publisher}__sources.yml"
    if path.exists():
        doc = yaml.safe_load(path.read_text())
    else:
        who = PUBLISHERS.get(publisher, {}).get("name", publisher)
        location = ("read_parquet('{{ env_var('PDC_RAW_PATH', env_var('PDC_DATA_ROOT', '../data') ~ '/raw') }}"
                    f"/{publisher}/{{name}}/rows*/*.parquet', union_by_name = true)")
        doc = {"version": 2, "sources": [{
            "name": publisher, "description": f"Rows as dlt landed them from {who}, one folder per table under raw/{publisher}/.",
            "meta": {"external_location": location}, "tables": []}]}
    tables = [t for t in doc["sources"][0]["tables"] if t["name"] != table] + [source_entry(publisher, table, listing)]
    doc["sources"][0]["tables"] = sorted(tables, key=lambda t: t["name"])
    path.write_text(yaml.safe_dump(doc, sort_keys=False, width=100, allow_unicode=True))
    return path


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
    listing = backlog.find_asset(args.publisher, args.table, backlog.BACKLOG)
    folder.mkdir(parents=True, exist_ok=True)
    sql.write_text(f"{{{{ stage('{args.publisher}', '{args.table}') }}}}\n")
    doc = model_yaml(args.publisher, args.table, columns, listing, year_column(args.publisher, args.table))
    sql.with_suffix(".yml").write_text(yaml.safe_dump(doc, sort_keys=False, width=100, allow_unicode=True))
    print(f"wrote {sql.relative_to(DBT_DIR)} and its .yml ({len(columns)} columns)")
    if listing:
        source = add_source(folder, args.publisher, args.table, listing)
        backlog.remove(listing["id"], backlog.BACKLOG)
        print(f"filled meta.published from the backlog listing {listing['id']}, added {args.table} to "
              f"{source.relative_to(DBT_DIR)}, and deleted the listing from backlog.yaml")
    else:
        print(f"Add to models/staging/{args.publisher}/_{args.publisher}__sources.yml:\n"
              f"  - name: {args.table}\n    meta: {{dagster: {{asset_key: [{args.publisher}, {args.table}]}}}}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
