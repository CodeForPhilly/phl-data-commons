"""backlog.yaml, the Open Data Philly listings not loaded yet, and what promoting one writes.

A listing becomes a loaded source in three steps (README, "Promote a backlog listing"):

1. scripts/promote.py <id> adds its line to defs/<publisher>/arcgis_layers.yaml or carto_tables.yaml
   (loader_line, add_to_loader), creating the publisher's files when it has none yet;
2. one load lands its rows under raw/<publisher>/<name>/;
3. scripts/new_collection.py <publisher> <name> writes the staging model with meta.published from
   the listing, adds the dbt source, and deletes the listing from backlog.yaml (remove).

Only ready listings whose source has a loader (LOADERS) can be promoted this way.
"""

from __future__ import annotations

import re
from pathlib import Path

import yaml

from .config import REPO_ROOT

BACKLOG = REPO_ROOT / "backlog.yaml"
DEFS = REPO_ROOT / "src" / "phl_data_commons" / "defs"
STATUSES = {"ready", "needs_loader", "too_large", "blocked"}
LOADERS = {"arcgis": "arcgis_layers.yaml", "carto": "carto_tables.yaml"}  # source -> the YAML list its loader reads
LAYER_URL = re.compile(r"^(?P<services>https://.+/rest/services)/(?P<service>[^/]+)/FeatureServer/(?P<layer>\d+)$")


def listings(path: Path = BACKLOG) -> list[dict]:
    return yaml.safe_load(Path(path).read_text())["listings"]


def find(listing_id: str, path: Path = BACKLOG) -> dict | None:
    return next((e for e in listings(path) if e["id"] == listing_id), None)


def find_asset(publisher: str, name: str, path: Path = BACKLOG) -> dict | None:
    """The listing that would load as <publisher>/<name>, if any."""
    return next((e for e in listings(path) if (e["publisher"], e["name"]) == (publisher, name)), None)


def remove(listing_id: str, path: Path = BACKLOG) -> None:
    """Delete one listing from the file as text, so the comments and every other entry stay as they are."""
    lines = Path(path).read_text().splitlines(keepends=True)
    start = next((i for i, line in enumerate(lines) if line.rstrip() == f"- id: {listing_id}"), None)
    if start is None:
        raise KeyError(f"{listing_id} is not in {path}")
    end = next((i for i in range(start + 1, len(lines)) if lines[i].startswith("- ")), len(lines))
    Path(path).write_text("".join(lines[:start] + lines[end:]))


def loader_line(entry: dict) -> tuple[str, str]:
    """The root its loader's YAML needs (ArcGIS services URL or Carto SQL API) and the list item to add."""
    if entry["source"] == "arcgis":
        m = LAYER_URL.match(entry["url"])
        if not m:
            raise ValueError(f"{entry['id']}: {entry['url']} is not a FeatureServer layer URL")
        item = f"name: {entry['name']}, service: {m['service']}" + (f", layer: {m['layer']}" if m["layer"] != "0" else "")
        return m["services"], f"  - {{{item}}}\n"
    if entry["source"] == "carto":
        item = f"table: {entry['table']}" + (f", name: {entry['name']}" if entry["name"] != entry["table"] else "")
        if entry.get("mode") == "yearly":  # loaded by year: lib/carto.py's by_year, first_year and changed
            item += f", by_year: {entry['date_col']}, first_year: {entry['first_year']}"
            item += f", changed: {entry['edit_col']}" if entry.get("edit_col") else ""
        return "https://phl.carto.com/api/v2/sql", f"  - {{{item}}}\n"
    raise ValueError(f"{entry['id']}: no loader reads source {entry['source']!r} yet")


NEW_YAML = {
    "arcgis": """# Layers {who} hosts on ArcGIS.
#
#   name        our name for it: the asset {publisher}/<name>, rows under raw/{publisher}/<name>/
#   service     the FeatureServer's name in the services URL
#   layer       the layer id within the service (0 when left out)
#   where       an ArcGIS query filter (all rows when left out)
#   outFields   the fields to request (all when left out)
services: {root}
layers:
""",
    "carto": """# Tables {who} serves on a Carto SQL API.
#
#   table     the table's name in Carto
#   name      our name for it, when it differs: the asset {publisher}/<name>, rows under raw/{publisher}/<name>/
#   columns   the SELECT list (all columns when left out)
#   where     a SQL filter (all rows when left out)
sql_api: {root}
tables:
""",
}
NEW_MODULE = {
    "arcgis": '''"""{who}'s ArcGIS layers, listed in arcgis_layers.yaml: one asset per layer, {publisher}/<name>.
The loading code is lib/arcgis.py, shared by every publisher that hosts layers on ArcGIS."""

from pathlib import Path

from phl_data_commons.lib.arcgis import layers

{publisher}_arcgis = layers("{publisher}", Path(__file__).with_name("arcgis_layers.yaml"))
''',
    "carto": '''"""{who}'s Carto tables, listed in carto_tables.yaml: one asset per table, {publisher}/<name>.
The loading code is lib/carto.py, shared by every publisher that serves tables on Carto."""

from pathlib import Path

from phl_data_commons.lib.carto import tables

{publisher}_carto = tables("{publisher}", Path(__file__).with_name("carto_tables.yaml"))
''',
}


def add_to_loader(entry: dict, defs: Path = DEFS) -> tuple[Path, list[Path]]:
    """Add the listing's line to its publisher's loader YAML. A publisher with no YAML for this source
    gets one, and the one-line module that loads it. Returns the YAML file and any files created."""
    root, line = loader_line(entry)
    source, publisher = entry["source"], entry["publisher"]
    path = defs / publisher / LOADERS[source]
    created = []
    if not path.exists():
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(NEW_YAML[source].format(who=publisher, publisher=publisher, root=root))
        module = path.parent / f"{source}.py"
        if not module.exists():
            module.write_text(NEW_MODULE[source].format(who=publisher, publisher=publisher))
            created.append(module)
        created.append(path)
    config = yaml.safe_load(path.read_text())
    if config.get("services", config.get("sql_api")) != root:
        raise ValueError(f"{entry['id']}: {path} reads {config.get('services', config.get('sql_api'))}, "
                         f"but this listing is at {root}; it needs a YAML file of its own")
    items = config.get("layers" if source == "arcgis" else "tables") or []
    if entry["name"] in {t.get("name", t.get("table")) for t in items}:
        raise ValueError(f"{publisher}/{entry['name']} is already in {path}")
    text = path.read_text()
    path.write_text(text + ("" if text.endswith("\n") else "\n") + line)
    yaml.safe_load(path.read_text())  # still YAML
    return path, created
