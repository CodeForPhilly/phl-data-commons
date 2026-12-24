"""Add a backlog listing to its publisher's loader: the first step of promoting it.

    uv run python scripts/promote.py political_divisions

It reads the listing from backlog.yaml and adds one line to
src/phl_data_commons/defs/<publisher>/arcgis_layers.yaml (or carto_tables.yaml), so the existing
loader makes the asset <publisher>/<name>. A publisher with no such file yet gets one, and the
one-line module beside it that loads it. Then it prints the next two commands: load the rows once,
and write the staging model from them (scripts/new_collection.py, which also deletes the listing
from backlog.yaml).

Only listings with status ready are promoted; pass --force to try another.
"""

from __future__ import annotations

import argparse
import sys

from phl_data_commons.lib import backlog
from phl_data_commons.lib.config import REPO_ROOT
from phl_data_commons.lib.publish import PUBLISHERS


def shown(path) -> str:
    return str(path.relative_to(REPO_ROOT) if path.is_relative_to(REPO_ROOT) else path)


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("listing", help="the listing's id in backlog.yaml")
    ap.add_argument("--force", action="store_true", help="promote a listing whose status is not ready")
    args = ap.parse_args(argv)
    entry = backlog.find(args.listing, backlog.BACKLOG)
    if entry is None:
        print(f"{args.listing} is not in backlog.yaml")
        return 1
    if entry["status"] != "ready" and not args.force:
        print(f"{args.listing} is {entry['status']}: {entry.get('notes', '')}\nPass --force to add it anyway.")
        return 1
    try:
        path, created = backlog.add_to_loader(entry, backlog.DEFS)
    except ValueError as e:
        print(e)
        return 1
    publisher, name = entry["publisher"], entry["name"]
    for f in created:
        print(f"created {shown(f)}")
    print(f"added {publisher}/{name} to {shown(path)}. Next:\n"
          f"  uv run dg launch --assets {publisher}/{name}\n"
          f"  uv run python scripts/new_collection.py {publisher} {name}")
    if publisher not in PUBLISHERS:
        print(f"{publisher} is a new publisher: add its name and URL to PUBLISHERS in lib/publish.py.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
