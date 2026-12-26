"""Write the OpenDataPhilly catalog's resource entries for the tables that are live in the Lake.

    uv run python scripts/catalog_resources.py                          # entries only
    uv run python scripts/catalog_resources.py --jkan ../opendataphilly-jkan   # also the edited pages

The OpenDataPhilly catalog (opendataphilly.org) is a JKAN site: one Markdown file per dataset,
_datasets/<slug>.md, whose YAML front matter has a `resources` list of {name, format, url,
description}. This repository already says which catalog page each published table comes from:
`meta.published.source_page` in the dbt YAML, https://opendataphilly.org/datasets/<slug>/. For every
such table that the live catalog (catalog.json) lists, this writes the ready-to-query links to add to
that page: the current GeoParquet (or Parquet) file, or for a table published by year its file list;
the PMTiles when there are any; and the STAC collection.json.

Output, under --out (default data/catalog-resources/, which git ignores):

    <slug>.yaml               `resources:` with this project's entries for that page, to paste
    _datasets/<slug>.md       with --jkan <checkout of the catalog repo>: the page as it is there, with
                              this project's entries replaced or added and nothing else changed

An entry is this project's when its url contains the Lake's hostname (data.phl.io), so running it
again, or with a new --base once data.phl.io serves HTTPS, replaces the earlier entries instead of
adding more. Copy _datasets/ over the catalog repo's and open a pull request there.

A table whose source page is not an OpenDataPhilly dataset page (an ArcGIS item, or a mart with no
page of its own) is listed as skipped, as is a table the live catalog does not list yet.
"""

from __future__ import annotations

import argparse
import json
import re
import sys
import urllib.request
from pathlib import Path

import yaml

from phl_data_commons.lib.config import DBT_DIR, NULL_YEAR, REPO_ROOT
from phl_data_commons.lib.publish import PUBLIC_HTTPS

LAKE = "data.phl.io"  # every entry this project writes has it in its url
PAGE = re.compile(r"^https://opendataphilly\.org/datasets/([a-z0-9-]+)/?$")
CREDIT = "Philly Data Commons, an OpenDataPhilly project"


def published_models(dbt_dir: Path = DBT_DIR) -> list[dict]:
    """meta.published of every dbt model that has one, with the model's name."""
    out = []
    for path in sorted((dbt_dir / "models").rglob("*.yml")):
        for model in (yaml.safe_load(path.read_text()) or {}).get("models") or []:
            p = (model.get("meta") or {}).get("published")
            if p:
                out.append({**p, "model": model["name"]})
    return out


def read(where: str) -> dict:
    """A JSON document from an http(s) URL or a local path."""
    if where.startswith(("http://", "https://")):
        with urllib.request.urlopen(where, timeout=60) as r:
            return json.load(r)
    return json.loads(Path(where).read_text())


def join(base: str, href: str) -> str:
    return base.rstrip("/") + "/" + href.removeprefix("./")


def live_collections(catalog: str) -> dict[str, dict]:
    """<topic>/<id> -> collection.json of every child of the live catalog."""
    root = catalog.rsplit("/", 1)[0]
    out = {}
    for link in read(catalog)["links"]:
        if link["rel"] == "child":
            path = link["href"].removeprefix("./").removesuffix("/collection.json")
            out[path] = read(join(root, link["href"]))
    return out


def entries(p: dict, doc: dict, base: str) -> list[dict]:
    """The resource entries for one live collection, in JKAN's shape."""
    topic, cid, title = p["topic"], p["id"], doc.get("title") or p["title"]
    folder = f"{base}/{topic}/{cid}"
    assets = doc.get("assets") or {}
    spatial = "table:primary_geometry" in doc
    fmt = "GeoParquet" if spatial else "Parquet"
    years = sorted(k.removeprefix(f"{cid}-") for k, a in assets.items()
                   if k.startswith(f"{cid}-") and "data" in a.get("roles", []))
    out = []
    if years:
        dated = [y for y in years if y != NULL_YEAR]
        span = f"{dated[0]} to {dated[-1]}" if dated else "no dated rows yet"
        gs = "gs://" + LAKE
        out.append({"name": f"{title}: {fmt} files by year ({CREDIT})", "format": fmt, "url": f"{folder}/README.md",
                    "description": (f"Ready to query: one {fmt} file per year ({span}) at {folder}/year=<YYYY>/{cid}.parquet; "
                                    "this page lists them and their columns. Every year with DuckDB: "
                                    f"select * from read_parquet('{gs}/{topic}/{cid}/*/*.parquet', hive_partitioning = true);")})
    else:
        url = f"{folder}/{cid}.parquet"
        history = any("history" in a.get("roles", []) for a in assets.values())
        out.append({"name": f"{title} ({fmt}, {CREDIT})", "format": fmt, "url": url,
                    "description": (f"Ready to query: the current rows, replaced at this address when the source changes. "
                                    f"DuckDB: select * from '{url}';"
                                    + (" Earlier versions are kept under snapshots/ beside it." if history else ""))})
    if any("visual" in a.get("roles", []) for a in assets.values()):
        out.append({"name": f"{title} (PMTiles vector tiles, {CREDIT})", "format": "PMTiles",
                    "url": f"{folder}/{cid}.pmtiles",
                    "description": f"Vector tiles for web maps, layer {cid}. A MapLibre style is at {folder}/styles/default.json."})
    out.append({"name": f"{title} (STAC metadata, {CREDIT})", "format": "STAC", "url": f"{folder}/collection.json",
                "description": "Every column described, with row counts, file sizes, checksums and the dates of each version."})
    return out


def plan(models: list[dict], live: dict[str, dict], base: str) -> tuple[dict[str, list[dict]], list[str]]:
    """slug -> entries for that catalog page, and the published tables skipped, with why."""
    pages: dict[str, list[dict]] = {}
    skipped = []
    for p in sorted(models, key=lambda p: (p["topic"], p["id"])):
        path = f"{p['topic']}/{p['id']}"
        m = PAGE.match(p.get("source_page") or "")
        if not m:
            skipped.append(f"{path}: no OpenDataPhilly page ({p.get('source_page') or 'none'})")
        elif path not in live:
            skipped.append(f"{path}: not in the live catalog yet")
        else:
            pages.setdefault(m.group(1), []).extend(entries(p, live[path], base))
    return pages, skipped


def dump(resources: list[dict]) -> str:
    """The entries as JKAN writes them: block style, keys sorted, one line per value."""
    return yaml.safe_dump(resources, sort_keys=True, default_flow_style=False, allow_unicode=True, width=100_000)


def merge(page: str, resources: list[dict]) -> str:
    """The page with this project's entries in its `resources` list replaced by these. Every other
    line of the page, the other resources included, is kept as it was."""
    head, sep, rest = page.partition("---\n")
    front, sep2, body = rest.partition("\n---")
    if head or not sep or not sep2:
        raise ValueError("not a JKAN page: no YAML front matter between --- lines")
    lines = front.split("\n")
    new = dump(resources).rstrip("\n").split("\n")
    start = next((i for i, line in enumerate(lines) if re.match(r"^resources:", line)), None)
    if start is None:
        lines += ["resources:", *new]
    else:
        end = start + 1
        while end < len(lines) and (lines[end].startswith((" ", "-")) or not lines[end]):
            end += 1
        items, item = [], []
        for line in lines[start + 1:end]:
            if line.startswith("- ") and item:
                items.append(item)
                item = []
            item.append(line)
        if item:
            items.append(item)
        kept = [line for it in items if not any(LAKE in line for line in it if "url:" in line) for line in it]
        lines[start:end] = ["resources:", *kept, *new]
    return f"---\n{chr(10).join(lines)}\n---{body}"


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("--catalog", default=f"{PUBLIC_HTTPS}/catalog.json",
                    help="the live root catalog.json, a URL or a local path (default: %(default)s)")
    ap.add_argument("--base", default=PUBLIC_HTTPS,
                    help="the Lake's address in the links written (default: %(default)s)")
    ap.add_argument("--jkan", type=Path, help="a checkout of the catalog repo, to write its edited _datasets/ pages too")
    ap.add_argument("--out", type=Path, default=REPO_ROOT / "data" / "catalog-resources",
                    help="where to write (default: data/catalog-resources/, git-ignored)")
    args = ap.parse_args(argv)
    base = args.base.rstrip("/")
    if LAKE not in base:
        ap.error(f"--base must be an address of the Lake ({LAKE}); the merge recognizes this project's entries by it")

    pages, skipped = plan(published_models(), live_collections(args.catalog), base)
    args.out.mkdir(parents=True, exist_ok=True)
    missing = []
    for slug, resources in sorted(pages.items()):
        (args.out / f"{slug}.yaml").write_text("resources:\n" + dump(resources))
        if args.jkan:
            src = args.jkan / "_datasets" / f"{slug}.md"
            if not src.exists():
                missing.append(slug)
                continue
            dst = args.out / "_datasets" / f"{slug}.md"
            dst.parent.mkdir(parents=True, exist_ok=True)
            dst.write_text(merge(src.read_text(), resources))
    n = sum(len(r) for r in pages.values())
    print(f"{len(pages)} catalog pages, {n} entries, written to {args.out}")
    for line in skipped:
        print(f"skipped {line}")
    for slug in missing:
        print(f"no page _datasets/{slug}.md in {args.jkan}; only {slug}.yaml written", file=sys.stderr)
    return 0


if __name__ == "__main__":
    sys.exit(main())
