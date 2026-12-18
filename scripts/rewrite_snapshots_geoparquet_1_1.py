"""ONE-TIME, run by hand: rewrite the dated snapshots published before GeoParquet 1.1, with the same rows.

    uv run python scripts/rewrite_snapshots_geoparquet_1_1.py                    # dry run: lists what it would do
    uv run python scripts/rewrite_snapshots_geoparquet_1_1.py --apply            # rewrites them
    PDC_PUBLIC_URL=gs://data.phl.io uv run python scripts/rewrite_snapshots_geoparquet_1_1.py --apply

Do not run it while a refresh is running: a refresh can replace a snapshot of the same day and
rewrite collection.json, and the two would overwrite each other. No job or schedule runs this. Publishing rewrites a current or year file that is in the old format by
itself (pdc:format on its asset), but never touches a dated snapshot, which is history: kept as
published. The Portolan profile's format rules (GeoParquet 1.1, per-row-group bbox statistics) apply
to every Parquet asset of a collection, snapshots included, so a snapshot from before the change
fails rashid's data checks (PTL-DAT-012, PTL-DAT-007) until it is rewritten.

For each snapshot asset of a spatial collection whose asset has no pdc:format, this downloads the file,
writes it as publishing now does (GeoParquet 1.1, a bbox covering column, Hilbert order), checks that
the rewritten file has the same rows (same count, same order-independent hash of every original
column, with the geometry compared as WKB), and only then puts it back at the same path and updates
its size, checksum and pdc:format in collection.json. If any file's rows differ, nothing of that
collection is written. In a versioned bucket the file it replaces stays as a noncurrent version for
the bucket's noncurrent_version_days.

It can be run again after it stopped half way: a snapshot file already in the new format (put before
its collection.json was updated) is checked and recorded as it is, not rewritten. collection.json is
read again just before it is written, and only the snapshot assets this run checked are updated in it.
"""

from __future__ import annotations

import argparse
import json
import tempfile
from datetime import UTC, datetime
from pathlib import Path

import pyarrow.parquet as pq

from phl_data_commons.lib import config, publish
from phl_data_commons.lib.store import open_store


def rows(con, path: Path) -> tuple[str, int]:
    """Count and order-independent hash of every row, without the covering column, geometry as WKB."""
    total, n = con.execute(
        f"select coalesce(sum(hash(t)), 0)::varchar, count(*) from (select * replace (ST_AsWKB(geometry) as geometry) "
        f"from (select columns(lambda c: c != '{publish.BBOX}') from read_parquet('{path}', hive_partitioning = false))) t"
    ).fetchone()
    return total, n


def rewrite(store, apply: bool = False, now: datetime | None = None) -> list[str]:
    """The snapshot paths rewritten (or, without apply, that would be). Raises if any rows differ."""
    stamp = (now or datetime.now(UTC)).isoformat(timespec="seconds").replace("+00:00", "Z")
    con = publish.connect()
    done = []
    for coll_rel in [c for c in store.list(suffix="/collection.json") if c.count("/") == 2]:
        doc = json.loads(store.read_text(coll_rel))
        if "table:primary_geometry" not in doc:
            continue  # plain Parquet: the GeoParquet rules do not apply
        folder = coll_rel.rsplit("/", 1)[0]
        old = {k: a for k, a in doc["assets"].items()
               if "history" in a.get("roles", []) and a.get("pdc:format") != publish.GEOPARQUET}
        with tempfile.TemporaryDirectory(prefix="rewrite-snapshots-") as tmp:
            written = {}
            for key, a in sorted(old.items()):
                rel = f"{folder}/{a['href'].removeprefix('./')}"
                src, dst = Path(tmp) / f"{key}.parquet", Path(tmp) / f"{key}.new.parquet"
                store.get_file(rel, src)
                if publish.BBOX in pq.read_schema(src).names:  # put by an earlier run that stopped half way
                    dst = src
                else:
                    publish._write(con, src, dst, spatial=True)
                    if rows(con, src) != rows(con, dst):
                        raise RuntimeError(f"{rel}: the rewritten file has other rows; nothing of {folder} was written")
                written[key] = (rel, dst)
            for key, (rel, dst) in written.items():
                done.append(rel)
                if apply and dst.name.endswith(".new.parquet"):
                    store.put_file(dst, rel)
            if apply and written:
                doc = json.loads(store.read_text(coll_rel))  # again: only the assets checked here change
                for key, (rel, dst) in written.items():
                    if key in doc["assets"]:
                        doc["assets"][key].update({"file:size": dst.stat().st_size, "pdc:format": publish.GEOPARQUET,
                                                   "file:checksum": publish.multihash(dst)})
                doc["updated"] = stamp
                store.put_text(coll_rel, json.dumps(doc, indent=2) + "\n")  # last: the pointer to the rest
    return done


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0] + " Do not run it during a refresh.")
    parser.add_argument("--apply", action="store_true", help="write; without it, only list what would be rewritten")
    parser.add_argument("--store", default=config.public_url(), help="the public folder or gs:// bucket")
    args = parser.parse_args(argv)
    done = rewrite(open_store(args.store), apply=args.apply)
    for rel in done:
        print(("rewrote " if args.apply else "would rewrite ") + rel)
    print(f"{len(done)} snapshot files {'rewritten' if args.apply else 'to rewrite (dry run; pass --apply)'}.")


if __name__ == "__main__":
    main()
