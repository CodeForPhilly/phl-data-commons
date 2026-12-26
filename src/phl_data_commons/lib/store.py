"""Where published files live: a local folder, or a Cloud Storage bucket (gs://bucket[/prefix]).

Publishing builds each new file on local disk, then puts it here. It reads only small JSON
(collection.json) back, and archives a version with a copy inside the store (a server-side copy
in Cloud Storage), so a run never downloads a file it is not changing.

On Cloud Run the run worker's own service account is used (Application Default Credentials);
no key is needed.
"""

from __future__ import annotations

import os
import shutil
from pathlib import Path

CONTENT_TYPES = {
    ".parquet": "application/vnd.apache.parquet",
    ".json": "application/json",
    ".pmtiles": "application/vnd.pmtiles",
    ".html": "text/html; charset=utf-8",
    ".md": "text/markdown; charset=utf-8",
    ".png": "image/png",
}


def _type(rel: str) -> str:
    return CONTENT_TYPES.get(Path(rel).suffix, "application/octet-stream")


# Cache-Control for every published object. Cloud Storage serves a public object with
# "public, max-age=3600" unless told otherwise, and caches answer byte-range requests from what
# they hold: for up to an hour after a file is replaced, a reader of the same URL can get some
# ranges from the old file and some from the new one. Every path the store writes can be replaced:
# the current Parquet, a year's file, PMTiles, collection.json, catalog.json and the docs page on
# each change, and even a dated snapshot, which a second change on the same day rewrites. So every
# object is no-cache: a cache must revalidate it on every read.
NO_CACHE = "no-cache"


def cache_control(rel: str) -> str:
    return NO_CACHE


class LocalStore:
    def __init__(self, root: Path):
        self.root = Path(root)

    def __str__(self) -> str:
        return str(self.root)

    def read_text(self, rel: str) -> str | None:
        p = self.root / rel
        return p.read_text(encoding="utf-8") if p.exists() else None

    def put_file(self, local: Path, rel: str) -> None:
        dst = self.root / rel
        dst.parent.mkdir(parents=True, exist_ok=True)
        tmp = dst.with_name(dst.name + ".tmp")
        shutil.copyfile(local, tmp)
        os.replace(tmp, dst)

    def put_text(self, rel: str, text: str) -> None:
        dst = self.root / rel
        dst.parent.mkdir(parents=True, exist_ok=True)
        tmp = dst.with_name(dst.name + ".tmp")
        tmp.write_text(text, encoding="utf-8")
        os.replace(tmp, dst)

    def get_file(self, rel: str, local: Path) -> None:
        local.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(self.root / rel, local)

    def copy(self, src_rel: str, dst_rel: str) -> None:
        dst = self.root / dst_rel
        dst.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(self.root / src_rel, dst)

    def fix_cache_control(self, rel: str) -> bool:
        """A folder has no headers: nothing to correct."""
        return False

    def list(self, prefix: str = "", suffix: str = "") -> list[str]:
        """Files whose path starts with prefix, as object names in a bucket do: "a/rows" matches
        a/rows/x and a/rows_2024/x."""
        base = self.root / prefix
        top = base if base.is_dir() else base.parent
        if not top.exists():
            return []
        found = (str(p.relative_to(self.root)) for p in ([top] if top.is_file() else top.rglob(f"*{suffix}")) if p.is_file())
        return sorted(rel for rel in found if rel.startswith(prefix) and rel.endswith(suffix))

    def sizes(self, prefix: str = "", suffix: str = "") -> dict[str, int]:
        """rel -> size in bytes of every file under prefix."""
        return {rel: (self.root / rel).stat().st_size for rel in self.list(prefix, suffix)}

    def download_prefix(self, prefix: str, dest: Path, suffix: str = "") -> list[Path]:
        """Copy every file under prefix to dest, keeping relative paths."""
        out = []
        for rel in self.list(prefix, suffix):
            self.get_file(rel, dest / rel)
            out.append(dest / rel)
        return out

    def delete_prefix(self, prefix: str) -> int:
        """Delete every file under prefix. Returns how many."""
        rels = self.list(prefix)
        for rel in rels:
            (self.root / rel).unlink()
            for d in (self.root / rel).parents:  # and the folders it leaves empty, as a bucket has none
                if d == self.root or any(d.iterdir()):
                    break
                d.rmdir()
        return len(rels)


class GcsStore:
    def __init__(self, url: str):
        from google.cloud import storage

        bucket, _, prefix = url.removeprefix("gs://").partition("/")
        self.bucket_name, self.prefix = bucket, prefix.strip("/")
        self.bucket = storage.Client().bucket(bucket)

    def __str__(self) -> str:
        return f"gs://{self.bucket_name}/{self.prefix}".rstrip("/")

    def _key(self, rel: str) -> str:
        return f"{self.prefix}/{rel}" if self.prefix else rel

    def read_text(self, rel: str) -> str | None:
        blob = self.bucket.blob(self._key(rel))
        return blob.download_as_text() if blob.exists() else None

    def put_file(self, local: Path, rel: str) -> None:
        blob = self.bucket.blob(self._key(rel))
        blob.cache_control = cache_control(rel)
        blob.upload_from_filename(str(local), content_type=_type(rel))

    def put_text(self, rel: str, text: str) -> None:
        blob = self.bucket.blob(self._key(rel))
        blob.cache_control = cache_control(rel)
        blob.upload_from_string(text, content_type=_type(rel))

    def fix_cache_control(self, rel: str) -> bool:
        """Set the Cache-Control an object should have (cache_control()) when it has another, as a
        metadata patch: the data is not rewritten and no noncurrent version is made. For objects
        published before the header was set. Returns whether it changed anything."""
        blob = self.bucket.get_blob(self._key(rel))
        want = cache_control(rel)
        if blob is None or blob.cache_control == want:
            return False
        blob.cache_control = want
        blob.patch()
        return True

    def get_file(self, rel: str, local: Path) -> None:
        local.parent.mkdir(parents=True, exist_ok=True)
        self.bucket.blob(self._key(rel)).download_to_filename(str(local))

    def copy(self, src_rel: str, dst_rel: str) -> None:
        self.bucket.copy_blob(self.bucket.blob(self._key(src_rel)), self.bucket, self._key(dst_rel))

    def list(self, prefix: str = "", suffix: str = "") -> list[str]:
        start = self._key(prefix) if prefix else (f"{self.prefix}/" if self.prefix else "")
        cut = len(self.prefix) + 1 if self.prefix else 0
        return sorted(b.name[cut:] for b in self.bucket.list_blobs(prefix=start) if b.name.endswith(suffix))

    def sizes(self, prefix: str = "", suffix: str = "") -> dict[str, int]:
        """rel -> size in bytes of every object under prefix."""
        start = self._key(prefix) if prefix else (f"{self.prefix}/" if self.prefix else "")
        cut = len(self.prefix) + 1 if self.prefix else 0
        return {b.name[cut:]: b.size for b in self.bucket.list_blobs(prefix=start) if b.name.endswith(suffix)}

    def delete_prefix(self, prefix: str) -> int:
        """Delete every object under prefix. Returns how many."""
        rels = self.list(prefix)
        for rel in rels:
            self.bucket.blob(self._key(rel)).delete()
        return len(rels)

    def download_prefix(self, prefix: str, dest: Path, suffix: str = "") -> list[Path]:
        """Mirror every object under prefix to dest, keeping relative paths."""
        out = []
        for rel in self.list(prefix, suffix):
            target = dest / rel
            target.parent.mkdir(parents=True, exist_ok=True)
            self.bucket.blob(self._key(rel)).download_to_filename(str(target))
            out.append(target)
        return out


def open_store(url: str | Path):
    s = str(url)
    if s.startswith("gs://"):
        return GcsStore(s)
    return LocalStore(Path(s.removeprefix("file://")))
