"""Where published files live: a local folder, or a Cloud Storage bucket (gs://bucket[/prefix]).

Publishing builds each new file on local disk, then puts it here. It reads only small JSON
(collection.json) back, and archives a version with a copy inside the store (a server-side copy
in Cloud Storage), so a run never downloads a dataset it is not changing.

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
}


def _type(rel: str) -> str:
    return CONTENT_TYPES.get(Path(rel).suffix, "application/octet-stream")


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

    def list(self, prefix: str = "", suffix: str = "") -> list[str]:
        base = self.root / prefix
        if not base.exists():
            return []
        return sorted(str(p.relative_to(self.root)) for p in base.rglob(f"*{suffix}") if p.is_file())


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
        self.bucket.blob(self._key(rel)).upload_from_filename(str(local), content_type=_type(rel))

    def put_text(self, rel: str, text: str) -> None:
        blob = self.bucket.blob(self._key(rel))
        blob.cache_control = "no-cache"  # the catalog, collections and docs page change in place
        blob.upload_from_string(text, content_type=_type(rel))

    def get_file(self, rel: str, local: Path) -> None:
        local.parent.mkdir(parents=True, exist_ok=True)
        self.bucket.blob(self._key(rel)).download_to_filename(str(local))

    def copy(self, src_rel: str, dst_rel: str) -> None:
        self.bucket.copy_blob(self.bucket.blob(self._key(src_rel)), self.bucket, self._key(dst_rel))

    def list(self, prefix: str = "", suffix: str = "") -> list[str]:
        start = self._key(prefix) if prefix else (f"{self.prefix}/" if self.prefix else "")
        cut = len(self.prefix) + 1 if self.prefix else 0
        return sorted(b.name[cut:] for b in self.bucket.list_blobs(prefix=start) if b.name.endswith(suffix))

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
