"""Cache-Control on published objects: no-cache for anything replaced in place, a long cache only
for dated snapshots, and a metadata-only fix for objects published before that."""

from phl_data_commons.lib.store import IMMUTABLE, NO_CACHE, GcsStore, cache_control


class FakeBlob:
    def __init__(self, bucket, name):
        self.bucket, self.name, self.cache_control, self.patched, self.uploads = bucket, name, None, 0, 0

    def upload_from_filename(self, path, content_type=None):
        self._upload(content_type)

    def upload_from_string(self, text, content_type=None):
        self._upload(content_type)

    def _upload(self, content_type):
        self.uploads += 1
        self.content_type = content_type
        self.bucket.objects[self.name] = self

    def patch(self):
        self.patched += 1


class FakeBucket:
    def __init__(self):
        self.objects = {}

    def blob(self, name):
        return self.objects.get(name) or FakeBlob(self, name)

    def get_blob(self, name):
        return self.objects.get(name)


def gcs() -> GcsStore:
    s = object.__new__(GcsStore)  # no Google client: the bucket is a fake
    s.bucket_name, s.prefix, s.bucket = "bucket", "", FakeBucket()
    return s


def test_only_dated_snapshots_keep_a_long_cache():
    for rel in ["boundaries/wards/wards.parquet", "public_safety/shootings/year=2025/shootings.parquet",
                "boundaries/wards/wards.pmtiles", "boundaries/wards/collection.json", "catalog.json",
                "docs/index.html", "elections_politics/pp_history/pp_history.parquet"]:
        assert cache_control(rel) == NO_CACHE, rel
    assert cache_control("boundaries/wards/snapshots/snapshot_date=2026-12-01/wards.parquet") == IMMUTABLE


def test_every_upload_sets_its_cache_control(tmp_path):
    s, f = gcs(), tmp_path / "x.parquet"
    f.write_bytes(b"x")
    s.put_file(f, "boundaries/wards/wards.parquet")
    s.put_file(f, "boundaries/wards/snapshots/snapshot_date=2026-12-01/wards.parquet")
    s.put_text("docs/index.html", "<html></html>")
    objs = s.bucket.objects
    assert objs["boundaries/wards/wards.parquet"].cache_control == NO_CACHE
    assert objs["boundaries/wards/snapshots/snapshot_date=2026-12-01/wards.parquet"].cache_control == IMMUTABLE
    assert objs["docs/index.html"].cache_control == NO_CACHE
    assert objs["docs/index.html"].content_type == "text/html; charset=utf-8"


def test_an_old_header_is_patched_without_rewriting_the_object():
    s = gcs()
    old = FakeBlob(s.bucket, "boundaries/wards/wards.parquet")
    s.bucket.objects[old.name] = old  # published before: Google's default header (None here)
    assert s.fix_cache_control("boundaries/wards/wards.parquet") is True
    assert old.cache_control == NO_CACHE and old.patched == 1 and old.uploads == 0
    assert s.fix_cache_control("boundaries/wards/wards.parquet") is False  # already right: no call
    assert old.patched == 1
    assert s.fix_cache_control("missing.parquet") is False


def test_publishing_unchanged_rows_corrects_the_header(tmp_path, monkeypatch):
    from phl_data_commons.lib import publish
    from phl_data_commons.lib.store import LocalStore
    from tests.test_publish import DAY1, DAY2, build, item

    monkeypatch.setattr(publish.shutil, "which", lambda _: None)
    fixed = []
    monkeypatch.setattr(LocalStore, "fix_cache_control", lambda self, rel: fixed.append(rel) or False)
    con = publish.connect()
    src = tmp_path / "build" / "stops.parquet"
    build(con, src, [(1, "a", -75.16)])
    local = LocalStore(tmp_path / "public")
    publish.publish(item(), src, local, now=DAY1)
    assert fixed == []  # written this run: the upload set the header
    publish.publish(item(), src, local, now=DAY2)
    assert fixed == ["transportation/stops/stops.parquet"]

