"""The published dbt docs page: nothing about the machine that built it, and a digest that changes
only with the content."""

import json
import os
import re
import shutil
import subprocess
import sys
from pathlib import Path

import pytest

from phl_data_commons.lib import config, docs

# An absolute local path: a home folder, a temp or service folder. A URL's path (".../home/item.html"
# on an ArcGIS page) is not one: it follows a host name.
LOCAL_PATH = re.compile(r"(?<![\w.:/-])/(?:home|Users|root|srv|tmp|var|opt|private|mnt|workspace)/")
APP = '<html><head><title>dbt Docs</title></head><body><script>var m = "MANIFEST.JSON INLINE DATA"; ' \
      'var c = "CATALOG.JSON INLINE DATA";</script></body></html>'


def fake_target(tmp_path: Path, data_root: Path, run: str) -> Path:
    """A docs target folder as dbt writes one, with this run's paths and metadata in it."""
    target = tmp_path / f"target-{run}"
    target.mkdir()
    meta = {"dbt_version": "1.12.8", "dbt_schema_version": "v12", "adapter_type": "duckdb",
            "project_name": "phl_data_commons", "generated_at": f"2026-12-17T0{run}:00:00Z",
            "invocation_id": f"id-{run}", "user_id": "6d1e7ad1-0000-0000-0000-000000000000",
            "env": {"DBT_ENV_CUSTOM_ENV_SECRET": "s3cret"}, "project_id": "abc"}
    manifest = {"metadata": meta, "nodes": {"model.p.stg_x": {
        "resource_type": "model", "created_at": float(run), "root_path": str(tmp_path),
        "compiled_path": f"{target}/compiled/p/models/stg_x.sql",
        "compiled_code": f"select * from read_parquet('{data_root}/raw/x/rows*/*.parquet')",
        "description": "Rows of x."}}}
    catalog = {"metadata": meta, "nodes": {"model.p.stg_x": {"columns": {"a": {"type": "INTEGER"}}}}}
    for name, doc in (("manifest.json", manifest), ("catalog.json", catalog)):
        (target / name).write_text(json.dumps(doc))
    (target / "index.html").write_text(APP)
    page = APP.replace('"MANIFEST.JSON INLINE DATA"', json.dumps(manifest))
    (target / "static_index.html").write_text(page.replace('"CATALOG.JSON INLINE DATA"', json.dumps(catalog)))
    return target


def test_page_holds_no_local_path_or_run_metadata_and_its_digest_ignores_the_run(tmp_path):
    data_root = tmp_path / "data"
    pages = []
    for run in ("1", "2"):
        target = fake_target(tmp_path, data_root, run)
        roots = docs.local_roots(data_root, config.REPO_ROOT, target)
        html, digest = docs.make_page(target, roots)
        assert docs.leaks(html, roots) == []
        assert not LOCAL_PATH.search(html)
        for gone in ("id-1", "id-2", "6d1e7ad1", "s3cret", "generated_at", "created_at", "root_path"):
            assert gone not in html
        assert "read_parquet('$PDC_DATA_ROOT/raw/x/rows*/*.parquet')" in html
        assert '"compiled_path":"target/compiled/p/models/stg_x.sql"' in html
        assert docs.published_digest(html) == digest
        pages.append((html, digest))
    assert pages[0] == pages[1]  # another run of the same project: the same page, byte for byte


def test_a_description_changes_the_digest(tmp_path):
    target = fake_target(tmp_path, tmp_path / "data", "1")
    roots = docs.local_roots(tmp_path / "data", config.REPO_ROOT, target)
    _, before = docs.make_page(target, roots)
    for name in ("manifest.json", "static_index.html"):
        p = target / name
        p.write_text(p.read_text().replace("Rows of x.", "Every row of x."))
    _, after = docs.make_page(target, roots)
    assert before != after


def test_project_version_follows_descriptions_not_only_sql(tmp_path):
    """dbt's checksum of a model covers its SQL; the docs page's version covers its YAML too."""
    project = tmp_path / "dbt"
    shutil.copytree(config.DBT_DIR, project, ignore=shutil.ignore_patterns("target", "logs", "dbt_packages"))
    before = docs.project_version(project)
    assert docs.project_version(project) == before
    yml = project / "models" / "marts" / "district_year_indicators.yml"
    yml.write_text(yml.read_text().replace("Unit of value", "The unit of value"))
    assert docs.project_version(project) != before


DBT = Path(sys.executable).parent / "dbt"


@pytest.mark.skipif(not DBT.exists(), reason="dbt is not installed beside this Python")
def test_the_real_page_holds_no_local_path_or_user_id(tmp_path):
    """dbt docs generate --static on this project (an empty warehouse: no column types, but every
    model, source, macro and compiled query), cleaned as the docs asset cleans it."""
    data_root, target = tmp_path / "data", tmp_path / "target"
    (data_root / "build").mkdir(parents=True)
    env = {**os.environ, "PDC_DATA_ROOT": str(data_root)}
    subprocess.run([str(DBT), "docs", "generate", "--static", "--quiet", "--profiles-dir", ".",
                    "--target-path", str(target), "--log-path", str(tmp_path / "logs")],
                   cwd=config.DBT_DIR, env=env, check=True)
    raw = (target / "static_index.html").read_text()
    assert str(data_root) in raw  # what the cleaning is for
    roots = docs.local_roots(data_root, config.REPO_ROOT, target)
    html, _ = docs.make_page(target, roots)
    assert docs.leaks(html, roots) == []
    found = sorted({m.group(0) for m in LOCAL_PATH.finditer(html)})
    assert found == [], f"local paths in the page: {found}"
    assert '"user_id"' not in html and "invocation_id" not in html
    user_file = config.DBT_DIR / ".user.yml"  # dbt's anonymous id, when this machine has one
    if user_file.exists():
        assert user_file.read_text().split("id:")[1].split()[0] not in html
    manifest = json.loads((target / "manifest.json").read_text())
    assert manifest["metadata"]["send_anonymous_usage_stats"] is False and manifest["metadata"]["user_id"] is None
    assert "Philly Data Commons" in html  # the overview page
