"""The dbt docs site as one public page, docs/index.html, from `dbt docs generate --static`.

dbt's static page is its docs app with manifest.json and catalog.json pasted in. Both carry
details of the machine that built them: absolute paths (the data root shows up in every staging
model's compiled SQL and every raw source), and invocation metadata (invocation id, timestamps,
the anonymous user id, environment). make_page() takes them out before anything is published:

- each local root (the dbt target folder, the data root, the repository root, the home folder,
  the working folder) becomes a placeholder: target, $PDC_DATA_ROOT, `.` or ~
- metadata keeps only the dbt version, schema version, adapter and project name
- each node's parse timestamp (created_at) is dropped

leaks() lists any local root still in a page; the docs asset refuses to publish a page with one.

A page is compared with the one published by a digest of its meaningful content: the cleaned
manifest and catalog with sorted keys, and dbt's app. Nothing in that digest changes from one run
to the next unless a model, a description, a column type or dbt itself changed. The digest is
written into the page as a <meta> tag and read back from the published page.
"""

from __future__ import annotations

import hashlib
import json
import re
from pathlib import Path

# Bump when make_page changes what it publishes, so the next refresh rewrites the page.
FORMAT = "1"
DIGEST_META = "pdc-docs-digest"
_DIGEST_RE = re.compile(rf'<meta name="{DIGEST_META}" content="([0-9a-f]+)">')
# The only metadata a reader of the page can use; everything else describes the run.
KEEP_METADATA = {"dbt_schema_version", "dbt_version", "adapter_type", "project_name"}
# Files whose content is the docs: a change to any of them changes the page.
PROJECT_FILES = ("dbt_project.yml", "models", "macros", "tests")


def project_version(dbt_dir: Path) -> str:
    """A digest of the dbt project's own files (SQL, YAML, markdown), dbt's version and FORMAT.

    dbt's checksum of a model covers its SQL only, so a change to descriptions alone does not
    change any model's code version. This one does: it is the docs asset's code version."""
    from dbt.version import __version__ as dbt_version

    h = hashlib.sha256(f"{FORMAT}\n{dbt_version}\n".encode())
    files = []
    for name in PROJECT_FILES:
        p = dbt_dir / name
        files += [p] if p.is_file() else sorted(f for f in p.rglob("*") if f.is_file())
    for f in sorted(files):
        h.update(f.relative_to(dbt_dir).as_posix().encode() + b"\0" + f.read_bytes() + b"\0")
    return h.hexdigest()[:16]


def local_roots(data_root: Path, repo_root: Path, target: Path) -> dict[str, str]:
    """Absolute local paths -> what the published page says instead, longest first. target is
    the dbt target folder of the docs build, which dbt writes into each node's compiled_path."""
    roots = {str(target.resolve()): "target", str(data_root.resolve()): "$PDC_DATA_ROOT",
             str(repo_root.resolve()): "."}
    for extra in (Path.home(), Path.cwd()):
        s = str(extra.resolve())
        if s != "/" and s not in roots:
            roots[s] = "~" if extra == Path.home() else "."
    return dict(sorted(roots.items(), key=lambda kv: -len(kv[0])))


def _scrub(value, roots: dict[str, str]):
    if isinstance(value, str):
        for path, placeholder in roots.items():
            value = value.replace(path, placeholder)
        return value
    if isinstance(value, dict):
        return {k: _scrub(v, roots) for k, v in value.items() if k not in ("created_at", "root_path")}
    if isinstance(value, list):
        return [_scrub(v, roots) for v in value]
    return value


def clean(artifact: dict, roots: dict[str, str]) -> dict:
    """A manifest or catalog without local paths, run metadata or parse timestamps."""
    out = _scrub(artifact, roots)
    out["metadata"] = {k: v for k, v in (artifact.get("metadata") or {}).items() if k in KEEP_METADATA}
    return out


def digest(manifest: dict, catalog: dict, app: str) -> str:
    h = hashlib.sha256(FORMAT.encode())
    for part in (json.dumps(manifest, sort_keys=True), json.dumps(catalog, sort_keys=True), app):
        h.update(part.encode() + b"\0")
    return h.hexdigest()


def make_page(target: Path, roots: dict[str, str]) -> tuple[str, str]:
    """The publishable page from a `dbt docs generate --static` target folder: (html, digest).

    dbt pastes manifest.json and catalog.json, exactly as written, into its app to make
    static_index.html; the cleaned artifacts replace them in the same places."""
    page = (target / "static_index.html").read_text(encoding="utf-8")
    app = (target / "index.html").read_text(encoding="utf-8")
    raw = {name: (target / name).read_text(encoding="utf-8") for name in ("manifest.json", "catalog.json")}
    manifest = clean(json.loads(raw["manifest.json"]), roots)
    catalog = clean(json.loads(raw["catalog.json"]), roots)
    for name, artifact in (("manifest.json", manifest), ("catalog.json", catalog)):
        if page.count(raw[name]) != 1:
            raise ValueError(f"{name} is not pasted into static_index.html once; dbt's static page changed")
        page = page.replace(raw[name], json.dumps(artifact, separators=(",", ":")))
    d = digest(manifest, catalog, app)
    page = page.replace("<head>", f'<head>\n<meta name="{DIGEST_META}" content="{d}">', 1)
    return page, d


def published_digest(html: str | None) -> str | None:
    m = _DIGEST_RE.search(html or "")
    return m.group(1) if m else None


def leaks(text: str, roots: dict[str, str]) -> list[str]:
    """The local roots that still appear in a page."""
    return [p for p in roots if p in text]


def uncatalogued(target: Path) -> list[str]:
    """Models in the manifest with no entry (no column types) in the catalog: what a docs build
    reads from a warehouse that lacks the built files."""
    manifest = json.loads((target / "manifest.json").read_text(encoding="utf-8"))
    catalog = json.loads((target / "catalog.json").read_text(encoding="utf-8"))
    models = [k for k, n in manifest["nodes"].items() if n.get("resource_type") == "model"]
    return sorted(k for k in models if k not in catalog.get("nodes", {}))

