"""published/docs: the dbt docs site as one page, docs/index.html.

`dbt docs generate --static` runs against the warehouse the refresh run just built, so the catalog
has column types. The page is cleaned of local paths and run metadata (lib/docs.py) and written
only when its content changed. It comes after published/catalog, which comes after every
published model, so it runs once the data is out, and nothing waits on it.
"""

import tempfile
from pathlib import Path

import dagster as dg
from dagster_dbt import DbtCliResource

from phl_data_commons.components.staged_dbt import models_by_name, plan_batches, raw_path
from phl_data_commons.lib import config, docs
from phl_data_commons.lib.land import raw_sizes
from phl_data_commons.lib.store import open_store

PAGE = "docs/index.html"


def not_built(target: Path) -> set[str]:
    """The models the dbt step leaves out because their table has no rows landed yet (and anything
    built from them): they have no column types to show until their first rows are in."""
    import json

    manifest = json.loads((target / "manifest.json").read_text(encoding="utf-8"))
    models = sorted(models_by_name(manifest))
    sizes = raw_sizes(sorted({raw_path(n) for n in models if raw_path(n)}))
    return set(plan_batches(manifest, models, sizes)[1])


@dg.asset(key=["published", "docs"], deps=[["published", "catalog"]], group_name="published", kinds={"dbt", "html"},
          code_version=docs.project_version(config.DBT_DIR))
def docs_page() -> dg.MaterializeResult:
    """The dbt docs site (lineage, model and column descriptions, column types, SQL) as one page."""
    store = open_store(config.public_url())
    with tempfile.TemporaryDirectory(prefix="dbt-docs-") as tmp:
        target = Path(tmp)
        roots = docs.local_roots(config.data_root(), config.REPO_ROOT, target)
        dbt = DbtCliResource(project_dir=str(config.DBT_DIR), profiles_dir=str(config.DBT_DIR))
        dbt.cli(["docs", "generate", "--static"], target_path=target, raise_on_error=True).wait()
        missing = [m for m in docs.uncatalogued(target) if m.split(".")[-1] not in not_built(target)]
        if missing:
            raise dg.Failure(f"No column types for {len(missing)} models (not built in this run?): "
                             + ", ".join(missing[:10]) + ". Nothing was published.")
        html, digest = docs.make_page(target, roots)
    if docs.leaks(html, roots):
        raise dg.Failure("The docs page still holds local paths. Nothing was published.")
    changed = docs.published_digest(store.read_text(PAGE)) != digest
    if changed:
        store.put_text(PAGE, html)
    return dg.MaterializeResult(metadata={"page": f"{store}/{PAGE}", "changed": changed, "digest": digest,
                                          "bytes": len(html.encode())})
