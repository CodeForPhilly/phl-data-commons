"""The dbt project as Dagster assets (dagster-dbt's own component), with three additions:

- the dbt step builds in batches, so the run's memory holds one batch at a time, not the lake
  (on Cloud Run /tmp, where raw copies and built files sit, is memory). Before each batch it copies
  to local disk what the batch reads: a staging model stg_<publisher>__<table> reads
  raw/<publisher>/<table>/ (DuckDB reads Cloud Storage only with HMAC keys, which this project does
  not mint), a history model <id>_history the published snapshots of <id>, and a mart the built
  files of the models it is built from. After the batch it removes those copies and parks the
  batch's built files in the work store (lib/work.py), from which the shrink check and the publish
  step fetch one table at a time. Staging models go in batches of at most BATCH_BYTES of raw rows
  (a table larger than that is a batch of its own); everything built from them goes last.
- a staging model whose table has no rows landed yet (a table loaded by year before its first
  year is in) is not built, and is reported as such, instead of failing the dbt step and so every
  publish in the run
- a model whose YAML has meta.published carries it as the asset metadata pdc/published, with its
  description, column descriptions and the staging models it is built from; defs/published.py
  makes the published files from it
"""

from pathlib import Path

import dagster as dg
import duckdb
from dagster.components.utils.defs_state import DefsStateConfig
from dagster_dbt import DbtCliResource, DbtProjectComponent
from dagster_dbt.asset_utils import get_manifest_and_translator_from_dbt_assets

from phl_data_commons.lib import work as built
from phl_data_commons.lib.config import build_root, data_root
from phl_data_commons.lib.land import raw_sizes, stage_raw, stage_snapshots, unstage_raw

PUBLISHED = "pdc/published"
NOT_BUILT = "pdc/not_built"  # metadata on a model the dbt step did not build, and why
BATCH_BYTES = 256 * 2**20  # the raw rows one dbt invocation may read, unless one table alone is larger
# Tests that depend on no model: run once, with the last batch.
UNATTACHED_TESTS = ["assert_no_stub_descriptions"]


def raw_path(model: str) -> str | None:
    """<publisher>/<table> a staging model reads, from its name stg_<publisher>__<table>."""
    return model.removeprefix("stg_").replace("__", "/", 1) if model.startswith("stg_") else None


def models_by_name(manifest) -> dict[str, dict]:
    return {n["name"]: n for n in manifest["nodes"].values() if n["resource_type"] == "model"}


def is_by_year(node: dict) -> bool:
    return (node["config"].get("options") or {}).get("partition_by") == "year"


def parents(node: dict, nodes_by_id: dict) -> list[str]:
    return [nodes_by_id[p]["name"] for p in node["depends_on"]["nodes"] if p in nodes_by_id]


def plan_batches(manifest, selected: list[str], sizes: dict[str, int], budget: int = BATCH_BYTES):
    """The selected models in dbt invocations, in build order, and those not built: (batches,
    {model: reason}). Staging models, grouped so a batch reads at most budget bytes of raw rows; then
    one batch of every other model. A staging model with no rows landed is not built, nor is
    anything built from it."""
    by_id = {uid: n for uid, n in manifest["nodes"].items() if n["resource_type"] == "model"}
    nodes = models_by_name(manifest)
    chosen = set(selected)
    skipped: dict[str, str] = {}
    for name in sorted(chosen):
        path = raw_path(name)
        if path and sizes.get(path, 0) == 0:
            skipped[name] = f"no rows landed yet under raw/{path}/"
    changed = True
    while changed:  # anything built from a model that is not built is not built either
        changed = False
        for name in sorted(chosen - set(skipped)):
            missing = [p for p in parents(nodes[name], by_id) if p in skipped]
            if missing:
                skipped[name] = f"built from {', '.join(missing)}, which is not built"
                changed = True
    staging = sorted((n for n in chosen - set(skipped) if raw_path(n)), key=lambda n: (-sizes[raw_path(n)], n))
    batches: list[list[str]] = []
    for name in staging:  # largest first, each into the first batch it fits
        size = sizes[raw_path(name)]
        for b in batches:
            if sum(sizes[raw_path(m)] for m in b) + size <= budget:
                b.append(name)
                break
        else:
            batches.append([name])
    rest = sorted(n for n in chosen - set(skipped) if not raw_path(n))
    if rest:
        batches.append(rest)
    return [sorted(b) for b in batches], skipped


def staging_ancestors(manifest, unique_id) -> list[str]:
    """The staging models a model is built from, directly or through other models. Each published
    asset depends on them too, so a blocking check on a staging model (partitions_never_shrink)
    also stops publishing every table built from it in the same run."""
    seen, todo = set(), [unique_id]
    while todo:
        for parent in manifest["nodes"].get(todo.pop(), {}).get("depends_on", {}).get("nodes", []):
            if parent.startswith("model.") and parent not in seen:
                seen.add(parent)
                todo.append(parent)
    return sorted(manifest["nodes"][m]["name"] for m in seen if manifest["nodes"][m]["name"].startswith("stg_"))


class StandIns:
    """The dbt database's views of models whose files are parked.

    dbt makes each model a view over its file. Once the file is parked the view cannot be read, and
    DuckDB reads it even to list its columns, which the column test (assert_columns_described) and the
    docs page need for every model. So a parked model's view is swapped for a stand-in over an empty
    file with the same columns and types (build/.columns/<model>.parquet, a few KB), and swapped back
    while a later batch reads the real file. The view dbt wrote is kept in the table pdc_views."""

    def __init__(self, db: Path, folder: Path):
        self.db, self.folder = db, folder

    def _connect(self):
        con = duckdb.connect(str(self.db))
        con.execute("load spatial")
        con.execute("create table if not exists pdc_views (name varchar primary key, sql varchar)")
        return con

    def stand_in(self, models: list[str]) -> None:
        self.folder.mkdir(parents=True, exist_ok=True)
        con = self._connect()
        try:
            for m in models:
                row = con.execute("select sql from duckdb_views() where schema_name = 'main' and view_name = ? "
                                  "and not internal", [m]).fetchall()
                if not row or "/.columns/" in row[0][0]:
                    continue  # not built in this batch, or a stand-in already
                empty = self.folder / f"{m}.parquet"
                try:
                    con.execute(f"copy (select * from main.\"{m}\" limit 0) to '{empty}' (format parquet)")
                except duckdb.Error:
                    continue  # its file is not there (the model failed in this batch): leave its view alone
                con.execute("insert or replace into pdc_views values (?, ?)", [m, row[0][0]])
                con.execute(f"create or replace view main.\"{m}\" as select * from read_parquet('{empty}')")
        finally:
            con.close()

    def restore(self, models: list[str]) -> None:
        con = self._connect()
        try:
            for m in models:
                row = con.execute("select sql from pdc_views where name = ?", [m]).fetchall()
                if row:
                    con.execute(row[0][0].replace("CREATE VIEW", "CREATE OR REPLACE VIEW", 1))
        finally:
            con.close()


class StagedDbtProjectComponent(DbtProjectComponent):
    @property
    def defs_state_config(self) -> DefsStateConfig:
        """Two of these components share one dbt project (transform and history); each keeps its
        own state, keyed by its op name, instead of both writing the same key."""
        base = super().defs_state_config
        name = self.op.name if self.op and self.op.name else "dbt"
        return DefsStateConfig(key=f"{base.key}[{name}]", management_type=base.management_type,
                               refresh_if_dev=base.refresh_if_dev)

    def get_asset_spec(self, manifest, unique_id, project) -> dg.AssetSpec:
        spec = super().get_asset_spec(manifest, unique_id, project)
        node = manifest["nodes"].get(unique_id) or {}
        published = (node.get("meta") or node.get("config", {}).get("meta") or {}).get("published")
        if not published:
            return spec
        columns = {name: c.get("description") or "" for name, c in node["columns"].items()}
        by_year = (node["config"].get("options") or {}).get("partition_by") == "year"
        return spec.merge_attributes(metadata={PUBLISHED: dg.MetadataValue.json({
            **published, "model": node["name"], "description": node["description"].strip(), "columns": columns,
            "by_year": by_year, "geometry": "geometry" in columns, "staging": staging_ancestors(manifest, unique_id)})})

    def execute(self, context: dg.AssetExecutionContext, dbt: DbtCliResource):
        manifest, translator, project = get_manifest_and_translator_from_dbt_assets([context.assets_def])
        nodes = models_by_name(manifest)
        by_id = {uid: n for uid, n in manifest["nodes"].items() if n["resource_type"] == "model"}
        keys = {k.path[-1]: k for k in context.selected_asset_keys if k.path[-1] in nodes}
        sizes = raw_sizes(sorted({raw_path(n) for n in keys if raw_path(n)}))
        batches, skipped = plan_batches(manifest, sorted(keys), sizes)
        for name, why in sorted(skipped.items()):
            context.log.warning(f"{name} is not built in this run: {why}.")
            yield dg.MaterializeResult(asset_key=keys[name], metadata={NOT_BUILT: why})
        work = built.Work(built.run_key(context))
        views = StandIns(data_root() / "warehouse.duckdb", build_root() / ".columns") if work.remote else None
        errors = []
        for i, batch in enumerate(batches, 1):
            raw = sorted(raw_path(n) for n in batch if raw_path(n))
            history = sorted(n.removesuffix("_history") for n in batch if n.endswith("_history") and not raw_path(n))
            inputs = sorted({p for n in batch for p in parents(nodes[n], by_id) if p not in batch})
            files = stage_raw(raw) if raw else 0
            snaps = stage_snapshots(history) if history else 0
            for p in inputs:
                work.fetch(built.built_name(p, is_by_year(nodes[p])))
            if views and inputs:
                views.restore(inputs)  # their views read the fetched files again
            context.log.info(f"dbt batch {i} of {len(batches)}: {len(batch)} models, {files} raw files "
                             f"({sum(sizes.get(r, 0) for r in raw) / 2**20:.0f} MiB), {snaps} snapshot files, "
                             f"{len(inputs)} built inputs")
            select = [*batch, *(UNATTACHED_TESTS if i == len(batches) else [])]
            invocation = dbt.cli(["build", "--select", " ".join(select)], manifest=manifest,
                                 dagster_dbt_translator=translator, raise_on_error=False)
            # The batch's own --select, so its events are mapped here: they become this step's outputs and
            # checks, as with dagster-dbt's own one invocation for the step.
            invocation.context, invocation.project = context, project
            yield from self._iterate(invocation)
            if not invocation.is_successful():
                errors.append(invocation.get_error())
            if views:  # while the files are still here: the stand-ins take their columns from them
                views.stand_in([*batch, *inputs])
            moved = sum(work.park(built.built_name(n, is_by_year(nodes[n]))) for n in batch)
            unstage_raw(raw)
            for p in inputs:
                work.release(built.built_name(p, is_by_year(nodes[p])))
            if moved:
                context.log.info(f"dbt batch {i}: parked {moved / 2**20:.0f} MiB of built files in {work.remote}")
        if errors:
            raise errors[0]

    def _iterate(self, invocation):
        iterator = invocation.stream()
        if "column_metadata" in self.include_metadata:
            iterator = iterator.fetch_column_metadata()
        if "row_count" in self.include_metadata:
            iterator = iterator.fetch_row_counts()
        if "insights" in self.include_metadata:
            iterator = iterator.with_insights()
        return iterator
