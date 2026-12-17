"""The dbt project as Dagster assets (dagster-dbt's own component), with two additions:

- before dbt runs, copy to local disk what the selected models read, because DuckDB reads Cloud
  Storage only with HMAC keys, which this project does not mint: a staging model
  stg_<publisher>__<table> reads raw/<publisher>/<table>/, a history model <id>_history reads the
  published snapshots of <id>
- a model whose YAML has meta.published carries it as the asset metadata pdc/published, with its
  description, column descriptions and the staging models it is built from; defs/published.py
  makes the published files from it
"""

import dagster as dg
from dagster.components.utils.defs_state import DefsStateConfig
from dagster_dbt import DbtCliResource, DbtProjectComponent

from phl_data_commons.lib.land import stage_raw, stage_snapshots

PUBLISHED = "pdc/published"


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
        names = [k.path[-1] for k in context.selected_asset_keys]
        raw = sorted(n.removeprefix("stg_").replace("__", "/", 1) for n in names if n.startswith("stg_"))
        history = sorted(n.removesuffix("_history") for n in names if n.endswith("_history") and not n.startswith("stg_"))
        if raw:
            context.log.info(f"Copied {stage_raw(raw)} raw files for {len(raw)} tables to local disk for dbt.")
        if history:
            context.log.info(f"Copied {stage_snapshots(history)} snapshot files for {history}.")
        yield from super().execute(context, dbt)
