"""The dbt project as Dagster assets, with one step before dbt runs: copy to local disk what the
selected models read, because DuckDB reads Cloud Storage only with HMAC keys, which this project
does not mint.

- a staging model stg_<id>: the raw rows dlt landed (from the bucket; locally already on disk)
- a history model <id>_history: the dataset's published snapshots
"""

import dagster as dg
from dagster.components.utils.defs_state import DefsStateConfig
from dagster_dbt import DbtCliResource, DbtProjectComponent

from phl_data_commons.lib.config import load_datasets
from phl_data_commons.lib.land import stage_raw, stage_snapshots


class StagedDbtProjectComponent(DbtProjectComponent):
    @property
    def defs_state_config(self) -> DefsStateConfig:
        """Two of these components share one dbt project (transform and history); each keeps its
        own state, keyed by its op name, instead of both writing the same key."""
        base = super().defs_state_config
        name = self.op.name if self.op and self.op.name else "dbt"
        return DefsStateConfig(key=f"{base.key}[{name}]", management_type=base.management_type,
                               refresh_if_dev=base.refresh_if_dev)

    def execute(self, context: dg.AssetExecutionContext, dbt: DbtCliResource):
        names = [k.path[-1] for k in context.selected_asset_keys]
        raw_ids = sorted(n.removeprefix("stg_") for n in names if n.startswith("stg_"))
        hist_ids = {n.removesuffix("_history") for n in names if n.endswith("_history")}
        n = stage_raw(raw_ids)
        if n:
            context.log.info(f"Copied {n} raw files for {len(raw_ids)} datasets to local disk for dbt.")
        if hist_ids:
            datasets = [d for d in load_datasets() if d.id in hist_ids]
            context.log.info(f"Copied {stage_snapshots(datasets)} snapshot files for {sorted(hist_ids)}.")
        yield from super().execute(context, dbt)
