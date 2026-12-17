"""The dbt project as Dagster assets, with one step before dbt runs: copy the raw rows of the
selected staging models from the bucket to local disk, where DuckDB reads them. Locally the raw
rows are already on disk and nothing is copied."""

import dagster as dg
from dagster_dbt import DbtCliResource, DbtProjectComponent

from phl_data_commons.lib.land import stage_raw


class StagedDbtProjectComponent(DbtProjectComponent):
    def execute(self, context: dg.AssetExecutionContext, dbt: DbtCliResource):
        ids = sorted(k.path[-1].removeprefix("stg_") for k in context.selected_asset_keys
                     if k.path[-1].startswith("stg_"))
        n = stage_raw(ids)
        if n:
            context.log.info(f"Copied {n} raw files for {len(ids)} datasets to local disk for dbt.")
        yield from super().execute(context, dbt)
