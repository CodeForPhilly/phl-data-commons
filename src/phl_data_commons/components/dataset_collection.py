"""Every enabled row of datasets.yaml becomes three assets, with no per-dataset Python:

    raw/<id>          dlt lands the rows from the City's service (Parquet under the raw root)
    stg_<id>          the dbt staging model (from the dbt component), written as GeoParquet
    published/<id>    versioned GeoParquet, PMTiles and a STAC collection.json

plus, for each mart listed in defs.yaml, published/<mart>, published/catalog over all of them, and
published/docs: the dbt docs site as one page, docs/index.html, built last in a refresh run.

A row with a history_key also gets <id>_history (dbt, from the published snapshots) and
published/<id>_history.

A yearly dataset's raw asset is partitioned by year (static partitions: every year from
first_year to this one, and one for rows with no date). Each raw load checks its row count
against the count the service reports; each publish checks for rows without a geometry. Each
published dataset gets a freshness policy from its update_frequency.

A yearly dataset's staging model also gets a blocking check, partitions_never_shrink: a newly built
year with fewer rows than the year already published (or none) fails it, and the publish step
after it does not run. The publish step refuses the same build on its own, so a run that skips
the check still cannot shrink a year. shrink_tolerance in defs.yaml sets how many rows (as a
fraction of the published year) a year may lose; 0, the default, allows none.

Two kinds of schedule, both off until turned on: nightly_<id>_years asks a yearly source for its
rows per year and loads the years that changed; nightly_refresh, half an hour later, asks every
other service for its edit time and row count, and launches one run that loads what is due and
rebuilds and republishes everything downstream of it (including yearly datasets loaded since
their last publish).
"""


import hashlib
import json
import tempfile
from datetime import UTC, datetime, timedelta
from pathlib import Path

import dagster as dg

from phl_data_commons.lib import config, docs, publish, sources
from phl_data_commons.lib.land import land
from phl_data_commons.lib.store import open_store

RAW_CHECK = "row_count_matches_source"
GEOM_CHECK = "no_null_geometries"
SHRINK_CHECK = "partitions_never_shrink"
DOCS_KEY = dg.AssetKey(["published", "docs"])
DOCS_REL = "docs/index.html"


def raw_key(d: config.Dataset) -> dg.AssetKey:
    return dg.AssetKey(["raw", d.id])


def stg_key(model: str) -> dg.AssetKey:
    return dg.AssetKey([model])


def published_key(name: str) -> dg.AssetKey:
    return dg.AssetKey(["published", name])


def _partitions(d: config.Dataset) -> dg.StaticPartitionsDefinition | None:
    return dg.StaticPartitionsDefinition(d.years()) if d.yearly else None


def _raw_asset(d: config.Dataset) -> dg.AssetsDefinition:
    key = raw_key(d)
    spec = dg.AssetSpec(
        key,
        group_name="raw",
        kinds={"dlt", "parquet"},
        description=f"{d.title}: rows as the source serves them, landed by dlt. Source page: {d.frequency_source}",
        metadata={"source": d.source, "source_url": d.url or f"carto table {d.table}",
                  "source_page": dg.MetadataValue.url(d.frequency_source), "topic": d.topic},
        tags={"topic": d.topic},
        partitions_def=_partitions(d),
    )

    @dg.multi_asset(name=f"raw_{d.id}", specs=[spec],
                    check_specs=[dg.AssetCheckSpec(RAW_CHECK, asset=key,
                                                   description="The rows landed equal the count the service reports.")])
    def _load(context: dg.AssetExecutionContext):
        part = context.partition_key if d.yearly else None
        probe = sources.probe(d)
        expected = sources.partition_count(d, probe, part)
        result = land(d, probe, part)
        yield dg.MaterializeResult(
            asset_key=key,
            metadata={"rows": result.rows, "source_count": expected, "source_edited": probe.edited or "not reported",
                      "source_version": probe.version, "load_id": result.load_id, "dlt_table": result.table},
        )
        yield dg.AssetCheckResult(
            asset_key=key, check_name=RAW_CHECK, passed=result.rows == expected,
            metadata={"landed": result.rows, "service_count": expected},
        )

    return _load


def dbt_docs(context: dg.AssetExecutionContext, model: str) -> tuple[str, dict[str, str]]:
    """A dbt model's description and column descriptions, as Dagster already holds them: the dbt
    component puts the YAML's column descriptions into the asset's dagster/column_schema."""
    node = context.repository_def.asset_graph.get(stg_key(model))
    schema = node.metadata.get("dagster/column_schema")
    columns = {c.name: c.description or "" for c in schema.columns} if schema else {}
    description = (node.description or "").split("\n\n#### Raw SQL")[0].strip()
    return description, columns


def _published_asset(item_id: str, model: str, *, title: str, topic: str, spatial: bool, yearly: bool,
                     source_page: str | None, update_frequency: str | None,
                     freshness: timedelta | None, snapshots: bool | None = None,
                     shrink_tolerance: float = 0.0) -> dg.AssetsDefinition:
    key = published_key(item_id)
    spec = dg.AssetSpec(
        key,
        deps=[stg_key(model)],
        group_name="published",
        kinds={"parquet", "stac"} | ({"geoparquet", "pmtiles"} if spatial else set()),
        description=f"{title}: the published, versioned files and their STAC collection.json.",
        tags={"topic": topic},
        freshness_policy=dg.FreshnessPolicy.time_window(fail_window=freshness) if freshness else None,
    )
    checks = [dg.AssetCheckSpec(GEOM_CHECK, asset=key, description="Every published row has a geometry.")] if spatial else []

    @dg.multi_asset(name=f"publish_{item_id}", specs=[spec], check_specs=checks)
    def _publish(context: dg.AssetExecutionContext):
        description, columns = dbt_docs(context, model)
        build = config.build_root() / (model if yearly else f"{model}.parquet")
        item = publish.Item(id=item_id, title=title, topic=topic, description=description, columns=columns,
                            source_page=source_page, update_frequency=update_frequency,
                            spatial=spatial, yearly=yearly, snapshots=snapshots, shrink_tolerance=shrink_tolerance)
        res = publish.publish(item, build, open_store(config.public_url()))
        undescribed = [c for c, text in columns.items() if not text]
        yield dg.MaterializeResult(
            asset_key=key,
            metadata={
                "rows": res.rows,
                "version": res.version or "unchanged",
                "changed": ", ".join(p or "current" for p in res.changed) or "nothing",
                "unchanged": ", ".join(p or "current" for p in res.unchanged) or "none",
                "collection": res.collection,
                "pmtiles": res.pmtiles or "not built",
                "undescribed_columns": ", ".join(undescribed) or "none",
            },
        )
        if spatial:
            yield dg.AssetCheckResult(asset_key=key, check_name=GEOM_CHECK, passed=res.null_geometries == 0,
                                      severity=dg.AssetCheckSeverity.WARN,
                                      metadata={"rows_without_geometry": res.null_geometries})

    return _publish


def _shrink_check(d: config.Dataset, tolerance: float) -> dg.AssetChecksDefinition:
    """Blocking: the dbt build of a yearly dataset holds at least as many rows for each year as the
    published year (less tolerance). On failure the publish step in the same run does not start."""
    model = f"stg_{d.id}"

    @dg.asset_check(asset=stg_key(model), name=SHRINK_CHECK, blocking=True,
                    description="No year built has fewer rows than the year already published.")
    def _check() -> dg.AssetCheckResult:
        text = open_store(config.public_url()).read_text(f"{d.topic}/{d.id}/collection.json")
        published = publish.published_counts(json.loads(text) if text else None, d.id)
        built = publish.built_counts(config.build_root() / model)
        shrunk = publish.shrinkage(published, built, tolerance)
        return dg.AssetCheckResult(
            passed=not shrunk, severity=dg.AssetCheckSeverity.ERROR,
            description=publish.shrink_message(d.id, shrunk) if shrunk else None,
            metadata={"shrunk_years": ", ".join(shrunk) or "none", "years_built": len(built),
                      "years_published": len(published), "rows_built": sum(built.values()),
                      "rows_published": sum(published.values()), "tolerance": tolerance},
        )

    return _check


class Mart(dg.Model):
    """A dbt mart to publish like a dataset."""

    model: str
    title: str
    topic: str = "indicators"
    update_frequency: str | None = None
    spatial: bool = False


class DatasetCollection(dg.Component, dg.Model, dg.Resolvable):
    """Assets, checks and the nightly schedules for every enabled row of datasets.yaml.

    datasets_file is relative to the project root. marts lists dbt mart models to publish the
    same way as datasets. shrink_tolerance is the fraction of a published year's rows a new build
    of a yearly dataset may lose before the check and the publish step refuse it (0: none).
    """

    datasets_file: str = "datasets.yaml"
    marts: list[Mart] = []  # noqa: RUF012 - a pydantic field: each instance gets its own copy
    schedule_cron: str = "0 4 * * *"
    years_cron: str = "30 3 * * *"  # before schedule_cron, so the refresh builds on new years
    schedule_timezone: str = "America/New_York"
    shrink_tolerance: float = 0.0

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        datasets = config.load_datasets(context.project_root / self.datasets_file)
        publish.shrinkage({}, {}, self.shrink_tolerance)  # refuse a bad tolerance at load, not at run
        assets: list[dg.AssetsDefinition] = []
        checks = [_shrink_check(d, self.shrink_tolerance) for d in datasets if d.yearly]
        for d in datasets:
            assets.append(_raw_asset(d))
            assets.append(_published_asset(
                d.id, f"stg_{d.id}", title=d.title, topic=d.topic, spatial=d.spatial, yearly=d.yearly,
                source_page=d.frequency_source, update_frequency=d.update_frequency, freshness=d.freshness,
                snapshots=d.snapshots, shrink_tolerance=self.shrink_tolerance))
        for m in self.marts:
            assets.append(_published_asset(
                m.model, m.model, title=m.title, topic=m.topic, spatial=m.spatial, yearly=False, source_page=None,
                update_frequency=m.update_frequency, freshness=config.FRESHNESS.get(m.update_frequency or "")))
        for d in datasets:
            if d.history_key:
                assets.append(_published_asset(
                    f"{d.id}_history", f"{d.id}_history", title=f"{d.title}: row history", topic=d.topic,
                    spatial=d.spatial, yearly=False, source_page=d.frequency_source,
                    update_frequency=d.update_frequency, freshness=d.freshness, snapshots=False))
        published = [published_key(d.id) for d in datasets] + [published_key(m.model) for m in self.marts]
        published += [published_key(f"{d.id}_history") for d in datasets if d.history_key]

        @dg.asset(key=published_key("catalog"), deps=published, group_name="published", kinds={"stac"},
                  description="The root STAC catalog.json, linking every published collection.")
        def catalog() -> dg.MaterializeResult:
            store = open_store(config.public_url())
            out = publish.write_catalog(store)
            links = json.loads(store.read_text("catalog.json"))["links"]
            return dg.MaterializeResult(metadata={"catalog": out,
                                                  "collections": sum(link["rel"] == "child" for link in links)})

        docs_asset = _docs_asset(_dbt_keys(datasets, [m.model for m in self.marts]))

        yearly = [d for d in datasets if d.yearly]
        refresh = dg.define_asset_job(
            "refresh", selection=dg.AssetSelection.all() - dg.AssetSelection.assets(*[raw_key(d) for d in yearly]),
            description="Everything not partitioned: the unpartitioned loads, dbt, publishing.")
        marts = [m.model for m in self.marts]

        @dg.schedule(name="nightly_refresh", cron_schedule=self.schedule_cron,
                     execution_timezone=self.schedule_timezone, job=refresh,
                     default_status=dg.DefaultScheduleStatus.RUNNING)
        def nightly_refresh(ctx: dg.ScheduleEvaluationContext):
            return plan_refresh(ctx.instance, datasets, marts, ctx.scheduled_execution_time,
                                code_versions=dbt_code_versions(ctx.repository_def, datasets, marts))

        jobs, schedules = [refresh], [nightly_refresh]
        for d in yearly:
            job = dg.define_asset_job(f"load_{d.id}_years", selection=[raw_key(d)], partitions_def=_partitions(d),
                                      description=f"One year of {d.title} per run.")
            jobs.append(job)
            schedules.append(_years_schedule(d, job, self.years_cron, self.schedule_timezone))
        return dg.Definitions(assets=[*assets, catalog, docs_asset], asset_checks=checks, jobs=jobs, schedules=schedules)


def _docs_asset(models: list[dg.AssetKey]) -> dg.AssetsDefinition:
    """published/docs: `dbt docs generate --static` against the warehouse the run just built,
    cleaned of local paths and run metadata (lib/docs.py), written to docs/index.html.

    It comes after every dbt model and after published/catalog, so it runs once the data is
    published, and nothing waits on it: when it fails, the data in the same run is already out.
    Its code version is a digest of the dbt project's files, so a change to descriptions alone
    makes the refresh schedule publish it again (stale_outputs)."""

    @dg.asset(key=DOCS_KEY, deps=[*models, published_key("catalog")], group_name="published",
              kinds={"dbt", "html"}, code_version=docs.project_version(config.DBT_DIR),
              description="The dbt docs site (lineage, model and column descriptions, column types, SQL) "
                          f"as one page, {DOCS_REL}.")
    def docs_page(context: dg.AssetExecutionContext) -> dg.MaterializeResult:
        from dagster_dbt import DbtCliResource

        store = open_store(config.public_url())
        with tempfile.TemporaryDirectory(prefix="dbt-docs-") as tmp:
            target = Path(tmp)
            roots = docs.local_roots(config.data_root(), config.REPO_ROOT, target)
            dbt = DbtCliResource(project_dir=str(config.DBT_DIR), profiles_dir=str(config.DBT_DIR))
            dbt.cli(["docs", "generate", "--static"], target_path=target, raise_on_error=True).wait()
            missing = docs.uncatalogued(target)
            if missing:
                raise dg.Failure(f"No column types for {len(missing)} models (not built in this run?): "
                                 + ", ".join(missing[:10]) + ". Nothing was published.")
            html, digest = docs.make_page(target, roots)
        leaked = docs.leaks(html, roots)
        if leaked:
            raise dg.Failure(f"The docs page still holds {len(leaked)} local paths. Nothing was published.")
        unchanged = docs.published_digest(store.read_text(DOCS_REL)) == digest
        if not unchanged:
            store.put_text(DOCS_REL, html)
        return dg.MaterializeResult(metadata={
            "page": f"{store}/{DOCS_REL}", "changed": not unchanged, "digest": digest,
            "bytes": len(html.encode()),
        })

    return docs_page


def _years_schedule(d: config.Dataset, job, cron: str, tz: str) -> dg.ScheduleDefinition:
    @dg.schedule(name=f"nightly_{d.id}_years", cron_schedule=cron, execution_timezone=tz, job=job,
                 default_status=dg.DefaultScheduleStatus.RUNNING)
    def _years(ctx: dg.ScheduleEvaluationContext):
        return plan_years(ctx.instance, d, ctx.scheduled_execution_time)

    return _years


# --- deciding what is due ---------------------------------------------------------------------


def _last(instance: dg.DagsterInstance, key: dg.AssetKey, partition: str | None = None):
    """The latest materialization record (or None) of an asset, or of one partition of it."""
    flt = dg.AssetRecordsFilter(asset_key=key, asset_partitions=[partition] if partition else None)
    recs = instance.fetch_materializations(flt, limit=1).records
    return recs[0] if recs else None


def _meta(rec, name: str):
    v = rec.asset_materialization.metadata.get(name) if rec else None
    return getattr(v, "value", v)


def _age_days(rec, now: datetime) -> float:
    return (now - datetime.fromtimestamp(rec.timestamp, UTC)).total_seconds() / 86400


def years_due(instance, d: config.Dataset, now: datetime, probe=None) -> list[str]:
    """The years of a yearly dataset to load again: any year never loaded or whose row count
    changed, and, when the source reports no edit time, its two newest years every min_days."""
    probe = probe or sources.probe(d)
    newest = sorted(y for y in probe.years if y != config.NULL_YEAR)[-2:]
    wanted = []
    for year, count in sorted(probe.years.items()):
        if year not in d.years(now):
            continue
        last = _last(instance, raw_key(d), year)
        if last is None or _meta(last, "source_count") != count or year in newest and probe.edited is None and _age_days(last, now) >= d.min_days:
            wanted.append(year)
    return wanted


def is_due(instance, d: config.Dataset, now: datetime, probe=None) -> bool:
    """An unpartitioned dataset is due when never loaded, or when the service reports another
    edit time or row count than at the last load and that load is at least min_days old."""
    probe = probe or sources.probe(d)
    last = _last(instance, raw_key(d))
    return last is None or (_meta(last, "source_version") != probe.version and _age_days(last, now) >= d.min_days)


def _newer_than_published(instance, d: config.Dataset) -> bool:
    """A yearly dataset needs publishing when a year was loaded after its last publish."""
    loaded, published = _last(instance, raw_key(d)), _last(instance, published_key(d.id))
    return loaded is not None and (published is None or loaded.timestamp > published.timestamp)


def plan_years(instance, d: config.Dataset, when: datetime | None, probe=None):
    now = when or datetime.now(UTC)
    years = years_due(instance, d, now, probe)
    if not years:
        return dg.SkipReason(f"No year of {d.id} changed.")
    stamp = now.strftime("%Y-%m-%d")
    return [dg.RunRequest(partition_key=y, run_key=f"{d.id}-{y}-{stamp}") for y in years]


CODE_VERSION_TAG = "dagster/code_version"


def _dbt_keys(datasets, marts) -> list[dg.AssetKey]:
    """The dbt models a refresh runs: every staging model, every mart, every history model."""
    keys = [stg_key(f"stg_{d.id}") for d in datasets] + [stg_key(m) for m in marts]
    return keys + [stg_key(f"{d.id}_history") for d in datasets if d.history_key]


def dbt_code_versions(repository_def, datasets, marts) -> dict[dg.AssetKey, str]:
    """Each dbt model's current code version, as dagster-dbt sets it (the checksum dbt computes
    of the model's SQL), and the docs page's (a digest of the dbt project's files, descriptions
    included). Empty when the repository is not at hand."""
    if repository_def is None:
        return {}
    graph = repository_def.asset_graph
    out = {}
    for key in [*_dbt_keys(datasets, marts), DOCS_KEY]:
        if graph.has(key) and graph.get(key).code_version:
            out[key] = graph.get(key).code_version
    return out


def stale_outputs(instance, datasets, marts, code_versions: dict | None = None) -> list[str]:
    """Why the published files would be out of step with the code, even when no source changed:
    a published asset never materialized (a new mart, a newly enabled dataset, a new history
    table, the docs page), or a dbt model (or the docs page) whose code version differs from the
    one its last materialization recorded. One reason per asset, with what it was compared
    against."""
    reasons = []
    # A yearly dataset with no year loaded yet has nothing to publish; its years schedule loads it.
    published = [published_key(d.id) for d in datasets if not d.yearly or _last(instance, raw_key(d))]
    published += [published_key(m) for m in marts]
    published += [published_key(f"{d.id}_history") for d in datasets if d.history_key]
    if published:  # the docs page documents the published tables; with none, there is nothing to build
        published.append(DOCS_KEY)
    for key in published:
        if _last(instance, key) is None:
            reasons.append(f"{key.to_user_string()} never published")
    for key, version in sorted((code_versions or {}).items(), key=lambda kv: kv[0].to_user_string()):
        last = _last(instance, key)
        if last is None:
            continue  # never built: its published asset is never published either, counted above
        recorded = (last.asset_materialization.tags or {}).get(CODE_VERSION_TAG)
        if recorded != version:
            reasons.append(f"{key.to_user_string()} code {recorded} -> {version}")
    return reasons


def plan_refresh(instance, datasets, marts, when: datetime | None, probes: dict | None = None,
                 code_versions: dict | None = None):
    """One run when any unpartitioned dataset is due, any yearly dataset was loaded since it was
    last published, or the code is ahead of what is published (stale_outputs): it loads what is
    due, then rebuilds and republishes.

    The run key is the date and a digest of the reasons. The same reasons on the same day ask for
    the same run, so a repeated tick cannot start it twice; a run that failed is asked for again
    the next day, not in a loop. Other reasons on the same day get their own run. Once a run has
    published everything, the reasons are gone and the next evaluation skips."""
    now = when or datetime.now(UTC)
    probes = probes or {}
    due = [d for d in datasets if not d.yearly and is_due(instance, d, now, probes.get(d.id))]
    touched = due + [d for d in datasets if d.yearly and _newer_than_published(instance, d)]
    stale = stale_outputs(instance, datasets, marts, code_versions)
    if not touched and not stale:
        return dg.SkipReason("No source changed since its last load, and everything published is current.")
    # Every staging model and publish step runs, not only the touched ones: a run worker starts with
    # an empty disk, and the marts read every staging model's file. Publishing an unchanged dataset
    # reads its collection.json and writes nothing.
    keys = [raw_key(d) for d in due]
    keys += [stg_key(f"stg_{d.id}") for d in datasets] + [published_key(d.id) for d in datasets]
    keys += [stg_key(m) for m in marts] + [published_key(m) for m in marts]
    for d in datasets:
        if d.history_key:
            keys += [stg_key(f"{d.id}_history"), published_key(f"{d.id}_history")]
    keys += [published_key("catalog"), DOCS_KEY]
    reasons = sorted([f"load {d.id}" for d in due] + [f"publish {d.id}" for d in touched if d.yearly] + stale)
    digest = hashlib.sha256("\n".join(reasons).encode()).hexdigest()[:12]
    return dg.RunRequest(asset_selection=keys, run_key=f"refresh-{now.strftime('%Y-%m-%d')}-{digest}",
                         tags={"pdc/refresh_reasons": "; ".join(reasons)[:1000]})
