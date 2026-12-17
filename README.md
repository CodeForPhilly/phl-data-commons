# Philly Data Commons

Shared data pipelines for Philadelphia civic data, run by [Code for Philly](https://codeforphilly.org/).

The goal is one place where civic projects can run, watch and share their data jobs:

- a [Dagster](https://dagster.io/) deployment that projects can publish their own pipelines to
- cloud-native copies of public datasets (GeoParquet, PMTiles) in object storage, versioned, with
  [STAC](https://stacspec.org/) metadata
- [dbt](https://www.getdbt.com/) models that clean those datasets and join them into tables a
  resident, reporter or organizer can use without GIS software

Each dataset should cost a config row, not a pipeline. The work is done by
[dlt](https://dlthub.com/) (loading), dbt (cleaning, joining and documenting) and Dagster
(lineage, checks, schedules), each through its standard patterns.

## Status

A working local slice. Nothing is deployed yet.

- `datasets.yaml` lists 62 OpenDataPhilly datasets. Seven are enabled and run end to end:
  council districts, political wards, the bike network, SEPTA Regional Rail stations, zoning
  descriptions (a table with no geometry), polling places (Carto) and shooting victims (Carto,
  one partition per year).
- One mart, `district_year_indicators`, counts shootings per council district and year, plus
  polling places, rail stations and kilometres of bike network per district.

## How it works

Each enabled row of `datasets.yaml` becomes three Dagster assets:

| Asset | Made by | Output |
| --- | --- | --- |
| `raw/<id>` | dlt, through one of two reusable sources (`arcgis_layer`, `carto_table`) built on dlt's `rest_api` source | Parquet under `data/raw/<id>/` |
| `stg_<id>` | dbt-duckdb, `materialized: external` | GeoParquet under `data/build/` |
| `published/<id>` | the publish step | `data/public/<topic>/<id>/`: the current file, earlier versions, PMTiles, `collection.json` |

The layout and versioning of `data/public/` follow the catalog this project ports (see
[Credits](#credits)):

```
<topic>/<id>/<id>.parquet                  current version; its URL never changes
<topic>/<id>/versions/<YYYY-MM-DD>.parquet each earlier version, never changed again
<topic>/<id>/year=<YYYY>/<id>.parquet      yearly datasets: one current file per year
<topic>/<id>/<id>.pmtiles                  vector tiles (when tippecanoe is installed)
<topic>/<id>/collection.json               STAC: columns with descriptions, versions, checksums
catalog.json                               the root STAC catalog
```

A new version is written only when the rows change. The change test is an order-independent
hash of every row, so a source that returns the same rows in another order changes nothing.

**Descriptions live in one place: dbt's YAML.** Each staging model's YAML describes every
column. Dagster shows those descriptions on the assets, and the publish step copies them into
each `collection.json` (`table:columns`). A dbt test, `assert_columns_described`, fails the build
if a model or column has no description, or if a built model has a column its YAML does not list.
Columns still carrying the generator's stub text show up as a warning from
`assert_no_stub_descriptions` until someone writes what they mean.

**Checks.** Every dbt test is a Dagster asset check. Each load checks that it landed as many rows
as the service reports. Each publish checks for rows without a geometry. Published datasets
whose source states a cadence (daily, weekly and so on) get a Dagster freshness policy.

**Change detection.** Two schedules ship turned off:

- `nightly_shooting_victims_years` asks the source for row counts per year. It reloads any year
  whose count changed, plus the two newest years every `min_days`.
- `nightly_refresh` asks each service for its last edit time and row count. It loads only the
  datasets that changed and are at least `min_days` past their last load. Then it rebuilds and
  republishes everything downstream of them.

## Run it locally

You need [asdf](https://asdf-vm.com/) (or Python 3.12 and [uv](https://docs.astral.sh/uv/)).
[tippecanoe](https://github.com/felt/tippecanoe) is optional; without it, PMTiles are skipped.

```bash
asdf install          # Python and uv from .tool-versions
uv sync

uv run dg dev         # the Dagster UI at http://localhost:3000
```

In the UI, materialize everything except `raw/shooting_victims`, then materialize that asset's
year partitions as a backfill. From the command line instead:

```bash
export DAGSTER_HOME=$PWD/data/dagster_home && mkdir -p $DAGSTER_HOME && touch $DAGSTER_HOME/dagster.yaml
for y in 2015 2016 2017 2018 2019 2020 2021 2022 2023 2024 2025 2026 __HIVE_DEFAULT_PARTITION__; do
  uv run dg launch --job load_shooting_victims_years --partition $y
done
uv run dg launch --job refresh
```

The loop fetches every year of the yearly dataset, one run per year. The last command loads the
other datasets, builds dbt and publishes. Requests go out one page at a time (1,000 rows per page).

Everything is written under `data/`, which git ignores. To put it elsewhere, set `PDC_DATA_ROOT`.

Other commands:

```bash
uv run pytest                                      # tests: recorded responses, no calls to the services
uv run ruff check
(cd dbt && uv run dbt build --profiles-dir .)      # dbt on its own, after the raw loads
uv run dg check defs
```

## Add a dataset

1. Add a row to `datasets.yaml`, or set `enabled: true` on one of the 55 ported rows that are
   off:

   ```yaml
   - id: council_districts_2024
     title: "City Council Districts (2024)"
     topic: boundaries
     source: arcgis
     url: https://services.arcgis.com/fLeGjb7u4uXqeF9q/arcgis/rest/services/Council_Districts_2024/FeatureServer/0
     kind: layer
     update_frequency: "as needed"
     frequency_source: https://opendataphilly.org/datasets/city-council-districts/
     min_days: 1
     enabled: true
   ```

   A Carto table gives `source: carto` and `table: <name>` instead of `url`. A large dated Carto
   table adds `mode: yearly` and `date_col: <column>` to get one partition per year.

2. Generate its dbt files from the service's field list:

   ```bash
   uv run python scripts/new_collection.py council_districts_2024
   ```

   That writes `dbt/models/staging/<topic>/stg_<id>.sql`, which is one line
   (`{{ stage('<id>') }}`), and `stg_<id>.yml`, which lists the columns. It also rewrites
   `dbt/models/staging/_sources.yml`.

3. Replace each "Not yet documented" description in the YAML with what the column means. Add
   a `data_type` where a column needs a cast.

| Field | Meaning |
| --- | --- |
| `id` | Asset and file name; unique |
| `title`, `topic` | Display name; folder under `data/public/` |
| `source` | `arcgis` (a FeatureServer layer `url`) or `carto` (a `table` on the City's Carto SQL API) |
| `kind` | `layer` (has a geometry) or `table` |
| `mode`, `date_col`, `first_year` | `yearly`: partition by the year of `date_col`, from `first_year` (default 2015) |
| `update_frequency`, `frequency_source` | The cadence the publisher states, and the page that states it; also the dataset's terms page |
| `min_days` | Never reload sooner than this many days after the last load |
| `enabled` | Only enabled rows become assets |

## Layout

```
datasets.yaml                       one row per dataset
src/phl_data_commons/
  lib/sources.py                    arcgis_layer and carto_table (dlt rest_api) and their probes
  lib/land.py                       dlt pipeline: a dataset (or a year of it) to Parquet
  lib/publish.py                    versions, PMTiles, STAC
  components/dataset_collection.py  turns rows into assets, checks and schedules
  defs/datasets/defs.yaml           that component's settings (marts to publish, schedule times)
  defs/transform/defs.yaml          the dbt project as Dagster assets (DbtProjectComponent)
dbt/
  macros/stage.sql                  the body of every staging model
  models/staging/<topic>/           stg_<id>.sql (one line) and stg_<id>.yml (the columns)
  models/marts/                     joined tables, such as district_year_indicators
  tests/                            the description checks
scripts/new_collection.py           generates a dataset's dbt files from the service
tests/                              pytest, with recorded responses in tests/fixtures
```

## Not deployed yet

The plan is Dagster on Google Cloud Run, scaled to zero, with Dagster's state kept in a bucket
and no database. It would use the public
[terraform-google-dagster-cloud-run](https://github.com/JarvusInnovations/terraform-google-dagster-cloud-run)
module, following an earlier deployment of the same pattern. Dagster is pinned to 1.13.33, the
newest release that module's bucket storage supports. Still to do:

- Raw rows in a bucket: point `PDC_RAW_URL` at `gs://...`, which dlt's filesystem destination
  supports with no code change, and point dbt's source glob (`PDC_RAW_PATH`) at the same place.
  DuckDB then reads from the bucket. Untested.
- Built and published files in a bucket: the publish step writes through local paths today. It
  needs an upload step, or a filesystem layer, before `PDC_PUBLIC_URL` can be a bucket.
- The container image, the Terraform root and the deploy-on-merge workflow.
- Thumbnails and map styles, which the ported catalog has, are not built here.

## Credits

`datasets.yaml` is ported from `tools/sources.json` in
[rcheetham/ODP-Portolan](https://github.com/rcheetham/ODP-Portolan), licensed under the
[Apache License 2.0](https://github.com/rcheetham/ODP-Portolan/blob/main/LICENSE). The
published layout, version scheme and change detection follow that project's design. The data
comes from the City of Philadelphia and other publishers under their own terms. Each dataset's
`frequency_source` page links to them.

## License

To be decided. This repository has no license yet.
