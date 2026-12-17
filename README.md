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

Runs locally, and is deployed on Google Cloud Run (project `phl-data-commons`, region
`us-east4`): Dagster scales to zero, and everything published lands in the public bucket
`data.phl.io`, starting at <https://storage.googleapis.com/data.phl.io/catalog.json>
(see [Where the files are](#where-the-files-are)).

- `datasets.yaml` lists 68 datasets: the 62 ported OpenDataPhilly rows and six boundary sets added
  for the gun violence dashboard. Fourteen are enabled and run end to end: council districts,
  political wards, the bike network, SEPTA Regional Rail stations, zoning descriptions (a table
  with no geometry), polling places (Carto), shooting victims (Carto, one partition per year), and
  the city limits, ZIP codes, police districts, neighborhoods, elementary school catchments and
  state House and Senate districts.
- One mart, `district_year_indicators`, counts shootings per council district and year, plus
  polling places, rail stations and kilometres of bike network per district.
- Two marts back one civic project as it is: `philly_gun_violence_dashboard_shootings` and
  `philly_gun_violence_dashboard_stats` carry, field for field, the shooting rows and the
  statistics document that the
  [Philadelphia Gun Violence Dashboard](https://github.com/nickhand/philly-gun-violence-dashboard)
  frontend loads. [`examples/gun-violence-dashboard/`](examples/gun-violence-dashboard/) is a
  static page that draws them and does no counting of its own.

## How it works

Each enabled row of `datasets.yaml` becomes three Dagster assets:

| Asset | Made by | Output |
| --- | --- | --- |
| `raw/<id>` | dlt, through one of two reusable sources (`arcgis_layer`, `carto_table`) built on dlt's `rest_api` source | Parquet under `data/raw/<id>/` |
| `stg_<id>` | dbt-duckdb, `materialized: external` | GeoParquet under `data/build/` |
| `published/<id>` | the publish step | `<public>/<topic>/<id>/`: the current file, dated snapshots, PMTiles, `collection.json` |

`<public>` is `data/public/` locally and the bucket `gs://data.phl.io` when deployed.

The layout follows the catalog this project ports (see [Credits](#credits)), with history kept
as dated snapshots:

```
<topic>/<id>/<id>.parquet                                  the current data; its URL never changes
<topic>/<id>/snapshots/snapshot_date=<YYYY-MM-DD>/<id>.parquet  each extract that changed (not yearly datasets)
<topic>/<id>/year=<YYYY>/<id>.parquet                      yearly datasets: one file per year
<topic>/<id>/<id>.pmtiles                                  vector tiles (when tippecanoe is installed)
<topic>/<id>/collection.json                               STAC: columns, snapshots, checksums
catalog.json                                               the root STAC catalog
docs/index.html                                            the dbt docs site, one page
```

A snapshot is written only when the rows change. The change test is an order-independent hash
of every row, so a source that returns the same rows in another order writes nothing. A second
change on the same day replaces that day's snapshot.

**Descriptions live in one place: dbt's YAML.** Each staging model's YAML describes every
column. Dagster shows those descriptions on the assets, and the publish step copies them into
each `collection.json` (`table:columns`). A dbt test, `assert_columns_described`, fails the build
if a model or column has no description, or if a built model has a column its YAML does not list.
Columns still carrying the generator's stub text show up as a warning from
`assert_no_stub_descriptions` until someone writes what they mean.

**Checks.** Every dbt test is a Dagster asset check. Each load checks that it landed as many rows
as the service reports. Each publish checks for rows without a geometry. A yearly dataset's
staging model has a blocking check that no year shrinks (see [Current and historical
queries](#current-and-historical-queries)). Published datasets
whose source states a cadence (daily, weekly and so on) get a Dagster freshness policy.

**Change detection.** Two schedules ship turned off:

- `nightly_shooting_victims_years` asks the source for row counts per year. It reloads any year
  whose count changed, plus the two newest years every `min_days`.
- `nightly_refresh` asks each service for its last edit time and row count. It loads only the
  datasets that changed and are at least `min_days` past their last load. Then it rebuilds and
  republishes everything downstream of them. It also runs, without reloading any source, when
  something published is behind the code: a mart, dataset, history table or the docs page that
  was never published, a dbt model whose code version (dbt's checksum of its SQL) differs from
  the one its last build recorded, or a change to the dbt project's files (YAML descriptions
  included), which is the docs page's code version. Its run key is the date and a digest of
  those reasons, so a repeated tick cannot start the same run twice and a failed run is tried
  again the next day.

## Where the files are

Everything published is in the public bucket `data.phl.io`, at two addresses for the same
objects:

| Address | Use |
| --- | --- |
| `https://storage.googleapis.com/data.phl.io/` | HTTPS: browsers, DuckDB-WASM, PMTiles viewers, anything on a secure page |
| `http://data.phl.io/` | The bucket's own hostname (a CNAME to `c.storage.googleapis.com`). Plain HTTP only: serving it over HTTPS would need a load balancer, which this project does not run |

Both answer range requests from any origin (CORS allows `GET` and `HEAD` with `Range`), so a
reader fetches only the bytes it needs. DuckDB can also list the bucket anonymously as
`gs://data.phl.io/`. Every link inside the catalog is relative, so `catalog.json` works from
either address.

Every file replaced in place (the current Parquet, a year's file, PMTiles, `collection.json`,
`catalog.json`, the docs page) is served with `Cache-Control: no-cache`, because with Google's
default one-hour cache a range reader could get some byte ranges from the old file and some from
the new one after a publish; dated snapshots never change and keep a long cache. The publish step
also corrects the header on files published before this, as a metadata update that rewrites no
data.

## Browse the tables

The dbt docs site is published as one page:
<https://storage.googleapis.com/data.phl.io/docs/index.html> (also
<http://data.phl.io/docs/index.html>). It shows every staging model, mart and history table with
its description, each column's description and type, the SQL that builds it, and the lineage
graph from the raw sources to the marts. Its first page, written in
[`dbt/models/overview.md`](dbt/models/overview.md), explains the layers and has a query to start
from. The root `catalog.json` links to it (`rel: describedby`).

The refresh run builds the page last, after the data is published, with
`dbt docs generate --static` against the warehouse it just built, so the column types are the
ones in the files. A failed docs build fails that step only; the data from the same run is
already out. Before the page is written, the local paths (the data root shows up in every
staging model's compiled SQL), the run's ids and timestamps, and dbt's anonymous user id are taken
out (`src/phl_data_commons/lib/docs.py`; anonymous usage tracking is off in `dbt_project.yml`).
The page is written only when its content changed: a digest of the cleaned manifest and catalog
is kept in the page and compared with the published one. A change to the dbt project's files,
descriptions included, makes the nightly refresh run again to publish it.

The first bucket, `phl-data-commons`, keeps the files as they were on 2026-12-17, readable at
<https://storage.googleapis.com/phl-data-commons/>. Nothing writes to it any more.

## Current and historical queries

History starts at the first capture: this project knows nothing about a dataset before the
first day it published it.

**Every snapshot dataset** keeps each changed extract as a Hive partition, so DuckDB (or any
Parquet reader) can query today or any past day (DuckDB reads URLs with the `httpfs`
extension):

```sql
-- current
select * from 'https://storage.googleapis.com/data.phl.io/elections_politics/polling_places/polling_places.parquet';

-- as published on a day: the latest snapshot on or before it (DuckDB lists the public bucket
-- anonymously through gs://)
select * from read_parquet('gs://data.phl.io/elections_politics/polling_places/snapshots/*/*.parquet',
                           hive_partitioning = true)
where snapshot_date = (select max(snapshot_date) from read_parquet(
        'gs://data.phl.io/elections_politics/polling_places/snapshots/*/*.parquet', hive_partitioning = true)
      where snapshot_date <= date '2027-01-15');
```

**Yearly datasets** (shooting victims, and any row with `mode: yearly`) are logs partitioned by
year. A log is its own history, so they keep no dated snapshots, only one file per year:

```sql
select year, count(*) from read_parquet('gs://data.phl.io/public_safety/shooting_victims/*/*.parquet',
                                        hive_partitioning = true)
group by year order by year;
```

A year's file is only ever replaced by one with at least as many rows: closed past years grow
(when the publisher adds a late record) or stay the same, and the current year grows. A faulty
response from the source (no rows, or far fewer) cannot wipe out a published year, in two ways:

1. **The pipeline refuses it.** The blocking asset check `partitions_never_shrink` on the
   dataset's staging model compares each year dbt built with the row count `collection.json`
   records for that year. If any year has fewer rows, or is missing, the check fails and the
   publish step in that run does not start. The publish step makes the same comparison itself
   before it writes anything, so a run that leaves out the check cannot shrink a year either.
   `shrink_tolerance` in `src/phl_data_commons/defs/datasets/defs.yaml` is the fraction of a
   year's published rows a new build may lose; it is `0`, no loss at all. When the publisher
   really did delete rows, raise it for one run, or fix the source.
2. **The bucket keeps what was replaced.** Object versioning is on in `data.phl.io`: an
   overwritten or deleted file stays as a noncurrent version for 90 days
   (`noncurrent_version_days` in `tf/`), and can be listed with
   `gcloud storage ls --all-versions gs://data.phl.io/<path>` and restored by copying it back.

When the source revises rows of a past year in place without changing the count, the year's
file is replaced and the earlier rows are kept only as a noncurrent version for those 90 days;
tracking those revisions row by row is not built yet.

**Row-level history** is built for one dataset so far: polling places, whose row has
`history_key: precinct` in `datasets.yaml`. The precinct is the four-digit ward and division
code the polling place serves (`0101` is ward 1, division 1). It is the City's own identifier for
an election division, it is unique in every extract, and it changes only when the divisions are
redrawn, so it follows the same row from one extract to the next. (ArcGIS object ids and Carto's
`cartodb_id` are not stable keys: the publisher can renumber them on any reload.)

The dbt model `polling_places_history`, published as
`elections_politics/polling_places_history/polling_places_history.parquet`, has one row per
precinct per version, with `valid_from`, `valid_to` (null while current) and `row_hash`. Three
queries cover most needs:

```sql
create view h as select * from
  'https://storage.googleapis.com/phl-data-commons/elections_politics/polling_places_history/polling_places_history.parquet';

-- current
select * from h where valid_to is null;

-- as of a date
select * from h where valid_from <= date '2027-01-15' and (valid_to is null or valid_to > date '2027-01-15');

-- what changed between two dates: rows that started or ended in the window
select precinct, placename, valid_from, valid_to from h
where valid_from > date '2027-01-01' and valid_from <= date '2027-02-01'
   or valid_to   > date '2027-01-01' and valid_to   <= date '2027-02-01'
order by precinct, valid_from;
```

To give another dataset a row-level history, add `history_key: <column>` to its row (the column
must be unique and stable) and run `uv run python scripts/new_collection.py`, which writes
`dbt/models/history/<id>_history.sql` (one line, `{{ history('<id>', '<key>') }}`) and its YAML.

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

1. Add a row to `datasets.yaml`, or set `enabled: true` on one of the 54 ported rows that are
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
| `history_key` | Optional: a stable key column; adds the row-level history table `<id>_history` |
| `enabled` | Only enabled rows become assets |

## Layout

```
datasets.yaml                       one row per dataset
src/phl_data_commons/
  lib/sources.py                    arcgis_layer and carto_table (dlt rest_api) and their probes
  lib/land.py                       dlt pipeline: a dataset (or a year of it) to Parquet
  lib/publish.py                    snapshots, PMTiles, STAC
  lib/store.py                      the public folder or bucket the publish step writes to
  lib/docs.py                       the dbt docs page, cleaned of local paths and run metadata
  components/dataset_collection.py  turns rows into assets, checks and schedules
  defs/datasets/defs.yaml           that component's settings (marts to publish, schedule times)
  components/staged_dbt.py          the dbt component, copying raw rows and snapshots to disk first
  defs/transform/defs.yaml          the dbt project as Dagster assets, except history models
  defs/history/defs.yaml            the history models, which run after publishing
dbt/
  macros/stage.sql                  the body of every staging model
  models/staging/<topic>/           stg_<id>.sql (one line) and stg_<id>.yml (the columns)
  models/marts/                     joined tables, such as district_year_indicators
  models/history/                   row-level history from snapshots, such as polling_places_history
  models/overview.md                the first page of the docs site
  tests/                            the description checks
scripts/new_collection.py           generates a dataset's dbt files from the service
examples/gun-violence-dashboard/    a static page drawn only from published marts
Containerfile, deploy/              the three images and the Dagster instance for Cloud Run
cloud_scheduler.py                  the deployment module's schedule kit, unchanged
tf/                                 OpenTofu for the deployment
tests/                              pytest, with recorded responses in tests/fixtures
```

## Deployment

Dagster runs on Google Cloud Run through the public
[terraform-google-dagster-cloud-run](https://github.com/JarvusInnovations/terraform-google-dagster-cloud-run)
module (v0.6.1), following its complete example and an earlier deployment of the same pattern:

- One Cloud Run service (webserver, daemon sidecar, code server) with no minimum instance: it
  starts when someone opens the UI and scales to zero about 15 minutes after the last request.
  Each run executes as its own Cloud Run Job execution (2 vCPU, 4 GiB).
- No database: Dagster's runs, events and schedules live in a private state bucket
  (`dagster-gcs-storage`, experimental; it is why Dagster is pinned to 1.13.33).
- Schedules are fired by Cloud Scheduler through the module's tick Job. Both ship stopped.
- Runs land raw rows in `gs://data.phl.io/raw/` and publish to the bucket root; the bucket is
  `public_bucket` in `tf/`, and from it the service and Jobs get `PDC_RAW_URL` and
  `PDC_PUBLIC_URL`. dlt keeps its load records and schema beside the raw rows, and the dbt step
  rebuilds every dataset (every year of a yearly one) from them, so a new bucket needs the old
  one's `raw/` copied in too (`gcloud storage rsync -r`). DuckDB
  cannot read Cloud Storage with Google credentials (only with HMAC keys, which this project does
  not create), so the dbt step first copies the raw rows and snapshots it needs to the run's own
  disk.
- The UI is at <https://dagster.phl.io>, a hostname behind Google sign-in: Identity-Aware Proxy
  on the Cloud Run service lets in the accounts of one Google Workspace domain and anyone in
  `iap_members` or `ui_members` (all set in the git-ignored `tf/terraform.tfvars`). Everyone else
  gets Google's "You don't have access" page; the request never reaches Dagster. The hostname is
  a Cloud Run domain mapping (no load balancer, no standing cost; Google marks domain mappings
  preview). The first visit after a quiet spell starts the instance and takes a minute or two.

  Members in `ui_members` can also use a local proxy (it needs the gcloud component
  `cloud-run-proxy`):

  ```bash
  gcloud run services proxy phl-dagster --project phl-data-commons --region us-east4 --port 3000
  ```

- A push to `develop` that touches the pipeline runs `.github/workflows/deploy-dagster.yml`,
  which builds the images and rolls the service and Jobs, logging in with Workload Identity
  Federation (no keys). OpenTofu is applied by a person:

  ```bash
  asdf install
  cd tf && cp terraform.tfvars.example terraform.tfvars   # then fill it in
  tofu init -backend-config="bucket=phl-data-commons-tfstate"
  tofu plan -concise
  ```

  Turning on sign-in in a new project also needs, once, the IAP API and its service agent:
  `gcloud services enable iap.googleapis.com` and
  `gcloud beta services identity create --service=iap.googleapis.com`.

  After a change to a schedule, re-export `tf/schedules.auto.tfvars.json` from the code-server
  image (the CI check `check-dagster.yml` fails until it matches), then plan and apply.

Not built yet: thumbnails and map styles, which the ported catalog has.

## Credits

`datasets.yaml` is ported from `tools/sources.json` in
[rcheetham/ODP-Portolan](https://github.com/rcheetham/ODP-Portolan), licensed under the
[Apache License 2.0](https://github.com/rcheetham/ODP-Portolan/blob/main/LICENSE). The
published layout, version scheme and change detection follow that project's design. The data
comes from the City of Philadelphia and other publishers under their own terms. Each dataset's
`frequency_source` page links to them.

## License

The code in this repository is licensed under the [Apache License 2.0](LICENSE). The data it publishes belongs to its publishers and is shared under their own terms.
