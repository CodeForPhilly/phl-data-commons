{% docs __overview__ %}

# Philly Data Commons

Public data about Philadelphia, copied from the City's open data services, cleaned and joined
with [dbt](https://www.getdbt.com/), and published as files anyone can download or query.
Philly Data Commons is an [OpenDataPhilly](https://opendataphilly.org/) project, built by
[Code for Philly](https://codeforphilly.org/) volunteers; the code is at
<https://github.com/CodeForPhilly/phl-data-commons>, and problems go to its issues.

These pages document the Models: the dbt tables that clean the data the Pipelines load and join
it into tables for the Lake, the published files at `data.phl.io`.

These pages describe every table: what each column means, its type, the SQL that builds it, and
the lineage graph (the button at the bottom right) showing which tables each one is built from.

## Layers

| Layer | What it holds |
| --- | --- |
| __staging__ (`stg_<publisher>__<table>`) | One table per source table: the columns its YAML lists, typed and described. Geometries are in longitude and latitude (EPSG:4326). |
| __marts__ | Tables joined from several sources, such as counts per City Council district and year. |
| __history__ (`<id>_history`) | One row per version of each row of a published table, with `valid_from` and `valid_to`, built from the dated snapshots this project has captured. History starts at the first capture. |

## Where the files are: the Lake

Everything is in the Lake, the public bucket `data.phl.io`, readable without an account at
<https://storage.googleapis.com/data.phl.io/> (HTTPS) or <http://data.phl.io/> (HTTP only). The
list of every published table, with its columns, is the STAC catalog at
<https://storage.googleapis.com/data.phl.io/catalog.json>.

Each table is a Parquet file at `<topic>/<id>/<id>.parquet`; spatial ones are GeoParquet, and
most also have vector tiles beside them (`<id>.pmtiles`). Staging tables are published under the
id of their OpenDataPhilly listing (for example `bike_network`), not the staging model's name.

## Query one

With [DuckDB](https://duckdb.org/) (its `httpfs` extension reads URLs):

```sql
select district_num, year, value
from 'https://storage.googleapis.com/data.phl.io/indicators/district_year_indicators/district_year_indicators.parquet'
where measure = 'shooting_victims'
order by district_num, year;
```

Each table's terms are on its source page, linked from the table's description and from its
`collection.json`. The `raw/` folder in the bucket holds the rows as each source returned them:
public, but unsupported, and it may change without notice. Build on the published tables.
{% enddocs %}
