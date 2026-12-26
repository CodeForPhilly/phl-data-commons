# Example: a gun violence dashboard that only draws

This folder is a static page (HTML, CSS and one small script) that shows how many people were shot
in Philadelphia: this year so far against the same day last year, the total for every year, who
was shot (outcome, sex, race and ethnicity, age) and a map, for any year or all years together.

The page does no data work. Every count on it is a value from one of two tables that this
project's dbt marts build and publish; the page reads them, formats them and draws them. (The one
piece of arithmetic is the percent next to each category bar, the count divided by the year's
total, both read from the table.) Refreshing the data, applying the definitions and counting all
happen in the shared pipeline, so the page never changes when the data does.

## The two tables

They carry, field for field, the two documents the frontend of Nick Hand's
[Philadelphia Gun Violence Dashboard](https://github.com/nickhand/philly-gun-violence-dashboard)
loads from its API, so a frontend written for that project could read them without reshaping:

| Table (under `public_safety/` in the bucket) | Mirrors | One row per |
| --- | --- | --- |
| `philly_gun_violence_dashboard_stats` | `GET /stats.json` | one row: the whole document, nested lists and structs included |
| `philly_gun_violence_dashboard_shootings` | `GET /shootings/rows/{version}/{year}.ndjson` | person shot (all years in one file, with a `year` column) |

Column descriptions are in each table's `collection.json`. The rows follow that project's
definitions: officer-involved shootings left out, a Latino victim of any race counted as Hispanic,
ages grouped as Younger than 18, 18 to 30, 31 to 45, Older than 45 or Unknown. Fields that need
data this pipeline does not load are present but null: the homicide totals, the court-search flag,
and the street, ZIP code, neighborhood, school catchment and state legislative district of each
row.

The page reads the Parquet files directly with [hyparquet](https://github.com/hyparam/hyparquet)
(with `hyparquet-compressors` for zstd), one request per table. That keeps the pipeline as it is:
it already publishes Parquet, and publishing JSON copies too would add a second format to keep in
step. hyparquet is a few tens of kilobytes; DuckDB-WASM would be several megabytes for a page that
runs no queries. The chart uses Chart.js and the map uses Leaflet with OpenStreetMap tiles, all
from a CDN.

## Run it

Against the Lake (the published files at `data.phl.io`), serve this folder with any static server and open it:

```bash
cd examples/gun-violence-dashboard
uv run python -m http.server 8000      # then open http://localhost:8000/
```

Against files you built locally (see the repository README, "Pipelines: run it locally"), serve the
repository root, so the page and `data/public/` share an origin, and point the page at them with
`?base=`:

```bash
uv run python -m http.server 8000      # from the repository root
# open http://localhost:8000/examples/gun-violence-dashboard/?base=/data/public/
```

To read the tables from another host, change `DATA_BASE_URL` at the top of `app.js`; it is the only
setting. A page served over HTTPS can only read from an HTTPS host.

## What it does not show

- Citywide homicide totals. The Police Department publishes them on its crime statistics web page,
  not as open data, so the homicide fields are null.
- Court-portal search results by incident number.
- The source dashboard's interactive filters (date range, time of day, weekday, age range, sex,
  race) and its counts per area on the map. Those count whatever combination the reader picks, so
  they need the rows in the browser, which this example sets out to avoid.

## Credit

The tables mirror the data that Nick Hand's
[Philadelphia Gun Violence Dashboard](https://github.com/nickhand/philly-gun-violence-dashboard)
loads, so its numbers can be checked against that dashboard. That project is licensed under the
[MIT License](https://github.com/nickhand/philly-gun-violence-dashboard/blob/main/LICENSE),
copyright 2026 Nick Hand. This example is not that project, is not endorsed by it, and contains
none of its code or assets.

The data is the City of Philadelphia's
[Shooting Victims](https://opendataphilly.org/datasets/shooting-victims/) dataset from the Police
Department, which the City describes as preliminary and subject to change.
