---
status: in-progress
depends: []
specs: []
awaits:
  - "project lead — confirms the LICENSE copyright wording (\"Copyright 2026 Philly Data Commons contributors\") and picks the HTTPS option for data.phl.io (step 5)"
  - "opendataphilly GitHub organization owners — transfer the repository (step 9), in one window with the deploy identity change"
  - "rcheetham/ODP-Portolan maintainer — answers the fold-in questions (step 8)"
issues: []
---

# Plan: Launch Philly Data Commons as an OpenDataPhilly project

## Scope

Philly Data Commons keeps its name and becomes an [OpenDataPhilly](https://opendataphilly.org/)
project; Code for Philly stays a partner whose volunteers build it. This plan carries the launch:
the text, the docs, the fixes and the operational steps between today and an announcement.

The parts have names, used the same way everywhere:

- **Pipelines**: the engine (Dagster, nightly loads). Operations screen `dagster.phl.io`.
- **the Lake**: the published, ready-to-query data at `data.phl.io`: one copy of each dataset as
  GeoParquet and PMTiles, with a STAC catalog and history snapshots.
- **Models**: the dbt tables that join and clean the Lake's data.

Settled, and not reopened here: the public addresses stay `data.phl.io` and `dagster.phl.io`; no
new bucket; the raw rows under `raw/` stay public with a statement that they are unsupported; the
Google Cloud project, the catalog id `phl-data-commons` and the `pdc:` field prefix stay;
ODP-Portolan folds into the Lake later, with its maintainer, and its Source Cooperative home
becomes a mirror; the repository moves to the `opendataphilly` organization later, by its owners;
the `phl.io` domain goes to a civic organization eventually, and nothing waits on it.

In scope: the ten steps below. Steps 1 to 4 and 7 are built in the pull request that adds this
plan. Steps 5, 6, 8, 9 and 10 are laid out here and done later, by the people named in each.

Out of scope: renaming any published path, id, table or field; a new bucket or hostname; the
`phl.io` hand-off; specs (the project's specs are still to be extracted from the README by
`plans/extract-specs-from-readme.md`, on its own pull request; until then the README is the
reference, so this plan lists no `specs:`).

## Implements

No spec files yet (see Scope). The README sections this plan changes are the reference until the
specs exist: the opening, Status, How it works, The Lake: where the files are, Who runs this,
and the new CONTRIBUTING.md.

## Approach

Each step names who acts, what it depends on and how it is checked.

### 1. Rebrand text (built in this pull request)

- **Who:** a contributor (this pull request); the lead reviews.
- **Depends on:** nothing.
- **What changed:** README opening (the three parts, a query to start from, the affiliation),
  section headings that name their part ("The Lake: where the files are", "Models: browse the
  tables", "Pipelines: run it locally", "Pipelines: deployment"), "Open Data Philly" spelled
  "OpenDataPhilly"; `dbt/models/overview.md` (the affiliation, the part names, the raw rows note);
  the two exposures' `owner` (from "Code for Philly" to "Philly Data Commons maintainers", as the
  dbt groups already say); the host provider in every `collection.json` gains a `description`
  ("Philly Data Commons, an OpenDataPhilly project (<https://opendataphilly.org/>), built by Code
  for Philly volunteers."), its name and URL unchanged; the "Hosted by" line of every
  collection's and the root's `README.md`; the root catalog's description; the three image
  `org.opencontainers.image.description` labels; the Artifact Registry repository's description
  (`tf/registry.tf`); the example page's text.
- **Left as is, on purpose:**
  - The repository URL in the host provider, the README, the overview and the example: the
    repository has not moved (step 9 changes them).
  - `var.labels` (`project = "phl-data-commons"`): an id, not free text; adding an affiliation
    label to every resource is an infrastructure change for no reader.
  - Every published path, collection id, table and field name, the catalog id and the `pdc:`
    prefix.
  - Dataset descriptions in the dbt YAML that say "Source page: <https://opendataphilly.org/>...":
    they name the catalog page, which is already right.
- **Published bytes that change at the next refresh:** descriptive text only (the host
  provider's new `description`, the README "Hosted by" lines, the root description, the root
  README and AGENTS.md raw rows note, and the dbt docs page). One side effect that is not text:
  because each `collection.json` changes, its `updated` timestamp moves to that run, and so does
  the catalog's. No data file, snapshot or checksum changes.
- **Not done here, to do after merge:** the merge deploys (the deploy workflow runs on a push to
  `develop` that touches `src/`, `dbt/` or the `Containerfile`); `tf/registry.tf`'s description
  reaches Google Cloud only at the next `tofu apply` by a person (an in-place update).
- **Check:** `grep -rn "run by \[Code for Philly" README.md dbt/models/overview.md` finds nothing; the CI checks
  pass; after the next refresh, `curl -s http://data.phl.io/boundaries/city_limits/collection.json | jq '.providers[-1]'`
  shows the description and the unchanged URL.

### 2. Raw rows note (built in this pull request)

- **Who:** a contributor (this pull request).
- **Depends on:** nothing.
- **What:** a "Raw rows are public but unsupported" paragraph in the README's Lake section; a
  "Raw rows" section in the bucket's root `README.md` and a line in its root `AGENTS.md`, both
  written by `write_catalog` in `lib/publish.py` (`RAW_NOTE`); one sentence in the docs overview.
- **Check:** `tests/test_publish.py` asserts the section; after the next refresh,
  `curl -s http://data.phl.io/README.md | grep -A3 "## Raw rows"`.

### 3. License and contributor docs (built in this pull request)

- **Who:** a contributor; the lead confirms the copyright wording (`awaits`).
- **Depends on:** nothing.
- **What:** LICENSE's appendix line filled as "Copyright 2026 Philly Data Commons contributors"
  (the Apache text is unchanged); `CONTRIBUTING.md` (report a problem, set up, add a dataset, run
  the checks, open a pull request, license of contributions), drawn from the README; a "Who runs
  this" README section: an OpenDataPhilly project, built by Code for Philly volunteers, hosting
  currently provided by a volunteer's company, problems to the repository's issues. No contact
  email.
- **Check:** the lead's yes on the wording; `grep -n "Copyright 2026" LICENSE`.

### 4. The example that read the old frozen bucket (built in this pull request)

- **Who:** a contributor (this pull request).
- **Depends on:** nothing.
- **Found:** `examples/gun-violence-dashboard/app.js` read
  `https://storage.googleapis.com/phl-data-commons/`, the first bucket, frozen on 2026-12-17. The
  two tables it loads were never published there: both URLs answered 404 on 2026-12-26, so the
  page could not load. The README's row-level history example also named the old bucket.
- **What:** `DATA_BASE_URL` is now `https://storage.googleapis.com/data.phl.io/` (HTTPS, because a
  page served over HTTPS can read only HTTPS). The README's history example reads
  `polling_places_history` from the same address.
- **Checked (read-only, 2026-12-26):** at the new address both
  `public_safety/philly_gun_violence_dashboard_stats/…stats.parquet` and
  `public_safety/philly_gun_violence_dashboard_shootings/…shootings.parquet` answer 200 with
  `Access-Control-Allow-Origin: *`; the columns the page reads (`year, date, fatal, lon, lat` and
  the stats document) are there (data through 2026-12-19); `catalog.json` (the footer link)
  answers 200; `elections_politics/polling_places_history/polling_places_history.parquet`
  answers 200 with 1,703 rows, all current, from 2026-12-17.
- **After step 5:** switch `DATA_BASE_URL` and the README's HTTPS examples to
  `https://data.phl.io/`.

### 5. HTTPS on data.phl.io (decision, then build)

- **Who:** the lead picks the option and the budget; a person with the project's Owner role
  applies it (OpenTofu) and the holder of the `phl.io` DNS zone changes one record.
- **Depends on:** nothing in this plan. Step 7's links and step 10's announcement read better
  after it.
- **Today:** `data.phl.io` is a CNAME to `c.storage.googleapis.com`, which serves a bucket named
  for the hostname over plain HTTP only. The note that it "stays plain HTTP until the project
  takes on a load balancer" is in the README's address table, and the same fact in
  `tf/data.tf` (the bucket's comment) and `tf/outputs.tf` (`public_host_url`). The README row now
  points here; the tf comments stay as they are, because they describe what is deployed, and
  change with the build. The `dagster.phl.io` note (a Cloud Run domain mapping, "no load
  balancer") is a different hostname and is not affected. The `phl.io` zone is not in this Google
  Cloud project, and the Compute Engine API is not enabled in it.
- **Options** (list prices as of writing; check the pricing pages before deciding):

  | Option | Monthly cost | Effort | Address change | Notes |
  | --- | --- | --- | --- | --- |
  | A. Global external Application Load Balancer, backend bucket `data.phl.io`, Google-managed certificate | About $18 standing (forwarding rules: $0.025 an hour covers the first five, so an HTTPS rule and an HTTP rule cost the same), plus $0.008 per GB processed. Certificate free | Low: about 6 resources in `tf/` (global address, backend bucket, URL map, managed certificate, target HTTPS proxy, forwarding rule; plus a target HTTP proxy and rule to keep `http://` working). Enable `compute.googleapis.com`. DNS: replace the CNAME with an A record to the address | None | All in Google Cloud and in `tf/`. CORS, range requests and `Cache-Control: no-cache` pass through from the bucket. Cloud CDN would add little: every file is `no-cache`. |
  | B. Cloudflare in front (proxied CNAME, a rule rewriting the host to the bucket) | $0 on the free plan | Medium: the `phl.io` zone moves to Cloudflare (or a paid plan for a CNAME setup), which couples to the planned hand-off of the domain | None | A third party in the path; its terms limit serving large non-web files from the free plan, which is what the Lake serves. |
  | C. Pull-zone CDN (for example Bunny) with a custom hostname and free certificate, origin `https://storage.googleapis.com/data.phl.io` | About $1 minimum, then about $0.01 per GB (North America) | Low: one pull zone, one CNAME change | None | A third party and its billing; with `no-cache` every request goes to the origin anyway. |
  | D. A small Cloud Run proxy on a domain mapping, as `dagster.phl.io` is served | Near $0 at low traffic (scales to zero) | Medium: code to maintain (range, conditional and CORS headers must pass through) | None | Cold starts add a second or two to the first read; domain mappings are a Google preview feature. |

- **Recommendation: A.** It is the only option that keeps everything in Google Cloud and in the
  project's OpenTofu, needs no new vendor, and changes no address. Its cost is about $18 a month
  plus $0.008 per GB, which the current host should agree to before it is built. Keep
  `http://data.phl.io/` answering (no redirect), so existing HTTP readers keep working.
- **Steps (later pull request):** add the resources to `tf/data.tf`, `var.public_hostname_https`
  (on by default), and outputs for the address and the DNS record; `tofu plan -concise`; enable
  the Compute Engine API; apply; replace the CNAME with the A record; wait for the certificate to
  become ACTIVE (up to about an hour after DNS resolves); then change `PUBLIC_HTTPS` in
  `lib/publish.py`, the README and overview addresses, the example's `DATA_BASE_URL`, and rerun
  step 7 with `--base https://data.phl.io`.
- **Check:** `curl -sI https://data.phl.io/catalog.json` returns 200 with
  `Access-Control-Allow-Origin: *` and `Cache-Control: no-cache`; a ranged request
  (`-H "Range: bytes=0-99"`) returns 206; `http://data.phl.io/catalog.json` still returns 200;
  DuckDB reads a Parquet file and its snapshots glob from the HTTPS address.

### 6. All published tables live

- **Who:** a person who can open `dagster.phl.io`; a contributor for the code fixes.
- **Depends on:** nothing.
- **Found (read-only, 2026-12-26):** the code defines 76 published collections; the live
  `catalog.json` lists 26, exactly the ones published before pull request #10 (the backlog
  loader) merged and deployed at 23:41 UTC on 2026-12-25. The catalog was last written at 09:04
  UTC that day, by the old code. The 50 others were never run to publication; none failed. In
  the one night since:
  1. At 03:30 the year schedules asked for every year never loaded: 104 runs (real estate
     transfers 28, crime incidents 22, L&I permits 21, L&I violations 21, 311 requests 12;
     shooting victims none). At 04:00 `nightly_refresh` queued its run behind them.
  2. Runs start only while the Cloud Run service, which carries the daemon, is up, two at a time
     (`max_concurrent_runs: 2`). The tick woke it at 03:31 and 04:01; it scaled to zero about 15
     minutes after the last request. In that time 31 year runs ran, all successful (permits 12,
     violations 11, transfers 5, 311 3), and the run executions stop at 09:16 UTC.
  3. The other 73 year runs and the refresh run are still queued, the refresh last. Only the
     refresh job loads the 45 new tables that are not loaded by year, builds dbt and publishes;
     so none of the 50 was published, and the 26 live tables were not refreshed that night
     either. Raw rows have landed only for the years that ran.
  4. Each night makes it worse: a year schedule's `run_key` carries the date
     (`<name>-<year>-<date>`), so the next night asks again for every year still not loaded,
     adding runs ahead of that night's refresh, faster than the queue drains.
- **Of the 50:** 45 publish through the refresh job alone; 5 are loaded by year and need their
  years loaded first (crime incidents, L&I permits, L&I violations, real estate transfers, 311
  requests).
- **Steps to get them live (by hand, in this order; nothing here has been run):**
  1. Before the next 03:30 Eastern tick, open `dagster.phl.io` and stop the five year schedules
     that have a backlog (`nightly_crime_incidents_years`, `nightly_li_permits_years`,
     `nightly_li_violations_years`, `nightly_real_estate_transfers_years`,
     `nightly_service_requests_311_years`). Stopping one in the UI pauses its Cloud Scheduler job.
     Leave `nightly_refresh` and `nightly_shooting_victims_years` running.
  2. Keep a UI tab open for the rest of these steps: the open tab keeps the service, and so the
     queue, running.
  3. In Runs, filter Queued. Leave the year runs, but terminate the queued `refresh` run and
     launch `refresh` again from the Launchpad with the tag `dagster/priority` = `10`, so it starts
     next. Exclude the one model that has no rows yet: launch it with the asset selection
     `* - stg_phila__crime_incidents+` (no year of crime incidents has loaded, and a dbt model
     whose source has no files is likely to fail the dbt step, which would stop every publish in the run; see Risks).
     Watch its memory: the run's `/tmp` is its 4 GiB of memory, and dbt copies every raw table it
     builds there (311 requests and crime incidents are millions of rows). If it runs out, set
     `run_worker_memory = "8Gi"` in `tf/terraform.tfvars` and apply before retrying.
  4. When it succeeds, `catalog.json` lists the 45 tables, plus the year tables whose loaded years
     it built. Then let the queued year runs drain (still with the tab open). Two at a time, the
     311 and crime years are the longest.
  5. When the queue is empty, launch `refresh` once more, with no exclusion, to publish the five
     year tables whole; then start the five year schedules again.
  6. Run step 7 to add the new tables' links to the catalog pages.
- **Code fixes to land first or alongside (a separate pull request):**
  - A year schedule should not ask again for a year that already has a queued or running run:
    drop the date from the `run_key` of a never-loaded year, or skip years with a run in progress.
  - Give `refresh` a higher `dagster/priority` tag than the year loads, so a backlog never starves
    it.
  - Keep the service up while runs are queued (the module's on-demand mode wakes it only on a
    tick), or have the tick wake it again until the queue is empty.
  - Let the refresh build when a year table has no rows yet (an empty source instead of a failed
    model), so one empty table cannot stop every publish.
- **Check:** `curl -s http://data.phl.io/catalog.json | jq '[.links[]|select(.rel=="child")]|length'`
  returns 76; each of the six year tables' `collection.json` lists a file for every year from its
  `first_year`; the next two nightly refreshes run (Runs, filter by job `refresh`) and finish
  before 06:00 Eastern.

### 7. Links from the OpenDataPhilly catalog (generator built in this pull request)

- **Who:** a contributor runs the command and opens a pull request in the catalog's repository
  (`opendataphilly/opendataphilly-jkan`); its maintainers merge it.
- **Depends on:** step 6 for the full set of links (today it writes links for the 26 live tables);
  step 5 to write `https://data.phl.io/` links.
- **What:** `scripts/catalog_resources.py`. The catalog is a JKAN site: `_datasets/<slug>.md`, with
  YAML front matter whose `resources` list has `name`, `format`, `url`, `description`. Each
  published model's `meta.published.source_page` is
  `https://opendataphilly.org/datasets/<slug>/` for 69 of the 76; the command reads those from
  the dbt YAML, keeps the tables the live `catalog.json` lists, and writes per page: the current
  GeoParquet (or Parquet) file, or for a table published by year its README listing the year
  files and a DuckDB query; the PMTiles when there are any; the STAC `collection.json`. Output
  goes to `data/catalog-resources/` (git-ignored): `<slug>.yaml` with the entries, and with
  `--jkan <checkout>`, `_datasets/<slug>.md` with the page's earlier entries from this project
  (any URL containing `data.phl.io`) replaced and every other line kept. Rerunning is idempotent.
  `--base` sets the address written (default the HTTPS bucket address; `https://data.phl.io`
  after step 5).
- **Skipped by design:** the four tables whose source page is an ArcGIS item (neighborhoods,
  state House and Senate districts, elementary school catchments) and the three marts with no
  page. Whether the marts should be linked from the pages of their sources is a question for
  the catalog's maintainers.
- **Check:** `tests/test_catalog_resources.py`; on 2026-12-26, against the live catalog and a
  checkout of the catalog repository, the command wrote 14 pages and 52 entries, and the diff of
  each edited page only adds lines inside `resources`.

### 8. Folding in ODP-Portolan

- **Who:** the lead and ODP-Portolan's maintainer; then a contributor.
- **Depends on:** step 6 (the Lake should carry what it already defines first).
- **Facts (read from `rcheetham/ODP-Portolan` and its live catalog, 2026-12-26):**
  - It publishes 509 collections (412 layers, 96 tables, 1 raster) in 11 topics to Source
    Cooperative (`opendataphilly/odp-portolan`), refreshed daily at 07:00 UTC by a GitHub
    Actions workflow (`refresh.yml`) that commits its metadata back to `main`; sources are
    listed in `tools/sources.json` (ArcGIS 346, Carto 88, files 75).
  - Versions are named by extract date (`<date>`, `<date>-2` for a second run on a day, and
    backfilled editions such as `2012-07` from `tools/history/*.json`), stored as
    `<topic>/<id>/versions/<label>.parquet` and listed as `archive` assets; year tables are
    versioned per year. 54 collections hold 138 archived versions, from about 2026-12-09 apart
    from the backfills; the archives are still downloadable.
  - Its catalog is nested (root, then a catalog per topic); PDC's is flat. Its prefix is `odp:`
    (PDC's `pdc:` covers the same things); thumbnails are `<id>.thumb.jpg` (PDC:
    `thumbnail.png`); GeoParquet 1.1 with a `bbox` column and Hilbert order, as PDC.
  - **Overlap:** 64 ids are in both, all in the same topic, and all point at the same
    OpenDataPhilly page. 445 ids are only in ODP-Portolan (environment 115, health and human
    services 73, transportation 62, economy 52, boundaries 49, public safety 28, property 20,
    land use and zoning 19, elections and politics 17, arts, culture and history 7, education 3).
    12 PDC ids are not in it: the 2020 census vintages (3), the four tables from ArcGIS items,
    the three marts, `polling_places_history`, `indego_stations`. Topic `education` exists only
    there and `indicators` only here.
  - **Likely the same data under other ids** (to confirm): `neighborhoods` /
    `philadelphia_neighborhoods`; `pa_house_districts_2022` / `pa_house_districts`
    (elections_politics); `pa_senate_districts_2022` / `pa_senate_districts`
    (elections_politics); `school_catchments_elementary` (boundaries) / `sdp_catchments_es`
    (education, 14 backfilled editions).
- **To reconcile:** the four id pairs above and the `education` topic; history (map version
  labels to `snapshot_date` folders, with a rule for `<date>-2` and month labels; PDC keeps no
  snapshots for year tables, so its per-year versions need a layout decision); whether the two
  content hashes are the same algorithm (if so, unchanged files need no new snapshot); which of
  `tools/sources.json` and the dbt YAML is the one list; refresh options PDC lacks (`min_days`,
  `retire_years`, named styles, per-collection field notes).
- **Questions for the maintainer:**
  1. Does the mirror keep ODP-Portolan's layout (nested topics, `versions/`) or copy the Lake's?
  2. Who runs the mirror sync, and with which credentials (today a Source Cooperative identity
     trusts that repository's workflow)?
  3. When does the Portolan refresh stop writing, so nothing writes twice?
  4. Which history comes into the Lake: all 138 archives, the backfilled editions, or none, and
     how are non-date labels dated?
  5. Should the Lake version year tables per year as Portolan does?
  6. The 445 datasets the Lake does not load: port them, keep them mirror-only, or drop some, and
     in what order?
  7. For the four pairs: which source and which id survive?
  8. Do field notes, named styles and geometry-repair counts carry over?
  9. Thumbnails: convert to `thumbnail.png`?
  10. Does the mirror keep its Source Cooperative provider entry, its `vcs` and `issues` links
      and `collections.parquet`?
- **Check:** a written answer to each question, then a plan of its own for the port.

### 9. Moving the repository to the opendataphilly organization

- **Who:** the owners of both organizations transfer it; a person with the Google Cloud
  project's Owner role applies OpenTofu in the same window.
- **Depends on:** nothing technical; best after step 6, so a deploy failure is not mixed with a
  pipeline backlog.
- **What names the repository today:**
  - OpenTofu: `var.github_repository` (`tf/variables.tf`), set to `"CodeForPhilly/phl-data-commons"`
    in the git-ignored `tf/terraform.tfvars` (and in `tf/terraform.tfvars.example`). The module
    turns it into the workload identity pool provider's `attribute_condition`
    (`assertion.repository == '<owner>/<name>'` and the allowed `workflow_ref`s,
    `<owner>/<name>/.github/workflows/deploy-dagster.yml@refs/heads/develop`), the deploy service
    account's `roles/iam.workloadIdentityUser` binding
    (`principalSet://…/attribute.repository/<owner>/<name>`), and the two resources'
    descriptions. Resources: `module.dagster.google_iam_workload_identity_pool_provider.deploy[0]`
    and `module.dagster.google_service_account_iam_member.deploy_wif[0]` (the IAM member is
    replaced, not updated).
  - Actions variables (repository level, they move with the repository but check them):
    `DAGSTER_DEPLOY_WIF_PROVIDER`, `DAGSTER_DEPLOY_SERVICE_ACCOUNT`, `DAGSTER_URL`,
    `DAGSTER_DEPLOY_GRAPHQL_CHECK`. No repository secrets or environments.
  - Branch rulesets: "Protect develop" and "Protect main" (deletion and non-fast-forward, no
    bypass actors). Repository settings: merge commits only, squash off, delete head branches on.
  - The bot fork `codeforphilly-bot/phl-data-commons`: forks follow a transfer, but the bot's
    pull requests come from it, so confirm it still points at the new upstream, or re-fork under
    an OpenDataPhilly bot account.
  - Text: the host provider URL in `lib/publish.py` (`HOST`), the README, the overview, the
    example page, CONTRIBUTING.md and this plan.
- **Checklist, in order:**
  1. Note the open pull requests and the bot's branches.
  2. Transfer the repository (Settings, Transfer). GitHub redirects the old URL, but OIDC tokens
     carry the new name at once, so the next deploy fails until step 3.
  3. Same window: set `github_repository = "opendataphilly/phl-data-commons"` in
     `tf/terraform.tfvars` (and the `.example`), `tofu plan -concise` (expect the provider
     updated in place and the IAM member replaced), apply.
  4. Check the Actions variables and the two rulesets came across; re-add any that did not.
  5. Check the bot fork, and that the organization allows the Actions the workflows use.
  6. Update the text (the `HOST` URL, the docs, the example) in one pull request; its merge is the
     first deploy under the new name.
- **Check:** that first deploy's workflow run succeeds, including its login step and its GraphQL
  check; after the next refresh, the host provider's `url` is the new one.

### 10. Announcement readiness

- **Who:** the lead and OpenDataPhilly's volunteers write and send the announcement.
- **Depends on:** steps 5 and 6; step 7 merged in the catalog.
- **What a first-time visitor needs, and where it is:**
  - A landing section: the README opening (the three parts, the affiliation), done in this pull
    request; revisit it with the HTTPS address after step 5.
  - How to query in three lines: the DuckDB query in the README opening, and the query in the
    docs overview; both should run against `https://data.phl.io/` after step 5.
  - How to add a dataset: CONTRIBUTING.md, "Add a dataset" (done).
  - How to report a problem: CONTRIBUTING.md and "Who runs this", pointing to the issues (done).
  - Still to do: an issue template for data problems; the dataset count in the README's Status
    matching the live catalog; a sentence on OpenDataPhilly's own site linking the Lake.
- **Check:** a person who has not seen the project follows the README from the top, runs the
  query, finds a dataset's catalog page and its Lake link, and finds where to report a problem,
  without help.

## Validation

- [ ] Step 1: no file describes the project as run by Code for Philly; every public path, id, table
      and field name is unchanged (`tests/test_definitions.py` pins the 76 paths)
- [ ] Step 1: after the merge's first refresh, the host provider in a live `collection.json`
      carries the description and the unchanged repository URL
- [ ] Step 2: the live root `README.md` has the "Raw rows" section
- [ ] Step 3: the lead confirms the LICENSE wording; CONTRIBUTING.md and "Who runs this" exist
- [ ] Step 4: the example page loads both tables from `data.phl.io` in a browser
- [ ] Step 5: `https://data.phl.io/catalog.json` answers 200, with ranged reads and CORS, and
      `http://data.phl.io/` still answers
- [ ] Step 6: the live catalog lists 76 collections, and two nightly refreshes in a row finish
- [ ] Step 7: `tests/test_catalog_resources.py` passes, and the catalog repository has merged the
      Lake's links for every live table that has a catalog page
- [ ] Step 8: ODP-Portolan's maintainer has answered the questions, and the port has a plan
- [ ] Step 9: the repository is in the `opendataphilly` organization and its first deploy there
      succeeded
- [ ] Step 10: a first-time visitor's walk-through succeeds
- [ ] The repository's checks pass: `uv run ruff check`, `dbt parse`, `uv run pytest`,
      `uv run dg check defs`

## Risks / unknowns

- **The first full refresh may not fit one run.** The 45 new whole tables (parcels, building
  footprints, OPA properties among them) and the raw copies dbt needs all land in one Cloud Run
  Job execution with 2 hours and 4 GiB of memory, which is also its `/tmp`. Watch the first one;
  raise `run_worker_memory` or split the load into several runs if it fails.
- **A table with no rows yet may fail the dbt step** and so every publish in the run (step 6,
  step 3 of its procedure). Not confirmed against this code; the exclusion avoids it.
- **The queue keeps growing** until the year schedules stop re-asking for years already queued.
  Stopping the five schedules (step 6) holds it.
- **Merging this plan's pull request deploys**, and the next refresh rewrites every
  `collection.json` (new host description, new `updated`) if that refresh runs at all.
- **The HTTPS costs are list prices** read for this plan, not a quote.

## Notes

## Follow-ups
