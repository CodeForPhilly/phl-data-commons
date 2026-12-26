# Contributing to Philly Data Commons

Philly Data Commons is an [OpenDataPhilly](https://opendataphilly.org/) project, built by
[Code for Philly](https://codeforphilly.org/) volunteers. Anyone can help: add a dataset, describe
a column, fix a pipeline, or tell us something is wrong.

## Report a problem

Open an issue: <https://github.com/CodeForPhilly/phl-data-commons/issues>. Say which table (its
`<topic>/<id>` path in the Lake, for example `boundaries/city_limits`), what you expected and what
you saw. A query that shows the problem helps most.

Problems with the data itself (a wrong value at the source) belong to its publisher. Each table's
`README.md` links its source page.

## Set up

You need [asdf](https://asdf-vm.com/) (or Python 3.12 and [uv](https://docs.astral.sh/uv/)).
[tippecanoe](https://github.com/felt/tippecanoe) is optional; without it, PMTiles are skipped.

```bash
asdf install          # Python and uv from .tool-versions
uv sync
uv run dg dev         # the Dagster UI at http://localhost:3000
```

## Add a dataset

The full steps are in the README, [Add a source](README.md#add-a-source). In short:

1. **Load it.** An ArcGIS layer or Carto table is one line in its publisher's
   `src/phl_data_commons/defs/<publisher>/arcgis_layers.yaml` or `carto_tables.yaml`. Any other
   source is one small Python file under `src/phl_data_commons/defs/<publisher>/`; copy
   `defs/indego/stations.py`, the shortest one. Load it once:
   `uv run dg launch --assets <publisher>/<table>`.
2. **Model it.** `uv run python scripts/new_collection.py <publisher> <table>` writes its dbt
   staging model and YAML from the rows that landed. Replace each "Not yet documented"
   description with what the column means.
3. **Publish it.** Add `meta.published` to the model's YAML (`id`, `topic`, `title`,
   `source_page`, `update_frequency`; use the OpenDataPhilly listing's id when there is one), and
   add its `<topic>/<id>` to `PUBLISHED_PATHS` in `tests/test_definitions.py`. A new publisher
   also needs an entry in `PUBLISHERS` in `src/phl_data_commons/lib/publish.py`.

Describing columns is a contribution on its own: many tables still carry the generated stub text,
which the dbt test `assert_no_stub_descriptions` lists.

## Run the checks

The same checks CI runs:

```bash
uv run ruff check
(cd dbt && uv run dbt parse --profiles-dir .)   # after a dbt change, before the tests or dg
uv run pytest                                    # recorded responses; no calls to the services
uv run dg check defs
```

`tests/test_conformance.py` checks a small published catalog against the Portolan profile and STAC
with the pinned validators.

## Open a pull request

1. Branch from `develop` (the default branch; `main` is the release target).
2. Commit with [conventional commits](https://www.conventionalcommits.org/):
   `feat(phila): load the tree inventory`, `fix(publish): ...`, `docs: ...`.
3. Open the pull request against `develop` and say what changed and how you checked it. CI runs
   the checks above.

Planned work lives in `plans/`, one file per piece of work; read the plan your change belongs to,
if there is one.

## License

By contributing, you agree that your contribution is licensed under the
[Apache License 2.0](LICENSE), the license of this repository. The data the project publishes
belongs to its publishers and is shared under their terms.
