# syntax=docker/dockerfile:1
#
# Three targets on one base, after the module's kit Containerfile
# (JarvusInnovations/terraform-google-dagster-cloud-run, kit/Containerfile, v0.6.1):
#
#   --target webserver     dagster-webserver, the UI (port 3000)
#   --target daemon        dagster-daemon: the run queue
#   --target code-server   dagster api grpc for phl_data_commons.definitions (port 3030); run
#                          workers and the schedule tick Job reuse this image
#
# Added to the kit's: tippecanoe for PMTiles, DuckDB's spatial extension installed at build, and
# the dbt manifest parsed at build so the code server does not run dbt parse at start.
#
#   docker build -f Containerfile --target code-server -t code-server .

FROM ghcr.io/astral-sh/uv:python3.12-trixie-slim AS base

# The image's own Python 3.12; .python-version's exact patch release is for laptops.
ENV UV_PROJECT_ENVIRONMENT=/usr/local \
    UV_PYTHON=/usr/local/bin/python3 \
    UV_PYTHON_DOWNLOADS=never \
    UV_COMPILE_BYTECODE=1 \
    UV_LINK_MODE=copy \
    PYTHONUNBUFFERED=1

RUN apt-get update \
 && apt-get install -y --no-install-recommends tippecanoe ca-certificates \
 && rm -rf /var/lib/apt/lists/*

WORKDIR /opt/dagster

# Dependencies first, so this layer survives source-only edits.
COPY pyproject.toml uv.lock ./
RUN --mount=type=cache,target=/root/.cache/uv \
    uv sync --frozen --no-dev --no-install-project

COPY . .
RUN --mount=type=cache,target=/root/.cache/uv \
    uv sync --frozen --no-dev

# The kit's cloud_scheduler.py sits at the build context root; console scripts need it on the path.
ENV PYTHONPATH=/opt/dagster \
    PDC_DATA_ROOT=/tmp/pdc

# DuckDB's spatial extension, so a run never downloads it; then the dbt manifest.
# The dbt component keeps its state beside its defs.yaml and dbt writes into dbt/; both stay
# writable so the image also loads as a non-root user (the module's export check runs it so).
# Loading the definitions once here also writes the dbt components' state into the image, so the
# code server does not prepare two dbt projects inside its startup probe.
RUN python -c "import duckdb; duckdb.sql('install spatial')" \
 && cd dbt && dbt parse --profiles-dir . --quiet && cd .. \
 && python -c "import phl_data_commons.definitions" \
 && chmod -R a+rwX /opt/dagster/dbt /opt/dagster/src/phl_data_commons/defs

RUN mkdir -p /opt/dagster/dagster_home
COPY deploy/dagster.yaml /opt/dagster/dagster_home/dagster.yaml
COPY deploy/workspace.yaml /opt/dagster/dagster_home/workspace.yaml
ENV DAGSTER_HOME=/opt/dagster/dagster_home


# dagster-webserver and dagster-daemon read workspace.yaml from the working directory. They run in
# DAGSTER_HOME, not the project root: there pyproject.toml's [tool.dg] section would win, and they
# would load the code in-process as a location named after the module, which the run launcher's
# job_name_by_code_location does not know.
FROM base AS webserver
LABEL org.opencontainers.image.description="Philly Data Commons, an OpenDataPhilly project: Dagster webserver"
WORKDIR /opt/dagster/dagster_home
EXPOSE 3000
CMD ["dagster-webserver", "--host", "0.0.0.0", "--port", "3000"]


FROM base AS daemon
LABEL org.opencontainers.image.description="Philly Data Commons, an OpenDataPhilly project: Dagster daemon"
WORKDIR /opt/dagster/dagster_home
CMD ["dagster-daemon", "run"]


FROM base AS code-server
LABEL org.opencontainers.image.description="Philly Data Commons, an OpenDataPhilly project: Dagster code server and run worker"
EXPOSE 3030
CMD ["dagster", "api", "grpc", "--host", "0.0.0.0", "--port", "3030", "--module-name", "phl_data_commons.definitions"]
