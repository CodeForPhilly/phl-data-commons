"""The City's Carto tables, listed in carto_tables.yaml: one asset per table, phila/<name>, and for
each table loaded by year (shooting victims) its nightly years schedule and shrink check.
The loading code is lib/carto.py, shared by every publisher that serves tables on Carto."""

from pathlib import Path

from phl_data_commons.lib.carto import tables

phila_carto = tables("phila", Path(__file__).with_name("carto_tables.yaml"))
