"""The City's ArcGIS layers, listed in arcgis_layers.yaml: one asset per layer, phila/<name>.
The loading code is lib/arcgis.py, shared by every publisher that hosts layers on ArcGIS."""

from pathlib import Path

from phl_data_commons.lib.arcgis import layers

phila_arcgis = layers("phila", Path(__file__).with_name("arcgis_layers.yaml"))
