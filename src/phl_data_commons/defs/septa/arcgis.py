"""SEPTA's ArcGIS layers, listed in arcgis_layers.yaml: one asset per layer, septa/<name>.
The loading code is lib/arcgis.py, shared by every publisher that hosts layers on ArcGIS."""

from pathlib import Path

from phl_data_commons.lib.arcgis import layers

septa_arcgis = layers("septa", Path(__file__).with_name("arcgis_layers.yaml"))
