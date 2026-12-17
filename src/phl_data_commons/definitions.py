from pathlib import Path

from dagster import load_from_defs_folder

# A module-level Definitions object, not the scaffold's @definitions function: the module kit's
# cloud_scheduler (the schedule export and the tick Job) loads exactly one Definitions object
# from this module.
defs = load_from_defs_folder(path_within_project=Path(__file__).parent)
