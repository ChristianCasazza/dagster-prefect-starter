"""The code location: what ``dg dev``, ``dg launch`` and ``dg check defs`` load.

``load_from_defs_folder`` imports every module under ``starter/defs/`` and
collects the assets, checks, jobs, schedules, sensors and resources defined
at module scope (resources come from the ``@dg.definitions`` function in
``defs/resources.py``). Adding a module there is all it takes to add assets.
"""

from pathlib import Path

import dagster as dg


@dg.definitions
def defs() -> dg.Definitions:
    return dg.load_from_defs_folder(path_within_project=Path(__file__).parent)
