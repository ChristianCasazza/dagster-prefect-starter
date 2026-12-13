"""Resources for the whole code location, keyed by the name assets ask for.

``io_manager`` is the default key: every asset that returns a value without
naming another IO manager is stored by it.
"""

import os
from pathlib import Path

import dagster as dg

from starter.io_manager import ParquetIOManager
from starter.resources import LocalStorage

PROJECT_ROOT = Path(__file__).resolve().parents[3]


@dg.definitions
def resources() -> dg.Definitions:
    storage = LocalStorage(
        data_dir=os.environ.get("DATA_ROOT", str(PROJECT_ROOT / "data")),
        seeds_dir=str(PROJECT_ROOT / "seeds"),
    )
    return dg.Definitions(
        resources={"storage": storage, "io_manager": ParquetIOManager(storage=storage)}
    )
