"""Resources for the whole code location, keyed by the name assets ask for.

``io_manager`` is the default key: every asset that returns a value without
naming another IO manager is stored by it.
"""

import dagster as dg

from starter.io_manager import ParquetIOManager
from starter.resources import LocalStorage
from starter.shared import PROJECT_ROOT, data_root


@dg.definitions
def resources() -> dg.Definitions:
    storage = LocalStorage(data_dir=str(data_root()), seeds_dir=str(PROJECT_ROOT / "seeds"))
    return dg.Definitions(
        resources={"storage": storage, "io_manager": ParquetIOManager(storage=storage)}
    )
