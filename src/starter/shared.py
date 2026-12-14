"""What Dagster and Prefect agree on, with no orchestrator imports.

Dagster writes the curated tables; the Prefect flows in ``starter_prefect``
read them. Both find the files through these functions, and both use the
same name for the handoff event, so neither side hard-codes the other's
layout. Importing this module imports neither Dagster nor Prefect.
"""

import os
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[2]

# The custom event the Dagster sensor sends when a day of `temperatures` is
# materialized and its key check passed; Prefect deployments trigger on it.
HANDOFF_EVENT = "dagster.temperatures.day_ready"
HANDOFF_RESOURCE = "dagster.asset.temperatures"


def data_root() -> Path:
    """Root of Dagster's outputs: ``$DATA_ROOT``, default ``<repo>/data``."""
    return Path(os.environ.get("DATA_ROOT", str(PROJECT_ROOT / "data")))


def table_path(data_dir: str | Path, asset: str, partition: str | None = None) -> Path:
    """``<data_dir>/warehouse/<asset>.parquet``, or one file per partition
    under ``<data_dir>/warehouse/<asset>/``."""
    base = Path(data_dir) / "warehouse"
    if partition is None:
        return base / f"{asset}.parquet"
    return base / asset / f"{partition}.parquet"


def actions_root() -> Path:
    """Where the Prefect flows write (briefings, outbox): ``$ACTIONS_ROOT``,
    default ``<data root>/actions``. Never inside ``warehouse/``."""
    return Path(os.environ.get("ACTIONS_ROOT", str(data_root() / "actions")))
