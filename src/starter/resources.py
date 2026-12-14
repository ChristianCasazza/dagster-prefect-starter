"""The one ``ConfigurableResource``: where files live.

Assets never build paths themselves. They ask this resource, which Dagster
hands to any asset that declares a parameter ``storage: LocalStorage``.
``defs/resources.py`` registers the instance; tests register their own with
a temporary directory.
"""

from pathlib import Path

import dagster as dg
import polars as pl

from starter.shared import table_path


class LocalStorage(dg.ConfigurableResource):
    data_dir: str
    """Root of every Parquet file the assets write (``$DATA_ROOT``)."""
    seeds_dir: str
    """Directory of the CSV files checked into the repository."""

    def read_seed(self, filename: str) -> pl.DataFrame:
        """A seed CSV with every column as text, exactly as written."""
        return pl.read_csv(Path(self.seeds_dir) / filename, infer_schema=False)

    def table_path(self, asset: str, partition: str | None = None) -> Path:
        """``<data_dir>/warehouse/<asset>.parquet``, or one file per partition
        under ``<data_dir>/warehouse/<asset>/`` (``starter.shared``, which the
        Prefect flows use too)."""
        return table_path(self.data_dir, asset, partition)
