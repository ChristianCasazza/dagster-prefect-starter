"""The one ``ConfigurableResource``: where files live.

Assets never build paths themselves. They ask this resource, which Dagster
hands to any asset that declares a parameter ``storage: LocalStorage``.
``defs/resources.py`` registers the instance; tests register their own with
a temporary directory.
"""

from pathlib import Path

import dagster as dg
import polars as pl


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
        under ``<data_dir>/warehouse/<asset>/``."""
        base = Path(self.data_dir) / "warehouse"
        if partition is None:
            return base / f"{asset}.parquet"
        return base / asset / f"{partition}.parquet"
