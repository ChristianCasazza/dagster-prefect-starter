"""A Parquet IO manager, written out in full.

An IO manager stores what an asset returns and loads it for the assets (and
checks) downstream that take it as a parameter. This one writes Polars
DataFrames to the paths ``LocalStorage`` gives out and records the row count,
which the write guard in ``guards.py`` reads back on the next run.
"""

import dagster as dg
import polars as pl

from starter.resources import LocalStorage


class ParquetIOManager(dg.ConfigurableIOManager):
    storage: LocalStorage  # a nested resource: same paths as the assets use

    def handle_output(self, context: dg.OutputContext, obj: pl.DataFrame) -> None:
        partition = context.partition_key if context.has_partition_key else None
        path = self.storage.table_path(context.asset_key.to_user_string(), partition)
        path.parent.mkdir(parents=True, exist_ok=True)
        # Write beside the target and rename: a crash mid-write leaves the
        # previous file in place instead of half a new one.
        temporary = path.with_suffix(".parquet.tmp")
        obj.write_parquet(temporary)
        temporary.replace(path)
        context.add_output_metadata(
            {"dagster/row_count": obj.height, "path": dg.MetadataValue.path(str(path))}
        )

    def load_input(self, context: dg.InputContext) -> pl.DataFrame:
        asset = context.asset_key.to_user_string()
        if context.has_asset_partitions:
            # A downstream asset reading a partitioned one gets every partition
            # it depends on, stacked.
            paths = [self.storage.table_path(asset, k) for k in context.asset_partition_keys]
            return pl.concat([pl.read_parquet(p) for p in paths], how="diagonal")
        return pl.read_parquet(self.storage.table_path(asset))
