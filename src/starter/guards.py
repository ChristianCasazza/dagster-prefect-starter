"""A write guard: refuse an output that is empty or shrank unexpectedly.

Called inside an asset, before it returns, so a bad result fails the step and
the previous file stays in place. An asset check runs after the write; a
guard runs before it.

The previous row count comes from the Dagster instance (``DAGSTER_HOME``),
for the same partition when the asset is partitioned. When the instance has
none (a first run, or a temporary instance because ``DAGSTER_HOME`` is not
set) the guard logs a warning and only refuses an empty result.
"""

import dagster as dg
import polars as pl


def guard_row_count(
    context: dg.AssetExecutionContext,
    frame: pl.DataFrame,
    max_shrink: float = 0.5,
    *,
    key: dg.AssetKey | None = None,  # required in a multi_asset, which has several keys
) -> None:
    key = key or context.asset_key
    partition = context.partition_key if context.has_partition_key else None
    name = key.to_user_string() + (f" [{partition}]" if partition else "")
    if frame.is_empty():
        raise dg.Failure(f"{name}: refusing to write 0 rows")
    last = context.instance.fetch_materializations(
        dg.AssetRecordsFilter(asset_key=key, asset_partitions=[partition] if partition else None),
        limit=1,
    ).records
    previous = last[0].asset_materialization.metadata.get("dagster/row_count") if last else None
    if previous is None:
        context.log.warning(
            f"{name}: no earlier row count in this Dagster instance, shrink check skipped "
            "(a first run, or DAGSTER_HOME is not set and the instance is temporary)"
        )
    elif frame.height < previous.value * (1 - max_shrink):
        raise dg.Failure(
            f"{name}: {frame.height} rows, down from {previous.value}; "
            f"more than {max_shrink:.0%} smaller than the last run"
        )
