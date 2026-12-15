"""A write guard: refuse an output that is empty or shrank unexpectedly.

Called inside an asset, before it returns, so a bad result fails the step and
the previous file stays in place. An asset check runs after the write; a
guard runs before it.

The previous row count comes from the Dagster instance (``DAGSTER_HOME``),
for the same partition when the asset is partitioned. When the instance has
none, the guard only refuses an empty result. On a first run that is
expected, so it says so at INFO. On a temporary instance (``DAGSTER_HOME``
not set, so the CLI made one that is deleted on exit; or an ephemeral test
instance) there will never be history, so it logs a WARNING.

Its refusals set allow_retries=False: an asset's retry policy is for
failures that may pass on a second try, and these will not.
"""

import os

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
        raise dg.Failure(f"{name}: refusing to write 0 rows", allow_retries=False)
    last = context.instance.fetch_materializations(
        dg.AssetRecordsFilter(asset_key=key, asset_partitions=[partition] if partition else None),
        limit=1,
    ).records
    previous = last[0].asset_materialization.metadata.get("dagster/row_count") if last else None
    if previous is None:
        # A CLI temporary instance is not "ephemeral" to Dagster (it lives in a
        # temporary folder), so also look at DAGSTER_HOME.
        if context.instance.is_ephemeral or not os.environ.get("DAGSTER_HOME"):
            context.log.warning(
                f"{name}: shrink check skipped: this Dagster instance is temporary "
                "(DAGSTER_HOME is not set), so it has no earlier row count to compare with"
            )
        else:
            context.log.info(f"{name}: no earlier row count yet (first run), shrink check skipped")
    elif frame.height < previous.value * (1 - max_shrink):
        raise dg.Failure(
            f"{name}: {frame.height} rows, down from {previous.value}; "
            f"more than {max_shrink:.0%} smaller than the last run",
            allow_retries=False,  # the same data again gives the same answer: no retry
        )
