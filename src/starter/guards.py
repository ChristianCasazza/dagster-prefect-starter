"""A write guard: refuse an output that is empty or shrank unexpectedly.

Called inside an asset, before it returns, so a bad result fails the step and
the previous file stays in place. An asset check runs after the write; a
guard runs before it.
"""

import dagster as dg
import polars as pl


def guard_row_count(
    context: dg.AssetExecutionContext, frame: pl.DataFrame, max_shrink: float = 0.5
) -> None:
    if frame.is_empty():
        raise dg.Failure(f"{context.asset_key.to_user_string()}: refusing to write 0 rows")
    event = context.instance.get_latest_materialization_event(context.asset_key)
    previous = event.asset_materialization.metadata.get("dagster/row_count") if event else None
    if previous is not None and frame.height < previous.value * (1 - max_shrink):
        raise dg.Failure(
            f"{context.asset_key.to_user_string()}: {frame.height} rows, down from "
            f"{previous.value}; more than {max_shrink:.0%} smaller than the last run"
        )
