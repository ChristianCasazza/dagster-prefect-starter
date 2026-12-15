"""Serving, partitioned by day: the record that a day of temperatures is
safe to use. This is what the Prefect flow (or any other consumer) reads.

It runs after ``temperatures`` and its blocking key check, in the same run.
A blocking check that fails stops everything downstream of the checked
asset, so on a bad day this asset never runs and no record is written.

Launched on its own (not through ``temperatures_daily``) it refuses: the
check did not run in that run, so nothing proves the file is good.

The record holds a fingerprint of the checked file. If the file is written
again later and that run's check fails, the old record no longer matches the
file, and ``starter.shared.read_published`` refuses the day.
"""

import dagster as dg
import polars as pl

from starter.defs.landing.temperatures import DAYS
from starter.resources import LocalStorage
from starter.shared import publish

KEY_CHECK = dg.AssetCheckKey(dg.AssetKey("temperatures"), "temperatures_date_city_is_a_key")


def key_check_passed_in_this_run(context: dg.AssetExecutionContext, day: str) -> bool:
    """True when this run's event log holds a passed key check for the day."""
    checks = context.instance.all_logs(
        context.run.run_id, of_type=dg.DagsterEventType.ASSET_CHECK_EVALUATION
    )
    for entry in checks:
        evaluation = entry.dagster_event.asset_check_evaluation_data
        if evaluation.asset_check_key == KEY_CHECK and evaluation.partition == day:
            return evaluation.passed
    return False


@dg.asset(
    group_name="serving",
    kinds={"json"},
    partitions_def=DAYS,
    deps=["temperatures"],
    description="One record per day of temperatures that passed its key check: "
    "the day, its row count and a fingerprint of the checked file.",
)
def temperatures_published(
    context: dg.AssetExecutionContext, storage: LocalStorage
) -> dg.MaterializeResult:
    day = context.partition_key
    if not key_check_passed_in_this_run(context, day):
        raise dg.Failure(
            f"temperatures [{day}]: the key check did not pass in this run, so the day "
            "is not published. Run the job temperatures_daily for the day "
            f"(make backfill DAYS={day}); it writes, checks and publishes together."
        )
    rows = pl.read_parquet(storage.table_path("temperatures", day)).height
    record = publish(
        storage.data_dir, "temperatures", day, rows=rows, dagster_run_id=context.run.run_id
    )
    return dg.MaterializeResult(metadata={"dagster/row_count": rows, "sha256": record["sha256"]})
