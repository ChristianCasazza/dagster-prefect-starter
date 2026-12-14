"""Landing, partitioned by day: one day of ``seeds/temperatures.csv`` per run.

A source that publishes a day at a time maps onto daily partitions. Each run
lands one day (``context.partition_key``, such as ``2026-12-03``) and the IO
manager writes it to its own file. The seed holds illustrative readings for
1-7 December 2026, so ``end_date`` (exclusive) stops the partitions there;
drop it when the source is live and new days keep arriving.
"""

import dagster as dg
import polars as pl

from starter.guards import guard_row_count
from starter.resources import LocalStorage

DAYS = dg.DailyPartitionsDefinition(start_date="2026-12-01", end_date="2026-12-08")


@dg.asset(
    group_name="landing",
    kinds={"csv", "polars"},
    partitions_def=DAYS,
    description="One day of seeds/temperatures.csv as written.",
    metadata={"source": "seeds/temperatures.csv"},
)
def temperatures_landing(context: dg.AssetExecutionContext, storage: LocalStorage) -> pl.DataFrame:
    day = storage.read_seed("temperatures.csv").filter(pl.col("date") == context.partition_key)
    guard_row_count(context, day)  # compares with this day's previous run
    return day
