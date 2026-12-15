"""Landing, partitioned by day: one day of ``seeds/temperatures.csv`` per run.

A source that publishes a day at a time maps onto daily partitions. Each run
lands one day (``context.partition_key``, such as ``2026-12-03``) and the IO
manager writes it to its own file. The seed holds illustrative readings for
1-7 December 2026, so ``end_date`` (exclusive) stops the partitions there;
drop it when the source is live and new days keep arriving.

Two run-time settings live here too: a retry policy (reading a source can
fail for a moment) and run config (which file to land, chosen per run).
"""

import dagster as dg
import polars as pl

from starter.guards import guard_row_count
from starter.resources import LocalStorage

DAYS = dg.DailyPartitionsDefinition(start_date="2026-12-01", end_date="2026-12-08")


class LandingConfig(dg.Config):
    """Run config: a value chosen when a run is launched, without editing code.
    Default: the usual seed. For one run, a corrected file the source re-sent."""

    seed_file: str = "temperatures.csv"


@dg.asset(
    group_name="landing",
    kinds={"csv", "polars"},
    partitions_def=DAYS,
    description="One day of seeds/temperatures.csv as written.",
    metadata={"source": "seeds/temperatures.csv"},
    # Step retry: when reading the file raises (a file share or an API that
    # hiccups), Dagster runs this one step again in the same run, up to twice,
    # 2 s apart. Run retry (run_retries in dagster.yaml) starts a whole new run
    # instead. The guard's refusals are never retried (allow_retries=False).
    retry_policy=dg.RetryPolicy(max_retries=2, delay=2),
)
def temperatures_landing(
    context: dg.AssetExecutionContext, config: LandingConfig, storage: LocalStorage
) -> pl.DataFrame:
    day = storage.read_seed(config.seed_file).filter(pl.col("date") == context.partition_key)
    guard_row_count(context, day)  # compares with this day's previous run
    return day
