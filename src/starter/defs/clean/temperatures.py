"""Clean, partitioned by day: daily temperatures, typed, with a key check.

Same ``DAYS`` as the landing asset, so partition 2026-12-03 here reads
partition 2026-12-03 there (Dagster's default mapping between two assets
with the same partitions definition).
"""

import dagster as dg
import polars as pl

from starter.defs.landing.temperatures import DAYS
from starter.guards import guard_row_count

COLUMNS = {
    "date": (pl.Date, "Day of the reading; the partition key."),
    "city": (pl.Utf8, "City name, as in the cities table."),
    "min_c": (pl.Float64, "Lowest temperature of the day, degrees Celsius."),
    "max_c": (pl.Float64, "Highest temperature of the day, degrees Celsius."),
}


@dg.asset(
    group_name="clean",
    kinds={"polars", "parquet"},
    partitions_def=DAYS,
    description="Daily minimum and maximum temperature per city, one partition per day.",
    metadata={
        "dagster/column_schema": dg.TableSchema(
            columns=[dg.TableColumn(n, str(t), description=d) for n, (t, d) in COLUMNS.items()]
        )
    },
)
def temperatures(
    context: dg.AssetExecutionContext, temperatures_landing: pl.DataFrame
) -> pl.DataFrame:
    frame = temperatures_landing.select(
        pl.col("date").str.to_date(),  # Polars 2 parses dates with str.to_date, not cast
        pl.col("city"),
        pl.col("min_c", "max_c").cast(pl.Float64),
    )
    guard_row_count(context, frame)
    return frame


# partitions_def=DAYS: the check reads the run's day. Without it, a check on
# a partitioned asset loads every partition, including days not built yet.
@dg.asset_check(
    asset=temperatures,
    partitions_def=DAYS,
    blocking=True,
    description="(date, city) is a unique key.",
)
def temperatures_date_city_is_a_key(temperatures: pl.DataFrame) -> dg.AssetCheckResult:
    keys = temperatures.select("date", "city")
    nulls = keys.null_count().sum_horizontal().item()
    duplicates = keys.height - keys.n_unique()
    return dg.AssetCheckResult(
        passed=nulls == 0 and duplicates == 0,
        metadata={"nulls": nulls, "duplicates": duplicates},
    )
