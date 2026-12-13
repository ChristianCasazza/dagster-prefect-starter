"""Serving, partitioned: the followed cities, one partition per continent.

Each partition is materialized and tracked on its own; the IO manager writes
one file per key. A run targets one key (``--partition europe``) or a range.
"""

import dagster as dg
import polars as pl

CONTINENTS = dg.StaticPartitionsDefinition(
    ["africa", "asia", "europe", "north_america", "oceania", "south_america"]
)


@dg.asset(
    group_name="serving",
    kinds={"polars", "parquet"},
    partitions_def=CONTINENTS,
    description="Cities with their country, one partition per continent.",
)
def cities_by_continent(
    context: dg.AssetExecutionContext, countries: pl.DataFrame, cities: pl.DataFrame
) -> pl.DataFrame:
    continent = context.partition_key.replace("_", " ").title()
    return (
        cities.join(countries.select("iso3", "country_name", "continent"), on="iso3")
        .filter(pl.col("continent") == continent)
        .sort("city")
    )
