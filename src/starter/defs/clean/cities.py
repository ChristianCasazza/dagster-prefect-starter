"""Clean: capitals and a few large cities, typed, with a not-null check.

One city (Lagos) has no coordinates on purpose: the cast keeps it with NULL
latitude and longitude, and ``has_location`` says so.
"""

import dagster as dg
import polars as pl

from starter.guards import guard_row_count

COLUMNS = {
    "city": (pl.Utf8, "City name."),
    "iso3": (pl.Utf8, "ISO 3166-1 alpha-3 code of the city's country."),
    "is_capital": (pl.Boolean, "True for the national capital."),
    "latitude": (pl.Float64, "Latitude in decimal degrees; NULL when unknown."),
    "longitude": (pl.Float64, "Longitude in decimal degrees; NULL when unknown."),
    "has_location": (pl.Boolean, "True when both coordinates are present."),
}


@dg.asset(
    group_name="clean",
    kinds={"polars", "parquet"},
    tags={"cadence": "daily"},
    description="One row per city the project follows.",
    metadata={
        "dagster/column_schema": dg.TableSchema(
            columns=[dg.TableColumn(n, str(t), description=d) for n, (t, d) in COLUMNS.items()]
        )
    },
)
def cities(context: dg.AssetExecutionContext, cities_landing: pl.DataFrame) -> pl.DataFrame:
    frame = cities_landing.with_columns(
        pl.col("is_capital") == "true",
        pl.col("latitude", "longitude").cast(pl.Float64, strict=False),
    ).with_columns(
        has_location=pl.col("latitude").is_not_null() & pl.col("longitude").is_not_null()
    )
    guard_row_count(context, frame)
    return frame.select(list(COLUMNS))


@dg.asset_check(asset=cities, description="The key columns city and iso3 are never null.")
def cities_keys_not_null(cities: pl.DataFrame) -> dg.AssetCheckResult:
    nulls = {c: cities[c].null_count() for c in ("city", "iso3")}
    return dg.AssetCheckResult(passed=not any(nulls.values()), metadata=nulls)
