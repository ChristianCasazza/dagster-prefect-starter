"""Clean: one row per followed country, typed, with a key check.

``COLUMNS`` is the contract: each column's type and description. The same
dict casts the data and fills ``dagster/column_schema`` on the spec, so the
UI shows the data dictionary.
"""

import dagster as dg
import polars as pl

from starter.guards import guard_row_count

COLUMNS = {
    "iso3": (pl.Utf8, "ISO 3166-1 alpha-3 country code."),
    "country_name": (pl.Utf8, "Common English country name."),
    "continent": (pl.Utf8, "Continent the country belongs to."),
    "capital": (pl.Utf8, "Capital city."),
}


@dg.asset(
    group_name="clean",
    kinds={"polars", "parquet"},
    tags={"cadence": "daily"},
    description="One row per country the project follows.",
    metadata={
        "dagster/column_schema": dg.TableSchema(
            columns=[dg.TableColumn(n, str(t), description=d) for n, (t, d) in COLUMNS.items()]
        )
    },
)
def countries(context: dg.AssetExecutionContext, countries_landing: pl.DataFrame) -> pl.DataFrame:
    frame = countries_landing.select(
        pl.col(name).str.strip_chars().cast(dtype) for name, (dtype, _) in COLUMNS.items()
    ).with_columns(pl.col("iso3").str.to_uppercase())
    guard_row_count(context, frame)
    return frame


@dg.asset_check(asset=countries, blocking=True, description="iso3 is unique and never null.")
def countries_iso3_is_a_key(countries: pl.DataFrame) -> dg.AssetCheckResult:
    nulls = countries["iso3"].null_count()
    duplicates = countries.height - countries["iso3"].n_unique()
    return dg.AssetCheckResult(
        passed=nulls == 0 and duplicates == 0,
        metadata={"nulls": nulls, "duplicates": duplicates},
    )
