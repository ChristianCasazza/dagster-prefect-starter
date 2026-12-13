"""Serving: a SQL transform run with DuckDB over the clean Parquet files.

The asset depends on ``countries`` and ``cities`` with ``deps`` (order and
lineage, nothing loaded), opens an in-memory DuckDB, makes each input a view
over its Parquet file and runs ``capital_cities.sql``. The result goes back
through the IO manager like any other output.

``automation_condition=eager()`` asks for a run whenever an input updates;
the sensor in ``defs/automation.py`` is what evaluates it.
"""

from pathlib import Path

import dagster as dg
import duckdb
import polars as pl

from starter.resources import LocalStorage

SQL = Path(__file__).with_suffix(".sql")


@dg.asset(
    group_name="serving",
    kinds={"duckdb", "sql", "parquet"},
    tags={"cadence": "daily"},
    deps=["countries", "cities"],
    automation_condition=dg.AutomationCondition.eager(),
    description="One row per followed country with its capital's coordinates.",
    metadata={"sql": dg.MetadataValue.md(f"```sql\n{SQL.read_text()}\n```")},
)
def capital_cities(storage: LocalStorage) -> pl.DataFrame:
    with duckdb.connect() as con:
        for name in ("countries", "cities"):
            path = storage.table_path(name)
            con.execute(f"CREATE VIEW {name} AS SELECT * FROM read_parquet('{path}')")
        return con.sql(SQL.read_text()).pl()
