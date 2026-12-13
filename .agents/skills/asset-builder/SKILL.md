---
name: asset-builder
description: >
  Add or change Dagster assets in this repository with plain Dagster 1.13:
  a new input (seed file or API), a clean dataset with a column contract,
  checks and a write guard, a SQL or Polars serving table, a partitioned
  asset, a schedule or sensor, or a resource. Use for requests like "add a
  dataset", "ingest this CSV/API", "add a check", "partition this asset",
  "schedule this", "add a SQL table".
---

# Asset builder

Work in `src/starter/defs/`. Every module there is loaded automatically
(`load_from_defs_folder`), so a new file needs no registration. Copy the
closest existing module and change it; keep each module readable on one
screen.

## 0. Decide the shape

| The data is... | Write |
|---|---|
| a small file you can commit | a `seeds/` CSV + an entry in `SEEDS` in `defs/landing/seeds.py` |
| an API or remote file | a resource (step 5) + `defs/landing/<name>.py` with one `@asset` returning a Polars DataFrame |
| a typed, checked version of a landing table | `defs/clean/<name>.py` (step 2) |
| a join or aggregate people query | `defs/serving/<name>.py` (+ `.sql` for DuckDB) (step 3) |
| produced in slices (per day, region, year) | add `partitions_def=` (step 4) |

## 1. Landing

Seed: add `"<name>_landing": ("<file>.csv", "<description>")` to `SEEDS`.
The multi-asset reads it with every column as text.

API: one asset per source, in group `landing`, returning the response as a
DataFrame, no typing yet:

```python
@dg.asset(
    group_name="landing", kinds={"api", "polars"}, tags={"cadence": "daily"}, description="..."
)
def stations_landing(weather_api: WeatherApi) -> pl.DataFrame:
    return pl.DataFrame(weather_api.stations())
```

## 2. Clean (one module per dataset)

Copy `defs/clean/countries.py`. Keep its four parts:

1. `COLUMNS = {"col": (pl.Type, "description"), ...}`: the contract.
2. `@dg.asset(group_name="clean", kinds=..., tags={"cadence": "daily"}, description=...,
   metadata={"dagster/column_schema": dg.TableSchema(columns=[...])})`.
3. The function takes the landing table as a parameter named exactly like the
   landing asset, casts with `COLUMNS`, calls `guard_row_count(context, frame)`
   and returns the DataFrame.
4. An `@dg.asset_check(asset=<asset>, blocking=True)` that the key is unique
   and not null, taking the asset as a parameter.

## 3. Serving

- SQL: copy `defs/serving/capital_cities.py` and its `.sql`. Inputs go in
  `deps=[...]`; inside, `CREATE VIEW <name> AS SELECT * FROM read_parquet('<storage.table_path(name)>')`
  for each, then run the SQL and return `.pl()`.
- Polars: take the clean tables as parameters and return a DataFrame.
- Optional: `automation_condition=dg.AutomationCondition.eager()`; the
  `serving_automation_sensor` (group `serving`) evaluates it.

## 4. Partitions

`partitions_def=dg.StaticPartitionsDefinition([...])` or
`dg.DailyPartitionsDefinition(start_date="YYYY-MM-DD")`; read
`context.partition_key`. The IO manager writes one file per key. Do not tag
a partitioned asset with the unpartitioned daily cadence: a job holds one
partitions definition. Give it its own job and `@dg.schedule` returning
`dg.RunRequest(partition_key=...)` if it needs one.

## 5. Resources

Add a `dg.ConfigurableResource` subclass to `src/starter/resources.py`,
register it in `defs/resources.py` (secrets via `dg.EnvVar("NAME")`, value
in `.env`), and take it as a typed parameter. In tests, build a
`dg.Definitions` with the same assets and a fake resource (see
`test_write_guard_refuses_a_large_shrink`).

## 6. Specs you reuse

Build them in a function (never a template at module scope):
`template.replace_attributes(key=..., description=...)`,
`spec.merge_attributes(metadata=..., tags=...)`,
`dg.map_asset_specs(fn, specs)`. A spec-based `@multi_asset` that returns
values needs `.with_io_manager_key("io_manager")` on its specs.

## 7. Verify (all of it, every time)

```bash
uv run python -c "import dagster as dg, inspect; print(inspect.signature(dg.<Api>))"   # any API you are unsure of
make check-defs
uv run dg launch --assets <new keys>          # or --partition <key>
make test                                     # add a test that asserts on the new output
make lint
```

Report the launch result and the check outcomes, not just "tests pass".
