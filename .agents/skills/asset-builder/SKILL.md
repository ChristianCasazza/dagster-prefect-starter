---
name: asset-builder
description: >
  Add or change Dagster assets in this repository with plain Dagster 1.13:
  a new input (seed file or API), a clean dataset with a column contract,
  checks and a write guard, a SQL or Polars serving table, a partitioned
  asset (static or daily), a schedule, a backfill, a sensor, or a resource.
  Use for requests like "add a dataset", "ingest this CSV/API", "add a check",
  "partition this asset by day", "backfill", "schedule this", "add a SQL table".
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
| published a day at a time | copy `defs/landing/temperatures.py` + `defs/clean/temperatures.py` (step 4) |

## 1. Landing

Seed: add `"<name>_landing": ("<file>.csv", "<description>")` to `SEEDS`.
The multi-asset reads it with every column as text and passes each table
through `guard_row_count(context, frame, key=key)` (a multi-asset has several
keys, so the guard is told which).

API: one asset per source, in group `landing`, returning the response as a
DataFrame, no typing yet:

```python
@dg.asset(
    group_name="landing", kinds={"api", "polars"}, tags={"cadence": "daily"}, description="..."
)
def stations_landing(context: dg.AssetExecutionContext, weather_api: WeatherApi) -> pl.DataFrame:
    frame = pl.DataFrame(weather_api.stations())
    guard_row_count(context, frame)
    return frame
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
   and not null, taking the asset as a parameter, with `key` in its name
   (`tests/test_conventions.py` requires one per clean table). It runs after
   the write: a failure skips downstream assets and fails the run, but this
   asset's file is already replaced. What must never be written belongs in
   a guard before the return.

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
`context.partition_key`. The IO manager writes one file per key, and
`guard_row_count` compares a partition with that partition's last run.

By day (the temperatures example):

- One `DAYS = dg.DailyPartitionsDefinition(...)` in the landing module; the
  clean module imports the constant, so day N reads day N upstream.
- A check on a partitioned asset takes `partitions_def=DAYS` too; without it
  the check loads every partition, including ones never built.
- Do not tag partitioned assets `cadence=daily`: a job holds one partitions
  definition. Add a job selecting the keys
  (`dg.define_asset_job("<name>_daily", selection=dg.AssetSelection.assets(...))`)
  and `dg.build_schedule_from_partitioned_job(job, name=..., hour_of_day=...,
  default_status=dg.DefaultScheduleStatus.STOPPED)`, which requests the latest
  complete day with the day as `run_key`.
- Backfill: one run per day, `uv run dg launch --job <job> --partition <day>`
  in a loop (`make backfill` does this for `temperatures_daily`), or a range
  from the UI. `dg launch --partition-range` needs
  `BackfillPolicy.single_run()` on every selected asset; do not add that
  without making the asset, IO manager and guard handle several days.
- Read outside Dagster (a Prefect flow, a script)? Publish the day after its
  check, in the same job, as `defs/serving/temperatures_published.py` does,
  and have the consumer read only through `starter.shared.read_published`.
  A blocking check does not protect the checked file itself.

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
uv run dg launch --assets <new keys>          # or --partition <key>; from the repo root
make test                                     # add a test that asserts on the new output
make lint
```

`make check-defs` passes even with a misspelled key in `deps=` or no
`io_manager`; `make test` (`tests/test_conventions.py`) is what catches them.
If a launch logs the WARNING `shrink check skipped: this Dagster instance is
temporary`, `DAGSTER_HOME` is not set and the guard has no history (run from
the repository root after `make install`). The INFO line `no earlier row
count yet (first run)` on a first run is expected.

Report the launch result and the check outcomes, not just "tests pass".
