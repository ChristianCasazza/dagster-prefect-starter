# dagster-builder

A small starter for building data pipelines with plain [Dagster](https://dagster.io),
[Polars](https://pola.rs) and [DuckDB](https://duckdb.org). Fork it, run two
commands, and you have a working asset graph with checks, partitions, a
schedule, a sensor and tests, small enough to read end to end in one sitting.

It uses standard Dagster only: no helper library, no factories, no custom
framework. Every concept is a few lines you can see, copy and change.

## Quick start

Needs [uv](https://docs.astral.sh/uv/) (it installs Python 3.13 if missing)
and `make`. No credentials, no network beyond installing packages.

```bash
make install        # uv sync, a local Dagster instance under data/, .env from the example
make check-defs     # load the definitions
make materialize    # run the daily job, then every partition of cities_by_continent
make query          # SELECT * FROM the capital_cities output, with DuckDB
make dev            # the Dagster UI on http://localhost:3000
make test           # pytest
```

Without `make`: `uv sync`, then `uv run dg check defs`, `uv run dg launch --job daily_refresh`,
`uv run dg dev` and `uv run pytest`. Set `DAGSTER_HOME` to a directory if you
want runs to persist between commands (the Makefile uses `data/dagster_home`).

**On WSL**, a Windows browser may not reach the default address. Run
`make dev DEV_HOST=0.0.0.0` (or set `DEV_HOST=0.0.0.0` in `.env`) and open
`http://localhost:3000`, or the address `hostname -I` prints with `:3000`.
`DEV_PORT` changes the port.

## What's inside

```
pyproject.toml                    dependencies, ruff + pytest config; [tool.dg] names the code location
Makefile                          install, dev, check-defs, materialize, query, test, lint
seeds/                            countries.csv, cities.csv: the offline input data
src/starter/
  definitions.py                  the code location: @dg.definitions + load_from_defs_folder
  resources.py                    LocalStorage, the one ConfigurableResource (seed and Parquet paths)
  io_manager.py                   ParquetIOManager, written out in full
  guards.py                       the write guard: refuse an empty result or a large shrink
  defs/                           everything here is loaded automatically
    resources.py                  registers storage + io_manager for every asset
    landing/seeds.py              @multi_asset(specs=[...]) built from one AssetSpec template
    clean/countries.py            @asset with a column contract + a blocking key check
    clean/cities.py               @asset + a not-null check
    serving/capital_cities.py     a SQL transform run with DuckDB over the Parquet files
    serving/capital_cities.sql    the SQL it runs
    serving/cities_by_continent.py  a partitioned asset (one partition per continent)
    automation.py                 a job selected by tag, its schedule, an automation sensor
tests/test_starter.py             loads the definitions and runs everything into a temp dir
docs/guide/                       the Dagster development guide (open index.html in a browser)
AGENTS.md, .agents/skills/        working rules and a skill for AI assistants
```

The graph, left to right:

```
seeds/*.csv -> countries_landing -> countries -+-> capital_cities        (DuckDB SQL)
            -> cities_landing    -> cities    -+-> cities_by_continent   (partitioned)
```

Outputs are Parquet files under `data/warehouse/` (one file per asset, one
per partition for partitioned assets).

## How it is organised

- **Layers.** `landing` keeps the source as it came (every CSV column as
  text); `clean` types it, checks it and documents it; `serving` derives the
  tables people query. The layer is the folder under `defs/` and the asset's
  `group_name`.
- **One module per dataset.** `clean/countries.py` holds the countries asset,
  its column contract and its checks.
- **Specs carry the docs.** Each asset's `description=` and a
  `dagster/column_schema` built from the same dict that casts the columns, so
  the UI shows the data dictionary.
- **Checks on keys.** `countries_iso3_is_a_key` (unique and not null,
  blocking) and `cities_keys_not_null`.
- **A write guard before the write.** `guard_row_count` fails the step when an
  output is empty or more than half smaller than the last run, so the
  previous file stays in place. Checks run after the write; guards before.
- **Cadence as a tag.** Assets that refresh daily carry `tags={"cadence": "daily"}`;
  one job selects `AssetSelection.tag("cadence", "daily")` and one schedule runs it.
- **Seeds for offline runs.** Every input is a CSV in the repository, so
  tests and first runs need no network.

## Add a dataset

1. **Landing.** Put the file in `seeds/` and add an entry to `SEEDS` in
   `defs/landing/seeds.py`. For data from an API, write a separate `@asset`
   in `defs/landing/<name>.py` that calls the API through a resource (below)
   and returns a Polars DataFrame.
2. **Clean.** Copy `defs/clean/countries.py` to `defs/clean/<name>.py`: a
   `COLUMNS` dict (type and description per column), an `@asset` whose
   parameter is named after the landing asset (Dagster loads it through the IO
   manager), `guard_row_count(context, frame)` before returning, and an
   `@asset_check` on the key.
3. **Serving.** For SQL, copy `defs/serving/capital_cities.py` and its `.sql`;
   list the upstream assets in `deps=` and make a view per input. For Polars,
   take the inputs as parameters, as `cities_by_continent.py` does.
4. **Run it.** `make check-defs`, then
   `uv run dg launch --assets <name>_landing,<name>` and look at the files under
   `data/warehouse/`. Add a test in `tests/`.

## Recipes

**A check.** In the dataset's module:

```python
@dg.asset_check(asset=countries, blocking=True, description="...")
def my_check(countries: pl.DataFrame) -> dg.AssetCheckResult:
    return dg.AssetCheckResult(passed=countries.height > 0, metadata={"rows": countries.height})
```

A parameter named after the asset is loaded through the IO manager.
`blocking=True` skips downstream assets in the same run when the check fails.

**A schedule.** Add `tags={"cadence": "daily"}` to the asset; the
`daily_refresh` job picks it up. For another cadence, add a second
`define_asset_job` + `ScheduleDefinition` pair in `defs/automation.py`
selecting `AssetSelection.tag("cadence", "weekly")`. Schedules ship STOPPED;
start them in the UI. `cities_by_continent` has no cadence tag: a partitioned
asset in this unpartitioned job loads, then fails when the run starts because
the run has no partition key.

**A partition.** Pass `partitions_def=` to the asset
(`dg.StaticPartitionsDefinition([...])`, `dg.DailyPartitionsDefinition(start_date="2024-01-01")`,
`dg.MonthlyPartitionsDefinition(...)`), read `context.partition_key` inside,
and launch one key: `uv run dg launch --assets cities_by_continent --partition europe`.
The IO manager already writes one file per partition.

**A resource (an API client, a database).** Add a `dg.ConfigurableResource`
in `src/starter/resources.py`, register it in `defs/resources.py`, and take it
as a typed parameter: `def my_asset(my_api: MyApi)`. Read secrets with
`dg.EnvVar("MY_API_KEY")` in the registration and put the value in `.env`.

**Reusing specs.** `defs/landing/seeds.py` builds both landing specs from one
template with `replace_attributes` (new key, description),
`merge_attributes` (adds metadata) and `dg.map_asset_specs` (applies a change
to every spec in a list). Keep templates inside a function: any spec at
module scope under `defs/` is registered as an asset.

**Automation instead of a schedule.** `capital_cities` declares
`automation_condition=dg.AutomationCondition.eager()`;
`serving_automation_sensor` (STOPPED) evaluates it, so once started the view
rebuilds whenever `countries` or `cities` update. Do not also put the same
assets on a schedule.

## When you outgrow this

When you find yourself copying the same landing/clean/check module for the
tenth dataset, a factory (a function that builds the specs and assets for one
dataset from a short declaration) removes the repetition. Write one only then,
for the patterns your datasets actually share; the modules here are the
template it would generate. The same goes for a lakehouse catalog (DuckLake,
Iceberg) in place of plain Parquet files, and for concurrency pools
(`pool="my_api"` on an asset, with the limit set on the instance) once
several runs hit one rate-limited API.

## The guide

`docs/guide/index.html` is a longer, chapter-by-chapter guide to the Dagster
concepts used here (AssetSpec, code locations, resources, IO managers,
partitions, checks, jobs, schedules, sensors, pools), with the code taken from
this repository. Open it from disk in a browser.

## Licence

MIT, see `LICENSE`.
