# The starter: the Dagster project

Everything Dagster loads lives here. Paths below are relative to the
repository root; `defs/` stands for `src/starter/defs/`. The concepts are
explained at length, with excerpts, in `docs/guide/index.html` (open it from
disk in a browser).

## Where everything is

```
pyproject.toml                    dependencies (+ deploy and optional prefect groups), ruff + pytest config; [tool.dg]
Makefile                          install, dev, check-defs, data, materialize, backfill, query, test, lint, deploy-*, lab, prefect-*
prefect.yaml                      the work-pool deployment of the Prefect briefing flow (optional)
seeds/                            countries.csv, cities.csv, temperatures.csv: the offline input data
src/starter/
  definitions.py                  the code location: @dg.definitions + load_from_defs_folder
  resources.py                    LocalStorage, the one ConfigurableResource (seed and Parquet paths)
  shared.py                       paths, the handoff event name and the published record, shared with Prefect (no orchestrator imports)
  io_manager.py                   ParquetIOManager, written out in full
  guards.py                       the write guard: refuse an empty result or a large shrink
  defs/                           everything here is loaded automatically
    resources.py                  registers storage + io_manager for every asset
    landing/seeds.py              @multi_asset(specs=[...]) built from one AssetSpec template
    landing/temperatures.py       a daily-partitioned @asset: one day of the seed per run; a retry policy and run config
    clean/countries.py            @asset with a column contract + a blocking key check
    clean/cities.py               @asset + a not-null check
    clean/temperatures.py         daily-partitioned @asset + a partitioned key check
    serving/capital_cities.py     a SQL transform run with DuckDB over the Parquet files
    serving/capital_cities.sql    the SQL it runs
    serving/cities_by_continent.py  a partitioned asset (one partition per continent)
    serving/temperatures_published.py  the record that a day passed its check (what Prefect reads)
    automation.py                 a job by tag + schedule, a partitioned job + schedule, an automation sensor, a run-failure sensor
    handoff.py                    the sensor that hands each published day to Prefect (STOPPED)
src/starter_prefect/              optional Prefect flows downstream of the data (README.md there)
tests/test_starter.py             loads the definitions and runs everything into a temp dir
tests/test_conventions.py         project rules: layer groups, descriptions, key checks, io_manager
tests/test_published.py           a day is published only after its check passed; changed files are refused
tests/test_handoff.py             the handoff sensor against a fake Prefect API (no Prefect needed)
tests/test_prefect_briefing.py    the Prefect flow on Prefect's test harness (skipped without Prefect)
tests/test_deploy_check.py        deploy/check.py on canned GraphQL answers
tests/test_deploy_check_prefect.py deploy/check_prefect.py on canned REST answers
tests/test_practice_lab.py        every lab scenario still applies to the current tree
tests/test_guide_excerpts.py      every code excerpt in the guide still matches its source file
deploy/                           a real deployment (deploy/README.md)
deploy/systemd/, deploy/kubernetes/  the same as systemd services; values for the official Helm chart
practice/                         the break-it lab: lab.py, scenarios.py, README.md
docs/guide/                       the Dagster development guide (open index.html in a browser)
AGENTS.md, .agents/skills/        working rules and a skill for AI assistants
.github/workflows/ci.yml          lint, load and test on pull requests (and by hand)
```

Outputs are Parquet files under `data/warehouse/` (one file per asset, one
per partition for partitioned assets, such as `temperatures/2026-12-03.parquet`),
and one small JSON record per published day under `data/published/temperatures/`.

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
  blocking), `cities_keys_not_null` and `temperatures_date_city_is_a_key`.
- **A write guard before the write.** `guard_row_count` fails the step when an
  output is empty or more than half smaller than the last run, so the
  previous file stays in place. Landing and clean assets call it. Checks run
  after the write; guards before. The last row count comes from the Dagster
  instance (for a partition, from that partition's last run). With no history
  it only refuses an empty result: on a first run it logs that at INFO (`no
  earlier row count yet (first run), shrink check skipped`); on a temporary
  instance (no `DAGSTER_HOME`) it logs a WARNING (`shrink check skipped: this
  Dagster instance is temporary`).
- **Cadence as a tag.** Unpartitioned assets that refresh daily carry
  `tags={"cadence": "daily"}`; one job selects `AssetSelection.tag("cadence", "daily")`
  and one schedule runs it. The daily-partitioned assets have their own job.
- **Conventions as tests.** `tests/test_conventions.py` fails when an asset is
  outside the `landing`/`clean`/`serving` groups (a misspelled key in `deps=`
  silently creates an external asset in group `default`), has no description,
  is a clean table without a check whose name contains `key`, or when the
  default `io_manager` is not the Parquet one (without it Dagster pickles
  outputs into the instance's storage). `dg check defs` passes in all of
  these cases.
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
   `@asset_check` on the key with `key` in its name. Data that arrives a day
   at a time: copy the two `temperatures.py` modules instead.
3. **Serving.** For SQL, copy `defs/serving/capital_cities.py` and its `.sql`;
   list the upstream assets in `deps=` and make a view per input. For Polars,
   take the inputs as parameters, as `cities_by_continent.py` does.
4. **Run it.** `make check-defs`, then
   `uv run dg launch --assets <name>_landing,<name>` and look at the files under
   `data/warehouse/`. Add a test in `tests/`; `make test` also runs the
   convention tests over the new assets.

## Recipes

**A check.** In the dataset's module:

```python
@dg.asset_check(asset=countries, blocking=True, description="...")
def my_check(countries: pl.DataFrame) -> dg.AssetCheckResult:
    return dg.AssetCheckResult(passed=countries.height > 0, metadata={"rows": countries.height})
```

A parameter named after the asset is loaded through the IO manager.
`blocking=True` skips downstream assets in the same run when the check fails,
and the run fails. A check runs after its asset, so the checked asset's file
has already been replaced: with a duplicate `iso3` in the seed,
`countries.parquet` is written with the duplicate and `capital_cities` keeps
its previous file. To stop a bad result from being written at all, raise in
the asset before it returns, as `guard_row_count` does. A failed non-blocking
check is recorded, and the run (and `dg launch`) still succeeds. When
something outside Dagster reads the data, publish it after the check, as
`defs/serving/temperatures_published.py` does (`src/starter_prefect/README.md`).

**A schedule.** Add `tags={"cadence": "daily"}` to the asset; the
`daily_refresh` job picks it up. For another cadence, add a second
`define_asset_job` + `ScheduleDefinition` pair in `defs/automation.py`
selecting `AssetSelection.tag("cadence", "weekly")`. Schedules ship STOPPED;
start them in the UI. `cities_by_continent` and the temperatures assets have
no cadence tag: a partitioned asset in this unpartitioned job loads, then
fails when the run starts because the run has no partition key. (Two
different partitions definitions in one job are refused at load.)

**A partition.** Pass `partitions_def=` to the asset
(`dg.StaticPartitionsDefinition([...])`, `dg.DailyPartitionsDefinition(start_date="2024-01-01")`,
`dg.MonthlyPartitionsDefinition(...)`), read `context.partition_key` inside,
and launch one key: `uv run dg launch --assets cities_by_continent --partition europe`.
The IO manager already writes one file per partition.

**Time partitions, a partitioned schedule and a backfill.**
`defs/landing/temperatures.py` defines
`DAYS = dg.DailyPartitionsDefinition(start_date="2026-12-01", end_date="2026-12-08")`
(the seed's seven days; `end_date` is exclusive, drop it for a live source).
`temperatures_landing` keeps the seed rows of `context.partition_key`;
`temperatures` uses the same `DAYS`, so each day reads the same day upstream.
Its key check also takes `partitions_def=DAYS`; without it, a check on a
partitioned asset loads every partition. In `defs/automation.py`,
`temperatures_daily` is a job over the three daily assets (landing, clean,
`temperatures_published`) and
`dg.build_schedule_from_partitioned_job(temperatures_job, hour_of_day=7, ...)`
requests the latest complete day (yesterday) at 07:00 UTC, with the day as
`run_key`, so each day runs once (STOPPED). To fill in past days:

```bash
make backfill                                   # one run per day, every day of DAYS
make backfill DAYS="2026-12-03 2026-12-04"      # some days
uv run dg launch --job temperatures_daily --partition 2026-12-03   # one day
```

In the UI (`make dev`), the asset page's Materialize button can pick a date
range; that launches a Dagster backfill, one run per day, run by the daemon
`dg dev` starts. `dg launch --partition-range a...b` does not work here: it
requires every selected asset to have `backfill_policy=dg.BackfillPolicy.single_run()`
(one run for the whole range), and then the asset, the IO manager and the
guard would have to handle several days at once.

**A retry.** `temperatures_landing` has
`retry_policy=dg.RetryPolicy(max_retries=2, delay=2)`: when reading the file
raises, Dagster runs that one step again in the same run (the run's events
show `STEP_UP_FOR_RETRY` ... `Started re-execution (attempt # 2)`). That is a
*step* retry. A *run* retry (`run_retries` in `dagster.yaml`; the
`dagster/max_retries` tag changes the count per job or run) makes the daemon
launch a new run after a whole run failed; it is not set up here. The write
guard raises `dg.Failure(..., allow_retries=False)`: a refusal will not pass
on a second try.

**Run config (a setting chosen per run).** `temperatures_landing` takes
`config: LandingConfig`, a `dg.Config` with one field, `seed_file` (default
`temperatures.csv`). To land a day from a corrected file the source re-sent,
for one run only:

```bash
uv run dg launch --job temperatures_daily --partition 2026-12-03 \
  --config-json '{"ops": {"temperatures_landing": {"config": {"seed_file": "temperatures_resent.csv"}}}}'
```

In the UI: the job `temperatures_daily`, tab Launchpad, pick the partition and
type the same under `ops:` (YAML). A misspelled field is refused before the
run starts (`Received unexpected config entry "seed_fle" at path
root:ops:temperatures_landing:config`), but config under the **wrong asset
name** (`"temperatures"`, which takes no config) was accepted and ignored: the
run succeeded with the default file. Check the asset name first when "my
config did nothing".

**An alert when a run fails.** `failed_runs_to_file` in `defs/automation.py`
is a `@dg.run_failure_sensor` (STOPPED): once started, it appends one line
per failed run to `data/alerts/failed_runs.log`. That function is where a
Slack message or an email would go (Dagster also ships
`make_email_on_run_failure_sensor`). It sees runs launched through the
webserver or daemon (the UI, schedules, sensors, the container stack); a run
of `dg launch` or `make backfill` has no code location attached and was
skipped when tried.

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
rebuilds whenever `countries` or `cities` update. It is also in the scheduled
`daily_refresh` job, and that does not make it run twice: `eager()` ignores
an input update made by a run that also rebuilt the asset itself. It does
rebuild after a run that updates an input without it (for example
`uv run dg launch --assets countries_landing,countries`).

## When you outgrow this

When you find yourself copying the same landing/clean/check module for the
tenth dataset, a factory (a function that builds the specs and assets for one
dataset from a short declaration) removes the repetition. Write one only then,
for the patterns your datasets actually share; the modules here are the
template it would generate. The same goes for a lakehouse catalog (DuckLake,
Iceberg) in place of plain Parquet files, and for concurrency pools
(`pool="my_api"` on an asset, with the limit set on the instance) once
several runs hit one rate-limited API.
