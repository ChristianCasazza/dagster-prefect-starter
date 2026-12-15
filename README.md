# dagster-builder

A small starter for building data pipelines with plain [Dagster](https://dagster.io),
[Polars](https://pola.rs) and [DuckDB](https://duckdb.org). Fork it, run two
commands, and you have a working asset graph with checks, static and daily
partitions, a backfill, schedules, a sensor and tests, small enough to read
end to end in one sitting.

It uses standard Dagster only: no helper library, no factories, no custom
framework. Every concept is a few lines you can see, copy and change.

## Quick start

Needs [uv](https://docs.astral.sh/uv/) (it installs Python 3.13 if missing)
and `make`. No credentials, no network beyond installing packages.

```bash
make install        # uv sync, a local Dagster instance under data/, .env from the example
make check-defs     # load the definitions: "All definitions loaded successfully."
make data           # build every table, then print what each run wrote
make runs           # the most recent runs and their status
make query          # SELECT * FROM the capital_cities output, with DuckDB
make dev            # the Dagster UI on http://localhost:3000 (Ctrl-C to stop)
make test           # pytest
```

`make data` takes a little over two minutes (139 s when measured): it
launches 14 runs one after another (the daily job, six continents, seven
days), and each `dg launch` starts Dagster afresh, about 10 s each. It is
`make materialize` followed by `make backfill`; run either alone to rebuild
part of it.

Then, when you want to see a real deployment or practise debugging one:

```bash
make deploy-up      # the same project as four containers: Postgres, code server, webserver, daemon
make deploy-check   # verify it: locations, daemons, runs, schedule and sensor ticks
make deploy-clean   # remove the containers and their volumes
make lab ARGS=list  # twenty-one broken copies of this project to diagnose (practice/)
```

And, optionally, Prefect downstream of the data (below):
`make prefect-server`, `make prefect-serve`, `make dev-handoff`, `make handoff-on`.

Without `make`: `uv sync`, then `uv run dg check defs`, `uv run dg launch --job daily_refresh`,
`uv run dg dev` and `uv run pytest`.

**Where run history lives.** Dagster keeps runs and materializations in the
instance at `DAGSTER_HOME` (an absolute path). `make install` writes
`DAGSTER_HOME=<repo>/data/dagster_home` into `.env`, and Dagster's CLI reads
`.env` from the current directory, so `uv run dg ...` from the repository root
and the Makefile share one instance. Without it, each command gets a temporary
instance that is deleted when it exits; the write guard (below) then has no
history to compare with and logs a warning saying so.

`make dev` listens on `127.0.0.1`, except **under WSL**, where it listens on
every interface (`0.0.0.0`) so a Windows browser can open
`http://localhost:3000`. Set `DEV_HOST` to choose yourself and `DEV_PORT` to
change the port.

## What's inside

```
pyproject.toml                    dependencies (+ deploy and optional prefect groups), ruff + pytest config; [tool.dg]
Makefile                          install, dev, check-defs, materialize, backfill, query, test, lint, deploy-*, lab, prefect-*
prefect.yaml                      the work-pool deployment of the Prefect briefing flow (optional)
seeds/                            countries.csv, cities.csv, temperatures.csv: the offline input data
src/starter/
  definitions.py                  the code location: @dg.definitions + load_from_defs_folder
  resources.py                    LocalStorage, the one ConfigurableResource (seed and Parquet paths)
  shared.py                       paths and the handoff event name, shared with Prefect (no orchestrator imports)
  io_manager.py                   ParquetIOManager, written out in full
  guards.py                       the write guard: refuse an empty result or a large shrink
  defs/                           everything here is loaded automatically
    resources.py                  registers storage + io_manager for every asset
    landing/seeds.py              @multi_asset(specs=[...]) built from one AssetSpec template
    landing/temperatures.py       a daily-partitioned @asset: one day of the seed per run
    clean/countries.py            @asset with a column contract + a blocking key check
    clean/cities.py               @asset + a not-null check
    clean/temperatures.py         daily-partitioned @asset + a partitioned key check
    serving/capital_cities.py     a SQL transform run with DuckDB over the Parquet files
    serving/capital_cities.sql    the SQL it runs
    serving/cities_by_continent.py  a partitioned asset (one partition per continent)
    serving/temperatures_published.py  the record that a day passed its check (what Prefect reads)
    automation.py                 a job by tag + schedule, a partitioned job + schedule, a sensor
    handoff.py                    the sensor that hands each published day to Prefect (STOPPED)
src/starter_prefect/              optional Prefect flows downstream of the data (briefing.py, serve.py)
tests/test_starter.py             loads the definitions and runs everything into a temp dir
tests/test_conventions.py         project rules: layer groups, descriptions, key checks, io_manager
tests/test_deploy_check.py        deploy/check.py on canned GraphQL answers
tests/test_handoff.py             the handoff sensor against a fake Prefect API (no Prefect needed)
tests/test_published.py           a day is published only after its check passed; changed files are refused
tests/test_prefect_briefing.py    the Prefect flow on Prefect's test harness (skipped without Prefect)
tests/test_deploy_check_prefect.py deploy/check_prefect.py on canned REST answers
tests/test_practice_lab.py        every lab scenario still applies to the current tree
deploy/                           a real deployment: Dockerfile, compose.yaml, dagster.yaml, workspace.yaml,
                                  check.py, break-it exercises (deploy/README.md); compose.prefect.yaml,
                                  check_prefect.py and sensor.py for the optional Prefect side
deploy/systemd/                   the same as three systemd services on one box
deploy/kubernetes/                values for the official Dagster Helm chart
practice/                         the break-it lab: lab.py, scenarios.py, README.md
docs/guide/                       the Dagster development guide (open index.html in a browser)
AGENTS.md, .agents/skills/        working rules and a skill for AI assistants
```

The graph, left to right:

```
seeds/*.csv -> countries_landing -> countries -+-> capital_cities        (DuckDB SQL)
            -> cities_landing    -> cities    -+-> cities_by_continent   (one partition per continent)
            -> temperatures_landing -> temperatures -> temperatures_published  (one partition per day)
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
check is recorded, and the run (and `dg launch`) still succeeds.

**A schedule.** Add `tags={"cadence": "daily"}` to the asset; the
`daily_refresh` job picks it up. For another cadence, add a second
`define_asset_job` + `ScheduleDefinition` pair in `defs/automation.py`
selecting `AssetSelection.tag("cadence", "weekly")`. Schedules ship STOPPED;
start them in the UI. `cities_by_continent` and the temperatures assets have
no cadence tag: a partitioned asset in this unpartitioned job loads, then
fails when the run starts because the run has no partition key.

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
`temperatures_daily` is a job over both assets and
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

## Deploying it

`make dev` runs everything in one process tree. A deployment splits Dagster
into a database, a code server, a webserver and a daemon. `deploy/` runs
that layout with Docker Compose or podman-compose (`make deploy-up`, UI on
`http://127.0.0.1:43117`), explains how a run moves through the
containers, and lists six failures to cause and diagnose. `deploy/check.py`
(`make deploy-check`) verifies any deployment, `make dev` included
(`CHECK_URL=http://127.0.0.1:3000`): code locations, daemon heartbeats,
failed runs and failed schedule or sensor ticks. `deploy/systemd/` and
`deploy/kubernetes/` describe the same project as systemd services and on
the official Helm chart. The image installs the `deploy` dependency group
(`dagster-postgres`, `dagster-webserver`, `dagster-k8s`) from `uv.lock`.

| Target | What it does |
|---|---|
| `make deploy-up` | build the image and (re)create the four containers |
| `make deploy-ps` / `make deploy-logs SERVICE=daemon` | status, logs |
| `make deploy-run-daily` / `make deploy-run-day DAY=2026-12-03` | submit runs to the stack |
| `make deploy-check` | verify a deployment (`CHECK_URL`, `CHECK_HOURS`) |
| `make deploy-psql` | psql in the Postgres container |
| `make deploy-down` / `make deploy-clean` | remove the containers / and their volumes |
| `make lab ARGS="start 3"` | the break-it lab (`practice/README.md`) |

## Dagster and Prefect together (optional)

The two have different jobs here. **Dagster owns the data**: it builds and
guards the curated tables, exactly as above. **Prefect owns the actions**
downstream of that data: things that happen in the world because a table
is ready. Rule of thumb: if the output is a dataset others will query, it is
a Dagster asset; if the output is an action in the world (a message, a
report sent, a ticket, a call to someone else's API), it is a Prefect flow.
Prefect only reads Dagster's Parquet files and writes to its own folder
(`ACTIONS_ROOT`, default `data/actions/`), never into `data/warehouse/`.

**The guarantee.** Prefect reads only days Dagster has published; a day is
published only after its check passed in the same run; this holds however
the flow is started (by the event, by hand, or by a Prefect schedule).

```
 Dagster (owns the data)                                Prefect (owns the actions)
 temperatures_landing -> temperatures [day]             deployment daily-temperature-briefing
        key check (blocking)                              trigger: event dagster.temperatures.day_ready
        -> temperatures_published [day]                            |  day = {{ event.payload.day }}
           data/published/temperatures/<day>.json                  v
 sensor temperatures_to_prefect --- POST /api/events ---> flow run temperature_briefing(day)
 (STOPPED by default; watches                load_day: read_published -> refuses a day with no
  temperatures_published)                      record, or whose file changed since it was published
                                             one task per city -> flag frost/heat
                                             flagged? pause for a person's approval
                                             write data/actions/briefings/<day>.md (+ artifact)
                                             deliver (retries) -> data/actions/outbox/<day>.md
```

- **The flow**: `src/starter_prefect/briefing.py`, written the way a Prefect
  user would, with comments for a Dagster user. Unusual reading = a minimum
  below 0 C (frost) or a maximum above 30 C (heat); with the seed data,
  2026-12-03 and 2026-12-04 flag nothing and the other days flag Berlin.
- **The publish step**: `src/starter/defs/serving/temperatures_published.py`,
  the last asset of the `temperatures_daily` job. It runs after
  `temperatures` and its blocking key check, in the same run, and writes
  `data/published/temperatures/<day>.json`: a SHA-256 fingerprint of the
  checked Parquet file, the row count and the Dagster run id. On a day whose
  check fails it never runs. Launched on its own it refuses, because no check
  ran in that run. The flow reads a day only through
  `starter.shared.read_published`, which raises `NotPublished` for a day
  with no record, and for a file that changed after it was published (a
  later run rewrote it and its check failed).
- **The handoff**: `src/starter/defs/handoff.py`, a plain `@dg.sensor`
  (shipped STOPPED). It watches `temperatures_published` and makes no
  quality decision of its own: for each newly published day it POSTs one
  custom event to the Prefect REST API with the standard library (at most 10
  days per tick, 5 s per call). The Dagster side never imports Prefect, and
  without `PREFECT_API_URL` it skips with "Prefect not configured". Its ticks
  read "Skipped" because it starts no Dagster run; the skip message says what
  was handed off. A day published again is handed off again; starting the
  sensor does not replay history. `HANDOFF_DEPLOYMENT=<flow>/<deployment>`
  switches it to creating a run of that deployment directly (simpler; Dagster
  then knows who listens). The `docs/guide` chapter explains the choices.
- **Install**: `uv sync --group prefect` (Prefect 3.9.8, in the same
  environment as Dagster 1.13.31; the `prefect-*` targets do it). Without the
  group, everything else works and the Prefect tests are skipped.

| Target | What it does |
|---|---|
| `make prefect-server` | Prefect API and UI on `http://localhost:47231` (listens where `make dev` does); its database and home in `data/prefect_home` |
| `make prefect-serve` | the simple way: one process registers the deployment with its trigger and runs the flow |
| `make prefect-deploy` / `make prefect-worker` | the second way: process work pool `briefings`, `prefect.yaml`, a worker |
| `make dev-handoff`, then `make handoff-on` | `make dev` with the sensor pointed at Prefect, then switch the sensor on |
| `make prefect-run DAY=...` / `prefect-runs` / `prefect-approve RUN=<id>` | a run by hand, recent runs, answer a paused run |
| `make prefect-check` | the Prefect side of the handoff (`deploy/check_prefect.py`) |
| `make prefect-forget DEPLOYMENT=served` | delete a deployment and its trigger (deleting only the deployment leaves the trigger) |
| `make deploy-prefect-up` / `deploy-prefect-check` / `deploy-prefect-clean` | the container stack plus Prefect (`deploy/README.md`) |

Every Prefect target sets `PREFECT_API_URL` explicitly: without it a Prefect
client starts a temporary server of its own and the UI shows nothing. The
Makefile also keeps `PREFECT_HOME` in `data/` (never `~/.prefect`) and turns
Prefect's telemetry off (`PREFECT_SERVER_ANALYTICS_ENABLED=false`,
`DO_NOT_TRACK=1`). The deployment has no schedule: the event starts it. Use
the served deployment or the worker one, not both at once (one event would
start two runs). Lab scenarios 13 to 21 (`practice/`) break the handoff on
purpose.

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
partitions and backfills, checks, jobs, schedules, sensors, pools, and from
`make dev` to a deployment, and Dagster with Prefect), with the code taken
from this repository.
Open it from disk in a browser.

## Licence

MIT, see `LICENSE`.
