# Agent guide

Read this file first. It tells you what the repository is, how it fits
together, where each kind of change goes, and what has bitten people before.
`README.md` is the human landing page; `src/starter/README.md`,
`src/starter_prefect/README.md` and `practice/README.md` hold the detail;
`docs/guide/index.html` teaches the concepts; this file is the working map.

## 1. What this is

A small, complete data project that runs offline:

- **Dagster owns the data.** Three seed CSVs become checked Parquet tables:
  landing -> clean -> serving. Standard Dagster 1.13 APIs only. There is no
  helper library and no factory layer, on purpose.
- **Prefect owns the actions (optional).** One flow, downstream of Dagster,
  turns a day of clean temperatures into a briefing that a person approves.
- **They meet at one record and one event.** Prefect reads only days Dagster
  has published; a day is published only after its check passed in the same
  run; this holds however the flow is started. A Dagster sensor sends one
  event per newly published day.

The rule that decides where new work goes: **a dataset others will query is
a Dagster asset; an action in the world is a Prefect flow.**

Everything else in the repository exists to run, verify or practise on that
small project. It has no deployment material (containers, systemd,
Kubernetes): it runs locally with `make dev`.

## 2. How the data flows

```
seeds/*.csv
   |                                   Dagster (src/starter)
   v
landing   countries_landing, cities_landing      one @multi_asset, AssetSpecs
          temperatures_landing                   one partition per day
   |      (write guard: refuse 0 rows or a >50% shrink)
   v
clean     countries, cities, temperatures        typed columns, key check each
   |      (write guard again; blocking checks stop what is downstream)
   v
serving   capital_cities                         DuckDB SQL over the Parquet
          cities_by_continent                    one partition per continent
          temperatures_published                 per day, after the blocking check passed
                                                 in the same run: data/published/.../<day>.json
   |      sensor temperatures_to_prefect (ships STOPPED) watches temperatures_published
   v      event "dagster.temperatures.day_ready" -> Prefect API
                                       Prefect (src/starter_prefect)
flow daily-temperature-briefing(day)
   load_day (read_published: refuses an unpublished day or a changed file)
   -> assess_city per city -> pause for approval if flagged
   -> write_briefing -> deliver (retries)
   writes only under data/actions/
```

| Kind | Names |
|---|---|
| Assets (9) | `countries_landing`, `cities_landing`, `temperatures_landing`, `countries`, `cities`, `temperatures`, `capital_cities`, `cities_by_continent`, `temperatures_published` |
| Checks (3) | `countries_iso3_is_a_key` (blocking), `cities_keys_not_null`, `temperatures_date_city_is_a_key` (blocking, per day) |
| Jobs | `daily_refresh` (every asset tagged `cadence=daily`), `temperatures_daily` (one day per run: landing, clean, the key check, then published) |
| Schedules | `daily_refresh_schedule` 06:00 UTC, `temperatures_daily_schedule` 07:00 UTC. Both ship STOPPED |
| Sensors | `serving_automation_sensor` (evaluates `AutomationCondition.eager()` on serving), `temperatures_to_prefect` (the handoff), `failed_runs_to_file` (a `run_failure_sensor`: one line per failed run in `data/alerts/failed_runs.log`). All ship STOPPED |
| Partitions | `temperatures*`: daily, 2026-12-01 to 2026-12-07. `cities_by_continent`: six static keys |
| Retry, run config | `temperatures_landing` only: `RetryPolicy(max_retries=2, delay=2)` (a step retry) and `LandingConfig.seed_file` (a `dg.Config`, default `temperatures.csv`) |
| Prefect | flow `daily-temperature-briefing`, deployment `served` (or the work-pool one in `prefect.yaml`), no schedule: the event starts it. `on_failure` hook writes `data/actions/failed_runs.log`; no flow timeout (it would count the approval pause) |

Outputs: `data/warehouse/<asset>.parquet`, or
`data/warehouse/<asset>/<partition>.parquet`. Published records:
`data/published/temperatures/<day>.json`. Run history:
`data/dagster_home/`. Prefect state: `data/prefect_home/`. Prefect outputs:
`data/actions/`. Failed-run lines: `data/alerts/failed_runs.log` (Dagster sensor),
`data/actions/failed_runs.log` (Prefect hook). All of `data/` is gitignored and safe to delete with
`make clean-data`.

## 3. Map of the repository

| Path | What it is |
|---|---|
| `src/starter/definitions.py` | The code location. Loads everything under `defs/` |
| `src/starter/shared.py` | Paths, the handoff event name, and the published record (`publish`, `read_published`, `NotPublished`). Imports neither orchestrator |
| `src/starter/resources.py` | `LocalStorage`, the one `ConfigurableResource` |
| `src/starter/io_manager.py` | `ParquetIOManager`, written out in full |
| `src/starter/guards.py` | `guard_row_count`, the write guard |
| `src/starter/defs/resources.py` | Registers `storage` and `io_manager` |
| `src/starter/defs/landing/` | `seeds.py` (multi-asset), `temperatures.py` (daily partitions, defines `DAYS`; the retry policy and the run config) |
| `src/starter/defs/clean/` | One file per dataset: the asset and its key check |
| `src/starter/defs/serving/` | `capital_cities.py` + `.sql`, `cities_by_continent.py`, `temperatures_published.py` |
| `src/starter/defs/automation.py` | Jobs, schedules, the automation sensor, the run-failure sensor |
| `src/starter/defs/handoff.py` | The sensor that hands published days to Prefect |
| `src/starter/README.md` | Repository tree, how it is organised, add a dataset, recipes |
| `src/starter_prefect/` | `briefing.py` (the flow), `serve.py` (serve it with its event trigger), `README.md` (the handoff in detail) |
| `prefect.yaml` | The work-pool deployment of the same flow |
| `seeds/` | The three input CSVs |
| `tests/` | See section 7 |
| `scripts/run_summary.py` | Prints what a run did; `dg launch` itself prints nothing |
| `scripts/check.py`, `scripts/check_prefect.py` | Health checks of a running Dagster webserver and Prefect API (standard library only) |
| `scripts/wait_for_handoff.py` | Used by `make handoff-demo`: waits until Prefect has started the briefing for a day |
| `scripts/sensor.py` | Start/stop a sensor over the webserver's API; stop looks up the sensor's state id first |
| `practice/` | The break-it lab: `lab.py`, `scenarios.py` (21 scenarios; each has an `area`, printed by `solve` only). `tickets/`: 8 support tickets to diagnose by reading (`ticket.md`, real attached output, `reply.md` left empty for the owner, `answer.md`) |
| `docs/guide/` | The concept guide, a static page; excerpts marked `data-source="<file>"` are tested against that file |
| `.github/workflows/ci.yml` | Lint, check-defs, tests without and with Prefect; on pull requests and by hand only |
| `.agents/skills/asset-builder/` | Step-by-step for adding a dataset, check, partition, schedule or resource |

About 1,060 lines of Python and SQL under `src/`. Keep it small: this is a
starter people read end to end.

## 4. First five minutes

```bash
make install      # deps, a local Dagster instance, .env with an absolute DAGSTER_HOME
make check-defs   # "All definitions loaded successfully."
make test         # 106 passed with the prefect group; without it the Prefect tests skip
make data         # build every table (14 runs, about 2 minutes); a summary per run
make runs         # the 20 most recent runs (RUNS=50 for more)
```

If those pass, the repository is healthy. Then read `src/starter/` in the
order of the table in section 3.

## 5. Commands

| Task | Command |
|---|---|
| Build everything | `make data` (= `make materialize`, then `make backfill`) |
| Countries, cities, serving | `make materialize` |
| Temperatures, every day or some | `make backfill` / `make backfill DAYS="2026-12-03 2026-12-04"` |
| One job / one day / one partition | `uv run dg launch --job daily_refresh` / `--job temperatures_daily --partition 2026-12-03` / `--assets cities_by_continent --partition europe` |
| What did the last run do | `uv run python scripts/run_summary.py` (`--job X --partition P`), `make runs` |
| List definitions | `uv run dg list defs` |
| Look at an output | `make query SQL="SELECT * FROM 'data/warehouse/countries.parquet'"` |
| Dagster UI | `make dev` -> `http://localhost:3000` |
| Tests / lint / format | `make test` / `make lint` / `make format` |
| Start over | `make clean-data` |
| Health check of `make dev` | `make check` (another webserver: `CHECK_URL=http://host:port`) |
| Break-it lab | `make lab` (lists them), `make lab ARGS="start 3"`, then `hint 3`, `solve 3`, `reset 3` |
| Support tickets (read only) | `make tickets` lists `practice/tickets/` |
| Prefect server + flow | `make prefect-server` (UI on port 47231), `make prefect-serve` |
| Run the flow by hand | `make prefect-run DAY=2026-12-04`, `make prefect-runs`, `make prefect-approve RUN=<id>` |
| Automatic handoff | `make handoff-demo` (with `make dev`, `make prefect-server`, `make prefect-serve` running) |
| Prefect health | `make prefect-check` |

Use `uv`, never pip or poetry. Run everything from the repository root.

## 6. Where a change goes

| You are adding | Put it in | And remember |
|---|---|---|
| A new seed table | `seeds/`, an entry in `defs/landing/seeds.py` | Landing keeps every column as text |
| Data that arrives by day | Copy `defs/landing/temperatures.py` | Its own partitioned job and schedule |
| A clean dataset | `defs/clean/<name>.py` | `COLUMNS` contract, `guard_row_count`, a check with `key` in its name |
| A derived table | `defs/serving/` | SQL with DuckDB or Polars; `deps=[...]` for SQL assets |
| A job, schedule or sensor | `defs/automation.py` | Ships STOPPED |
| A resource | Class in `resources.py`, registered in `defs/resources.py` | Tests swap it for a temporary one |
| An action on finished data | A flow in `src/starter_prefect/` | Reads only through `starter.shared.read_published`, writes under `actions_root()` |
| An operations script | `scripts/` | Standard library only where it talks to a server; never in `src/` |
| A practice scenario | One `Scenario` in `practice/scenarios.py` | Reproduce it for real; quote the real output; set `area` (never shown by `list`) |
| A support ticket | A folder in `practice/tickets/` | Reproduce in a scratch copy, save the real output (trim, scrub paths, never invent); `answer.md` quotes it; never write `reply.md` |

The `asset-builder` skill has the step-by-step for the Dagster rows.

## 7. Tests

| File | What it protects |
|---|---|
| `test_starter.py` | Definitions load; jobs run end to end; partitions; the write guard (and that its refusals are not retried); a transient read is retried; run config default and override; the run-failure sensor, through `build_run_status_sensor_context` |
| `test_conventions.py` | Every asset is in `landing`, `clean` or `serving`; has a description; clean tables have a key check; `io_manager` is the Parquet one |
| `test_handoff.py` | The sensor: what is handed off, skipped, or retried |
| `test_published.py` | A day is published only after its check passed in the same run; `read_published` refuses a missing record or a changed file |
| `test_prefect_briefing.py` | The flow, and its `on_failure` hook (a Failed run writes a line, a Cancelled one does not). Skipped when Prefect is not installed |
| `test_check.py`, `test_check_prefect.py` | The health checks' logic, with canned answers |
| `test_practice_lab.py` | Every lab scenario's edit still applies to the current tree; without `.git` the lab copies the same files; `list` and the README do not show the area |
| `test_tickets.py` | Every ticket folder has `ticket.md`, `answer.md`, `reply.md` and attachments; each answer quotes a line that is really in its attachments |
| `test_guide_excerpts.py` | Every guide excerpt marked `data-source` still appears in its file (`...` lines mark omissions) |

Tests use the seeds and temporary folders: no network, no running server.
To run the Prefect tests: `uv sync --group prefect`, then `make test`.

## 8. Rules

**Dagster definitions**

1. Everything at module scope under `defs/` is registered, including specs
   in lists and private names. Build templates and intermediate specs inside
   functions. Never import an asset object from one `defs/` module into
   another: refer to it by key, or import a constant such as `DAYS`.
2. Every asset sets `group_name` to its layer (`landing`, `clean`,
   `serving`), a `description` and `kinds`. Clean tables also set
   `dagster/column_schema`.
3. Every clean table has a check with `key` in its name. A check on a
   partitioned asset takes the same `partitions_def=`, or it loads every
   partition.
4. Call `guard_row_count` before returning from landing and clean assets.
   In a `@multi_asset`, pass `key=`.
5. Paths come from `LocalStorage` or `starter.shared`. Never hard-code
   `data/` in an asset.
6. Return a Polars DataFrame from an asset the IO manager should store. A
   spec-based `@multi_asset` output needs
   `.with_io_manager_key("io_manager")` on its spec.
7. Unpartitioned assets that refresh daily get `tags={"cadence": "daily"}`;
   the job selects by tag, so do not add them to jobs by name. A partitioned
   dataset gets its own job and `dg.build_schedule_from_partitioned_job`.
8. Schedules and sensors ship `STOPPED`.

**Dagster and Prefect together**

9. Never import `prefect` from `src/starter`. The code location must work
   without it. The sensor talks to Prefect with the standard library.
10. Never rewrite a Dagster asset as a flow, and never let a flow write
    into `data/warehouse/`.
11. Every Prefect command needs `PREFECT_API_URL` and a `PREFECT_HOME` under
    `data/`. The Makefile sets both and turns telemetry off; use its
    targets. Prefect deployments here have no schedule.

**Working practice**

12. Verify an API against the installed package before using it, for both
    Dagster 1.13.31 and Prefect 3.9.8. Do not rely on memory. Polars is 2.x
    here (parse dates with `str.to_date()`, not `cast(pl.Date)`).
13. Inputs stay offline-capable. A network source gets a resource and a
    test that swaps the resource.
14. If you change something a lab scenario edits, `test_practice_lab.py`
    fails: update that scenario's edit and its quoted output.
15. Bump every Dagster pin together: `dagster`, `dagster-dg-cli` and
    `dagster-webserver` (1.X.Y; a Dagster library you add uses 0.X.Y). The
    `prefect` pin moves together with `exclude-newer-package` in
    `pyproject.toml`.
16. Never commit `.env`, anything under `data/`, tokens or credentials. The
    repository contains no credential.

## 9. Things that have bitten people

Dagster and Prefect accept most of these silently. Know them before you debug.

| Symptom | Cause |
|---|---|
| A stray asset appears in group `default` | A misspelled key in `deps=[...]` becomes an external asset. `test_conventions.py` catches it; `dg check defs` does not |
| Runs succeed but no Parquet file appears | `io_manager` is not registered, so outputs are pickled into `data/dagster_home/storage/` |
| The guard lets a shrunken table through | No run history: `DAGSTER_HOME` is unset, so each command used a temporary instance. It logs the WARNING `shrink check skipped: this Dagster instance is temporary` (a first run on a real instance logs INFO instead) |
| `dg launch` prints nothing | Normal on success. Use `scripts/run_summary.py` or `make runs` |
| `dg launch --partition-range` is refused | It needs `BackfillPolicy.single_run()`. Backfills here are one run per day |
| A partitioned asset in `daily_refresh` loads, then fails | `Cannot access partition_key for a non-partitioned run` |
| A blocking check failed but the table changed | The check stops what is downstream; the checked table is already written |
| A schedule or sensor never fires | It ships STOPPED, or (on a server) the daemon is not running. A failed tick launches no run, so look at ticks, not runs |
| A stopped daemon looks healthy | Dagster reports a daemon healthy for 30 minutes after its last heartbeat. `make check` (`scripts/check.py`) looks at heartbeat age |
| Days built earlier are not handed to Prefect | The handoff starts from when the sensor is switched on. It does not replay history. A day published again is handed off again |
| The handoff sensor's ticks all read "Skipped" | Normal: it starts no Dagster run. The skip message lists the days handed off |
| The flow fails with `NotPublished` | No record for that day (not built, or its check failed), or "changed after it was published": a later run rewrote the file and its check failed. Look at the latest Dagster run for the day |
| The Prefect dashboard is empty | Nothing is serving the flow, or no run has started. The server alone registers nothing |
| A Prefect run sits Late | No process is serving the deployment, or the worker is on another pool |
| A run seems to hang | It is Paused, waiting for approval. Most seed days flag a frost reading |
| `make prefect-check` says UNHEALTHY after a test | A Failed flow run keeps it UNHEALTHY for the whole window (`CHECK_HOURS`, default 24), including a run failed on purpose, such as an unpublished day. A health check reports what happened; narrow the window with `CHECK_HOURS=1` or read which run it names |
| `make prefect-serve` will not stop | Seen once while it held a run paused for approval and the Prefect server had already been stopped: it ignored Ctrl-C until its flow-run child process was stopped too. Stop `prefect-serve` before `prefect-server`, and answer or cancel paused runs first |
| `make prefect-runs` shows "CO..." | Prefect shortens its table when the output is not a terminal. The target widens it; calling `prefect flow-run ls` yourself, set `COLUMNS=200` |
| A paused deployment still runs | Pausing stops schedules only; the event trigger still fires |
| The flow ran but the dashboard shows nothing | `PREFECT_API_URL` was unset, so the run went to a temporary server |
| `prefect server start` asks a question | The active profile names no server. The Makefile writes `data/prefect_home/profiles.toml` to prevent it |
| A secret in `.env` arrives changed | make reads `.env` with its own rules (`$`, `#`, quotes). The Makefile no longer passes `.env` on: Dagster reads it itself, Prefect targets load it via `dotenv run`. make itself reads only DATA_ROOT, DAGSTER_HOME, DEV_HOST, DEV_PORT, LOCAL_PREFECT_PORT: keep those plain |
| Run config "did nothing" | It was under the wrong asset name. An asset with no config accepts any config and ignores it; a misspelled field on the right asset is refused (`Received unexpected config entry`) |
| The run-failure sensor misses a failed run | Runs of `dg launch` / `make backfill` carry no code location, and a run status sensor only reacts to runs of its own location (launched by the UI, a schedule or a sensor) |
| `make handoff-off` failed with HTTP 400 | Fixed: in 1.13.31 `stopSensor` takes the sensor state's id, not a selector. `scripts/sensor.py` looks the id up first |
| A Prefect flow timeout fires during an approval | `timeout_seconds` on a flow keeps counting while the run is Paused. Put timeouts on tasks |
| `eager()` and a schedule on one asset | Not a double run: `eager()` ignores input updates from a run that also rebuilt the asset. It does run after a run that updates an input alone |
| A UI will not open from Windows under WSL | It must listen on `0.0.0.0`. `make dev` and `make prefect-server` do this automatically under WSL |

Do not put backticks inside a double-quoted shell string when you run
commands here: the shell executes them. It has started servers by accident.

## 10. What has been run, and what has not

Say so plainly when you rely on the second group.

- **Run for real:** the local pipeline; the handoff by the serve path and
  the work-pool path; all 21 lab scenarios (8, 12, 13, 18 and 21 again
  after the publish step and the guard change; 13 and 20 again with
  `make check`); `make install` + `make test` in a `git archive` copy (no
  `.git`).
- **Not tested:** Python other than 3.13; macOS
  and Windows outside WSL; Prefect Cloud.

## 11. Before you say you are done

1. `make check-defs`
2. `make test` (with `uv sync --group prefect` first if you touched Prefect)
3. `make lint`
4. A real run of what you changed (`make data`, or the specific
   `dg launch`), and read its summary.
5. Update this file, `README.md` and the guide if you changed a name, a
   command or a behaviour described in them.
6. Stop every server you started, and leave `git status` clean.

Report what you ran and what you did not.
