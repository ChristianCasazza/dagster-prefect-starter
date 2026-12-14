# Working in this repository (for AI assistants)

A plain-Dagster starter: seed CSVs -> landing -> clean -> serving, Parquet
files under `data/warehouse/`, DuckDB for SQL, plus one daily-partitioned
dataset (`temperatures`) with its own job, schedule and backfill. Standard
Dagster 1.13 APIs only; there is no helper library. Read `README.md` first;
the longer guide is `docs/guide/index.html`.

## Commands

| Task | Command |
|---|---|
| Install | `make install` (`uv sync`, the instance, `.env` with an absolute `DAGSTER_HOME`) |
| Load the definitions | `make check-defs` (`uv run dg check defs`) |
| List assets, checks, jobs | `uv run dg list defs` |
| Run assets | `uv run dg launch --assets a,b` (selection syntax works: `group:clean`) |
| Run a partition | `uv run dg launch --assets cities_by_continent --partition europe` |
| Run the daily job | `uv run dg launch --job daily_refresh` |
| Run one day | `uv run dg launch --job temperatures_daily --partition 2026-12-03` |
| Backfill days | `make backfill` (every day) or `make backfill DAYS="2026-12-03 2026-12-04"` |
| Everything | `make materialize backfill` |
| Tests | `make test` (`uv run pytest`) |
| Lint | `make lint` (ruff check + ruff format --check) |
| Look at outputs | `make query SQL="SELECT * FROM 'data/warehouse/countries.parquet'"` |
| Container deployment | `make deploy-up`, `make deploy-ps`, `make deploy-logs SERVICE=...`, `make deploy-clean` |
| Verify a deployment | `make deploy-check` (`CHECK_URL=http://127.0.0.1:3000` for `make dev`) |
| Break-it lab | `make lab ARGS=list`, `make lab ARGS="start 3"` |
| Prefect (optional) | `make prefect-server`, `make prefect-serve`, `make dev-handoff`, `make handoff-on`, `make prefect-check` |
| Prefect tests | `uv sync --group prefect` then `make test` (skipped without the group) |
| Stack with Prefect | `make deploy-prefect-up`, `make deploy-prefect-check`, `make deploy-prefect-clean` |

Use `uv` (never pip or poetry). Run commands from the repository root: the
Makefile sets `DATA_ROOT` and `DAGSTER_HOME` under `./data`, and Dagster's CLI
reads `DAGSTER_HOME` from `.env` in the current directory. Without it every
command uses a temporary instance, and the write guard logs
`no earlier row count in this Dagster instance, shrink check skipped`.
`dg launch --partition-range` fails here: it needs
`BackfillPolicy.single_run()` on every selected asset, which these assets do
not use.

## Where things go

- A new input: `src/starter/defs/landing/` (a seed entry in `seeds.py`, or
  one module per API source). Data that arrives by day: copy
  `landing/temperatures.py`.
- A new dataset: `src/starter/defs/clean/<name>.py`: a `COLUMNS` contract,
  one `@asset`, `guard_row_count` before returning, an `@asset_check` on the
  key with `key` in its name.
- A derived table: `src/starter/defs/serving/` (SQL with DuckDB, or Polars).
- Jobs, schedules, sensors: `src/starter/defs/automation.py`.
- Resources: classes in `src/starter/resources.py`, registered in
  `src/starter/defs/resources.py`.
- Tests: `tests/`. Every new asset gets at least one assertion on its output;
  `tests/test_conventions.py` checks the rules below on every asset.
- Deployment: `deploy/` (container stack, `check.py`), `deploy/systemd/`,
  `deploy/kubernetes/`. These are outside `src/`; keep `src/` free of
  deployment code. The instance config is `deploy/dagster.yaml`; the image
  installs the `deploy` dependency group from `uv.lock`.
- The break-it lab: `practice/`. A scenario is one `Scenario` in
  `practice/scenarios.py`; its edits apply to a copy, never to the tree.
  Prefect scenarios carry `prefect=True` and run on ports 47251/47252.
- Prefect (optional): flows in `src/starter_prefect/`, the work-pool
  deployment in `prefect.yaml`, the handoff sensor in
  `src/starter/defs/handoff.py`, paths and the event name in
  `src/starter/shared.py` (imports neither orchestrator).

## Rules

1. Everything at module scope under `defs/` is registered by
   `load_from_defs_folder`, including specs in lists and private names. Build
   templates and intermediate specs inside functions; never import an asset
   object from one `defs/` module into another (refer to it by key, or import
   a constant such as `DAYS`).
2. Set `group_name` to the layer (`landing`, `clean`, `serving`), a
   `description`, `kinds`, and `dagster/column_schema` for clean tables.
   Every clean table has a check with `key` in its name. A misspelled key in
   `deps=[...]` does not fail the load (it becomes an external asset in group
   `default`); `tests/test_conventions.py` catches it.
3. Unpartitioned assets that refresh daily get `tags={"cadence": "daily"}`;
   do not add them to jobs by name. A job may contain only assets with the
   same partitions, so a partitioned dataset gets its own job (listed by key)
   and `dg.build_schedule_from_partitioned_job`.
4. Schedules and sensors ship `STOPPED`.
5. Paths come from `LocalStorage`; never hard-code `data/` in an asset.
6. Return Polars DataFrames from assets that should be stored by the IO
   manager. A spec-based `@multi_asset` output needs
   `.with_io_manager_key("io_manager")` on its spec, or it may only yield
   `MaterializeResult`. Keep `io_manager` registered: without it Dagster
   silently pickles outputs into the instance's storage.
7. Call `guard_row_count` before returning from landing and clean assets
   (in a `@multi_asset`, pass `key=`). A check on a partitioned asset takes
   the same `partitions_def=`, or it loads every partition.
8. Inputs must stay offline-capable: tests use seeds, never the network. A
   network source gets a resource and a test that swaps the resource.
9. Verify a Dagster API against the installed package
   (`uv run python -c "import dagster as dg, inspect; print(inspect.signature(dg.X))"`)
   before using it; do not rely on memory. Polars is 2.x here (for example,
   parse dates with `str.to_date()`, not `cast(pl.Date)`).
10. Before you report done: `make check-defs`, `make test`, `make lint`, and a
    real `dg launch` of what you added.
11. Never commit `.env`, data files, tokens or credentials.
12. Bump every Dagster pin together: `dagster`, `dagster-dg-cli`,
    `dagster-webserver` (1.X.Y) and `dagster-postgres`, `dagster-k8s`
    (0.X.Y) in `pyproject.toml`, and the chart `--version` in
    `deploy/kubernetes/`. Then `make deploy-up` and `make deploy-check`.
13. When you change something a lab scenario edits, `make test` fails in
    `tests/test_practice_lab.py`: update the scenario's edit and its quoted
    output in `practice/scenarios.py` (run it with `make lab`).
14. Dagster owns the data, Prefect the actions: a dataset others query is a
    Dagster asset; an action in the world is a Prefect flow. Prefect flows
    read Dagster's files through `starter.shared` and write only under
    `ACTIONS_ROOT`. Never import `prefect` from `src/starter` (the code
    location and the deploy image must work without it), never rewrite
    Dagster assets as flows.
15. Every Prefect command gets `PREFECT_API_URL` explicitly (else it runs
    against a temporary server) and `PREFECT_HOME` under `data/` (the
    Makefile does both, and turns telemetry off). Prefect deployments ship
    with no schedule: the handoff event starts them. Verify a Prefect API
    against the installed 3.9.8 before using it; the `prefect` pin moves
    together with `exclude-newer-package` in `pyproject.toml`.

## Skills

- `.agents/skills/asset-builder/`: step-by-step for adding a dataset, a
  check, a partition, a schedule, a backfill or a resource in this
  repository's style.
