# Working in this repository (for AI assistants)

A plain-Dagster starter: seed CSVs -> landing -> clean -> serving, Parquet
files under `data/warehouse/`, DuckDB for SQL. Standard Dagster 1.13 APIs
only; there is no helper library. Read `README.md` first; the longer guide is
`docs/guide/index.html`.

## Commands

| Task | Command |
|---|---|
| Install | `make install` (or `uv sync`) |
| Load the definitions | `make check-defs` (`uv run dg check defs`) |
| List assets, checks, jobs | `uv run dg list defs` |
| Run assets | `uv run dg launch --assets a,b` (selection syntax works: `group:clean`) |
| Run a partition | `uv run dg launch --assets cities_by_continent --partition europe` |
| Run the daily job | `uv run dg launch --job daily_refresh` |
| Everything | `make materialize` |
| Tests | `make test` (`uv run pytest`) |
| Lint | `make lint` (ruff check + ruff format --check) |
| Look at outputs | `make query SQL="SELECT * FROM 'data/warehouse/countries.parquet'"` |

Use `uv` (never pip or poetry). Run `make` targets from the repository root:
they set `DATA_ROOT` and `DAGSTER_HOME` under `./data`.

## Where things go

- A new input: `src/starter/defs/landing/` (a seed entry in `seeds.py`, or
  one module per API source).
- A new dataset: `src/starter/defs/clean/<name>.py`: a `COLUMNS` contract,
  one `@asset`, `guard_row_count` before returning, an `@asset_check` on the key.
- A derived table: `src/starter/defs/serving/` (SQL with DuckDB, or Polars).
- Jobs, schedules, sensors: `src/starter/defs/automation.py`.
- Resources: classes in `src/starter/resources.py`, registered in
  `src/starter/defs/resources.py`.
- Tests: `tests/`. Every new asset gets at least one assertion on its output.

## Rules

1. Everything at module scope under `defs/` is registered by
   `load_from_defs_folder`, including specs in lists and private names. Build
   templates and intermediate specs inside functions; never import an asset
   object from one `defs/` module into another (refer to it by key, or import
   a constant).
2. Set `group_name` to the layer (`landing`, `clean`, `serving`), a
   `description`, `kinds`, and `dagster/column_schema` for clean tables.
3. Assets that refresh daily get `tags={"cadence": "daily"}`; do not add them
   to jobs by name. A job may contain only assets with the same partitions.
4. Schedules and sensors ship `STOPPED`.
5. Paths come from `LocalStorage`; never hard-code `data/` in an asset.
6. Return Polars DataFrames from assets that should be stored by the IO
   manager. A spec-based `@multi_asset` output needs
   `.with_io_manager_key("io_manager")` on its spec, or it may only yield
   `MaterializeResult`.
7. Inputs must stay offline-capable: tests use seeds, never the network. A
   network source gets a resource and a test that swaps the resource.
8. Verify a Dagster API against the installed package
   (`uv run python -c "import dagster as dg, inspect; print(inspect.signature(dg.X))"`)
   before using it; do not rely on memory.
9. Before you report done: `make check-defs`, `make test`, `make lint`, and a
   real `dg launch` of what you added.
10. Never commit `.env`, data files, tokens or credentials.

## Skills

- `.agents/skills/asset-builder/`: step-by-step for adding a dataset, a
  check, a partition, a schedule or a resource in this repository's style.
