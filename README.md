# dagster-prefect-starter

A small, complete data project in plain [Dagster](https://dagster.io) 1.13,
with [Polars](https://pola.rs) and [DuckDB](https://duckdb.org): checked
Parquet tables from seed CSVs, offline, small enough to read in one sitting.
Around it: a health check, a break-it lab, and an optional
[Prefect](https://www.prefect.io) flow downstream of the data.

It uses standard Dagster only: no helper library, no factories, no custom
framework. Every concept is a few lines you can see, copy and change.

## The asset graph

```
seeds/*.csv
  -> countries_landing    -> countries    -+-> capital_cities          (DuckDB SQL)
  -> cities_landing       -> cities       -+-> cities_by_continent     (one partition per continent)
  -> temperatures_landing -> temperatures -> temperatures_published    (one partition per day)
                             (key check)     a day passed its check:
                                             data/published/temperatures/<day>.json
                                               |
                       sensor temperatures_to_prefect (optional, STOPPED)
                                               v
                       Prefect flow daily-temperature-briefing(day)
```

Layers: `landing` keeps the source as it came, `clean` types and checks it,
`serving` derives what people query. Outputs go to `data/warehouse/` as
Parquet (one file per partition), and the published records to
`data/published/`. Three checks, two jobs, two schedules, three sensors; every
schedule and sensor ships STOPPED.

## Quick start

Needs [uv](https://docs.astral.sh/uv/) (it installs Python 3.13 if missing)
and `make`. No credentials, no network beyond installing packages.

```bash
make install        # set up: packages, a local Dagster instance under data/, .env
make data           # build every table, and print what each run wrote
make dev            # the Dagster UI on http://localhost:3000 (Ctrl-C to stop)
```

That is all you need. When you want them:

```bash
make query          # print a table's rows (capital_cities by default), with DuckDB
make runs           # the 20 most recent runs and their status (RUNS=50 for more)
make test           # the automated tests, after you change code
make check-defs     # load the definitions without running anything
```

`make data` takes a little over two minutes (139 s when measured): it
launches 14 runs one after another (the daily job, six continents, seven
days), and each `dg launch` starts Dagster afresh, about 10 s each. It is
`make materialize` followed by `make backfill`; run either alone to rebuild
part of it.

Without `make`: `uv sync`, then `uv run dg check defs`,
`uv run dg launch --job daily_refresh`, `uv run dg dev` and `uv run pytest`.

**Where run history lives.** Dagster keeps runs and materializations in the
instance at `DAGSTER_HOME` (an absolute path). `make install` writes
`DAGSTER_HOME=<repo>/data/dagster_home` into `.env`, and Dagster's CLI reads
`.env` from the current directory, so `uv run dg ...` from the repository root
and the Makefile share one instance. Without it, each command gets a temporary
instance that is deleted when it exits; the write guard then has no history
to compare with and logs a WARNING saying so.

`make dev` listens on `127.0.0.1`, except **under WSL**, where it listens on
every interface (`0.0.0.0`) so a Windows browser can open
`http://localhost:3000`. Set `DEV_HOST` to choose yourself and `DEV_PORT` to
change the port.

## Three doors

**1. The starter.** The Dagster project in `src/starter/`: one module per
dataset, a column contract on each clean table, key checks, a write guard
before every write, static and daily partitions, a backfill, schedules and
an automation sensor. Start with [`src/starter/README.md`](src/starter/README.md)
(map, how to add a dataset, recipes), then the chapter-by-chapter guide in
`docs/guide/index.html` (open it from disk; it needs no server).

**2. Checking and the break-it lab.** `make check` verifies a running
Dagster UI (`make dev` by default, any webserver with `CHECK_URL`): code
locations, daemon heartbeats, failed runs, schedule and sensor ticks. Then
practise: `make lab` lists twenty-one broken copies of this project to
diagnose, each with a customer's message, hints and the answer, and
`make tickets` lists eight support tickets to diagnose by reading alone. See
[`practice/README.md`](practice/README.md).

**3. Prefect downstream (optional).** A flow that turns a day of clean
temperatures into a briefing a person approves. Prefect reads only days
Dagster has published; a day is published only after its check passed in
the same run; this holds however the flow is started. See
[`src/starter_prefect/README.md`](src/starter_prefect/README.md).

## What was and was not run for real

- **Run for real:** the local pipeline and the test suite (with and without
  the Prefect group); the Prefect handoff by the served flow and the work
  pool; all 21 lab scenarios; `make install` and `make test` in a copy made
  with `git archive` (no `.git`, as from a ZIP download).
- **Run on GitHub Actions:** the workflow in `.github/workflows/ci.yml`
  (lint, load the definitions, tests without and with Prefect).
- **Never run:** Python other than 3.13; macOS and Windows outside WSL; Prefect Cloud.

## About this project

A starter for using Dagster and Prefect together.

**Dagster owns the data.** It loads the seed files, builds typed tables
from them, and runs a check on each one. A day of temperatures is published
only after its check has passed.

**Prefect owns what happens next.** When a day is published, a flow reads
it, flags any unusual readings, waits for a person to approve them, and
delivers a short briefing.

**The handoff is the only link between them.** Dagster announces each
published day, and Prefect refuses any day that has not been published. So
nothing downstream ever acts on data that failed a check.

Use it to learn how the two tools fit together, or fork it and replace the
seed files and assets with your own. The practice folder is for learning to
diagnose problems in both.

## Licence

MIT, see `LICENSE`.
