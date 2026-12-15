.PHONY: help install home dev check-defs check data materialize backfill runs query test lint format \
	clean-data lab tickets \
	prefect-server prefect-serve prefect-deploy prefect-worker prefect-run prefect-approve \
	prefect-runs prefect-forget prefect-check dev-handoff handoff-on handoff-off handoff-demo

# Optional local settings (see .env.example). Nothing in .env is needed to
# run the starter. make reads it only for its own settings below (DATA_ROOT,
# DAGSTER_HOME, DEV_HOST, DEV_PORT, LOCAL_PREFECT_PORT): keep those plain,
# without quotes, $ or #. make does NOT pass .env on to the commands it runs,
# because make reads quotes, $ and # differently from Python's dotenv parser:
# KEY="pa$sword#1" would arrive as "paword. Dagster's CLI reads .env itself,
# and the Prefect targets load it with the same parser (DOTENV below), so a
# value arrives the same way whichever command reads it.
-include .env
DOTENV = $(if $(wildcard .env),dotenv -f .env run --no-override --)

DATA_ROOT ?= $(CURDIR)/data
# Dagster requires an absolute DAGSTER_HOME.
DAGSTER_HOME ?= $(abspath $(DATA_ROOT))/dagster_home
export DATA_ROOT DAGSTER_HOME

# Where the UI listens. Under WSL a Windows browser only reaches the UI when
# it listens on every interface, so that is the default there; everywhere
# else it stays on this machine only. Override with DEV_HOST=... in .env or
# on the command line.
DEV_HOST ?= $(shell grep -qi microsoft /proc/version 2>/dev/null && echo 0.0.0.0 || echo 127.0.0.1)
DEV_PORT ?= 3000
# The local Prefect server (make prefect-server); make dev points Dagster at it.
LOCAL_PREFECT_PORT ?= 47231
LOCAL_PREFECT_API = http://127.0.0.1:$(LOCAL_PREFECT_PORT)/api

# Prefect (optional, downstream of Dagster): keep everything it writes on this
# machine under data/ (its home, profiles, result storage and the local
# server's SQLite database), never in ~/.prefect, and send no usage data
# (the server's telemetry and the client's analytics, both on by default).
PREFECT_HOME ?= $(abspath $(DATA_ROOT))/prefect_home
PREFECT_SERVER_ANALYTICS_ENABLED ?= false
DO_NOT_TRACK ?= 1
export PREFECT_HOME PREFECT_SERVER_ANALYTICS_ENABLED DO_NOT_TRACK

PARTITIONS = africa asia europe north_america oceania south_america
SQL ?= SELECT * FROM '$(DATA_ROOT)/warehouse/capital_cities.parquet'

help:
	@echo "make install      uv sync, a local Dagster instance, .env from .env.example"
	@echo "make dev          Dagster UI on http://localhost:$(DEV_PORT)"
	@echo "make check-defs   load the definitions (dg check defs)"
	@echo "make data         build every table: 14 runs, about 2 minutes (materialize, then backfill)"
	@echo "make materialize  run the daily job, then every partition of cities_by_continent"
	@echo "make backfill     run temperatures_daily for every day (DAYS=\"2026-12-03 ...\")"
	@echo "make runs         the most recent runs and their status (RUNS=20 for more)"
	@echo "make query        query the Parquet output with DuckDB (SQL=\"...\")"
	@echo "make test         pytest"
	@echo "make lint         ruff check + ruff format --check"
	@echo "make format       ruff format + ruff check --fix"
	@echo "make clean-data   delete $(DATA_ROOT) (outputs and run history), recreate an empty instance"
	@echo "make check        verify a running Dagster UI: locations, daemons, runs, schedule/sensor ticks"
	@echo "                  (default $(CHECK_URL); CHECK_URL, CHECK_HOURS)"
	@echo ""
	@echo "make lab          list the break-it lab scenarios (practice/README.md); then ARGS=\"start 1\""
	@echo "make tickets      list the support tickets to diagnose by reading (practice/tickets/)"
	@echo ""
	@echo "Prefect downstream of Dagster (optional; the targets install the prefect group):"
	@echo "make prefect-server  Prefect server + UI on http://localhost:$(LOCAL_PREFECT_PORT) (state in $(PREFECT_HOME))"
	@echo "make prefect-serve   serve the briefing flow with its event trigger (one process)"
	@echo "make prefect-deploy / prefect-worker   or: the work-pool way (prefect.yaml)"
	@echo "make handoff-demo    switch the sensor on, build one day (DAY=...), wait for the briefing run"
	@echo "make prefect-run DAY=2026-12-03 / prefect-runs / prefect-check / prefect-approve RUN=<id>"

install:
	uv sync
	@$(MAKE) --no-print-directory home
	@if [ ! -f .env ]; then cp .env.example .env && echo "Created .env from .env.example"; fi
	@grep -q '^DAGSTER_HOME=' .env || { echo "DAGSTER_HOME=$(DAGSTER_HOME)" >> .env; \
		echo "Pinned DAGSTER_HOME=$(DAGSTER_HOME) in .env"; }

# A persistent local Dagster instance: runs, schedules and sensor state live here.
# Dagster's CLI reads .env from the current directory, so the DAGSTER_HOME line
# that install writes there also applies to a plain `uv run dg launch ...`.
home:
	@mkdir -p $(DAGSTER_HOME)
	@if [ ! -f $(DAGSTER_HOME)/dagster.yaml ]; then \
		printf 'telemetry:\n  enabled: false\npython_logs:\n  python_log_level: INFO\n' > $(DAGSTER_HOME)/dagster.yaml; \
	fi

# PREFECT_API_URL tells the handoff sensor where the local Prefect server is.
# It costs nothing when Prefect is not running: the sensor ships STOPPED.
dev: home
	@echo "Dagster UI: http://localhost:$(DEV_PORT) (listening on $(DEV_HOST))"
	PREFECT_API_URL=$(LOCAL_PREFECT_API) uv run dg dev --host $(DEV_HOST) --port $(DEV_PORT)

check-defs: home
	uv run dg check defs

# The most recent runs, one line each (RUNS=20 for more).
RUNS ?= 20
runs: home
	@$(SUMMARY) --list $(RUNS)

# Everything the project produces, in one command: the countries and cities
# tables, then every day of temperatures.
data: materialize backfill

# dg launch prints nothing when a run succeeds, so each launch is followed by
# scripts/run_summary.py: the tables written, their row counts, the checks.
SUMMARY = uv run python scripts/run_summary.py

materialize: home
	@echo "==> daily_refresh: countries, cities, capital_cities (and their checks)"
	@uv run dg launch --job daily_refresh; status=$$?; $(SUMMARY) --job daily_refresh; exit $$status
	@for p in $(PARTITIONS); do \
		echo "==> cities_by_continent, partition $$p"; \
		uv run dg launch --assets cities_by_continent --partition $$p; status=$$?; $(SUMMARY) --partition $$p; \
		[ $$status -eq 0 ] || exit $$status; \
	done

# One run of temperatures_daily per day, the way a backfill launched from the
# UI runs. Default: every day of the partitions definition; pick days with
# make backfill DAYS="2026-12-03 2026-12-04".
backfill: home
	@days="$(DAYS)"; [ -n "$$days" ] || days=$$(uv run python -c \
		"from starter.defs.landing.temperatures import DAYS; print(*DAYS.get_partition_keys())"); \
	for d in $$days; do \
		echo "==> temperatures_daily, day $$d"; \
		uv run dg launch --job temperatures_daily --partition $$d; status=$$?; $(SUMMARY) --job temperatures_daily --partition $$d; \
		[ $$status -eq 0 ] || exit $$status; \
	done

query:
	uv run python -c "import duckdb, sys; duckdb.sql(sys.argv[1]).show()" "$(SQL)"

test:
	uv run pytest

lint:
	uv run ruff check .
	uv run ruff format --check .

format:
	uv run ruff format .
	uv run ruff check --fix .

clean-data:
	rm -rf $(DATA_ROOT)
	@$(MAKE) --no-print-directory home

# Verify a running Dagster webserver: code locations, daemon heartbeats, runs,
# schedule and sensor ticks (scripts/check.py). Default: the local make dev.
# Another webserver: make check CHECK_URL=http://host:port
CHECK_URL ?= http://127.0.0.1:$(DEV_PORT)
CHECK_HOURS ?= 24
check:
	uv run python scripts/check.py --url $(CHECK_URL) --hours $(CHECK_HOURS) $(CHECK_ARGS)

# --- The break-it lab: practice/ -------------------------------------------
lab:
	uv run python practice/lab.py $(or $(ARGS),list)

# Support tickets to diagnose by reading only: each folder's name and subject.
tickets:
	@for t in practice/tickets/*/; do \
		printf '%-38s %s\n' "$$(basename $$t)" "$$(head -1 $$t/ticket.md | sed 's/^# //')"; \
	done

# --- Prefect downstream of Dagster: src/starter_prefect/, prefect.yaml ------
# Every Prefect command gets PREFECT_API_URL explicitly. Without it, Prefect 3
# starts a temporary server for each command, and the UI shows nothing.
# PREFECT_API_URL is not exported to every target: only make dev passes it
# to Dagster, whose sensor treats "unset" as "Prefect not configured".
DEPLOYMENT ?= served
DAY ?= 2026-12-03
SENSOR_URL ?= http://127.0.0.1:$(DEV_PORT)
# (Prefect creates its home folder but not the folders above it.) The profile
# file names the local server too: in a terminal, `prefect server start` asks
# an interactive question when the active profile has no PREFECT_API_URL.
LOCAL_PROFILE_FILE = printf 'active = "local"\n\n[profiles.local]\nPREFECT_API_URL = "%s"\n' '$(LOCAL_PREFECT_API)'
PREFECT = mkdir -p $(PREFECT_HOME) && $(LOCAL_PROFILE_FILE) > $(PREFECT_HOME)/profiles.toml \
	&& PREFECT_API_URL=$(LOCAL_PREFECT_API) uv run --group prefect $(DOTENV)

# The server listens where make dev does (every interface under WSL, so a
# Windows browser can open the dashboard). The dashboard is told to call the
# API on localhost, the name that browser can reach.
LOCAL_PREFECT_HOST ?= $(DEV_HOST)
prefect-server:
	@echo "Prefect UI: http://localhost:$(LOCAL_PREFECT_PORT) (listening on $(LOCAL_PREFECT_HOST))"
	$(PREFECT) env PREFECT_UI_API_URL=http://localhost:$(LOCAL_PREFECT_PORT)/api \
		prefect server start --host $(LOCAL_PREFECT_HOST) --port $(LOCAL_PREFECT_PORT)

# The simple way: one process registers the deployment (with its event
# trigger) and runs every flow run as a subprocess of itself.
prefect-serve:
	$(PREFECT) python -m starter_prefect.serve

# The second way: a process work pool, the deployment from prefect.yaml and a
# worker. prefect.yaml reads PREFECT_PROJECT_DIR: where the worker runs the code.
PREFECT_PROJECT_DIR = $(CURDIR)
prefect-deploy:
	$(PREFECT) prefect work-pool create briefings --type process --overwrite
	$(PREFECT) prefect --no-prompt deploy --all

prefect-worker:
	$(PREFECT) prefect worker start --pool briefings

# A run by hand, without the handoff sensor (the flow still refuses a day
# Dagster has not published): make prefect-run DAY=2026-12-01 [DEPLOYMENT=worker]
# [PARAMS="-p fail_first_delivery=true -p require_approval=false"]
prefect-run:
	$(PREFECT) prefect deployment run daily-temperature-briefing/$(DEPLOYMENT) -p day=$(DAY) $(PARAMS)

# Answer a run paused for approval (the UI's Resume button does the same):
# make prefect-approve RUN=<flow run id> [APPROVE=false] [NOTE="..."]
prefect-approve:
	$(PREFECT) python -c "import sys; from prefect.flow_runs import resume_flow_run; \
		resume_flow_run(sys.argv[1], run_input={'approve': sys.argv[2] == 'true', 'note': sys.argv[3]})" \
		"$(RUN)" "$(or $(APPROVE),true)" "$(NOTE)"

# Remove a deployment AND its triggers. Deleting only the deployment (UI or
# prefect deployment delete) leaves its trigger behind, failing on every event.
prefect-forget:
	$(PREFECT) python -c "import sys; from prefect.client.orchestration import get_client; \
		c = get_client(sync_client=True).__enter__(); d = c.read_deployment_by_name(sys.argv[1]); \
		c.delete_resource_owned_automations(f'prefect.deployment.{d.id}'); c.delete_deployment(d.id); \
		print('deleted', sys.argv[1], 'and its triggers')" daily-temperature-briefing/$(DEPLOYMENT)

# Prefect fits its table to the terminal. When the output is not a terminal
# (a pipe, a log file) it assumes 80 columns and shortens states to "CO...",
# so give it 200 columns there.
prefect-runs:
	@if [ -t 1 ]; then $(PREFECT) prefect flow-run ls --limit 10; \
	else export COLUMNS=200; $(PREFECT) prefect flow-run ls --limit 10; fi

prefect-check:
	uv run python scripts/check_prefect.py --url $(LOCAL_PREFECT_API) \
		--deployment daily-temperature-briefing/$(DEPLOYMENT) --hours $(CHECK_HOURS) $(CHECK_ARGS)

# The old name: make dev does this by itself now.
dev-handoff: dev

# Start/stop the handoff sensor (it ships STOPPED) through a running Dagster
# webserver: make dev by default, another one with SENSOR_URL=http://host:port.
handoff-on:
	uv run python scripts/sensor.py --url $(SENSOR_URL) start temperatures_to_prefect

handoff-off:
	uv run python scripts/sensor.py --url $(SENSOR_URL) stop temperatures_to_prefect

# The automatic handoff in one command. Needs three things running: make dev,
# make prefect-server and make prefect-serve. It switches the sensor on,
# builds one day so there is something new to hand off, and waits until
# Prefect has started the briefing for it.
handoff-demo:
	@since=$$(date -u +%Y-%m-%dT%H:%M:%SZ); \
	$(MAKE) --no-print-directory handoff-on && \
	$(MAKE) --no-print-directory backfill DAYS=$(DAY) && \
	uv run python scripts/wait_for_handoff.py --url $(LOCAL_PREFECT_API) --day $(DAY) --since $$since
