.PHONY: help install home dev check-defs materialize backfill query test lint format clean-data \
	deploy-env deploy-build deploy-up deploy-down deploy-clean deploy-ps deploy-logs deploy-psql \
	deploy-run-daily deploy-run-day deploy-check lab

# Optional local settings (see .env.example); every variable set in .env is
# exported to the commands below. Nothing in it is needed to run the starter.
-include .env
export

DATA_ROOT ?= $(CURDIR)/data
# Dagster requires an absolute DAGSTER_HOME.
DAGSTER_HOME ?= $(abspath $(DATA_ROOT))/dagster_home
export DATA_ROOT DAGSTER_HOME

# Where the UI listens. On WSL, a Windows browser may not reach 127.0.0.1:
# set DEV_HOST=0.0.0.0 in .env (or run make dev DEV_HOST=0.0.0.0).
DEV_HOST ?= 127.0.0.1
DEV_PORT ?= 3000

PARTITIONS = africa asia europe north_america oceania south_america
SQL ?= SELECT * FROM '$(DATA_ROOT)/warehouse/capital_cities.parquet'

help:
	@echo "make install      uv sync, a local Dagster instance, .env from .env.example"
	@echo "make dev          Dagster UI on http://localhost:$(DEV_PORT) (DEV_HOST=0.0.0.0 on WSL)"
	@echo "make check-defs   load the definitions (dg check defs)"
	@echo "make materialize  run the daily job, then every partition of cities_by_continent"
	@echo "make backfill     run temperatures_daily for every day (DAYS=\"2026-12-03 ...\")"
	@echo "make query        query the Parquet output with DuckDB (SQL=\"...\")"
	@echo "make test         pytest"
	@echo "make lint         ruff check + ruff format --check"
	@echo "make format       ruff format + ruff check --fix"
	@echo "make clean-data   delete $(DATA_ROOT) (outputs and run history), recreate an empty instance"
	@echo ""
	@echo "Deployment in containers (deploy/README.md), with $(or $(COMPOSE),no compose tool found):"
	@echo "make deploy-up    build the image, start postgres, usercode, webserver, daemon"
	@echo "                  UI on http://127.0.0.1:$(DEPLOY_UI_PORT)"
	@echo "make deploy-ps    container status   make deploy-logs [SERVICE=daemon]"
	@echo "make deploy-run-daily / deploy-run-day [DAY=2026-12-03]  submit runs to the stack"
	@echo "make deploy-check verify locations, daemons, runs, schedule/sensor ticks (CHECK_URL, CHECK_HOURS)"
	@echo "make deploy-psql  psql in the postgres container"
	@echo "make deploy-down  stop and remove the containers (volumes kept)"
	@echo "make deploy-clean remove the containers and delete the stack's two volumes"
	@echo ""
	@echo "make lab          the break-it lab (practice/README.md): make lab ARGS=\"start 1\""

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

dev: home
	uv run dg dev --host $(DEV_HOST) --port $(DEV_PORT)

check-defs: home
	uv run dg check defs

materialize: home
	uv run dg launch --job daily_refresh
	@for p in $(PARTITIONS); do uv run dg launch --assets cities_by_continent --partition $$p || exit 1; done

# One run of temperatures_daily per day, the way a backfill launched from the
# UI runs. Default: every day of the partitions definition; pick days with
# make backfill DAYS="2026-12-03 2026-12-04".
backfill: home
	@days="$(DAYS)"; [ -n "$$days" ] || days=$$(uv run python -c \
		"from starter.defs.landing.temperatures import DAYS; print(*DAYS.get_partition_keys())"); \
	for d in $$days; do uv run dg launch --job temperatures_daily --partition $$d || exit 1; done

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

# --- Deployment in containers: deploy/ -------------------------------------
# Docker Compose if it is installed, else podman-compose. Override with
# COMPOSE="docker compose" or COMPOSE=podman-compose. Everything runs from
# deploy/, so deploy/.env is the compose variables file.
COMPOSE ?= $(shell if docker compose version >/dev/null 2>&1; then echo docker compose; \
	elif command -v podman-compose >/dev/null 2>&1; then echo podman-compose; fi)
DEPLOY_UI_PORT ?= 43117
DAY ?= 2026-12-03
export DEPLOY_UI_PORT
DC = cd deploy && $(COMPOSE) -f compose.yaml
DAGSTER_IN_STACK = $(DC) exec -T webserver dagster

deploy-env:
	@[ -n "$(COMPOSE)" ] || { echo "No docker compose or podman-compose found"; exit 1; }
	@if [ ! -f deploy/.env ]; then cp deploy/.env.example deploy/.env && echo "Created deploy/.env"; fi

deploy-build: deploy-env
	$(DC) build usercode

# --force-recreate: podman-compose 1.5 otherwise restarts the old containers
# after a rebuild, still on the previous image.
deploy-up: deploy-build
	$(DC) up -d --force-recreate
	@echo "Dagster UI: http://127.0.0.1:$(DEPLOY_UI_PORT)"

deploy-down: deploy-env
	$(DC) down

# Also deletes the run history (pgdata) and the Parquet outputs (data).
deploy-clean: deploy-env
	$(DC) down -v

deploy-ps: deploy-env
	$(DC) ps

deploy-logs: deploy-env
	$(DC) logs --tail=100 $(SERVICE)

deploy-psql: deploy-env
	$(DC) exec postgres sh -c 'psql -U "$$POSTGRES_USER" -d "$$POSTGRES_DB"'

# Submitted through the instance: queued, then launched by the daemon.
# Verify the deployment: locations, daemons, runs and ticks (deploy/check.py).
# Against make dev: make deploy-check CHECK_URL=http://127.0.0.1:3000
CHECK_URL ?= http://127.0.0.1:$(DEPLOY_UI_PORT)
CHECK_HOURS ?= 24
deploy-check:
	uv run python deploy/check.py --url $(CHECK_URL) --hours $(CHECK_HOURS) $(CHECK_ARGS)

deploy-run-daily: deploy-env
	$(DAGSTER_IN_STACK) job launch -w /opt/dagster/dagster_home/workspace.yaml -j daily_refresh

deploy-run-day: deploy-env
	$(DAGSTER_IN_STACK) job launch -w /opt/dagster/dagster_home/workspace.yaml -j temperatures_daily \
		--tags '{"dagster/partition": "$(DAY)"}'

# --- The break-it lab: practice/ -------------------------------------------
lab:
	uv run python practice/lab.py $(ARGS)
