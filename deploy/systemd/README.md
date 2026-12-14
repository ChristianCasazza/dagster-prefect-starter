# One Linux box with systemd

The simplest real production layout: the same three Dagster processes as
the compose stack, as three systemd services on one machine, with Postgres
on the same machine. Paths use the placeholder `/srv/dagster-builder`; the
service user is `dagster`.

> **What was validated, and what was not.** The units were **not installed**
> as services anywhere: no `systemctl`, no `sudo`. They were checked with
> `systemd-analyze verify` (systemd 255) on copies with the placeholders
> filled in (exit 0, no warnings). Then the three `ExecStart=` commands were
> started by hand, exactly as written except for the path and the ports
> (4266 -> 43166, 3000 -> 43119, Postgres in a throwaway container on
> 43118), with the units' `EnvironmentFile=` values and `WorkingDirectory=`,
> and this `dagster.yaml` and `workspace.yaml`. The UI answered,
> `deploy/check.py` reported `OK`, `daily_refresh` ran to SUCCESS and wrote
> its Parquet files, and the code server was killed and restarted while the
> sensor was running (see "Restarts" below). `User=`, `Restart=` and the
> ordering were not exercised, because nothing ran under systemd.

| File | Install as |
|---|---|
| `dagster-builder-codeserver.service` | `/etc/systemd/system/` |
| `dagster-builder-webserver.service` | `/etc/systemd/system/` |
| `dagster-builder-daemon.service` | `/etc/systemd/system/` |
| `dagster.yaml` | `/srv/dagster-builder/home/dagster.yaml` (`DAGSTER_HOME`) |
| `workspace.yaml` | `/srv/dagster-builder/home/workspace.yaml` |
| `dagster.env.example` | `/srv/dagster-builder/dagster.env` (real values, mode 0640) |

## What each unit does

- **codeserver**: `dagster code-server start -h 127.0.0.1 -p 4266 -m starter.definitions`.
  Imports the project and answers gRPC on localhost only. With the default
  run launcher, every run is a subprocess of this unit, so `DATA_ROOT` and
  any API keys belong in its environment, and restarting it kills runs in
  progress.
- **webserver**: `dagster-webserver -h 127.0.0.1 -p 3000 -w workspace.yaml`.
  UI and GraphQL; never imports the project. Put a reverse proxy with
  authentication in front of it before opening it beyond localhost.
- **daemon**: `dagster-daemon run -w workspace.yaml`. Schedules, sensors,
  the run queue, run monitoring. Exactly one per instance.

`After=`/`Wants=` start the code server first; `After=postgresql.service`
orders them behind a local Postgres when there is one (harmless otherwise).

## Storage: why Postgres

The Dagster docs page "Deploying Dagster as a service" does not say which
storage to use for this layout, and the instance configuration page lists
SQLite (the default, what `make dev` uses) and Postgres without ranking them.
This example uses **Postgres** because it is what every other Dagster
deployment guide uses, it lets the webserver, the daemon and runs write
concurrently, and moving to containers or Kubernetes later keeps the run
history (point the new deployment at the same database). SQLite in
`DAGSTER_HOME` does work on one box (it is how `make dev` runs); choose it
only for a box where losing the history is acceptable.

## Install

```bash
sudo useradd --system --create-home --home-dir /srv/dagster-builder dagster
sudo -u dagster git clone <your fork> /srv/dagster-builder/app
cd /srv/dagster-builder/app && sudo -u dagster uv sync --frozen --no-dev --group deploy
sudo -u dagster mkdir -p /srv/dagster-builder/home /srv/dagster-builder/data
sudo cp deploy/systemd/dagster.yaml deploy/systemd/workspace.yaml /srv/dagster-builder/home/
sudo install -m 0640 -g dagster deploy/systemd/dagster.env.example /srv/dagster-builder/dagster.env
sudoedit /srv/dagster-builder/dagster.env            # the real Postgres password
# Postgres: create the role and database named in dagster.env.
sudo cp deploy/systemd/dagster-builder-*.service /etc/systemd/system/
sudo systemctl daemon-reload
sudo systemctl enable --now dagster-builder-codeserver dagster-builder-webserver dagster-builder-daemon
make deploy-check CHECK_URL=http://127.0.0.1:3000     # on the box
```

## Releasing a new version

1. Check nothing is running (`deploy/check.py` shows `STARTED` runs; the UI's
   Runs page). A code-server restart kills runs in progress.
2. `git pull` (or check out the release tag) and
   `uv sync --frozen --no-dev --group deploy`.
3. `systemctl restart dagster-builder-codeserver`. This is the only
   restart a code change needs: the webserver and daemon reload the location
   when the server comes back.
4. Restart `dagster-builder-webserver` and `dagster-builder-daemon` only
   when `dagster` itself was upgraded, or `dagster.yaml`/`workspace.yaml`
   or `dagster.env` changed.
5. `make deploy-check CHECK_URL=http://<box>:3000`. If it fails: check out
   the previous commit, sync, restart the code server, check again.
6. Check again later the same day, and on the first of the month for
   monthly schedules (see the release routine in `deploy/README.md`).

## Triage

```bash
systemctl status dagster-builder-codeserver dagster-builder-webserver dagster-builder-daemon
journalctl -u dagster-builder-codeserver -f          # import errors, runs' warnings
journalctl -u dagster-builder-daemon --since "1 hour ago"
journalctl -u dagster-builder-webserver -n 200
```

| Symptom | Look at |
|---|---|
| UI shows the location in error | `journalctl -u dagster-builder-codeserver`: the import traceback |
| Runs stay QUEUED, schedules never tick | `systemctl status dagster-builder-daemon` |
| UI does not load at all | `journalctl -u dagster-builder-webserver`: usually Postgres (`password authentication failed`) |
| A unit restarts every 5 s | `systemctl status` shows `activating (auto-restart)`; the journal shows why |

**Restarts.** While the code server restarts, the webserver and daemon log
`Could not reach user code server ... UNAVAILABLE` / `failed to connect to
all addresses ... Connection refused` and the UI marks the location in
error. That is expected for the seconds it takes to come back. Observed in
the validation above: during a 75-second outage the daemon simply skipped
the location (the running sensor recorded no ticks, and **no failed tick**),
then resumed ticking once the server was back. An evaluation that is
already talking to the server at the moment it goes away could instead end
as one failed tick followed by a normal one; that case was not reproduced
here, so treat a single failed tick during a release as worth a look, and
repeated failed ticks as a real problem. Runs that
were executing inside the old code server are killed; with this layout's
default run launcher they stay `STARTED` until you terminate them (see
`deploy/README.md`, break-it 2).
