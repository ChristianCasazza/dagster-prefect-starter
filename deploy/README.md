# Deploying this project: a real multi-process Dagster

`make dev` runs everything in one process tree on your laptop. A deployment
splits Dagster into its parts: a database, a code server, a webserver and a
daemon, each of which can fail on its own. This folder runs that layout in
containers so you can see the parts, watch a run move through them, and
break them on purpose.

- `compose.yaml`, `Dockerfile`, `dagster.yaml`, `workspace.yaml`, `.env.example`:
  the container stack (this page). **Run for real** with podman 4.9.3 and
  podman-compose 1.5.0 (rootless); the files are standard Compose and also
  target `docker compose`, which was not available to test.
- `check.py`: verify a running deployment (`make deploy-check`).
- `compose.prefect.yaml`, `check_prefect.py`, `sensor.py`: the optional
  Prefect side, its check, and a sensor on/off switch (see "Optional:
  Prefect downstream" below).
- `systemd/`: the same processes as three systemd services on one box
  (`systemd/README.md`; validated by hand, not installed).
- `kubernetes/`: values for the official Helm chart (`kubernetes/README.md`;
  validated against the chart's schema, not run on a cluster).

## Quick start

```bash
make deploy-up        # build the image, start postgres, usercode, webserver, daemon
make deploy-ps        # four containers, postgres and usercode "(healthy)"
make deploy-check     # locations, daemons, runs, ticks: prints OK, exits 0
make deploy-run-daily                 # submit daily_refresh
make deploy-run-day DAY=2026-12-03    # submit one day of temperatures_daily
make deploy-logs SERVICE=usercode     # runs execute here
open http://127.0.0.1:43117           # the UI (DEPLOY_UI_PORT)
make deploy-down      # remove the containers, keep the volumes
make deploy-clean     # ...and delete the volumes (run history and Parquet files)
```

`make deploy-up` copies `.env.example` to `deploy/.env` (gitignored) the
first time. The compose project is `dagster_builder_deploy`; every container,
volume and network it creates starts with that name. The UI is published on
`127.0.0.1:43117` only (`make deploy-up DEPLOY_UI_PORT=...` to change it);
nothing else is published. The Makefile uses `docker compose` when it works,
else `podman-compose` (`COMPOSE=...` to choose).

## The containers

| Service | Command | Role | Talks to |
|---|---|---|---|
| `postgres` | `postgres` (postgres:17-alpine) | runs, event logs (materializations, check results), schedule/sensor state, daemon heartbeats | nobody; everyone connects to it |
| `usercode` | `dagster code-server start -h 0.0.0.0 -p 4000 -m starter.definitions` | imports the project and serves it over gRPC; **runs execute here** as subprocesses | Postgres (from runs) |
| `webserver` | `dagster-webserver -h 0.0.0.0 -p 3000 -w workspace.yaml` | UI + GraphQL API; submits runs to the queue | Postgres, `usercode` over gRPC |
| `daemon` | `dagster-daemon run -w workspace.yaml` | schedules, sensors, the run queue, backfills, run monitoring | Postgres, `usercode` over gRPC |

One image (`Dockerfile`) serves the three Dagster containers: Python 3.13,
uv 0.9.18, `uv sync --frozen --no-dev --group deploy` from `uv.lock`, a
non-root user (uid 10001), `dagster.yaml` and `workspace.yaml` baked into
`DAGSTER_HOME=/opt/dagster/dagster_home`. Two named volumes: `pgdata`
(Postgres) and `data` (`DATA_ROOT=/opt/dagster/data`: the Parquet files
under `warehouse/` and the step logs under `compute_logs/`), mounted in all
three Dagster containers so the webserver can show step logs written by runs.

The webserver and daemon never import the project; they ask the code server.
That is why the workspace is a `grpc_server` entry
(`host: usercode, port: 4000, location_name: dagster_builder`), and why a
broken import shows up as a location error in the UI rather than a crashed
webserver.

## How a run flows

```
UI / CLI / schedule / sensor
   |  submit_run                       (webserver; or daemon for schedules and sensors)
   v
Postgres: run row, status QUEUED       (QueuedRunCoordinator)
   |  dequeue, at most 4 at a time     (daemon: QueuedRunCoordinatorDaemon "Launched 1 runs.")
   v
DefaultRunLauncher --gRPC StartRun--> usercode container
   |  new process: dagster api execute_run (one subprocess per step)
   v
steps write Parquet to /opt/dagster/data, events and the final status to Postgres
   |
   v
webserver reads Postgres and the step logs: SUCCESS / FAILURE in the UI
```

**Why the default run launcher.** `DefaultRunLauncher` asks the code server
to start the run as a subprocess of the `usercode` container: no access to
the container engine is needed, runs see the same environment and volume as
the code server, and it works the same under rootless podman and Docker. The
Docker docs' example uses `DockerRunLauncher` (one new container per run),
which needs the Docker socket mounted into the daemon and webserver; with
rootless podman that means exposing the user's podman socket to containers,
which is fragile and widens what a compromised container can do. Costs of
the default launcher, both seen in the break-it list below: restarting the
code server kills runs in progress, and run monitoring cannot see a run
whose process died, so such a run stays `STARTED` until you terminate it.
Per-run containers (Docker launcher) or pods (Kubernetes) remove both.

## How this differs from `make dev`

| | `make dev` (`dg dev`) | this stack |
|---|---|---|
| Processes | one command starts webserver, daemon and a code server as child processes | four containers, each started, restarted and logged on its own |
| Storage | SQLite files in `data/dagster_home` | Postgres; `dagster.yaml` says so explicitly |
| Code changes | reload from the UI or restart `dg dev` | rebuild the image and recreate the containers (`make deploy-up`) |
| Where runs execute | a subprocess of the code server `dg dev` started | a subprocess of the `usercode` container |
| Config | defaults | every instance setting written out in `dagster.yaml` |
| Failure | everything stops together | one part fails, the rest keeps running and reports it |

## Four layouts compared

| | `make dev` | one box, systemd (`systemd/`) | containers (this page) | Kubernetes (`kubernetes/`) |
|---|---|---|---|---|
| Processes | one `dg dev` tree | 3 services: code server, webserver, daemon | 4 containers (+ Postgres) | webserver, daemon, code-server Deployments, Postgres StatefulSet |
| Storage | SQLite under `DAGSTER_HOME` | Postgres on the box (SQLite possible) | Postgres container + volumes | Postgres (subchart or managed) + a PVC or object storage |
| Who launches runs | the code server `dg dev` started | the code-server unit (default launcher) | the `usercode` container (default launcher) | the daemon creates one Kubernetes Job per run |
| Choose it when | developing | one team, one machine, schedules must run unattended | you want isolation, reproducible images, the same thing on any host | several code locations or teams, per-run resources, a cluster already exists |

## Release routine

The habit: after every release, verify the deployment instead of assuming it
worked, and look at schedule and sensor **ticks** as well as runs. A schedule
whose evaluation fails launches no run, so it never appears as a failed run.

1. **Stop if runs are in progress.** `make deploy-check` shows `STARTED` in
   its runs line; wait, or terminate them knowingly. Recreating the code
   server kills them.
2. **Deploy.** `make deploy-up` (rebuild and recreate). Keep the previous
   image: tag it before you build, for example
   `podman tag localhost/dagster_builder_deploy:latest localhost/dagster_builder_deploy:previous`.
3. **Wait for the location to load** (`make deploy-ps` shows `usercode`
   healthy; the check reports `locations: dagster_builder loaded`).
4. **Run the check**: `make deploy-check` (`CHECK_HOURS=...` for the window,
   `CHECK_ARGS=--json` for JSON, `CHECK_URL=...` for another deployment,
   including `make dev` on `http://127.0.0.1:3000`).
5. **If it fails, roll back**: the previous image (re-tag `:previous` as
   `:latest` and `make deploy-up`, or check out the previous commit and
   `make deploy-up`), then check again.
6. **Check again later**: the same day, after the next scheduled ticks, and
   at the start of a month for schedules that only fire then.

`check.py` (standard library only) asks the webserver's GraphQL API for:
code locations and their load errors (first line and root cause), daemon
heartbeats, runs in the window by status (failed ones with job and
partition), schedule/sensor ticks in the window (failed ticks; RUNNING ones
with no tick), and which schedules/sensors are RUNNING or STOPPED. Exit 0:
no problem; 1: problems; 3: the webserver did not answer. Real output, the
healthy stack after `make deploy-run-daily` and `make deploy-run-day
DAY=2026-12-03` (recorded 2026-12-15):

```
locations: dagster_builder loaded
daemons heartbeating: 7
runs in the last 24h: SUCCESS 2
schedule daily_refresh_schedule           STOPPED ticks 0, failed 0
schedule temperatures_daily_schedule      STOPPED ticks 0, failed 0
sensor   failed_runs_to_file              STOPPED ticks 0, failed 0
sensor   serving_automation_sensor        STOPPED ticks 0, failed 0
sensor   temperatures_to_prefect          STOPPED ticks 0, failed 0
OK
```

The day's run had four steps, all SUCCESS: `temperatures_landing`,
`temperatures`, the key check, and `temperatures_published` (its
materialization for 2026-12-03 carries `dagster/row_count` 4 and the
file's `sha256`; read from the webserver's GraphQL API).

Two details it handles that the UI does not make obvious:

- Dagster reports a daemon as `healthy` until **30 minutes** after its last
  heartbeat (`DEFAULT_DAEMON_HEARTBEAT_TOLERANCE_SECONDS = 1800` in
  dagster 1.13.31). A daemon stopped two minutes ago still says healthy, so
  the check also flags any heartbeat older than 120 s (daemons beat every 30 s).
- A RUNNING schedule with no tick in the window is only a WARNING (its cron
  may not fall in the window); a RUNNING sensor with no tick is a PROBLEM
  (sensors tick about every 30 s). Tick counts look at the latest 100 ticks.

## Triage cheat-sheet

| Symptom | Read the logs of | Look for |
|---|---|---|
| UI does not load / HTTP 500 | `webserver` | `password authentication failed`, `could not translate host name "postgres"` |
| Location in error, "Reload" does not help | `usercode` | `Error while importing code`, `ModuleNotFoundError` |
| Location `UNAVAILABLE` | `usercode` (is it running?), then `webserver` | `Could not reach user code server. gRPC Error code: UNAVAILABLE` |
| Runs stay QUEUED | `daemon` | no `QueuedRunCoordinatorDaemon - Launched N runs.`; container stopped |
| Run fails | the run's page in the UI, then `usercode` | the step's error; `DagsterLaunchFailedError` in `daemon` if it never started |
| Schedule did not run | `daemon` | `SchedulerDaemon - Evaluating schedule ...` lines; none means STOPPED or daemon down |
| Everything errors at once | `postgres` | `FATAL`, `database system is shutting down` |

Commands (podman; replace `podman` with `docker` and `podman-compose` with
`docker compose` on Docker):

```bash
make deploy-ps                                     # cd deploy && podman-compose -f compose.yaml ps
make deploy-logs SERVICE=daemon                    # last 100 lines of one service
podman logs -f --since 10m dagster_builder_deploy_daemon_1
podman exec -it dagster_builder_deploy_webserver_1 bash          # a shell next to the webserver
podman exec dagster_builder_deploy_webserver_1 dagster run list -w /opt/dagster/dagster_home/workspace.yaml
podman exec dagster_builder_deploy_usercode_1 ls -R /opt/dagster/data/warehouse
podman inspect dagster_builder_deploy_usercode_1 --format '{{.State.Status}} {{.State.Health.Status}} restarts={{.RestartCount}} image={{.Image}}'
podman volume inspect dagster_builder_deploy_data --format '{{.Mountpoint}}'
make deploy-psql                                   # then: select run_id, status from runs order by id desc limit 5;
```

`podman inspect ... {{.Image}}` answers "is this container on the image I
just built?" (see break-it 4).

## Break it

Each of these was done on the running stack; the quoted lines are the real
ones (timestamps and local paths trimmed). Restore after each one.

**1. Stop the daemon, then launch a run.**
`podman-compose -f compose.yaml stop daemon`, then `make deploy-run-daily`.
The run is created and stays `QUEUED`: nothing takes runs off the queue.
For the first 30 minutes the UI still calls the daemons healthy; the check
does not:

```
runs in the last 24h: QUEUED 1, SUCCESS 4
PROBLEM daemon QUEUED_RUN_COORDINATOR: last heartbeat 154s ago
PROBLEM daemon SCHEDULER: last heartbeat 172s ago
UNHEALTHY
```

Restore: `podman-compose -f compose.yaml start daemon`; within seconds the
daemon logs `QueuedRunCoordinatorDaemon - Launched 1 runs.`

**2. Stop the code server.** `podman-compose -f compose.yaml stop usercode`.
The webserver logs `Received LocationStateChangeEventType.LOCATION_ERROR
event for location dagster_builder` and the check says:

```
PROBLEM location dagster_builder: dagster._core.errors.DagsterUserCodeUnreachableError: Could not reach user code server. gRPC Error code: UNAVAILABLE
```

with `details = "errors resolving usercode:4000: ... Domain name not found"`
in the webserver log (a stopped container's name no longer resolves). A run
launched seconds earlier was executing inside `usercode`: it was killed and
stayed `STARTED` after the restart, because the default launcher cannot
report a dead run worker. Terminating it with the safe policy fails
(`Could not find a server for run ...`); mark it canceled instead, from the
UI's Terminate dialog or:

```bash
curl -s -H 'Content-Type: application/json' http://127.0.0.1:43117/graphql \
  -d '{"query":"mutation { terminateRun(runId: \"<run id>\", terminatePolicy: MARK_AS_CANCELED_IMMEDIATELY) { __typename } }"}'
```

Restore: `podman-compose -f compose.yaml start usercode`.

**3. Wrong Postgres password.** Change the password the Dagster containers
use, as if it had been "rotated" in `deploy/.env` only:
`DAGSTER_POSTGRES_PASSWORD=rotated-but-db-not-updated podman-compose -f compose.yaml up -d`.
Postgres keeps the password it was initialised with (it is stored in the
`pgdata` volume; `POSTGRES_PASSWORD` is read only on first start). The
webserver and daemon restart in a loop; `usercode` stays healthy because
the code server does not connect to Postgres until a run starts:

```
postgres:  FATAL:  password authentication failed for user "dagster_local"
postgres:  DETAIL:  Connection matched file "/var/lib/postgresql/data/pg_hba.conf" line 128: "host all all all scram-sha-256"
webserver: sqlalchemy.exc.OperationalError: (psycopg2.OperationalError) connection to server at "postgres" (...), port 5432 failed: FATAL:  password authentication failed for user "dagster_local"
check:     PROBLEM cannot query http://127.0.0.1:43117/graphql: [Errno 104] Connection reset by peer
```

Restore: `podman-compose -f compose.yaml up -d` with the original value. To
really change the password: `ALTER ROLE` in `make deploy-psql` first, then
`deploy/.env`.

**4. An image with a broken import.** Add `import boto3` (not installed) to
`src/starter/defs/landing/seeds.py` and `make deploy-up`. The code server
container stays up and even healthy: the code-server proxy is running and
serves the load error to whoever asks.

```
usercode:  dagster.code_server - ERROR - Error while importing code
usercode:  ModuleNotFoundError: No module named 'boto3'
check:     PROBLEM location dagster_builder: dagster._core.errors.DagsterUserCodeLoadError: Error occurred during the loading of Dagster definitions in <- cause: ModuleNotFoundError: No module named 'boto3'
```

A trap found while doing this: with podman-compose 1.5.0, `up -d` after a
rebuild (even `up -d --force-recreate --no-deps usercode`) restarted the
existing container on the **old** image, so the break did not show at all;
`podman inspect ... {{.Image}}` gave it away. `make deploy-up` therefore
runs `up -d --force-recreate` for the whole stack. Restore: remove the
import, `make deploy-up`.

**5. Stop Postgres mid-run.** Queue seven days (`make deploy-run-day DAY=...`
for 2026-12-01 to 07), and stop Postgres as the daemon starts launching:
`podman stop -t 2 dagster_builder_deploy_postgres_1`. Result: three days
SUCCESS (finished before), three FAILURE, one stuck in STARTING.

```
usercode:  WARNING:root:Retrying failed database connection: (psycopg2.OperationalError) connection to server at "postgres" (...), port 5432 failed: FATAL:  the database system is shutting down
usercode:  psycopg2.OperationalError: could not translate host name "postgres" to address: Name or service not known
daemon:    dagster._core.errors.DagsterLaunchFailedError: Error during RPC setup for executing run: dagster_postgres.utils.DagsterPostgresException: too many retries for DB connection
check:     PROBLEM cannot query http://127.0.0.1:43117/graphql: HTTP Error 500: Internal Server Error
```

After `podman start dagster_builder_deploy_postgres_1`, the failed days are
listed by the check (`PROBLEM run failed: temperatures_daily [2026-12-06] (708c9ccb)`),
and run monitoring failed the stuck one on its own:
`MonitoringDaemon - Run timed out due to taking longer than 180 seconds to start.`
Re-run the failed days (`make deploy-run-day DAY=...`).

**6. A schedule turned on while the daemon is down.** Stop the daemon, then
`podman exec dagster_builder_deploy_webserver_1 dagster schedule start daily_refresh_schedule -w /opt/dagster/dagster_home/workspace.yaml`.
It answers `Started schedule daily_refresh_schedule` and the UI shows it
RUNNING, but nothing evaluates it: the check shows the schedule RUNNING and
every daemon `last heartbeat ...s ago`. Restore: start the daemon. A
schedule whose cron time passed while the daemon was down is evaluated when
it comes back (catch-up, up to `max_catchup_runs`, default 5).

**Bonus: a schedule whose evaluation fails.** A `@dg.schedule` that reads
`os.environ["REFRESH_REGION"]`, which the code server's container does not
set. The daemon evaluates the tick and fails it, and **no run is created**,
so the runs list has nothing failed:

```
daemon:  SchedulerDaemon - Evaluating schedule `regional_refresh_schedule` at 2026-12-14 06:00:00 +0000
daemon:  SchedulerDaemon - ERROR - Scheduler daemon caught an error for schedule regional_refresh_schedule
daemon:  KeyError: 'REFRESH_REGION'
check:   runs in the last 24h: CANCELED 1, SUCCESS 5
check:   schedule regional_refresh_schedule        RUNNING ticks 1, failed 1
check:   PROBLEM schedule regional_refresh_schedule: 1 failed tick(s), latest: dagster._core.errors.ScheduleExecutionError: Error occurred during the evaluation of schedule regional_refresh_schedule <- cause: KeyError: 'REFRESH_REGION'
```

## Optional: Prefect downstream (`compose.prefect.yaml`)

Dagster owns the data, Prefect the actions on it (`src/starter_prefect/README.md`). The
second compose file adds three containers to the same project, and one
setting to a Dagster container:

| Service | Command | Role |
|---|---|---|
| `prefect-postgres` | `postgres` (postgres:17-alpine) | Prefect's own database, not Dagster's; Prefect needs PostgreSQL 14.9+ and the `pg_trgm` extension, which its first migration creates |
| `prefect-server` | `prefect server start --host 0.0.0.0 --port 4200` | API, UI and background services (triggers, scheduler, ...); UI on `127.0.0.1:47232` (`DEPLOY_PREFECT_PORT`) |
| `prefect-flows` | `python -m starter_prefect.serve` | the served briefing flow: registers the deployment and its event trigger, runs each flow run as a subprocess |
| `usercode` (changed) | | gets `PREFECT_API_URL=http://prefect-server:4200/api`; sensors execute in the code server |

The Prefect image is built from the same `Dockerfile` and `uv.lock` with
`EXTRA_GROUPS=--group prefect` (`localhost/dagster_builder_prefect`); the
Dagster image stays without Prefect, since the sensor uses only the standard
library. `prefect-flows` mounts the Dagster `data` volume **read-only** and
writes briefings to its own volume, `actions`. Telemetry is off in both
Prefect containers. Placeholder credentials as in `.env.example`.

```bash
make deploy-prefect-up       # build both images, start all seven containers
make handoff-on SENSOR_URL=http://127.0.0.1:43117   # the sensor ships STOPPED
make deploy-run-day DAY=2026-12-03
make deploy-prefect-check    # check.py, then check_prefect.py; exit 1 if either finds a problem
make deploy-prefect-logs SERVICE=prefect-flows
make deploy-prefect-clean    # down -v: both databases, Parquet files, briefings
```

Bring it down with `deploy-prefect-down`/`-clean`, not `deploy-down`, which
only knows `compose.yaml`.

```
make deploy-run-day ---> run in usercode ---> landing, clean, key check, temperatures_published (Postgres, data volume)
daemon asks usercode to evaluate temperatures_to_prefect (every 30 s)
   usercode --POST http://prefect-server:4200/api/events--> event dagster.temperatures.day_ready
prefect-server: trigger matches -> creates a flow run of daily-temperature-briefing/served
prefect-flows polls, starts the run: reads /opt/dagster/data (ro), writes /opt/dagster/actions
```

Real output of `make deploy-prefect-check` after `make deploy-prefect-up`,
`make handoff-on SENSOR_URL=http://127.0.0.1:43117` and `make deploy-run-day
DAY=2026-12-03` (recorded 2026-12-15, from a fresh clone):

```
locations: dagster_builder loaded
daemons heartbeating: 7
runs in the last 24h: SUCCESS 3
schedule daily_refresh_schedule           STOPPED ticks 0, failed 0
schedule temperatures_daily_schedule      STOPPED ticks 0, failed 0
sensor   failed_runs_to_file              STOPPED ticks 0, failed 0
sensor   serving_automation_sensor        STOPPED ticks 0, failed 0
sensor   temperatures_to_prefect          RUNNING ticks 2, failed 0
OK

prefect server: 3.9.8
deployment: READY, pool none
handoff events in the last 24h: 1
flow runs in the last 24h: Completed 1
OK
```

On the way, `make deploy-logs SERVICE=usercode` showed the sensor's
`2026-12-03: sent event dagster.temperatures.day_ready`, and
`make deploy-prefect-logs SERVICE=prefect-flows` the flow reading the day
that run had just published:

```
Task run 'load_day-47f' - 2026-12-03: 4 rows, published by Dagster run cae984a2-e5e7-4b12-b029-1fa3645e7b52
Flow run 'myrtle-lorikeet' - 2026-12-03: 4 cities, 0 flagged
Task run 'deliver-281' - Finished in state Completed()
Flow run 'myrtle-lorikeet' - Finished in state Completed()
```

`check_prefect.py` (standard library) asks the Prefect REST API for: the
deployment (exists, paused, READY = a served process or worker polled it
recently), an enabled trigger running it, ONLINE workers for a work-pool
deployment, handoff events and failed automation actions in the window, the
deployment's flow runs by state (Failed/Crashed, Late, Scheduled or Pending
for over 5 minutes are problems; Paused is a warning), failed tasks inside
Completed runs, and more handoff events than runs. Its unit tests use
canned answers (`tests/test_deploy_check_prefect.py`).

### The handoff's failure modes

Each was caused on the running stack or on the local `make` setup; the
lines are real.

**Prefect server down.** `podman stop dagster_builder_deploy_prefect-server_1`,
then a day materialized. The sensor's tick **fails** (it raises, so the
day is not consumed) and the Dagster check shows it:

```
PROBLEM sensor temperatures_to_prefect: 1 failed tick(s), latest: dagster._core.errors.SensorExecutionError: Error occurred during the execution of evaluation_fn for sensor temperatures_to_prefect <- cause: socket.gaierror: [Errno -2] Name or service not known
PROBLEM cannot query http://127.0.0.1:47232/api: <urlopen error [Errno 111] Connection refused>
```

After `podman start`, the next tick handed the waiting day off
(`Handed off to Prefect: 2026-12-05.`). Events carry an id derived from
(Dagster run, day); the server ignored a repeated id (verified: posting
the same event twice gave one event and one run), so a tick that fails
halfway and is retried does not start a second run.

**Served flow down.** `podman stop dagster_builder_deploy_prefect-flows_1`,
then a day materialized: the trigger still creates the run, nobody takes
it. Stopping a served process also pauses its deployment (which in Prefect
3.9.8 stops schedules, not triggers):

```
PROBLEM deployment daily-temperature-briefing/served is NOT_READY: no served process or worker has polled it since 2026-12-14T21:03:36.766410Z
PROBLEM run Late for 23s: ambrosial-goose [2026-12-04]: nothing is picking it up
WARNING deployment daily-temperature-briefing/served is paused (schedules only: triggers still run)
```

After `podman start`, the Late run was picked up and completed.

**A run waiting for approval.** 2026-12-05 has frost in Berlin, so its run
paused: `WARNING run Paused, waiting for approval: married-zebra [2026-12-05]`.
`make prefect-approve LOCAL_PREFECT_PORT=47232 RUN=<id> APPROVE=false NOTE=...`
rejected it: `Cancelled | Briefing for 2026-12-05 rejected: ...`, nothing in
the outbox. Restarting `prefect-flows` while a run is paused kills it
(Crashed), so answer it first.

**Sensor off, or not configured.** Both look like "Dagster finished, Prefect
did nothing". `check.py` shows `STOPPED ticks 0` for the first; for the
second (no `PREFECT_API_URL` in `usercode`, e.g. the stack started with
`make deploy-up`) every tick is skipped with `Prefect not configured:
PREFECT_API_URL is not set where this code location runs.` and nothing is
consumed. Lab scenarios 13 to 21 (`practice/`) cover these and more:
trigger mismatch, workers on the wrong pool, the temporary server,
unawaited futures, a day Dagster has not published, a re-run whose check failed.

**Deleting a deployment leaves its trigger.** `prefect deployment delete`
(or the UI) removes the deployment; its trigger automation stays and fails
on every event (`PROBLEM 1 automation action(s) failed, latest: Unexpected
status from 'run-deployment' action: 404`). `make prefect-forget` deletes
both.

## Secrets and environment variables

- **Scope secrets to the container that needs them.** Only the process that
  runs the code (here `usercode`, and with per-run containers or pods, the
  runs) needs an API key; the webserver and daemon need only the Postgres
  credentials. Each code location in its own code-server container can get
  its own credentials, which is one good reason to split locations.
- **List the variables per container** (`environment:` in `compose.yaml`,
  `Environment`/`EnvironmentFile` in systemd, `env`/`envSecrets` in Helm)
  rather than passing the whole host environment through. Then "which
  settings does this process have?" has an answer you can read in one file,
  and a variable missing from one container (bonus break above) is found by
  reading, not by guessing.
- `deploy/.env` holds local-only placeholders. Anything real goes in a secret
  store or an untracked env file with restricted permissions, never in git.

## How this was verified

On 2026-12-14, podman 4.9.3 rootless (cgroups v2, netavark), podman-compose
1.5.0; Docker 29.1.3 was present without the compose plugin, so
`docker compose` was not tested. Every key in `dagster.yaml` was checked
against the installed dagster 1.13.31 / dagster-postgres 0.29.31 (config
schema and `DagsterInstance` loading) and against the official Docker Compose
deployment docs and their example. With the stack up: the UI answered HTTP 200
on `127.0.0.1:43117`; `daily_refresh` and `temperatures_daily` partition
`2026-12-03` were submitted with `dagster job launch` inside the webserver
container and finished SUCCESS, writing seven Parquet files under
`/opt/dagster/data/warehouse`; `daily_refresh_schedule` was started and the
daemon evaluated a tick and launched its run
(`SchedulerDaemon - Evaluating schedule daily_refresh_schedule at ... 06:00:00`,
`Completed scheduled launch of run ...`). Because the cron is 06:00 UTC, the
schedule's recorded start time was moved back a day through the instance
API so that the daemon had a missed tick to catch up on; that was a
verification shortcut, not something to do on a real deployment.

`check.py` was also run against `make dev` (on another port, in a scratch
copy: `locations: dagster_builder loaded`, `daemons heartbeating: 6`, `OK`,
exit 0) and against the hand-started systemd layout (`deploy/systemd/README.md`).
Its unit tests (`tests/test_deploy_check.py`) use canned GraphQL answers.
Every GraphQL field it asks for was checked by introspecting the running
1.13.31 webserver.

The Prefect side, on 2026-12-14 with prefect 3.9.8: `make deploy-prefect-up`
built both images and started seven containers; the usercode container
has `PREFECT_API_URL` set and no Prefect installed (`ModuleNotFoundError: No
module named 'prefect'`). With the sensor started through `deploy/sensor.py`,
`make deploy-run-day DAY=2026-12-03` led to the event, a Completed flow run
and `briefings/2026-12-03.md` and `outbox/2026-12-03.md` in the `actions`
volume; writing to the read-only data mount from `prefect-flows` failed
(`Read-only file system`). The server-down, flows-down and approval cases
above were caused on that stack (the others locally and in the lab), and `make deploy-prefect-clean` removed its containers,
volumes and network; the other containers on the machine were unchanged.
Every REST path `check_prefect.py` uses was called against the running
3.9.8 server.

Run again on 2026-12-15, after `temperatures_published` and the run-failure
sensor were added, from a fresh clone and with this repository's make
targets only: `deploy-up`, `deploy-ps`, `deploy-check`, `deploy-run-daily`,
`deploy-run-day`, `deploy-logs`, then `deploy-prefect-up`, `handoff-on`,
`deploy-run-day`, `deploy-prefect-check`, `deploy-prefect-logs` (outputs
above), then `deploy-prefect-clean` and `deploy-clean`. Afterwards no
container, volume or network named `dagster_builder_deploy*` remained and
nothing listened on 43117 or 47232. The break-it cases above were not
repeated.
