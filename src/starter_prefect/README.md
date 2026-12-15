# Prefect downstream of Dagster (optional)

The two have different jobs here. **Dagster owns the data**: it builds and
guards the curated tables (`src/starter/`). **Prefect owns the actions**
downstream of that data: things that happen in the world because a table
is ready. Rule of thumb: if the output is a dataset others will query, it is
a Dagster asset; if the output is an action in the world (a message, a
report sent, a ticket, a call to someone else's API), it is a Prefect flow.
Prefect only reads Dagster's files and writes to its own folder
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
  `serve.py` serves it with its event trigger; `prefect.yaml` (repository
  root) deploys the same flow to a work pool.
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
  then knows who listens). Chapter 15 of `docs/guide/index.html` explains the
  choices.
- **When a run fails**: the flow has `on_failure=[record_failure]`, a *state
  hook* that Prefect calls in the flow's process when the run ends Failed (an
  exception such as `NotPublished`, or a pause nobody answered). It appends
  one line to `data/actions/failed_runs.log`; a real one would post to Slack
  or page someone. A Cancelled run (a rejected approval) does not call it;
  Prefect has `on_cancellation` and `on_crashed` for those states.
- **No flow timeout, on purpose**: Prefect's flow `timeout_seconds` keeps
  counting while the run is paused for approval. Tried on 3.9.8: a flow with
  `timeout_seconds=4` that paused ended `TimedOut` after 4 s (`Flow run
  exceeded timeout of 4.0 second(s)`). A flow timeout here would have to
  exceed the hour the approval may take, and a shorter one would silently
  cut approvals short. A step that can hang gets `@task(timeout_seconds=...)`.
- **Install**: `uv sync --group prefect` (Prefect 3.9.8, in the same
  environment as Dagster 1.13.31; the `prefect-*` targets do it). Without the
  group, everything else works and the Prefect tests are skipped.

## Run it

```bash
make prefect-server       # terminal 1: Prefect API and UI on http://localhost:47231
make prefect-serve        # terminal 2: the served flow and its event trigger
make dev                  # terminal 3: the Dagster UI (it knows where Prefect is)
make handoff-demo         # switch the sensor on, build one day, wait for its briefing
```

| Target | What it does |
|---|---|
| `make prefect-server` | Prefect API and UI on `http://localhost:47231` (listens where `make dev` does); its database and home in `data/prefect_home` |
| `make prefect-serve` | the simple way: one process registers the deployment with its trigger and runs the flow |
| `make prefect-deploy` / `make prefect-worker` | the second way: process work pool `briefings`, `prefect.yaml`, a worker |
| `make handoff-demo` | the automatic handoff in one command: `make handoff-on`, `make backfill DAYS=$(DAY)`, then wait for the briefing run |
| `make handoff-on` / `make handoff-off` | `make dev` points the sensor at Prefect; then switch the sensor on |
| `make prefect-run DAY=...` / `prefect-runs` / `prefect-approve RUN=<id>` | a run by hand (still only for a published day), recent runs, answer a paused run |
| `make prefect-check` | the Prefect side of the handoff (`scripts/check_prefect.py`). It reports UNHEALTHY while any flow run in its window (`CHECK_HOURS`, default 24) is Failed, including one you failed on purpose; a Paused run is only a WARNING |
| `make prefect-forget DEPLOYMENT=served` | delete a deployment and its trigger (deleting only the deployment leaves the trigger) |

Every Prefect target sets `PREFECT_API_URL` explicitly: without it a Prefect
client starts a temporary server of its own and the UI shows nothing. The
Makefile also keeps `PREFECT_HOME` in `data/` (never `~/.prefect`), turns
Prefect's telemetry off (`PREFECT_SERVER_ANALYTICS_ENABLED=false`,
`DO_NOT_TRACK=1`), and loads `.env` with python-dotenv, the parser Dagster
uses, so a value with quotes, `$` or `#` arrives the same on both sides. The
deployment has no schedule: the event starts it. Use the served deployment
or the worker one, not both at once (one event would start two runs). Lab
scenarios 13 to 21 (`practice/`) break the handoff on purpose.
