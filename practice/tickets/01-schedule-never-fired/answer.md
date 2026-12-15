# Answer: the daemon is not running

## Diagnosis

Nothing evaluates the schedule. Schedules (and sensors, and the run queue)
are run by the **Dagster daemon**, a separate process. The customer starts
only `dagster-webserver`. The webserver stores the RUNNING flag when the
toggle is switched on, but it never evaluates a schedule. `dagster dev` (and
`dg dev`) start a daemon for you, which is why it "worked on the laptop".

The time zone is not the cause: `build_schedule_from_partitioned_job` and
`ScheduleDefinition(execution_timezone="UTC")` compute ticks in UTC whatever
the machine's zone. The code-location-name warnings are a red herring too:
`-m starter.definitions` names the location after the module, while the
project's `pyproject.toml` calls it `dagster_builder`. That is cosmetic here.

## The evidence line

The health check finds no heartbeat at all from any daemon:

```
PROBLEM daemon SCHEDULER: no heartbeat recorded
```

and the schedule is on but has never ticked:

```
WARNING schedule temperatures_daily_schedule: RUNNING but no tick in the last 24h
```

The process list agrees: a webserver and its code server, no
`dagster-daemon run`.

## Fix

Run the daemon next to the webserver, with the same `DAGSTER_HOME` and the
same code:

    uv run dagster-daemon run -m starter.definitions

As a service, make it a unit of its own (this repository's
`deploy/systemd/` has one), or use `dagster dev` / `dg dev` on a single box.
Then `deploy/check.py` should report daemons heartbeating and no PROBLEM
line, and after the next 07:00 UTC the schedule has a tick and a run.

## If the evidence had not been enough

Ask for: the output of `ps` for every Dagster process (or the service
definitions), the instance's `dagster.yaml`, and the schedule's Ticks tab in
the UI (an empty tick history means "never evaluated", a failed tick means
"evaluated and broke", two different problems).
