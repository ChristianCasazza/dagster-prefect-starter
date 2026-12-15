"""When things run: a job selected by tag, a partitioned job, their schedules,
an automation sensor, and a sensor that records every failed run.

Every unpartitioned asset that should refresh daily carries the tag
``cadence=daily`` on its spec; ``daily_refresh`` selects by that tag, so a new
daily asset joins it without editing this file. Schedules and sensors ship
STOPPED: start them in the UI (``make dev``) once a manual run looks right.
"""

from datetime import UTC, datetime
from pathlib import Path

import dagster as dg

from starter.resources import LocalStorage

daily_job = dg.define_asset_job(
    "daily_refresh",
    selection=dg.AssetSelection.tag("cadence", "daily"),
    description="Every asset tagged cadence=daily, in dependency order, with its checks.",
)

daily_schedule = dg.ScheduleDefinition(
    name="daily_refresh_schedule",
    job=daily_job,
    cron_schedule="0 6 * * *",
    execution_timezone="UTC",
    default_status=dg.DefaultScheduleStatus.STOPPED,
)

# A partitioned job: every run targets one day. Its assets share one
# partitions definition (a job holds only one), so they are listed by key
# rather than joining the unpartitioned daily_refresh by tag.
temperatures_job = dg.define_asset_job(
    "temperatures_daily",
    selection=dg.AssetSelection.assets(
        "temperatures_landing", "temperatures", "temperatures_published"
    ),
    description="One day of temperatures: landing, clean, the key check, then published.",
)

# Built from the job's partitions: at 07:00 UTC it requests the latest
# complete day (yesterday), with the day as run_key so a day runs once.
temperatures_schedule = dg.build_schedule_from_partitioned_job(
    temperatures_job,
    name="temperatures_daily_schedule",
    hour_of_day=7,
    default_status=dg.DefaultScheduleStatus.STOPPED,
)

serving_automation_sensor = dg.AutomationConditionSensorDefinition(
    name="serving_automation_sensor",
    target=dg.AssetSelection.groups("serving"),
    default_status=dg.DefaultSensorStatus.STOPPED,
    description="Evaluates the automation conditions of the serving assets.",
)


@dg.run_failure_sensor(
    name="failed_runs_to_file",
    default_status=dg.DefaultSensorStatus.STOPPED,
    description="Writes one line per failed run to <data root>/alerts/failed_runs.log.",
)
def failed_runs_to_file(context: dg.RunFailureSensorContext, storage: LocalStorage):
    """Called once for each failed run of this code location, from the moment
    the sensor is started. This is where a real alert goes: a Slack message or
    an email (dagster ships make_email_on_run_failure_sensor). Here it appends
    one line to a file, so the project stays offline."""
    run = context.dagster_run
    partition = run.tags.get("dagster/partition", "-")
    when = datetime.now(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")
    line = f"{when} {run.job_name} [{partition}] run {run.run_id}: {context.failure_event.message}"
    path = Path(storage.data_dir) / "alerts" / "failed_runs.log"
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("a") as log:
        log.write(line + "\n")
