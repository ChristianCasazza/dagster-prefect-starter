"""When things run: a job selected by tag, a partitioned job, their schedules,
and one automation sensor.

Every unpartitioned asset that should refresh daily carries the tag
``cadence=daily`` on its spec; ``daily_refresh`` selects by that tag, so a new
daily asset joins it without editing this file. Schedules and the sensor ship
STOPPED: start them in the UI (``make dev``) once a manual run looks right.
"""

import dagster as dg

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
