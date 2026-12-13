"""When things run: one job and schedule selected by tag, one automation sensor.

Every asset that should refresh daily carries the tag ``cadence=daily`` on
its spec; the job selects by that tag, so a new daily asset joins it without
editing this file. Both the schedule and the sensor ship STOPPED: start them
in the UI (``make dev``) once a manual run looks right.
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

serving_automation_sensor = dg.AutomationConditionSensorDefinition(
    name="serving_automation_sensor",
    target=dg.AssetSelection.groups("serving"),
    default_status=dg.DefaultSensorStatus.STOPPED,
    description="Evaluates the automation conditions of the serving assets.",
)
