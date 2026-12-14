"""The handoff to Prefect: Dagster owns the data, Prefect the actions on it.

``temperatures_to_prefect`` watches the daily-partitioned ``temperatures``
asset. When a day is materialized AND its blocking key check passed in that
run, it sends one custom event to the Prefect API, carrying the day. A
Prefect deployment triggered by that event runs the briefing flow
(``starter_prefect``). Dagster does not know who listens.

* Sensor type: a plain ``@dg.sensor`` reading the instance's materialization
  records of ``temperatures`` in order, one record per materialized day.
  (``asset_sensor`` reads only the latest materialization per tick, so a
  seven-day backfill between two ticks would hand off one day;
  ``multi_asset_sensor`` is superseded in Dagster 1.13 and manages its own
  cursor.)
* The check: the key check runs after the materialization, in the same run.
  The sensor reads that run's check evaluation for the day; while the run is
  still going it stops there and looks again next tick.
* Cursor: the storage id of the last materialization dealt with. Each
  materialization is handed off once (or skipped once, if its check failed).
  A re-run that materializes a day again is new data and is handed off again.
  The first tick starts the cursor at the latest existing materialization:
  starting the sensor does not replay history. Stopping and starting it
  keeps the cursor, so days materialized while it was stopped go out later.
* Not configured: without ``PREFECT_API_URL`` every tick is skipped with
  "Prefect not configured" and nothing is consumed; days materialized
  meanwhile are handed off once it is set. Prefect itself is never imported
  here (standard-library HTTP), so the code location loads without it.
* Alternative: set ``HANDOFF_DEPLOYMENT=<flow>/<deployment>`` and the sensor
  creates a run of that deployment directly instead of sending the event.

Ships STOPPED, like every schedule and sensor here.
"""

import base64
import json
import os
import urllib.parse
import urllib.request
import uuid
from datetime import UTC, datetime

import dagster as dg

from starter.shared import HANDOFF_EVENT, HANDOFF_RESOURCE

TEMPERATURES = dg.AssetKey("temperatures")
KEY_CHECK = dg.AssetCheckKey(TEMPERATURES, "temperatures_date_city_is_a_key")


def key_check_result(instance: dg.DagsterInstance, run_id: str, day: str) -> str:
    """'passed' or 'failed' from the run's check evaluation for this day;
    'pending' while the run is still going; 'missing' if it ended without one."""
    for entry in instance.all_logs(run_id, of_type=dg.DagsterEventType.ASSET_CHECK_EVALUATION):
        evaluation = entry.dagster_event.asset_check_evaluation_data
        if evaluation.asset_check_key == KEY_CHECK and evaluation.partition == day:
            return "passed" if evaluation.passed else "failed"
    run = instance.get_run_by_id(run_id)
    return "pending" if run and not run.is_finished else "missing"


def prefect_api(method: str, path: str, body=None):
    """One call to the Prefect REST API at $PREFECT_API_URL (basic auth from
    $PREFECT_API_AUTH_STRING when the server requires it)."""
    headers = {"Content-Type": "application/json"}
    if auth := os.environ.get("PREFECT_API_AUTH_STRING"):
        headers["Authorization"] = "Basic " + base64.b64encode(auth.encode()).decode()
    url = os.environ["PREFECT_API_URL"].rstrip("/") + path
    data = None if body is None else json.dumps(body).encode()
    request = urllib.request.Request(url, data, headers, method=method)
    with urllib.request.urlopen(request, timeout=10) as response:
        return json.loads(response.read() or b"null")


def hand_off(day: str, run_id: str) -> str:
    """Send the event (or, with HANDOFF_DEPLOYMENT, run the deployment). The
    event id and the idempotency key derive from (run, day), so a repeat
    after a failed tick is ignored by Prefect instead of starting a 2nd run."""
    key = str(uuid.uuid5(uuid.NAMESPACE_URL, f"dagster-run/{run_id}/{day}"))
    if deployment := os.environ.get("HANDOFF_DEPLOYMENT"):
        found = prefect_api("GET", "/deployments/name/" + urllib.parse.quote(deployment))
        run = prefect_api(
            "POST",
            f"/deployments/{found['id']}/create_flow_run",
            {"parameters": {"day": day}, "idempotency_key": key},
        )
        return f"created flow run {run['name']} of {deployment}"
    event = {
        "id": key,
        "occurred": datetime.now(UTC).isoformat(),
        "event": HANDOFF_EVENT,
        "resource": {"prefect.resource.id": HANDOFF_RESOURCE},
        "payload": {"day": day, "dagster_run_id": run_id},
    }
    prefect_api("POST", "/events", [event])
    return f"sent event {HANDOFF_EVENT}"


@dg.sensor(
    name="temperatures_to_prefect",
    minimum_interval_seconds=30,
    default_status=dg.DefaultSensorStatus.STOPPED,
    description="Hands each checked day of temperatures to Prefect (event to $PREFECT_API_URL).",
)
def temperatures_to_prefect(context: dg.SensorEvaluationContext):
    def materializations(after: int | None = None, oldest_first: bool = True, limit: int = 100):
        records_filter = dg.AssetRecordsFilter(asset_key=TEMPERATURES, after_storage_id=after)
        return context.instance.fetch_materializations(
            records_filter, limit=limit, ascending=oldest_first
        ).records

    if context.cursor is None:  # first tick ever: start after what already exists
        latest = materializations(oldest_first=False, limit=1)
        context.update_cursor(str(latest[0].storage_id if latest else 0))
        return dg.SkipReason("First tick: existing materializations are not handed off.")
    if not os.environ.get("PREFECT_API_URL"):
        return dg.SkipReason(
            "Prefect not configured: PREFECT_API_URL is not set where this code location runs. "
            "Nothing handed off; new days wait until it is set."
        )
    handed = []
    for record in materializations(after=int(context.cursor)):
        day = record.partition_key
        result = key_check_result(context.instance, record.run_id, day)
        if result == "pending":
            break  # the run that wrote this day is still going: look again next tick
        if result == "passed":
            context.log.info(f"{day}: {hand_off(day, record.run_id)}")
            handed.append(day)
        else:
            context.log.warning(f"{day}: key check {result} in run {record.run_id}; not handed off")
        context.update_cursor(str(record.storage_id))
    return dg.SkipReason(f"Handed off to Prefect: {', '.join(handed) or 'nothing new'}.")
