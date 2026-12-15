"""The handoff to Prefect: Dagster owns the data, Prefect the actions on it.

``temperatures_to_prefect`` watches ``temperatures_published``, the asset
that records a day once its key check has passed. For each newly published
day it sends one custom event to the Prefect API, carrying the day. A Prefect
deployment triggered by that event runs the briefing flow
(``starter_prefect``). Dagster does not know who listens.

The sensor decides nothing about data quality. A day whose check failed is
never published, so there is nothing for the sensor to see; and the flow
itself refuses an unpublished day, however it was started.

* Sensor type: a plain ``@dg.sensor`` reading the instance's materialization
  records in order, one record per published day. (``asset_sensor`` reads
  only the latest materialization per tick, so a seven-day backfill between
  two ticks would hand off one day.)
* Cursor: the storage id of the last record dealt with. Each publication is
  handed off once. A re-run that publishes a day again is new data and is
  handed off again. The first tick starts the cursor at the last record
  before the sensor was started: starting it does not replay history.
  Stopping and starting it keeps the cursor, so days published while it was
  stopped go out when it runs again.
* Ticks read "Skipped": Dagster records a tick as skipped whenever it starts
  no Dagster run, and this sensor never starts one (its effect is the event).
  The skip message says what was handed off.
* Not configured: without ``PREFECT_API_URL`` every tick is skipped with
  "Prefect not configured" and nothing is consumed; days published meanwhile
  are handed off once it is set. Prefect itself is never imported here
  (standard-library HTTP), so the code location loads without it.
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

PUBLISHED = dg.AssetKey("temperatures_published")
# A sensor tick must finish within 60 seconds. At most 10 days per tick, each
# call given 5 seconds, stays inside that; the rest go out on the next tick.
DAYS_PER_TICK = 10
CALL_TIMEOUT_S = 5


def prefect_api(method: str, path: str, body=None):
    """One call to the Prefect REST API at $PREFECT_API_URL (basic auth from
    $PREFECT_API_AUTH_STRING when the server requires it)."""
    headers = {"Content-Type": "application/json"}
    if auth := os.environ.get("PREFECT_API_AUTH_STRING"):
        headers["Authorization"] = "Basic " + base64.b64encode(auth.encode()).decode()
    url = os.environ["PREFECT_API_URL"].rstrip("/") + path
    data = None if body is None else json.dumps(body).encode()
    request = urllib.request.Request(url, data, headers, method=method)
    with urllib.request.urlopen(request, timeout=CALL_TIMEOUT_S) as response:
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
    description="Hands each published day of temperatures to Prefect (event to $PREFECT_API_URL).",
)
def temperatures_to_prefect(context: dg.SensorEvaluationContext):
    if context.cursor is None:  # first tick ever: skip what existed when it was started
        before = dg.AssetRecordsFilter(
            asset_key=PUBLISHED, before_timestamp=context.last_sensor_start_time
        )
        latest = context.instance.fetch_materializations(before, limit=1).records  # newest first
        context.update_cursor(str(latest[0].storage_id if latest else 0))
    if not os.environ.get("PREFECT_API_URL"):
        return dg.SkipReason(
            "Prefect not configured: PREFECT_API_URL is not set where this code location runs. "
            "Nothing handed off; new days wait until it is set."
        )
    handed = []
    after = dg.AssetRecordsFilter(asset_key=PUBLISHED, after_storage_id=int(context.cursor))
    new = context.instance.fetch_materializations(after, limit=DAYS_PER_TICK, ascending=True)
    for record in new.records:
        day = record.partition_key
        context.log.info(f"{day}: {hand_off(day, record.run_id)}")
        handed.append(day)
        context.update_cursor(str(record.storage_id))
    return dg.SkipReason(f"Handed off to Prefect: {', '.join(handed) or 'nothing new'}.")
