"""The daily temperature briefing: an action on one day of Dagster's data.

Read the day Dagster curated, check every city in it, ask a person to approve
when a reading is unusual, write a short briefing and deliver it.

Prefect in Dagster terms (each concept is explained again where it is used):
a *flow* is a decorated Python function, and calling it makes a *flow run*
(a Dagster run). *Tasks* are its steps (ops or asset functions), but there is
no graph to declare: ordinary ``if``, ``for`` and return values decide what
runs. Prefect records every flow and task run, with its state, in its API.
"""

import io
import shutil
from datetime import UTC, date, datetime
from pathlib import Path

import polars as pl
from prefect import flow, task, unmapped
from prefect.artifacts import create_markdown_artifact
from prefect.flow_runs import pause_flow_run
from prefect.input import RunInput
from prefect.runtime import task_run
from prefect.states import Cancelled, State

from starter.shared import actions_root, data_root, read_published

# The rule for an unusual reading: frost (a minimum below 0 C) or heat (a
# maximum above 30 C). Simple on purpose; with the seed data, Berlin has
# frost on five of the seven days and 2026-12-03/04 have nothing to flag.
FROST_C = 0.0
HEAT_C = 30.0
APPROVAL_TIMEOUT_S = 3600  # an unanswered pause fails the run after this
# No timeout_seconds on the flow: Prefect's flow timeout keeps counting while
# the run is paused (checked on 3.9.8: a 4 s flow timeout ended a paused run
# TimedOut). It would have to exceed this hour, and a shorter one would cut
# approvals short. A step that can hang gets @task(timeout_seconds=...).


class Approval(RunInput):
    """The form shown in the Prefect UI when the run pauses. A ``RunInput``
    is a Pydantic model; resuming with it hands the values to the flow."""

    approve: bool
    note: str = ""


@task
def load_day(day: date) -> pl.DataFrame:
    """A task: one step of a flow. Prefect records its state (Running,
    Completed, Failed) and its logs; a raised exception fails the task and,
    since nothing catches it here, the flow."""
    # Only a day Dagster has published: read_published raises NotPublished
    # when the day has no record (not built, or its check failed) or when the
    # file changed after it was checked. This holds however the flow was
    # started: by the handoff event or by hand.
    data, record = read_published(data_root(), "temperatures", day.isoformat())
    print(f"{day}: {record['rows']} rows, published by Dagster run {record['dagster_run_id']}")
    return pl.read_parquet(io.BytesIO(data))


@task
def assess_city(city: str, readings: pl.DataFrame) -> dict:
    """Mapped once per city (see the flow). Returns the city's reading and
    the reasons it is unusual, if any."""
    row = readings.filter(pl.col("city") == city).row(0, named=True)
    reasons = []
    if row["min_c"] < FROST_C:
        reasons.append(f"frost: minimum {row['min_c']} C is below {FROST_C} C")
    if row["max_c"] > HEAT_C:
        reasons.append(f"heat: maximum {row['max_c']} C is above {HEAT_C} C")
    return {"city": city, "min_c": row["min_c"], "max_c": row["max_c"], "reasons": reasons}


@task
def write_briefing(day: date, assessments: list[dict], approval_note: str) -> Path:
    """Write the briefing under ACTIONS_ROOT and record it as an *artifact*:
    a document attached to the run, shown on the run's page in the UI (keyed
    artifacts also keep their history under Artifacts)."""
    lines = [f"# Temperature briefing for {day}", "", "| City | Min C | Max C | Note |"]
    lines.append("|---|---|---|---|")
    for a in assessments:
        lines.append(f"| {a['city']} | {a['min_c']} | {a['max_c']} | {'; '.join(a['reasons'])} |")
    if approval_note:
        lines += ["", f"Approved with the note: {approval_note}"]
    markdown = "\n".join(lines) + "\n"
    path = actions_root() / "briefings" / f"{day}.md"
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(markdown)
    create_markdown_artifact(markdown, key="temperature-briefing", description=f"Briefing {day}")
    return path


@task(retries=2, retry_delay_seconds=2)
def deliver(briefing: Path, fail_first_attempt: bool = False) -> Path:
    """Simulated delivery: copy the briefing into the outbox folder. Prefect
    retries a failed task in the same process (``retries=2``: up to three
    attempts, two seconds apart); ``task_run.run_count`` is the attempt."""
    if fail_first_attempt and task_run.run_count == 1:
        raise ConnectionError("simulated: the outbox did not answer on the first attempt")
    outbox = actions_root() / "outbox"
    outbox.mkdir(parents=True, exist_ok=True)
    return Path(shutil.copy(briefing, outbox / briefing.name))


def record_failure(flow, flow_run, state) -> None:
    """A state hook: Prefect calls it in the flow's process when the run ends
    Failed (an exception, or a pause nobody answered). This is where a Slack
    message or a page would go; here it appends one line to
    <actions root>/failed_runs.log. A Cancelled run (a rejected approval) does
    not call it: on_cancellation and on_crashed are separate hooks."""
    when = datetime.now(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")
    day = flow_run.parameters.get("day")
    path = actions_root() / "failed_runs.log"
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("a") as log:
        log.write(f"{when} {flow_run.name} day={day} {state.name}: {state.message}\n")


@flow(name="daily-temperature-briefing", log_prints=True, on_failure=[record_failure])
def temperature_briefing(
    day: date, require_approval: bool = True, fail_first_delivery: bool = False
) -> Path | State:
    """A flow: parameters are type-checked (``"2026-12-03"`` becomes a date),
    and the run's final state comes from what the function returns or raises.

    ``require_approval=False`` skips the pause (tests, automated reruns);
    ``fail_first_delivery=True`` makes the first delivery attempt fail so the
    retry is visible.
    """
    readings = load_day(day)
    cities = readings["city"].unique().sort().to_list()  # discovered at run time
    # .map submits one task run per city to the flow's task runner (threads by
    # default) and returns futures; .result() waits and raises if any failed.
    assessments = assess_city.map(cities, unmapped(readings)).result()
    flagged = [a for a in assessments if a["reasons"]]
    print(f"{day}: {len(cities)} cities, {len(flagged)} flagged")

    note = ""
    if flagged and require_approval:
        # Pause: the run goes to Paused and this process waits, polling the
        # API, until someone resumes it with the form (UI, or the API's
        # resume_flow_run). Nothing to resume within the timeout fails it.
        print("Unusual readings: " + "; ".join(r for a in flagged for r in a["reasons"]))
        approval = pause_flow_run(wait_for_input=Approval, timeout=APPROVAL_TIMEOUT_S)
        if not approval.approve:
            return Cancelled(message=f"Briefing for {day} rejected: {approval.note or 'no note'}")
        note = approval.note

    briefing = write_briefing(day, assessments, note)
    return deliver(briefing, fail_first_delivery)
