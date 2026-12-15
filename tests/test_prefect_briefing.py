"""The Prefect briefing flow, on Prefect's test harness (a temporary local
API and database; no server to start). Skipped when the optional `prefect`
group is not installed: `uv sync --group prefect` to run these."""

import threading
import time
from pathlib import Path

import polars as pl
import pytest

# prefect.flows, not prefect: after `uv sync` removes the group, files the
# Prefect server wrote into its package folder (the UI build) can remain, and
# `import prefect` then finds an empty namespace package.
pytest.importorskip("prefect.flows")

from prefect.client.orchestration import get_client
from prefect.client.schemas.filters import FlowRunFilter, FlowRunFilterId
from prefect.flow_runs import resume_flow_run
from prefect.testing.utilities import prefect_test_harness

from starter.shared import publish, table_path
from starter_prefect.briefing import temperature_briefing

SEED = Path(__file__).resolve().parents[1] / "seeds" / "temperatures.csv"


@pytest.fixture(scope="module", autouse=True)
def harness():
    with prefect_test_harness(server_startup_timeout=120):
        yield


@pytest.fixture(scope="module")
def roots(tmp_path_factory):
    """Dagster's output for four days, written and published directly: these
    tests need no Dagster run. 2026-12-06 is then overwritten, as a re-run
    whose check failed would leave it."""
    data, actions = tmp_path_factory.mktemp("data"), tmp_path_factory.mktemp("actions")
    seed = pl.read_csv(SEED).with_columns(pl.col("date").str.to_date())
    for day in ("2026-12-01", "2026-12-03", "2026-12-05", "2026-12-06"):
        path = table_path(data, "temperatures", day)
        path.parent.mkdir(parents=True, exist_ok=True)
        seed.filter(pl.col("date").cast(pl.Utf8) == day).write_parquet(path)
        publish(data, "temperatures", day, rows=4, dagster_run_id="test-run")
    seed.head(1).write_parquet(table_path(data, "temperatures", "2026-12-06"))
    mp = pytest.MonkeyPatch()
    mp.setenv("DATA_ROOT", str(data))
    mp.setenv("ACTIONS_ROOT", str(actions))
    yield data, actions
    mp.undo()


def task_runs(flow_run_id) -> list[tuple[str, int]]:
    """(task name, run_count) of one flow run's task runs. Task-run states
    reach the API in batches, so wait until the last task (deliver) shows up."""
    with get_client(sync_client=True) as client:
        for _ in range(60):
            runs = client.read_task_runs(
                flow_run_filter=FlowRunFilter(id=FlowRunFilterId(any_=[flow_run_id]))
            )
            found = sorted((r.name.rsplit("-", 1)[0], r.run_count) for r in runs)
            if any(name == "deliver" and count for name, count in found):
                return found
            time.sleep(0.5)
    raise AssertionError(f"task runs never arrived: {found}")


def test_quiet_day_completes_without_pausing(roots):
    _, actions = roots
    state = temperature_briefing("2026-12-03", return_state=True)
    assert state.is_completed()
    assert state.result() == actions / "outbox" / "2026-12-03.md"
    text = (actions / "briefings" / "2026-12-03.md").read_text()
    assert "| Berlin | 0.4 | 4.8 |  |" in text
    names = [name for name, _ in task_runs(state.state_details.flow_run_id)]
    assert names.count("assess_city") == 4  # one mapped task run per city


def test_first_delivery_fails_then_the_retry_succeeds(roots):
    state = temperature_briefing("2026-12-03", fail_first_delivery=True, return_state=True)
    assert state.is_completed()
    assert ("deliver", 2) in task_runs(state.state_details.flow_run_id)  # attempt 2 succeeded


def test_unpublished_day_fails_clearly(roots):
    _, actions = roots
    state = temperature_briefing("2026-12-04", return_state=True)
    assert state.is_failed()
    assert "temperatures 2026-12-04 is not published" in state.message
    # the on_failure hook wrote one line for this run
    lines = (actions / "failed_runs.log").read_text().splitlines()
    mine = [line for line in lines if "day=2026-12-04 Failed:" in line]
    assert len(mine) == 1 and "is not published" in mine[0]


def test_day_changed_after_publishing_is_refused(roots):
    _, actions = roots
    state = temperature_briefing("2026-12-06", return_state=True)
    assert state.is_failed()
    assert "changed after it was published" in state.message
    assert not (actions / "briefings" / "2026-12-06.md").exists()


def test_flagged_day_without_approval(roots):
    _, actions = roots
    assert temperature_briefing(
        "2026-12-05", require_approval=False, return_state=True
    ).is_completed()
    assert "frost: minimum -0.3 C" in (actions / "briefings" / "2026-12-05.md").read_text()


def run_until_paused(day: str):
    """Start the flow in a thread; return (thread, result holder, flow run id) once Paused."""
    result = {}
    thread = threading.Thread(
        target=lambda: result.setdefault("state", temperature_briefing(day, return_state=True))
    )
    thread.start()
    with get_client(sync_client=True) as client:
        for _ in range(120):
            runs = client.read_flow_runs(limit=50)
            paused = [r for r in runs if r.state and r.state.is_paused()]
            if paused:
                return thread, result, paused[0].id
            time.sleep(0.5)
    raise AssertionError("the flow never paused")


@pytest.mark.parametrize("approve", [True, False])
def test_flagged_day_pauses_until_a_person_answers(roots, approve):
    _, actions = roots
    thread, result, run_id = run_until_paused("2026-12-01")
    resume_flow_run(run_id, run_input={"approve": approve, "note": "checked by hand"})
    thread.join(timeout=60)
    state = result["state"]
    if approve:
        assert state.is_completed()
        assert (
            "Approved with the note: checked by hand"
            in (actions / "briefings" / "2026-12-01.md").read_text()
        )
    else:
        assert state.is_cancelled()
        assert "rejected: checked by hand" in state.message
        log = actions / "failed_runs.log"  # Cancelled is not Failed: on_failure is not called
        assert "day=2026-12-01" not in (log.read_text() if log.exists() else "")
