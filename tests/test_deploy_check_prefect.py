"""deploy/check_prefect.py on canned REST answers: no server needed."""

import importlib.util
from pathlib import Path

from starter.shared import HANDOFF_EVENT

SPEC = importlib.util.spec_from_file_location(
    "deploy_check_prefect", Path(__file__).resolve().parents[1] / "deploy" / "check_prefect.py"
)
check = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(check)

NOW = 1_797_250_000.0
DEP = "daily-temperature-briefing/served"


def iso(ts: float) -> str:
    from datetime import UTC, datetime

    return datetime.fromtimestamp(ts, UTC).isoformat()


def run(state: str, state_type: str, age: float = 60, day: str = "2026-12-03") -> dict:
    return {
        "id": "0bd1ce11-aaaa",
        "name": "brave-fox",
        "state_name": state,
        "state_type": state_type,
        "parameters": {"day": day},
        "expected_start_time": iso(NOW - age),
    }


def answer(
    *, deployment=True, status="READY", enabled=True, workers=None, runs=(), failed=(), tasks=()
):
    dep = {"id": "d1", "status": status, "paused": False, "work_pool_name": None}
    if workers is not None:
        dep["work_pool_name"] = "briefings"
    return {
        "version": "3.9.8",
        "deployment": dep if deployment else None,
        "automations": [{"enabled": enabled, "actions": [{"deployment_id": "d1"}]}],
        "handoff_events": 2,
        "failed_actions": list(failed),
        "runs": list(runs),
        "failed_tasks": list(tasks),
        "workers": workers,
    }


def test_shares_the_event_name_with_the_sensor():
    assert check.HANDOFF_EVENT == HANDOFF_EVENT


def test_healthy():
    runs = [run("Completed", "COMPLETED"), run("Completed", "COMPLETED")]
    result = check.summarize(answer(runs=runs), DEP, NOW)
    assert result["problems"] == [] and result["runs"] == {"Completed": 2}
    assert check.report(result, 24).endswith("OK")


def test_no_process_polling_and_no_trigger():
    result = check.summarize(answer(status="NOT_READY", enabled=False), DEP, NOW)
    assert result["problems"][0].startswith(f"deployment {DEP} is NOT_READY")
    assert result["problems"][1] == f"no enabled trigger runs {DEP}: events start nothing"
    assert result["problems"][2] == (
        f"2 handoff event(s) but 0 run(s) of {DEP}: does its trigger match the event?"
    )


def test_missing_deployment_and_failed_action():
    failed = [{"payload": {"reason": "Unexpected status from 'run-deployment' action: 404"}}]
    result = check.summarize(answer(deployment=False, failed=failed), DEP, NOW)
    assert result["problems"] == [
        f"deployment {DEP} does not exist (not served, not deployed)",
        "1 automation action(s) failed, latest: Unexpected status from 'run-deployment' action: 404",
    ]


def test_late_stuck_failed_and_paused_runs():
    runs = [
        run("Late", "SCHEDULED", age=40),
        run("Scheduled", "SCHEDULED", age=900),
        run("Scheduled", "SCHEDULED", age=10),  # just created: fine
        run("Crashed", "CRASHED"),
        run("Paused", "PAUSED", day="2026-12-01"),
    ]
    result = check.summarize(answer(runs=runs), DEP, NOW)
    assert result["problems"] == [
        "run Late for 40s: brave-fox [2026-12-03]: nothing is picking it up",
        "run Scheduled for 900s: brave-fox [2026-12-03]: nothing is picking it up",
        "run crashed: brave-fox [2026-12-03] (0bd1ce11)",
    ]
    assert result["warnings"] == [
        "run Paused, waiting for approval: brave-fox [2026-12-01] (0bd1ce11)"
    ]


def test_work_pool_without_online_worker():
    workers = [{"status": "OFFLINE"}]
    runs = [run("Completed", "COMPLETED")] * 2
    result = check.summarize(answer(workers=workers, runs=runs), DEP, NOW)
    assert result["problems"] == ["no ONLINE worker in pool briefings"]


def test_failed_task_inside_a_completed_run():
    runs = [run("Completed", "COMPLETED")] * 2
    tasks = [{"name": "deliver-a08", "state_name": "Failed", "flow_run_id": "0bd1ce11-aaaa"}]
    result = check.summarize(answer(runs=runs, tasks=tasks), DEP, NOW)
    assert result["problems"] == [
        "task deliver-a08 Failed inside flow run brave-fox, which is Completed (an unawaited future?)"
    ]
