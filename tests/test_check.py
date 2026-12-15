"""scripts/check.py on canned GraphQL answers: no server needed."""

import importlib.util
from pathlib import Path

SPEC = importlib.util.spec_from_file_location(
    "check", Path(__file__).resolve().parents[1] / "scripts" / "check.py"
)
check = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(check)

NOW = 1_797_250_000.0


def answer(*, location_error=None, heartbeat_age=10, runs=(), schedule=None, sensor=None):
    """A response shaped like the real one from dagster-webserver 1.13.31."""
    error = {"__typename": "PythonError", "message": location_error} if location_error else None
    schedule = schedule or {"status": "STOPPED", "ticks": []}
    sensor = sensor or {"status": "RUNNING", "ticks": [{"status": "SKIPPED", "timestamp": NOW}]}
    return {
        "workspaceOrError": {
            "locationEntries": [
                {
                    "name": "dagster_prefect_starter",
                    "loadStatus": "LOADED",
                    "locationOrLoadError": error or {"__typename": "RepositoryLocation"},
                }
            ]
        },
        "instance": {
            "daemonHealth": {
                "allDaemonStatuses": [
                    {
                        "daemonType": t,
                        "required": True,
                        "healthy": True,
                        "lastHeartbeatTime": NOW - heartbeat_age,
                    }
                    for t in ("SCHEDULER", "SENSOR", "QUEUED_RUN_COORDINATOR")
                ]
            }
        },
        "runsOrError": {"results": list(runs)},
        "repositoriesOrError": {
            "nodes": [
                {
                    "location": {"name": "dagster_prefect_starter"},
                    "schedules": [{"name": "daily_refresh_schedule", "scheduleState": schedule}],
                    "sensors": [{"name": "serving_automation_sensor", "sensorState": sensor}],
                }
            ]
        },
    }


def run(status, job="daily_refresh", partition=None):
    tags = [{"key": "dagster/partition", "value": partition}] if partition else []
    return {"runId": "8edea979-b349", "jobName": job, "status": status, "tags": tags}


def test_healthy():
    result = check.summarize(answer(runs=[run("SUCCESS")]), 24, NOW)
    assert result["problems"] == [] and result["warnings"] == []
    assert result["runs"] == {"SUCCESS": 1}
    assert result["locations"] == {"dagster_prefect_starter": "loaded"}
    assert check.report(result, 24).endswith("OK")


def test_location_error_first_line_only():
    message = "DagsterUserCodeUnreachableError: Could not reach user code server.\n\nStack..."
    result = check.summarize(answer(location_error=message), 24, NOW)
    assert result["problems"] == [
        "location dagster_prefect_starter: DagsterUserCodeUnreachableError: "
        "Could not reach user code server."
    ]


def test_stale_heartbeat_is_a_problem_even_when_dagster_says_healthy():
    result = check.summarize(answer(heartbeat_age=600), 24, NOW)
    assert len([p for p in result["problems"] if p.startswith("daemon ")]) == 3
    assert result["daemons_ok"] == 0


def test_no_heartbeat_at_all_says_so():
    data = answer()
    for daemon in data["instance"]["daemonHealth"]["allDaemonStatuses"]:
        daemon.update(healthy=False, lastHeartbeatTime=None)
    result = check.summarize(data, 24, NOW)
    assert "daemon SCHEDULER: no heartbeat recorded" in result["problems"]


def test_failed_run_lists_job_and_partition():
    runs = [run("FAILURE", "temperatures_daily", "2026-12-03"), run("QUEUED")]
    result = check.summarize(answer(runs=runs), 24, NOW)
    assert result["problems"] == ["run failed: temperatures_daily [2026-12-03] (8edea979)"]
    assert result["runs"] == {"FAILURE": 1, "QUEUED": 1}


def test_failed_tick_is_a_problem_with_no_failed_run():
    tick = {"status": "FAILURE", "timestamp": NOW, "error": {"message": "KeyError: 'X'\nmore"}}
    result = check.summarize(answer(schedule={"status": "RUNNING", "ticks": [tick]}), 24, NOW)
    assert result["runs"] == {}
    assert result["problems"] == [
        "schedule daily_refresh_schedule: 1 failed tick(s), latest: KeyError: 'X'"
    ]


def test_running_without_ticks():
    result = check.summarize(
        answer(
            schedule={"status": "RUNNING", "ticks": []},
            sensor={"status": "RUNNING", "ticks": []},
        ),
        24,
        NOW,
    )
    assert result["warnings"] == [
        "schedule daily_refresh_schedule: RUNNING but no tick in the last 24h"
    ]
    assert result["problems"] == [
        "sensor serving_automation_sensor: RUNNING but no tick in the last 24h"
    ]
    assert "STOPPED" not in check.report(result, 24)


def test_error_text_adds_the_root_cause():
    error = {
        "message": "DagsterUserCodeLoadError: Error occurred during the loading\nmore",
        "errorChain": [{"error": {"message": "ModuleNotFoundError: No module named 'boto3'\n"}}],
    }
    assert check.error_text(error) == (
        "DagsterUserCodeLoadError: Error occurred during the loading"
        " <- cause: ModuleNotFoundError: No module named 'boto3'"
    )


def test_a_reached_limit_is_reported():
    """Counts read up to a limit are incomplete; the report says so."""
    ticks = [{"status": "SKIPPED", "timestamp": NOW}] * check.TICK_LIMIT
    result = check.summarize(
        answer(
            runs=[run("SUCCESS")] * check.RUN_LIMIT, sensor={"status": "RUNNING", "ticks": ticks}
        ),
        24,
        NOW,
    )
    assert result["problems"] == []
    assert result["warnings"] == [
        "only the latest 1000 runs were read: run counts are incomplete",
        "sensor serving_automation_sensor: only the latest 100 ticks were read: "
        "its tick counts are incomplete",
    ]
