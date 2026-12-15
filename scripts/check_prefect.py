"""Verify the Prefect side of the handoff through the Prefect REST API.

    python scripts/check_prefect.py [--url http://127.0.0.1:47231/api]
        [--deployment daily-temperature-briefing/served] [--hours 24] [--json]

The sibling of check.py (which checks Dagster, including whether the
handoff sensor is RUNNING and ticking). Checks: the API answers; the
deployment exists, is not paused and is READY (a served process or a worker
polled it recently); an enabled trigger starts it; the pool has an ONLINE
worker (work-pool deployments); handoff events received and failed
automation actions in the window; its flow runs by state, with failed,
Late and stuck runs, and failed tasks inside Completed runs, as problems,
and Paused runs as a warning (a person has to approve them); more handoff
events than runs. Exit 0 / 1 / 3 as check.py. Standard library only.
"""

import argparse
import json
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from datetime import UTC, datetime

HANDOFF_EVENT = "dagster.temperatures.day_ready"  # starter.shared.HANDOFF_EVENT
STUCK_AFTER_S = 300  # Scheduled or Pending this long past its start time


def call(url: str, path: str, body=None):
    data = None if body is None else json.dumps(body).encode()
    req = urllib.request.Request(url.rstrip("/") + path, data, {"Content-Type": "application/json"})
    with urllib.request.urlopen(req, timeout=30) as resp:
        return json.loads(resp.read() or b"null")


def fetch(url: str, deployment: str, since: float) -> dict:
    """Everything summarize() needs, in one dict."""
    after = datetime.fromtimestamp(since, UTC).isoformat()
    data = {"version": call(url, "/admin/version"), "deployment": None, "workers": None}
    try:
        data["deployment"] = dep = call(url, "/deployments/name/" + urllib.parse.quote(deployment))
    except urllib.error.HTTPError as exc:
        if exc.code != 404:
            raise
        dep = None
    data["automations"] = call(url, "/automations/filter", {})
    events = {"occurred": {"since": after}, "event": {"name": [HANDOFF_EVENT]}}
    data["handoff_events"] = call(url, "/events/filter", {"filter": events, "limit": 1})["total"]
    events["event"] = {"name": ["prefect.automation.action.failed"]}
    data["failed_actions"] = call(url, "/events/filter", {"filter": events, "limit": 50})["events"]
    data["runs"] = []
    if dep:
        runs = {"deployments": {"id": {"any_": [dep["id"]]}}, "limit": 200}
        runs["flow_runs"] = {"expected_start_time": {"after_": after}}
        data["runs"] = call(url, "/flow_runs/filter", runs)
        # Failed tasks inside those runs (a run can be Completed regardless).
        failed = {"type": {"any_": ["FAILED", "CRASHED"]}}
        runs["task_runs"] = {"state": failed}
        data["failed_tasks"] = call(url, "/task_runs/filter", runs)
        if dep.get("work_pool_name"):
            pool = urllib.parse.quote(dep["work_pool_name"])
            data["workers"] = call(url, f"/work_pools/{pool}/workers/filter", {})
    return data


def summarize(data: dict, deployment: str, now: float) -> dict:
    problems, warnings, runs = [], [], {}
    dep = data["deployment"]
    if dep is None:
        problems.append(f"deployment {deployment} does not exist (not served, not deployed)")
    else:
        if dep.get("paused"):
            warnings.append(
                f"deployment {deployment} is paused (schedules only: triggers still run)"
            )
        if dep.get("status") != "READY":
            problems.append(
                f"deployment {deployment} is {dep.get('status')}: no served process or worker "
                f"has polled it since {dep.get('last_polled') or 'ever'}"
            )
        triggers = [
            a
            for a in data["automations"]
            if any(x.get("deployment_id") == dep["id"] for x in a["actions"])
        ]
        if not any(a["enabled"] for a in triggers):
            problems.append(f"no enabled trigger runs {deployment}: events start nothing")
        if data["workers"] is not None:
            online = [w for w in data["workers"] if w["status"] == "ONLINE"]
            if not online:
                problems.append(f"no ONLINE worker in pool {dep['work_pool_name']}")
    for event in data["failed_actions"][:1]:
        problems.append(
            f"{len(data['failed_actions'])} automation action(s) failed, latest: "
            f"{event['payload'].get('reason')}"
        )
    for run in data["runs"]:
        state, name = run["state_name"], f"{run['name']} [{run['parameters'].get('day')}]"
        runs[state] = runs.get(state, 0) + 1
        start = datetime.fromisoformat(run["expected_start_time"]).timestamp()
        if run["state_type"] in {"FAILED", "CRASHED"}:
            problems.append(f"run {state.lower()}: {name} ({run['id'][:8]})")
        elif state == "Late" or (
            run["state_type"] in {"SCHEDULED", "PENDING"} and now - start > STUCK_AFTER_S
        ):
            problems.append(f"run {state} for {now - start:.0f}s: {name}: nothing is picking it up")
        elif state == "Paused":
            warnings.append(f"run Paused, waiting for approval: {name} ({run['id'][:8]})")
    completed = {r["id"]: r["name"] for r in data["runs"] if r["state_type"] == "COMPLETED"}
    for task in data.get("failed_tasks", []):
        if task["flow_run_id"] in completed:
            problems.append(
                f"task {task['name']} {task['state_name']} inside flow run "
                f"{completed[task['flow_run_id']]}, which is Completed (an unawaited future?)"
            )
    events = data["handoff_events"]
    if dep is not None and events > len(data["runs"]):
        note = f"{events} handoff event(s) but {len(data['runs'])} run(s) of {deployment}"
        if data["runs"]:  # runs by hand or re-sent events make this inexact
            warnings.append(note)
        else:
            problems.append(f"{note}: does its trigger match the event?")
    return {
        "problems": problems,
        "warnings": warnings,
        "server": data["version"],
        "deployment": dep and {k: dep.get(k) for k in ("status", "paused", "work_pool_name")},
        "handoff_events": data["handoff_events"],
        "runs": runs,
    }


def report(result: dict, hours: float) -> str:
    runs = ", ".join(f"{k} {v}" for k, v in sorted(result["runs"].items())) or "none"
    dep = result["deployment"] or {}
    lines = [
        f"prefect server: {result['server']}",
        f"deployment: {dep.get('status', 'missing')}, pool {dep.get('work_pool_name') or 'none'}",
        f"handoff events in the last {hours:g}h: {result['handoff_events']}",
        f"flow runs in the last {hours:g}h: {runs}",
    ]
    lines += [f"PROBLEM {p}" for p in result["problems"]]
    lines += [f"WARNING {w}" for w in result["warnings"]]
    lines.append("UNHEALTHY" if result["problems"] else "OK")
    return "\n".join(lines)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--url", default="http://127.0.0.1:47231/api", help="Prefect API URL")
    parser.add_argument("--deployment", default="daily-temperature-briefing/served")
    parser.add_argument("--hours", type=float, default=24, help="look-back window")
    parser.add_argument("--json", action="store_true", help="print JSON instead of text")
    args = parser.parse_args(argv)
    try:
        data = fetch(args.url, args.deployment, time.time() - args.hours * 3600)
    except (urllib.error.URLError, OSError) as exc:
        print(f"PROBLEM cannot query {args.url}: {exc}")
        return 3
    result = summarize(data, args.deployment, time.time())
    print(json.dumps(result, indent=2) if args.json else report(result, args.hours))
    return 1 if result["problems"] else 0


if __name__ == "__main__":
    sys.exit(main())
