"""Verify a running Dagster webserver (`make dev` or a server) through its GraphQL API.

    python scripts/check.py [--url http://127.0.0.1:3000] [--hours 24] [--json]

Checks: code locations loaded, daemons healthy, runs in the window by status,
schedule/sensor ticks in the window (a failed tick launches no run, so it
never shows up as a failed run), and which schedules/sensors are RUNNING.
Exit 0 when there is no problem, 1 when there is, 3 when the server cannot
be reached. Warnings do not change the exit code. Standard library only.
"""

import argparse
import json
import sys
import time
import urllib.error
import urllib.request

# Read at most this many runs, and ticks per schedule or sensor. The report
# says so when a limit is reached, because the counts are then incomplete.
RUN_LIMIT = 1000
TICK_LIMIT = 100

QUERY = """query Check($since: Float!, $runLimit: Int!, $tickLimit: Int!) {
  workspaceOrError { ... on Workspace { locationEntries { name loadStatus
    locationOrLoadError { __typename ... on PythonError { message errorChain { error { message } } } } } }
    ... on PythonError { message } }
  instance { daemonHealth { allDaemonStatuses { daemonType required healthy lastHeartbeatTime } } }
  runsOrError(filter: {createdAfter: $since}, limit: $runLimit) { ... on Runs { results {
    runId jobName status tags { key value } } } }
  repositoriesOrError { ... on RepositoryConnection { nodes { location { name }
    schedules { name scheduleState { status ticks(afterTimestamp: $since, limit: $tickLimit) {
      status timestamp error { message errorChain { error { message } } } } } }
    sensors { name sensorState { status ticks(afterTimestamp: $since, limit: $tickLimit) {
      status timestamp error { message errorChain { error { message } } } } } } } } }
}"""


def fetch(url: str, since: float) -> dict:
    body = json.dumps(
        {
            "query": QUERY,
            "variables": {"since": since, "runLimit": RUN_LIMIT, "tickLimit": TICK_LIMIT},
        }
    ).encode()
    req = urllib.request.Request(
        url.rstrip("/") + "/graphql", body, {"Content-Type": "application/json"}
    )
    with urllib.request.urlopen(req, timeout=30) as resp:
        payload = json.load(resp)
    if payload.get("errors"):
        raise RuntimeError(payload["errors"][0]["message"])
    return payload["data"]


def first_line(text: str) -> str:
    return (text or "").strip().splitlines()[0] if (text or "").strip() else "(no message)"


def error_text(error: dict | None) -> str:
    """First line of a PythonError, plus its root cause when it wraps one."""
    error = error or {}
    text = first_line(error.get("message"))
    chain = error.get("errorChain") or []
    if chain:
        text += f" <- cause: {first_line(chain[-1]['error']['message'])}"
    return text


def summarize(data: dict, hours: float, now: float, max_heartbeat_age: float = 120) -> dict:
    """Turn the GraphQL answer into {problems, warnings, runs, instigators}."""
    problems, warnings, locations = [], [], {}
    workspace = data["workspaceOrError"]
    if "locationEntries" not in workspace:
        problems.append(f"workspace: {first_line(workspace.get('message'))}")
    for loc in workspace.get("locationEntries", []):
        error = loc.get("locationOrLoadError") or {}
        failed = error.get("__typename") == "PythonError"
        locations[loc["name"]] = "error" if failed else loc["loadStatus"].lower()
        if loc["loadStatus"] != "LOADED":
            warnings.append(f"location {loc['name']}: still loading")
        elif failed:
            problems.append(f"location {loc['name']}: {error_text(error)}")
    daemons_ok = 0
    for d in data["instance"]["daemonHealth"]["allDaemonStatuses"]:
        # Dagster calls a daemon healthy for 30 minutes after its last heartbeat;
        # it beats every 30 s, so an older heartbeat means it is not running.
        beat = d["lastHeartbeatTime"]  # None: no daemon has beaten since the instance was made
        age = now - (beat or 0)
        if d["required"] and (not d["healthy"] or age > max_heartbeat_age):
            last = f"last heartbeat {age:.0f}s ago" if beat else "no heartbeat recorded"
            problems.append(f"daemon {d['daemonType']}: {last}")
        elif d["required"]:
            daemons_ok += 1

    runs = data["runsOrError"].get("results", [])
    by_status: dict[str, int] = {}
    for run in runs:
        by_status[run["status"]] = by_status.get(run["status"], 0) + 1
        if run["status"] == "FAILURE":
            tags = {t["key"]: t["value"] for t in run["tags"]}
            part = f" [{tags['dagster/partition']}]" if "dagster/partition" in tags else ""
            problems.append(f"run failed: {run['jobName']}{part} ({run['runId'][:8]})")
    if len(runs) >= RUN_LIMIT:
        warnings.append(f"only the latest {RUN_LIMIT} runs were read: run counts are incomplete")

    instigators = []
    for repo in data["repositoriesOrError"].get("nodes", []):
        for kind in ("schedule", "sensor"):
            for item in repo[f"{kind}s"]:
                state = item[f"{kind}State"]
                ticks = state["ticks"]
                if len(ticks) >= TICK_LIMIT:
                    warnings.append(
                        f"{kind} {item['name']}: only the latest {TICK_LIMIT} ticks were read: "
                        "its tick counts are incomplete"
                    )
                failed = [t for t in ticks if t["status"] == "FAILURE"]
                instigators.append(
                    {
                        "kind": kind,
                        "name": item["name"],
                        "status": state["status"],
                        "ticks": len(ticks),
                        "failed_ticks": len(failed),
                    }
                )
                for t in failed[:1]:
                    problems.append(
                        f"{kind} {item['name']}: {len(failed)} failed tick(s), latest: "
                        f"{error_text(t.get('error'))}"
                    )
                if state["status"] == "RUNNING" and not ticks:
                    note = f"{kind} {item['name']}: RUNNING but no tick in the last {hours:g}h"
                    # A sensor ticks every ~30 s; a schedule only at its cron times.
                    (problems if kind == "sensor" else warnings).append(note)
    return {
        "problems": problems,
        "warnings": warnings,
        "locations": locations,
        "daemons_ok": daemons_ok,
        "runs": by_status,
        "instigators": instigators,
    }


def report(result: dict, hours: float) -> str:
    runs = ", ".join(f"{k} {v}" for k, v in sorted(result["runs"].items())) or "none"
    locs = ", ".join(f"{k} {v}" for k, v in result["locations"].items()) or "none"
    lines = [
        f"locations: {locs}",
        f"daemons heartbeating: {result['daemons_ok']}",
        f"runs in the last {hours:g}h: {runs}",
    ]
    for i in result["instigators"]:
        lines.append(
            f"{i['kind']:8} {i['name']:32} {i['status']:7} "
            f"ticks {i['ticks']}, failed {i['failed_ticks']}"
        )
    lines += [f"PROBLEM {p}" for p in result["problems"]]
    lines += [f"WARNING {w}" for w in result["warnings"]]
    lines.append("UNHEALTHY" if result["problems"] else "OK")
    return "\n".join(lines)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--url", default="http://127.0.0.1:3000", help="webserver base URL")
    parser.add_argument("--hours", type=float, default=24, help="look-back window")
    parser.add_argument("--json", action="store_true", help="print JSON instead of text")
    args = parser.parse_args(argv)
    try:
        data = fetch(args.url, time.time() - args.hours * 3600)  # since
    except (urllib.error.URLError, OSError, RuntimeError) as exc:
        print(f"PROBLEM cannot query {args.url}/graphql: {exc}")
        return 3
    result = summarize(data, args.hours, time.time())
    print(json.dumps(result, indent=2) if args.json else report(result, args.hours))
    return 1 if result["problems"] else 0


if __name__ == "__main__":
    sys.exit(main())
